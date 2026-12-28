import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildProtectedWindowBoundaryPayload, edits, guards, queries } from '../handlers/index.mjs';
import { digestReplay, syntheticReplay } from './cex-replay-fixture.mjs';

function setup(venue) {
  const f = syntheticReplay(venue);
  const study = { ref: f.study, revision: 1, properties: { ...f.studyPayload, state: 'Proposed' } };
  const splitRow = properties => ({ ref: { type: 'ValidationSplit', id: properties.splitId }, revision: 2, properties });
  const split = splitRow(f.split);
  const rows = [split, splitRow(f.boundary.validationSplitProperties)];
  const objects = {
    async read(ref) {
      assert.deepEqual(ref, f.study); // No direct read of a potentially marked split.
      return study;
    },
    async query({ type, filter }) {
      if (type === 'Study') return { items: [study] };
      if (type === 'OperationalReview') return { items: [] };
      assert.equal(type, 'ValidationSplit');
      assert.deepEqual(filter.predicates.map(p => p.predicate.value), ['SEALED_HOLDOUT', 'FOLD_VALIDATION']);
      return { items: rows };
    },
    async edit(ref, expected, patch) {
      assert.deepEqual(ref, f.study);
      assert.equal(expected, study.revision);
      Object.assign(study.properties, patch);
      study.revision += 1;
    },
  };
  const ctx = {
    principal: { actorOwner: 'usr:requester', owner: 'org:monday', role: 'research-agent' },
    objects, edit: async (ref, apply) => { await apply(objects); return ref; },
  };
  const apply = async (name, args, context = ctx) => {
    const guard = name === 'AdvanceStudyState' ? 'StudyTransitionIsValid' : 'Can' + name;
    assert.equal(await guards[guard](args, context), true, name);
    return edits[name](args, context);
  };
  const request = () => apply('RequestCexReplay', f.request);
  const inspect = (context = ctx) => queries.InspectCexReplay({ studyId: f.studyId }, context);
  const approve = async () => {
    const transition = toState => ({ study: f.study, toState });
    await apply('AdvanceStudyState', transition('Planning'));
    await apply('AdvanceStudyState', transition('AwaitingPlanApproval'));
    const run = transition('Executing');
    assert.equal(await guards.StudyTransitionIsValid(run, ctx), false);
    await apply('AdvanceStudyState', run, {
      ...ctx, principal: { actorOwner: 'usr:reviewer', owner: 'org:monday', role: 'independent-evaluator' },
    });
  };
  return { ...f, doc: study, splitRow: split, rows, ctx, apply, requestReplay: request, inspect, approve };
}

test('immutable request, independent approval, terminal digest and retry survive impersonated org ownership', async () => {
  const f = setup();
  assert.equal((await f.inspect()).status, 'none');
  await f.requestReplay();
  assert.equal(f.doc.properties.cexReplayRequestedBy, 'usr:requester');
  assert.equal(f.doc.properties.cexReplayRequestSha256, f.result.requestSha256);
  const pending = await f.inspect();
  assert.equal(pending.status, 'pending');
  assert.equal(pending.requestJson, undefined);
  assert.equal(await guards.CanRecordCexReplayResult(f.result, f.ctx), false);
  await f.requestReplay();
  assert.equal(f.doc.revision, 2);
  assert.equal(await guards.CanRequestCexReplay({ ...f.request, engineSha256: '1'.repeat(64) }, f.ctx), false);
  await f.approve();
  assert.equal(f.doc.properties.cexReplayApprovedBy, 'usr:reviewer');
  assert.equal((await f.inspect()).status, 'ready');
  assert.equal(await guards.CanRequestCexReplay(f.request, f.ctx), false);
  await f.apply('RecordCexReplayResult', f.result);
  const revision = f.doc.revision;
  const expected = {
    studyId: f.studyId, state: 'Executing', status: 'completed', requestJson: f.request.requestJson,
    engineSha256: f.request.engineSha256, requestSha256: f.result.requestSha256,
    receiptJson: f.result.receiptJson, receiptSha256: digestReplay(f.result.receiptJson),
  };
  assert.deepEqual(await f.inspect(), expected);
  await f.apply('RecordCexReplayResult', f.result);
  assert.equal(f.doc.revision, revision);
  assert.equal(await guards.CanRecordCexReplayResult({ ...f.result, receiptJson: JSON.stringify(f.failure) }, f.ctx), false);
  await f.apply('AdvanceStudyState', { study: f.study, toState: 'Stopped' });
  assert.deepEqual(await f.inspect(), { ...expected, state: 'Stopped' });
  assert.equal(await guards.CanRecordCexReplayResult(f.result, f.ctx), false);
  f.doc.properties.cexReplayReceiptSha256 = '0'.repeat(64);
  assert.equal((await f.inspect()).status, 'blocked');
});

test('reviews opened after approval gate pickup and first writeback, preserving terminal evidence', async () => {
  const f = setup();
  await f.requestReplay();
  await f.approve();
  const query = f.ctx.objects.query;
  const target = { targetType: 'Study', targetId: f.studyId };
  const review = { ...target, priority: 'P0', status: 'pending_review' };
  let incomplete = false;
  f.ctx.objects.query = async spec => {
    if (spec.type !== 'OperationalReview') return query(spec);
    assert.deepEqual(spec.where, target);
    if (!spec.cursor) return { items: [], cursor: 'second' };
    assert.equal(spec.cursor, 'second');
    if (incomplete) return {};
    const matches = review.targetType === spec.where.targetType && review.targetId === spec.where.targetId;
    return { items: matches ? [{ properties: review }] : [] };
  };
  const check = async allowed => {
    assert.equal((await f.inspect()).status, allowed ? 'ready' : 'blocked');
    assert.equal(await guards.CanRecordCexReplayResult(f.result, f.ctx), allowed);
  };
  await check(false);
  review.targetId = 'unrelated';
  await check(true);
  Object.assign(review, target, { priority: 'P1' });
  await check(true);
  review.status = 'hard_blocked';
  await check(false);
  review.status = 'resolved';
  await check(true);
  incomplete = true;
  await check(false);
  incomplete = false;
  Object.assign(review, { priority: 'P0', status: 'dismissed' });
  await f.apply('RecordCexReplayResult', f.result);
  review.status = 'pending_review';
  assert.equal((await f.inspect()).receiptJson, f.result.receiptJson);
});

test('replay admission enforces the feed silence limit, order minimum and exact lot multiples', async () => {
  const f = setup();
  const allowed = patch => guards.CanRequestCexReplay({
    ...f.request, requestJson: JSON.stringify({ ...f.payload, ...patch }),
  }, f.ctx);
  assert.equal(await allowed({ latencyMs: 30000 }), true);
  assert.equal(await allowed({ latencyMs: 30001 }), false);
  assert.equal(await allowed({ minNotionalUsd: '50', maxOrderNotionalUsd: '50.00' }), true);
  assert.equal(await allowed({ minNotionalUsd: '51', maxOrderNotionalUsd: '50' }), false);
  assert.equal(await allowed({ minQty: '0.15', lotSize: '0.1' }), false);
  assert.equal(await allowed({ minQty: '0.3', lotSize: '0.1' }), true);
  assert.equal(await allowed({ minQty: '90071992.54740992', lotSize: '0.00000002' }), true);
  assert.equal(await allowed({ minQty: '90071992.54740993', lotSize: '0.00000002' }), false);
});

test('invalid requests, implicit authority, cross-family access and mutable inputs fail closed', async () => {
  const f = setup();
  const allowed = (requestJson, context = f.ctx) => guards.CanRequestCexReplay({ ...f.request, requestJson }, context);
  for (const patch of [
    { cmd: 'run' }, { venue: 'binance_usdm' }, { symbol: 'BTCUSDT/' }, { tapeSha256: '1'.repeat(64) },
    { studyId: 'other' }, { splitId: 'other' }, { toUs: f.payload.toUs + 1 }, { fromUs: f.payload.fromUs + 1000 },
    { maxOrderNotionalUsd: '100.00000001' }, { latencyMs: 60001 }, { intervalMs: 0 }, { minQty: '0.000000001' },
    { formula: { Terminal: { Field: 'close' } } }, { formula: { Terminal: { Field: 'arbitrary' } } },
    { formula: { Call: { operator: 'eval', args: [] } } },
  ]) assert.equal(await allowed(JSON.stringify({ ...f.payload, ...patch })), false, JSON.stringify(patch));
  assert.equal(await allowed(f.request.requestJson + ' '), false);
  assert.equal(await allowed('{"symbol":"BTCUSDT",' + f.request.requestJson.slice(1)), false);
  for (const context of [
    { ...f.ctx, scenarioEvaluation: {} }, { ...f.ctx, principal: { owner: 'org:monday', role: 'research-agent' } },
    { ...f.ctx, objects: { ...f.ctx.objects, model: { scenario: 'what-if' } } },
    { ...f.ctx, principal: { actorOwner: 'usr:risk', role: 'portfolio-risk-agent' } },
    { ...f.ctx, objects: { ...f.ctx.objects, model: { document: { id: 'MondayV3' } }, access: { allows: () => false } } },
  ]) {
    assert.equal(await allowed(f.request.requestJson, context), false);
    assert.deepEqual(await f.inspect(context), { studyId: f.studyId, status: 'blocked' });
  }
  for (const patch of [
    { studyRef: 'other' }, { datasetFamily: 'monday.binance_5m_oi_vol.v1' }, { frozen: false }, { role: 'validation' },
    { markings: ['SEALED_HOLDOUT'] }, { rangeFrom: f.split.rangeTo }, { evidenceDigest: undefined },
  ]) {
    f.splitRow.properties = { ...f.split, ...patch };
    assert.equal(await allowed(f.request.requestJson), false);
  }
  f.splitRow.properties = f.split;
  f.rows.pop();
  assert.equal(await allowed(f.request.requestJson), false);
});

test('revalidate approval, frozen revision, protection and embargo on worker pickup and writeback', async () => {
  const f = setup('binance_usdm');
  f.split.role = 'inner_dev';
  await f.requestReplay();
  await f.approve();
  const blocked = async () => {
    assert.deepEqual(await f.inspect(), { studyId: f.studyId, status: 'blocked' });
    assert.equal(await guards.CanRecordCexReplayResult(f.result, f.ctx), false);
  };
  for (const patch of [
    { state: 'Stopped' }, { state: 'Blocked' }, { cexReplayApprovedBy: undefined }, { cexReplayApprovedBy: 'usr:requester' },
    { cexReplayReceiptJson: f.result.receiptJson },
    { cexReplayRequestSha256: '0'.repeat(64) }, { periodTo: f.split.rangeFrom }, { datasetFamily: 'monday.bybit_l2_ofp.v1' },
  ]) {
    const original = f.doc.properties;
    f.doc.properties = { ...original, ...patch };
    await blocked();
    f.doc.properties = original;
  }
  f.splitRow.revision += 1;
  await blocked();
  f.splitRow.revision -= 1;
  assert.equal((await f.inspect()).status, 'ready');
  for (const patch of [
    { datasetFamily: 'monday.binance_5m_oi_vol.v1' }, { boundaryCompleteness: 'partial' },
    { restrictedRefIds: [f.split.splitId] },
    { protectedWindows: [{ windowId: 'purge', role: 'sealed_holdout', rangeFrom: '2026-06-01T08:59:59.000Z', rangeTo: '2026-06-02T00:00:00.000Z' }] },
    { protectedWindows: [{ windowId: 'protected', role: 'sealed_holdout', rangeFrom: f.split.rangeFrom, rangeTo: f.split.rangeTo }] },
  ]) {
    f.rows[1].properties = buildProtectedWindowBoundaryPayload({ datasetFamily: f.split.datasetFamily, ...patch }).validationSplitProperties;
    await blocked();
  }
  f.rows[1].properties = { ...f.boundary.validationSplitProperties, boundaryIntegrityDigest: '0'.repeat(64) };
  await blocked();
});

test('explicit failure is final and cannot carry metrics, arbitrary text or a successful substitute', async () => {
  const f = setup();
  await f.requestReplay();
  await f.approve();
  for (const receipt of [
    { ...f.receipt, engineSha256: '0'.repeat(64) }, { ...f.receipt, requestSha256: '1'.repeat(64) },
    { ...f.receipt, maxEventTsUs: f.payload.toUs }, { ...f.receipt, frameCount: 100001 },
    { ...f.receipt, minEventTsUs: f.payload.fromUs + 1 }, { ...f.receipt, maxEventTsUs: f.payload.toUs - 1 },
    { ...f.receipt, frameCount: 1 }, { ...f.receipt, maxEventTsUs: f.payload.fromUs + 60_001_000 },
    { ...f.receipt, eventCount: f.receipt.frameCount - 1 }, { ...f.receipt, eventCount: 100001 },
    { ...f.receipt, totalFeesUsd: '-0.0000000000000000000000000001' },
    { ...f.receipt, cashBalanceUsd: '79228162514264337593543950336' }, { ...f.receipt, realizedPnlUsd: 10 },
    { ...f.receipt, status: 'approved' }, { ...f.failure, failureCode: 'arbitrary_error' }, { ...f.failure, fillCount: 2 },
  ]) assert.equal(await guards.CanRecordCexReplayResult({ ...f.result, receiptJson: JSON.stringify(receipt) }, f.ctx), false);
  assert.equal(await guards.CanRecordCexReplayResult({
    ...f.result, receiptJson: JSON.stringify({
      ...f.receipt, maxEventTsUs: f.payload.fromUs + 60_000_000, eventCount: f.receipt.frameCount, totalFeesUsd: '0',
    }),
  }, f.ctx), true);
  const failure = { ...f.result, receiptJson: JSON.stringify(f.failure) };
  await f.apply('RecordCexReplayResult', failure);
  await f.apply('RecordCexReplayResult', failure);
  assert.equal((await f.inspect()).status, 'failed');
  assert.equal(await guards.CanRecordCexReplayResult(f.result, f.ctx), false);
});
