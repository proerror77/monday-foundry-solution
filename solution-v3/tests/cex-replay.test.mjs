import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildProtectedWindowBoundaryPayload, edits, guards, queries } from '../handlers/index.mjs';
import { digestReplay, syntheticReplay } from './cex-replay-fixture.mjs';

function setup(venue) {
  const f = syntheticReplay(venue);
  const study = { ref: f.study, revision: 1, properties: { ...f.studyPayload, state: 'Executing' } };
  const splitRow = properties => ({ ref: { type: 'ValidationSplit', id: properties.splitId }, revision: 2, properties });
  const split = splitRow(f.split);
  const rows = [split, splitRow(f.boundary.validationSplitProperties)];
  const runs = new Map();
  const objects = {
    async create(ref, properties) {
      assert.equal(ref.type, 'ResearchRun');
      assert.equal(runs.has(ref.id), false);
      runs.set(ref.id, { ref, revision: 1, properties });
    },
    async link(edge) {
      assert.deepEqual(edge, { type: 'ResearchRunStudy', from: runs.get(edge.from.id).ref, to: f.study });
    },
    async read(ref) {
      if (ref.type === 'ResearchRun') return runs.get(ref.id);
      assert.deepEqual(ref, f.study); // No direct read of a potentially marked split.
      return study;
    },
    async query({ type, filter }) {
      if (type === 'ResearchRun') return { items: [...runs.values()] };
      if (type === 'Study') return { items: [study] };
      if (type === 'OperationalReview') return { items: [] };
      assert.equal(type, 'ValidationSplit');
      assert.deepEqual(filter.predicates.map(p => p.predicate.value), ['SEALED_HOLDOUT', 'FOLD_VALIDATION']);
      return { items: rows };
    },
    async edit(ref, expected, patch) {
      const row = await this.read(ref);
      assert.equal(expected, row.revision);
      Object.assign(row.properties, patch);
      row.revision += 1;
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
  const inspect = (context = ctx) => queries.InspectCexReplay({ runId: f.run.id }, context);
  const operator = { ...ctx, principal: { actorOwner: 'usr:reviewer', owner: 'org:monday', role: 'operator' } };
  const approve = () => apply('ApproveResearchRun', f.approval, operator);
  return {
    ...f, get doc() { return runs.get(f.run.id); }, studyRow: study, splitRow: split,
    rows, ctx, operator, apply, requestReplay: request, inspect, approve,
  };
}

test('immutable request, independent approval, terminal digest and retry survive impersonated org ownership', async () => {
  const f = setup();
  assert.equal((await f.inspect()).status, 'blocked');
  await f.requestReplay();
  assert.equal(f.doc.properties.requestedBy, 'usr:requester');
  assert.equal(f.doc.properties.requestSha256, f.result.requestSha256);
  const pending = await f.inspect();
  assert.equal(pending.status, 'pending');
  assert.equal(pending.requestJson, undefined);
  assert.equal(await guards.CanRecordCexReplayResult(f.result, f.ctx), false);
  await f.requestReplay();
  assert.equal(f.doc.revision, 1);
  assert.equal(await guards.CanRequestCexReplay({ ...f.request, engineSha256: '1'.repeat(64) }, f.ctx), false);
  await f.approve();
  assert.equal(f.doc.properties.approvedBy, 'usr:reviewer');
  assert.equal((await f.inspect()).status, 'ready');
  assert.equal(await guards.CanRequestCexReplay(f.request, f.ctx), false);
  await f.apply('RecordCexReplayResult', f.result);
  const revision = f.doc.revision;
  const expected = {
    runId: f.run.id, studyId: f.studyId, state: 'Executing', status: 'completed', requestJson: f.request.requestJson,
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
  f.doc.properties.receiptSha256 = '0'.repeat(64);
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
    assert.deepEqual(await f.inspect(context), { runId: f.run.id, status: 'blocked' });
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
    assert.deepEqual(await f.inspect(), { runId: f.run.id, status: 'blocked' });
    assert.equal(await guards.CanRecordCexReplayResult(f.result, f.ctx), false);
  };
  for (const patch of [
    { state: 'Stopped' }, { state: 'Blocked' }, { approvedBy: undefined }, { approvedBy: 'usr:requester' },
    { receiptJson: f.result.receiptJson },
    { requestSha256: '0'.repeat(64) }, { periodTo: f.split.rangeFrom }, { datasetFamily: 'monday.bybit_l2_ofp.v1' },
  ]) {
    const target = patch.state || patch.periodTo ? f.studyRow : f.doc;
    const original = target.properties;
    target.properties = { ...original, ...patch };
    await blocked();
    target.properties = original;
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

test('two independent experiments share a study, never its approvals or receipts', async () => {
  const f = setup();
  const other = syntheticReplay('bybit_linear', true);
  const submit = (patch = {}) => guards.CanRequestCexReplay({ ...other.request, ...patch }, f.ctx);
  const summary = () => queries.CompareResearchRuns({ studyId: f.studyId }, f.ctx);
  assert.equal(await submit(), false, 'no challenger before baseline');
  await f.requestReplay();
  assert.equal(await submit({ variable: 'threshold' }), false);
  assert.equal(await submit({ engineSha256: 'a'.repeat(64) }), false);
  assert.equal(await submit({ requestJson: JSON.stringify({ ...other.payload, threshold: 0.5 }) }), false);
  assert.equal(await submit({ requestJson: JSON.stringify(Object.fromEntries(Object.entries(f.payload).reverse())) }), false);
  assert.equal(await submit(), true);
  await f.apply('RequestCexReplay', other.request);
  await f.approve();
  await f.approve();
  assert.equal(f.doc.revision, 2);
  assert.equal(await guards.CanApproveResearchRun({ ...other.approval, requestSha256: f.approval.requestSha256 }, f.operator), false);
  assert.equal((await summary()).runs.find(row => row.runId === other.run.id).status, 'pending');
  await f.apply('ApproveResearchRun', other.approval, f.operator);
  assert.equal(await guards.CanRecordCexReplayResult({ ...f.result, run: other.run }, f.ctx), false);
  assert.equal(await guards.CanRecordCexReplayResult({ ...other.result, receiptJson: f.result.receiptJson }, f.ctx), false);
  await f.apply('RecordCexReplayResult', f.result);
  await f.apply('RecordCexReplayResult', { ...other.result, receiptJson: JSON.stringify(other.failure) });
  const counts = {};
  const query = f.ctx.objects.query;
  f.ctx.objects.query = spec => {
    counts[spec.type] = (counts[spec.type] ?? 0) + 1;
    return query(spec);
  };
  const report = await summary();
  assert.deepEqual(counts, { ResearchRun: 1, ValidationSplit: 1, OperationalReview: 1 });
  assert.deepEqual(report.runs.map(row => row.status), ['completed', 'failed']);
  assert.equal(report.runs[0].realizedPnlUsd, f.receipt.realizedPnlUsd);
  assert.equal(report.runs[1].realizedPnlUsd, undefined);
  assert.equal(await submit({ requestJson: JSON.stringify({ ...other.payload, latencyMs: 40 }) }), false, 'failures count against maxTrials');
  assert.equal(f.studyRow.revision, 1);
  assert.throws(() => edits.RelateV3DomainRecords({ domain: 'Research', objectTypes: ['ResearchRun'] }, f.ctx),
    /ownership is fixed/);
});

test('trial authorization is bound to the exact plan, principal and dataset', async () => {
  const f = setup();
  const sp = f.studyRow.properties;
  const canRequest = () => guards.CanRequestCexReplay(f.request, f.ctx);
  for (const budget of [undefined, '{}', '{"maxTrials":0}', '{"maxTrials":33}', '{"maxTrials":1.2}']) {
    sp.budgetCapJson = budget;
    assert.equal(await canRequest(), false);
  }
  sp.budgetCapJson = f.studyPayload.budgetCapJson;
  sp.cexReplayStatus = 'requested';
  assert.equal(await canRequest(), false);
  delete sp.cexReplayStatus;
  assert.equal(await guards.CanRequestCexReplay(f.request, f.operator), false);
  await f.requestReplay();
  for (const principal of [
    f.ctx.principal,
    { role: 'operator', actorOwner: f.ctx.principal.actorOwner },
    { role: 'operator', actorOwner: sp.owner },
    { role: 'independent-evaluator', actorOwner: 'usr:reviewer' },
  ]) assert.equal(await guards.CanApproveResearchRun(f.approval, { ...f.ctx, principal }), false);
  assert.equal(await guards.CanApproveResearchRun({ ...f.approval, engineSha256: 'c'.repeat(64) }, f.operator), false);
  f.studyRow.revision += 1;
  assert.equal(await guards.CanApproveResearchRun(f.approval, f.operator), false);
  f.studyRow.revision -= 1;
  await f.approve();
  f.studyRow.revision += 1;
  assert.equal((await f.inspect()).status, 'blocked');
  assert.equal(await guards.CanRecordCexReplayResult(f.result, f.ctx), false);
  assert.deepEqual(await queries.CompareResearchRuns({ studyId: f.studyId }, f.ctx),
    { studyId: f.studyId, status: 'blocked', runs: [] });
});

test('terminal baseline permits a new experiment after an evidence round trip without renewing the budget', async () => {
  const f = setup();
  const other = syntheticReplay('bybit_linear', true);
  await f.requestReplay();
  await f.approve();
  await f.apply('RecordCexReplayResult', f.result);
  for (const toState of ['AwaitingEvidence', 'Executing']) {
    await f.apply('AdvanceStudyState', { study: f.study, toState });
  }
  assert.equal(f.studyRow.revision, 3);
  await f.apply('RequestCexReplay', other.request);
  const next = (await f.ctx.objects.read(other.run)).properties;
  assert.equal(next.studyRevision, 3);
  assert.equal(next.state, 'requested');
  assert.equal(next.planDigest, f.doc.properties.planDigest);
  assert.equal(await guards.CanRequestCexReplay({
    ...other.request, requestJson: JSON.stringify({ ...other.payload, latencyMs: 50 }),
  }, f.ctx), false);
});

test('terminal failure permits a Git-only update but rejects changed plan, split or tampered evidence', async () => {
  const f = setup();
  const other = syntheticReplay('bybit_linear', true);
  await f.requestReplay();
  await f.approve();
  await f.apply('RecordCexReplayResult', { ...f.result, receiptJson: JSON.stringify(f.failure) });
  await f.apply('UpdateStudyPlan', { study: f.study, gitCommitSha: 'abcdeff' });
  assert.equal(f.studyRow.revision, 2);
  const canRequest = () => guards.CanRequestCexReplay(other.request, f.ctx);
  assert.equal(await canRequest(), true);
  for (const patch of [
    { budgetCapJson: '{"maxTrials":3}' }, { acceptanceCriteria: 'changed' }, { screeningSpecDigest: 'f'.repeat(64) },
    { addressedDirectiveRefs: ['gov:dir:unrelated'] }, { inputSnapshotResourceIds: ['changed'] },
  ]) {
    const original = f.studyRow.properties;
    f.studyRow.properties = { ...original, ...patch };
    assert.equal(await canRequest(), false);
    f.studyRow.properties = original;
  }
  f.splitRow.revision += 1;
  assert.equal(await canRequest(), false);
  f.splitRow.revision -= 1;
  for (const patch of [
    { planDigest: '0'.repeat(64) }, { requestSha256: 'f'.repeat(64) }, { receiptSha256: 'f'.repeat(64) },
    { tapeSha256: 'd'.repeat(64) }, { maxTrials: 3 }, { state: 'approved' },
  ]) {
    const original = f.doc.properties;
    f.doc.properties = { ...original, ...patch };
    assert.equal(await canRequest(), false);
    f.doc.properties = original;
  }
  assert.equal(await canRequest(), true);
});

test('replay requires valid Study and frozen split registration at or before request time', async t => {
  const f = setup();
  const now = Date.now();
  t.mock.timers.enable({ apis: ['Date'], now });
  const instant = new Date(now).toISOString();
  const canRequest = () => guards.CanRequestCexReplay(f.request, f.ctx);
  for (const source of [f.studyRow.properties, f.split]) {
    for (const invalid of [undefined, null, '2026-02-30T00:00:00Z', 'yesterday',
      new Date(now + 1).toISOString(), '2099-01-01T00:00:00.000Z']) {
      source.knownAt = invalid;
      assert.equal(await canRequest(), false, String(invalid));
    }
    source.knownAt = instant;
  }
  assert.equal(await canRequest(), true);
  await f.requestReplay();
  assert.equal(f.doc.properties.knownAt, instant);
  await f.approve();
  assert.equal((await f.inspect()).status, 'ready');
  await f.apply('RecordCexReplayResult', f.result);
  assert.equal((await f.inspect()).status, 'completed');
});

test('approval, pickup, receipt and comparison revalidate the original request clock and registration', async t => {
  const f = setup();
  const now = Date.now();
  t.mock.timers.enable({ apis: ['Date'], now });
  const instant = new Date(now).toISOString();
  const earlier = new Date(now - 1).toISOString();
  f.split.knownAt = instant;
  await f.requestReplay();
  const p = f.doc.properties;
  t.mock.timers.tick(10);
  const after = new Date(now + 1).toISOString();
  const canApprove = () => guards.CanApproveResearchRun(f.approval, f.operator);
  for (const invalid of [undefined, earlier, '2099-01-01T00:00:00Z']) {
    p.knownAt = invalid;
    assert.equal(await canApprove(), false);
  }
  p.knownAt = instant;
  for (const invalid of [undefined, earlier, after]) {
    f.split.knownAt = invalid;
    assert.equal(await canApprove(), false);
  }
  f.split.knownAt = instant;
  await f.approve();
  p.knownAt = earlier;
  assert.equal((await f.inspect()).status, 'blocked');
  assert.equal(await guards.CanRecordCexReplayResult(f.result, f.ctx), false);
  p.knownAt = instant;
  await f.apply('RecordCexReplayResult', f.result);
  f.split.knownAt = after;
  assert.equal((await f.inspect()).status, 'blocked');
  assert.deepEqual(await queries.CompareResearchRuns({ studyId: f.studyId }, f.ctx),
    { studyId: f.studyId, status: 'blocked', runs: [] });
});
