import { test } from 'node:test';
import assert from 'node:assert/strict';
import { edits, queries, guards } from '../handlers/index.mjs';
import { parseCexReplayRequest, parseForwardRecipe } from '../handlers/cex-replay.mjs';
import { buildProtectedWindowBoundaryPayload } from '../handlers/protected-window-boundary.mjs';
import { digestReplay, forwardFixture, syntheticReplay } from './cex-replay-fixture.mjs';

const begin = Date.UTC(2027, 0, 2);
const now = begin - 60_000;
const closed = begin + 26 * 3600_000;
const shift = (s, delta) => new Date(Date.parse(s) + delta).toISOString();

async function experiment(t) {
  t.mock.timers.enable({ apis: ['Date'], now });
  const fixture = forwardFixture(begin);
  const { directive, studies, precommit, freeze, requests, splits, review, boundary } = fixture;
  const rows = new Map();
  const create = (ref, properties) => {
    assert.ok(!rows.has(ref.id));
    rows.set(ref.id, { ref, revision: 1, properties });
  };
  const objects = {
    create, async link() {},
    async read(ref) {
      assert.ok(['Study', 'ResearchRun', 'LearningDirective'].includes(ref.type));
      return rows.get(ref.id);
    },
    async query({ type, where, filter }) {
      if (['LearningDirective', 'ValidationSplit', 'EvaluationReport'].includes(type)) assert.ok(filter, type);
      return { items: [...rows.values()].filter(r => r.ref.type === type &&
        Object.entries(where ?? {}).every(([k, v]) => r.properties[k] === v)) };
    },
    async edit(ref, revision, patch) {
      const row = rows.get(ref.id);
      assert.equal(row.revision, revision);
      Object.assign(row.properties, patch);
      row.revision++;
    },
  };
  const client = (role, actorOwner) => ({ objects, principal: { role, actorOwner }, edit: (ref, apply) => apply(objects) });
  const research = client('research-agent', 'usr:research'), operator = client('operator', 'usr:operator');
  const evaluator = client('independent-evaluator', 'usr:reviewer');
  const apply = async (name, input, ctx = research) => {
    const guard = name === 'AdvanceStudyState' ? 'StudyTransitionIsValid' : 'Can' + name;
    assert.equal(await guards[guard](input, ctx), true, name);
    await edits[name](input, ctx);
  };
  create({ type: 'ValidationSplit', id: boundary.validationSplitProperties.splitId }, boundary.validationSplitProperties);
  await apply('CreateLearningDirective', directive, client('research-agent', 'usr:registrar'));
  for (const s of studies) {
    await apply('CreateStudy', s);
    for (const toState of ['Planning', 'AwaitingPlanApproval', 'Executing']) {
      await apply('AdvanceStudyState', { study: { type: 'Study', id: s.studyId }, toState }, toState === 'Executing' ? evaluator : research);
    }
  }
  const commit = () => apply('PrecommitForwardReplication', precommit);
  const collect = async () => {
    t.mock.timers.setTime(closed);
    for (const s of splits) await apply('RegisterValidationSplit', s);
  };
  const request = async () => {
    for (const r of requests) await apply('RequestCexReplay', r.request);
    await apply('FreezeResearchReplication', freeze);
    review.replicationDigest = rows.get(freeze.run.id).properties.replicationDigest;
  };
  const verify = () => apply('VerifyForwardReplicationInputs', review, evaluator);
  const inspect = (r = requests[0]) => queries.InspectCexReplay({ runId: r.approval.run.id }, research);
  const status = () => queries.InspectResearchReplication({ runId: freeze.run.id }, research);
  const prop = id => rows.get(id).properties;
  return { ...fixture, research, evaluator, operator, create, client, prop, apply, commit, collect, request, verify, inspect, status };
}

test('four future requests bind the precommit, four permits, independent input and outcome audits', async t => {
  const x = await experiment(t);
  const first = x.requests[0];
  await x.commit();
  assert.equal(x.prop(x.studies[0].studyId).forwardDigest, x.prop(x.studies[1].studyId).forwardDigest);
  assert.equal(await guards.CanPrecommitForwardReplication(x.precommit, x.research), false);
  assert.equal(await guards.CanRegisterValidationSplit(x.splits[0], x.research), false);
  await x.collect();
  await x.request();
  assert.equal((await x.status()).reason, 'independent_input_review_required');
  assert.equal(await guards.CanApproveResearchRun(first.approval, x.operator), false);
  await x.verify();
  assert.equal(await guards.CanVerifyForwardReplicationInputs(x.review, x.evaluator), false);
  assert.equal(await guards.CanApproveResearchRun(first.approval, x.client('operator', 'usr:reviewer')), false);
  for (const r of x.requests) {
    assert.equal((await x.inspect(r)).status, 'pending');
    await x.apply('ApproveResearchRun', r.approval, x.operator);
    const ready = await x.inspect(r);
    assert.equal(ready.status, 'ready');
    assert.equal(ready.replicationDigest, x.review.replicationDigest);
    assert.equal(ready.forwardPermitSha256, r.permit.permitSha256);
    assert.equal(ready.forwardAuditDigest, x.review.auditDigest);
    const invalid = { ...r.result, receiptJson: r.result.receiptJson.replace(r.permit.permitSha256, digestReplay('wrong')) };
    assert.equal(await guards.CanRecordCexReplayResult(invalid, x.research), false);
    const checkSubmitter = async () => {
      for (const id of ['usr:reviewer', 'usr:operator', 'usr:other']) {
        assert.equal(await guards.CanRecordCexReplayResult(r.result, x.client('research-agent', id)), false);
      }
    };
    await checkSubmitter();
    await x.apply('RecordCexReplayResult', r.result);
    await checkSubmitter();
    assert.equal(await guards.CanRecordCexReplayResult(r.result, x.research), true);
    assert.equal((await x.inspect(r)).status, 'completed');
    assert.equal((await x.inspect(r)).forwardPermitSha256, r.permit.permitSha256);
  }
  const result = await x.status();
  assert.equal(result.reason, 'independent_review_required');
  const attest = { run: x.freeze.run, receiptDigest: result.receiptDigest, auditDigest: digestReplay('outcome') };
  assert.equal(await guards.CanAttestResearchReplication({ ...attest, auditDigest: x.review.auditDigest }, x.evaluator), false);
  await x.apply('AttestResearchReplication', attest, x.evaluator);
  assert.equal((await x.status()).verdict, 'supported');
  assert.equal((await x.status()).feedbackEligible, false);
  x.prop(x.requests[3].approval.run.id).forwardAuditDigest = digestReplay('other');
  assert.equal((await x.status()).verdict, 'inconclusive');
  assert.equal((await x.inspect()).status, 'blocked');
});

test('historical cutoff, future start and close are disjoint, including at millisecond edges', t => {
  t.mock.timers.enable({ apis: ['Date'], now });
  const x = forwardFixture(begin);
  const req = x.requests[0].payload;
  const raw = v => JSON.stringify({ ...req, ...v });
  assert.ok(parseForwardRecipe(x.precommit.controlJson));
  assert.equal(parseForwardRecipe(raw({})), null);
  assert.equal(parseCexReplayRequest(x.precommit.controlJson), null);
  assert.equal(parseCexReplayRequest(raw({})), null);
  t.mock.timers.setTime(req.toUs / 1000);
  assert.ok(parseCexReplayRequest(raw({})));
  assert.equal(parseCexReplayRequest(raw({ fromUs: begin * 1000 - 1000 })), null);
  assert.equal(parseCexReplayRequest(raw({ toUs: req.toUs + 1000 })), null);
  const cutoff = Date.parse('2026-08-31T00:00:00.000Z') * 1000;
  const old = { ...syntheticReplay().payload, fromUs: cutoff - 1000, toUs: cutoff };
  assert.ok(parseCexReplayRequest(JSON.stringify(old)));
  assert.equal(parseCexReplayRequest(JSON.stringify({ ...old, toUs: cutoff + 1000 })), null);
  assert.equal(parseCexReplayRequest(raw({ schema: old.schema })), null);
  assert.equal(parseCexReplayRequest(JSON.stringify({ ...old, schema: req.schema })), null);
});

test('precommit rejects a backdated or missing lesson, mixed inputs, conflicting periods and late registration', async t => {
  const x = await experiment(t);
  const can = change => guards.CanPrecommitForwardReplication({ ...x.precommit, ...change }, x.research);
  assert.equal(await can({}), true);
  assert.equal(await guards.CanPrecommitForwardReplication(x.precommit, x.operator), false);
  assert.equal(await guards.CanPrecommitForwardReplication(x.precommit, x.evaluator), false);
  assert.equal(await guards.CanPrecommitForwardReplication(x.precommit, { ...x.research, scenarioEvaluation: true }), false);
  const lesson = x.prop(x.directive.directiveId);
  assert.equal(lesson.registeredBy, 'usr:registrar');
  const first = x.prop(x.studies[0].studyId), later = x.prop(x.studies[1].studyId);
  assert.equal(await guards.CanCreateStudy({ ...x.studies[0], knownAt: first.knownAt }, x.research), false);
  for (const [obj, patch] of [
    [lesson, { registeredBy: 'example-user' }], [lesson, { registeredBy: undefined }], [lesson, { registeredAt: shift(first.knownAt, 1) }],
    [lesson, { status: 'superseded' }], [lesson, { recordedAt: shift(first.knownAt, 1) }],
    [lesson, { scope: 'monday.bybit_l2_ofp.v1' }], [lesson, { markings: ['SEALED_HOLDOUT'] }],
    [first, { forwardPlanApprover: 'usr:research' }], [later, { forwardPlanApprover: later.owner }],
    [later, { state: 'Planning' }], [later, { budgetCapJson: '{"maxTrials":2,"replication":"synthetic"}' }],
    [later, { problem: 'Example exercise' }], [later, { targetThreshold: -1 }], [later, { targetMetric: 'gross' }],
    [later, { periodFrom: shift(later.periodFrom, -1), periodTo: shift(later.periodTo, -1) }],
    [later, { periodTo: shift(later.periodTo, 1000) }],
    [first, { periodFrom: first.periodFrom.replace('.000Z', '.0Z') }],
    [later, { periodTo: later.periodTo.replace('.000Z', '.0Z') }],
  ]) {
    const save = { ...obj };
    Object.assign(obj, patch);
    assert.equal(await can({}), false, JSON.stringify(patch));
    Object.assign(obj, save);
  }
  assert.equal(await can({ replicationSplitId: x.splits[0].splitId }), false);
  for (const prefix of ['src', 'sync', 'ledger', 'rollup', 'mirror']) {
    const splitId = prefix + ':reserved';
    const rekey = raw => JSON.stringify({ ...JSON.parse(raw), splitId });
    assert.equal(await can({ replicationSplitId: splitId }), false);
    assert.equal(await can({ controlJson: rekey(x.precommit.controlJson), guidedJson: rekey(x.precommit.guidedJson) }), false);
  }
  assert.equal(await can({ guidedJson: x.precommit.controlJson }), false);
  assert.equal(await can({ controlJson: x.requests[0].request.requestJson }), false);
  const mixed = { ...JSON.parse(x.precommit.guidedJson), intervalMs: 200 };
  assert.equal(await can({ guidedJson: JSON.stringify(mixed) }), false);
  t.mock.timers.setTime(begin);
  assert.equal(await can({}), false);
});

test('both windows must close before requesting. No role switches, plan changes, reused periods or sibling approvals', async t => {
  const x = await experiment(t);
  await x.commit();
  const first = x.prop(x.studies[0].studyId);
  first.state = 'Blocked';
  assert.equal(await guards.CanUpdateStudyPlan({ study: x.precommit.study, problem: 'replace' }, x.research), false);
  first.state = 'Executing';
  t.mock.timers.setTime(begin + 3600_000);
  const early = x.splits[0];
  for (const patch of [{ knownAt: early.rangeTo }, { frozen: false }, { role: 'train' }, { evidenceDigest: undefined },
    { dataClassification: { sensitivity: 'RESTRICTED', compartments: [] } }]) {
    assert.equal(await guards.CanRegisterValidationSplit({ ...early, ...patch }, x.research), false);
  }
  for (const ctx of [x.evaluator, x.operator, x.client('research-agent', 'usr:reviewer'),
    x.client('research-agent', 'usr:other'), x.client('independent-evaluator', 'usr:research')]) {
    assert.equal(await guards.CanRegisterValidationSplit(early, ctx), false);
  }
  assert.equal(await guards.CanRegisterValidationSplit({ ...early, datasetFamily: early.datasetFamily + ' ' }, x.research), false);
  await x.apply('RegisterValidationSplit', early);
  const request = x.requests[0].request;
  const can = patch => guards.CanRequestCexReplay({ ...request, ...patch }, x.research);
  assert.equal(await can({}), false);
  t.mock.timers.setTime(closed);
  assert.equal(await can({}), false);
  await x.apply('RegisterValidationSplit', x.splits[1]);
  assert.equal(await can({}), true);
  assert.equal(await guards.CanRequestCexReplay(request, x.client('research-agent', 'usr:other')), false);
  for (const patch of [{ engineSha256: digestReplay('new binary') }, { arm: 'manual' },
    { requestJson: JSON.stringify({ ...x.requests[0].payload, maxOrderNotionalUsd: '1' }) },
    { requestJson: JSON.stringify({ ...x.requests[0].payload, symbol: 'SOLUSDT' }) },
    { requestJson: JSON.stringify({ ...x.requests[0].payload, latencyMs: 1 }) }]) {
    assert.equal(await can(patch), false);
  }
  const sibling = x.prop(x.studies[1].studyId);
  sibling.forwardDigest = digestReplay('replacement');
  assert.equal(await can({}), false);
  sibling.forwardDigest = first.forwardDigest;
  x.create({ type: 'ValidationSplit', id: 'used' }, { ...early, splitId: 'used', studyRef: 'other' });
  assert.equal(await can({}), false);
});

test('input review rejects overlapping identities, incomplete sets, duplicate files and receipt substitutions', async t => {
  const x = await experiment(t);
  await x.commit(); await x.collect(); await x.request();
  const permits = x.review.permits;
  const check = (patch, ctx = x.evaluator) => guards.CanVerifyForwardReplicationInputs({ ...x.review, ...patch }, ctx);
  assert.equal(await check({}), true);
  for (const who of ['usr:research', 'usr:registrar', 'usr:author', 'usr:owner']) {
    assert.equal(await check({}, x.client('independent-evaluator', who)), false);
  }
  for (const ctx of [x.operator, x.research, { ...x.evaluator, scenarioEvaluation: true }]) {
    assert.equal(await check({}, ctx), false);
  }
  for (const patch of [{ permits: permits.slice(1) }, { permits: [permits[0], ...permits.slice(0, 3)] },
    { permits: [{ ...permits[0], permitSha256: permits[1].permitSha256 }, ...permits.slice(1)] },
    { permits: [{ ...permits[0], runId: 'different' }, ...permits.slice(1)] },
    { replicationDigest: digestReplay('other plan') }, { auditDigest: x.review.replicationDigest },
    { auditDigest: permits[0].permitSha256 }, { auditDigest: x.precommit.selectionDigest }]) {
    assert.equal(await check(patch), false);
  }
  await x.verify();
  const trial = x.requests[0];
  await x.apply('ApproveResearchRun', trial.approval, x.operator);
  const failure = { schema: 'monday.cex_replay.result.v1', state: 'failed', failureCode: 'host_failed',
    requestSha256: trial.approval.requestSha256, engineSha256: trial.approval.engineSha256 };
  assert.equal(await guards.CanRecordCexReplayResult({ ...trial.approval, receiptJson: JSON.stringify(failure) }, x.research), false);
  const receiptJson = JSON.stringify({ ...failure, forwardPermitSha256: trial.permit.permitSha256 });
  await x.apply('RecordCexReplayResult', { ...trial.approval, receiptJson });
  assert.equal((await x.inspect()).status, 'failed');
  assert.equal((await x.status()).reason, 'failed_arm');
});

test('a newly protected or stale sibling blocks approval, pickup, result submission and replication', async t => {
  const x = await experiment(t);
  await x.commit(); await x.collect(); await x.request(); await x.verify();
  const [a, b] = x.requests;
  await x.apply('ApproveResearchRun', a.approval, x.operator);
  const unavailable = async () => {
    assert.equal(await guards.CanApproveResearchRun(b.approval, x.operator), false);
    assert.equal((await x.inspect()).status, 'blocked');
    assert.equal(await guards.CanRecordCexReplayResult(a.result, x.research), false);
    assert.equal((await x.status()).verdict, 'inconclusive');
  };
  const secondary = x.prop(x.splits[1].splitId);
  for (const [obj, patch] of [
    [secondary, { markings: ['FOLD_VALIDATION'] }], [secondary, { knownAt: shift(secondary.rangeTo, -1) }],
    [secondary, { evidenceDigest: x.splits[0].evidenceDigest }], [x.prop(x.directive.directiveId), { status: 'archived' }],
    [x.prop(x.requests[2].approval.run.id), { forwardPermitSha256: digestReplay('new') }],
  ]) {
    const save = { ...obj };
    Object.assign(obj, patch);
    await unavailable();
    Object.assign(obj, save);
    assert.equal((await x.inspect()).status, 'ready');
  }
  const protectedRange = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:additional', datasetFamily: secondary.datasetFamily,
    protectedWindows: [{ windowId: 'near-later', role: 'validation', purgeGapSeconds: 28_800,
      rangeFrom: shift(secondary.rangeTo, 86_400_000 - 1), rangeTo: shift(secondary.rangeTo, 86_400_000) }],
  }).validationSplitProperties;
  x.create({ type: 'ValidationSplit', id: protectedRange.splitId }, protectedRange);
  await unavailable();
});

test('expired projections fail closed even for a previously approved forward run', async t => {
  const x = await experiment(t);
  await x.commit(); await x.collect(); await x.request(); await x.verify();
  await x.apply('ApproveResearchRun', x.requests[0].approval, x.operator);
  t.mock.timers.setTime(now + 8 * 86_400_000);
  assert.equal((await x.inspect()).status, 'blocked');
});

test('noncanonical or unknown families cannot hide a consumed period before or after reservation', async t => {
  const x = await experiment(t);
  const stale = { ...x.splits[0], studyRef: 'other', splitId: 'stale', evidenceDigest: digestReplay('stale') };
  x.create({ type: 'ValidationSplit', id: stale.splitId }, stale);
  const conflicts = async predicate => {
    for (const s of x.splits) {
      for (const datasetFamily of [s.datasetFamily, ' ' + s.datasetFamily, s.datasetFamily + ' ', ' ', undefined]) {
        Object.assign(stale, { datasetFamily, rangeFrom: s.rangeFrom, rangeTo: s.rangeTo });
        assert.equal(await predicate(), false);
      }
    }
    stale.datasetFamily = 'other';
    assert.equal(await predicate(), true);
  };
  await conflicts(() => guards.CanPrecommitForwardReplication(x.precommit, x.research));
  await x.commit(); await x.collect(); await x.request(); await x.verify();
  await x.apply('ApproveResearchRun', x.requests[0].approval, x.operator);
  await conflicts(async () => (await x.inspect()).status === 'ready');
});

test('both arms must fit in the request envelope after adding the SHA-256 and the second split ID', async t => {
  const x = await experiment(t);
  const r = JSON.parse(x.precommit.controlJson);
  const make = n => JSON.stringify({ ...r, formula: {
    Call: { operator: 'Add', args: [r.formula, { Terminal: { Constant: '0'.repeat(n) + '1' } }] },
  } });
  const n = 16_384 - ',"tapeSha256":""'.length - 64 - make(0).length;
  const guidedJson = make(n);
  assert.ok(parseForwardRecipe(guidedJson));
  assert.equal(parseForwardRecipe(make(n + 1)), null);
  assert.equal(await guards.CanPrecommitForwardReplication({ ...x.precommit, guidedJson }, x.research), true);
  const tooLarge = { ...x.precommit, guidedJson, replicationSplitId: x.precommit.replicationSplitId + 'x' };
  assert.equal(await guards.CanPrecommitForwardReplication(tooLarge, x.research), false);
});

test('the outcome audit must be distinct from every input, permit and receipt on both write and read', async t => {
  const x = await experiment(t);
  await x.commit(); await x.collect(); await x.request(); await x.verify();
  for (const [i, r] of x.requests.entries()) {
    await x.apply('ApproveResearchRun', r.approval, x.operator);
    const receipt = JSON.parse(r.result.receiptJson);
    if (i === 3) receipt.realizedPnlUsd = '1';
    await x.apply('RecordCexReplayResult', { ...r.result, receiptJson: JSON.stringify(receipt) });
  }
  const result = await x.status();
  const attest = { run: x.freeze.run, receiptDigest: result.receiptDigest, auditDigest: digestReplay('new outcome audit') };
  const reserved = new Set([result.receiptDigest, result.replicationDigest, result.forwardReviewDigest,
    result.forwardAuditDigest, x.precommit.selectionDigest, x.prop(x.studies[0].studyId).forwardDigest]);
  for (const r of x.requests) {
    const row = x.prop(r.approval.run.id);
    const receipt = JSON.parse(row.receiptJson);
    for (const d of [row.engineSha256, row.requestSha256, row.tapeSha256, row.forwardPermitSha256,
      row.formulaDigest, row.planDigest, row.receiptSha256, receipt.hostReceiptSha256,
      receipt.bboTraceSha256, receipt.executionEventsSha256, receipt.ledgerCheckpointDigest]) reserved.add(d);
  }
  for (const auditDigest of reserved) {
    assert.match(auditDigest, /^[a-f0-9]{64}$/);
    assert.equal(await guards.CanAttestResearchReplication({ ...attest, auditDigest }, x.evaluator), false, auditDigest);
  }
  await x.apply('AttestResearchReplication', attest, x.evaluator);
  assert.equal((await x.status()).verdict, 'refuted');
  const anchor = x.prop(x.freeze.run.id);
  for (const digest of reserved) {
    anchor.replicationAuditDigest = digest;
    const tampered = await x.status();
    assert.equal(tampered.verdict, 'inconclusive');
    assert.equal(tampered.reason, 'attestation_mismatch');
  }
});

test('public forward pickup only serves the requester across identity changes and terminal reads', async t => {
  const x = await experiment(t);
  await x.commit(); await x.collect(); await x.request(); await x.verify();
  for (const [i, r] of x.requests.slice(0, 2).entries()) {
    const runId = r.approval.run.id;
    const denied = async () => {
      for (const ctx of [x.operator, x.evaluator, ...['usr:operator', 'usr:reviewer', 'usr:other'].map(id => x.client('research-agent', id))]) {
        assert.deepEqual(await queries.InspectCexReplay({ runId }, ctx), { runId, status: 'blocked' });
      }
    };
    await denied();
    await x.apply('ApproveResearchRun', r.approval, x.operator);
    assert.equal((await x.inspect(r)).status, 'ready');
    await denied();
    assert.equal((await x.inspect(r)).requestJson, r.request.requestJson);
    const failure = { schema: 'monday.cex_replay.result.v1', state: 'failed', failureCode: 'host_failed',
      requestSha256: r.approval.requestSha256, engineSha256: r.approval.engineSha256, forwardPermitSha256: r.permit.permitSha256 };
    const result = i ? { ...r.approval, receiptJson: JSON.stringify(failure) } : r.result;
    await x.apply('RecordCexReplayResult', result);
    await denied();
    assert.equal((await x.inspect(r)).receiptJson, result.receiptJson);
    assert.equal(await guards.CanRecordCexReplayResult(result, x.research), true);
  }
  assert.equal((await queries.InspectResearchReplication({ runId: x.freeze.run.id }, x.evaluator)).reason, 'failed_arm');
});

for (const venue of ['binance_usdm', 'bybit_linear']) {
  test('uncollected forward split IDs are reserved globally across both periods for ' + venue, async t => {
    const x = await experiment(t);
    await x.commit();
    const next = forwardFixture(begin + 3 * 86_400_000);
    const { boundary, studyPayload: { datasetFamily } } = syntheticReplay(venue);
    const directiveId = 'gov:dir:second-latency';
    if (venue !== 'binance_usdm') {
      const p = boundary.validationSplitProperties;
      x.create({ type: 'ValidationSplit', id: p.splitId }, p);
    }
    await x.apply('CreateLearningDirective', { ...next.directive, directiveId, scope: datasetFamily });
    const ids = next.studies.map(s => s.studyId + '-other');
    for (const [i, study] of next.studies.entries()) {
      const studyId = ids[i];
      await x.apply('CreateStudy', { ...study, datasetFamily, studyId, addressedDirectiveRefs: [directiveId],
        ...(i ? { parentStudyRef: ids[0] } : {}) });
      for (const toState of ['Planning', 'AwaitingPlanApproval', 'Executing']) {
        await x.apply('AdvanceStudyState', { study: { type: 'Study', id: studyId }, toState }, toState === 'Executing' ? x.evaluator : x.research);
      }
    }
    const precommit = (splitId = 'gov:split:third', replicationSplitId = 'gov:split:fourth') => {
      const rekey = recipe => JSON.stringify({ ...JSON.parse(recipe), venue, splitId, studyId: ids[0] });
      return { ...next.precommit, study: { type: 'Study', id: ids[0] }, replicationStudyId: ids[1], directiveId,
        controlJson: rekey(next.precommit.controlJson), guidedJson: rekey(next.precommit.guidedJson), replicationSplitId };
    };
    assert.equal(await guards.CanPrecommitForwardReplication(precommit(), x.research), true);
    for (const { splitId } of x.splits) {
      assert.equal(await guards.CanPrecommitForwardReplication(precommit(splitId), x.research), false);
      assert.equal(await guards.CanPrecommitForwardReplication(precommit(undefined, splitId), x.research), false);
    }
    await x.apply('PrecommitForwardReplication', precommit());
    await x.collect(); await x.request(); await x.verify();
    await x.apply('ApproveResearchRun', x.requests[0].approval, x.operator);
    assert.equal((await x.inspect()).status, 'ready');
  });
}

test('historical replay keeps the existing research pickup and terminal read policy', async t => {
  const x = await experiment(t);
  const f = syntheticReplay('binance_usdm');
  await x.apply('CreateStudy', f.studyPayload);
  await x.apply('RegisterValidationSplit', f.split);
  for (const toState of ['Planning', 'AwaitingPlanApproval', 'Executing']) {
    await x.apply('AdvanceStudyState', { study: f.study, toState }, toState === 'Executing' ? x.evaluator : x.research);
  }
  await x.apply('RequestCexReplay', f.request);
  await x.apply('ApproveResearchRun', f.approval, x.operator);
  const other = x.client('research-agent', 'usr:other');
  const inspect = () => queries.InspectCexReplay({ runId: f.run.id }, other);
  assert.equal((await inspect()).requestJson, f.request.requestJson);
  await x.apply('RecordCexReplayResult', f.result, other);
  assert.equal((await inspect()).receiptJson, f.result.receiptJson);
});

test('ordinary split creation respects reserved keys while protected facts can still be registered', async t => {
  const x = await experiment(t);
  await x.commit();
  for (const venue of ['binance_usdm', 'bybit_linear']) {
    const { studyPayload, split, boundary } = syntheticReplay(venue);
    if (venue !== 'binance_usdm') {
      const p = boundary.validationSplitProperties;
      x.create({ type: 'ValidationSplit', id: p.splitId }, p);
    }
    await x.apply('CreateStudy', studyPayload);
    for (const role of ['train', 'inner_dev', 'validation']) {
      assert.equal(await guards.CanRegisterValidationSplit({ ...split, role }, x.research), true);
      for (const { splitId } of x.splits) {
        assert.equal(await guards.CanRegisterValidationSplit({ ...split, role, splitId }, x.research), false);
      }
    }
    for (const { splitId } of x.splits) {
      const holdout = { ...split, splitId, role: 'holdout' };
      const draft = { ...holdout, frozen: false };
      assert.equal(await guards.CanRegisterValidationSplit(draft, x.research), false);
      assert.equal(await guards.CanRegisterValidationSplit({ ...draft, splitId: split.splitId }, x.research), true);
      assert.equal(await guards.CanRegisterValidationSplit(holdout, x.evaluator), true);
      assert.equal(await guards.CanRegisterValidationSplit({ ...holdout, frozen: undefined }, x.evaluator), true);
      assert.equal(await guards.CanRegisterValidationSplit({ ...draft, markings: ['FOLD_VALIDATION'],
        dataClassification: { sensitivity: 'RESTRICTED', compartments: ['FOLD_VALIDATION'] } }, x.evaluator), true);
      assert.equal(await guards.CanRegisterValidationSplit({ ...holdout, role: 'sealed_holdout', markings: ['SEALED_HOLDOUT'],
        dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] } }, x.evaluator), true);
    }
  }
  await x.collect();
});
