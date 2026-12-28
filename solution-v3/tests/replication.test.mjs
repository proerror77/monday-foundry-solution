import { test } from 'node:test';
import assert from 'node:assert/strict';
import { edits, queries, guards } from '../handlers/index.mjs';
import { syntheticReplay, digestReplay } from './cex-replay-fixture.mjs';

function experiment({ mode = 'historical', gapHours = 28, threshold = 0.3 } = {}) {
  // Synthetic in-memory fixtures exercise both policy branches. No real trading claim.
  const f = syntheticReplay();
  const rows = new Map();
  const make = (type, id, properties) => {
    rows.set(id, { properties, ref: { type, id }, revision: 1 });
    return rows.get(id);
  };
  const dir = make('LearningDirective', 'gov:dir:a', {
    directiveId: 'gov:dir:a', title: 'Audit sensitivity', summary: 'Vary latency alone',
    falsifiedClaim: 'Latency has no effect', scope: f.studyPayload.datasetFamily, status: 'active',
    recordedAt: '2026-05-01T00:00:00.000Z', recordedBy: 'usr:author', markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  const boundary = f.boundary.validationSplitProperties;
  make('ValidationSplit', boundary.splitId, boundary);
  const requests = [];
  for (const period of [0, 1]) {
    const studyId = 'gov:study:rep-' + period, splitId = 'gov:split:rep-' + period;
    const fromUs = f.payload.fromUs + period * ((gapHours + 1) * 3600_000_000), toUs = fromUs + 3600_000_000;
    const periodFrom = new Date(fromUs / 1000).toISOString(), periodTo = new Date(toUs / 1000).toISOString();
    const tapeSha256 = digestReplay(studyId);
    const study = make('Study', studyId, {
      ...f.studyPayload, studyId, periodFrom, periodTo, state: 'Executing', title: 'Paired experiment',
      owner: 'usr:owner', targetMetric: 'paired_net_lift_usd', targetThreshold: 0,
      budgetCapJson: JSON.stringify({ maxTrials: 2, replication: mode }), knownAt: new Date().toISOString(),
      addressedDirectiveRefs: [dir.ref.id], ...(period ? { parentStudyRef: 'gov:study:rep-0' } : {}),
    });
    make('ValidationSplit', splitId, { ...f.split, splitId, studyRef: studyId, rangeFrom: periodFrom, rangeTo: periodTo, evidenceDigest: tapeSha256,
      knownAt: new Date().toISOString() });
    for (const guided of [false, true]) {
      const payload = { ...f.payload, studyId, splitId, fromUs, toUs, tapeSha256,
        threshold: period ? threshold : f.payload.threshold, latencyMs: guided ? 25 : 10 };
      const requestJson = JSON.stringify(payload);
      const requestSha256 = digestReplay(requestJson);
      const run = { type: 'ResearchRun', id: 'gov:run:' + requestSha256 };
      const approval = { run, requestSha256, engineSha256: f.request.engineSha256 };
      const receipt = {
        ...f.receipt, requestSha256, minEventTsUs: fromUs, maxEventTsUs: fromUs + 2_000_000,
        bboTraceSha256: digestReplay('bbo' + period), executionEventsSha256: digestReplay('events' + requestSha256),
        realizedPnlUsd: guided ? '1.0000000000000000000000000001' : '1',
        totalFeesUsd: guided ? '0.2' : '0.1', hostReceiptSha256: digestReplay('host' + requestSha256),
      };
      requests.push({ request: { ...syntheticReplay('bybit_linear', guided).request, study: study.ref, requestJson }, approval, receipt });
    }
  }
  const objects = {
    async read(ref) {
      assert.ok(['Study', 'ResearchRun'].includes(ref.type));
      return rows.get(ref.id);
    },
    async query({ type, where, filter }) {
      if (['LearningDirective', 'ValidationSplit', 'EvaluationReport'].includes(type)) assert.ok(filter, type);
      return { items: [...rows.values()].filter(r => type === r.ref.type &&
        Object.entries(where ?? {}).every(([k, v]) => r.properties[k] === v)) };
    },
    async create(ref, p) { make(ref.type, ref.id, p); },
    async link() {},
    async edit(ref, revision, patch) {
      const row = await this.read(ref);
      assert.equal(revision, row.revision);
      Object.assign(row.properties, patch);
      row.revision++;
    },
  };
  const client = (role, actorOwner) => ({ objects, principal: { role, actorOwner }, edit: (ref, apply) => apply(objects) });
  const research = client('research-agent', 'usr:research'), operator = client('operator', 'usr:approval');
  const evaluator = client('independent-evaluator', 'usr:audit');
  const apply = async (name, args, ctx = research) => {
    const guard = name === 'AdvanceStudyState' ? 'StudyTransitionIsValid' : 'Can' + name;
    assert.equal(await guards[guard](args, ctx), true, name);
    await edits[name](args, ctx);
  };
  const run = requests[1].approval.run;
  const binding = { run, directiveId: dir.ref.id, replicationStudyId: requests[2].request.study.id };
  const inspect = (ctx = research) => queries.InspectResearchReplication({ runId: run.id }, ctx);
  const request = async () => { for (const r of requests) await apply('RequestCexReplay', r.request); };
  const freeze = () => apply('FreezeResearchReplication', binding);
  const complete = async () => {
    for (const r of requests) {
      await apply('ApproveResearchRun', r.approval, operator);
      await apply('RecordCexReplayResult', { ...r.approval, receiptJson: JSON.stringify(r.receipt) });
    }
  };
  return { requests, rows, research, operator, evaluator, binding, run, apply, inspect, request, freeze, complete, dir };
}

test('replication freezes both pairs before preview or approval, verifies exact net lift and requires an independent witness', async () => {
  const x = experiment();
  await x.request();
  for (const r of x.requests) {
    assert.equal(await guards.CanApproveResearchRun(r.approval, x.operator), false);
    const preview = await queries.InspectCexReplay({ runId: r.approval.run.id }, x.research);
    assert.equal(preview.status, 'pending');
    assert.equal(preview.requestJson, undefined);
  }
  assert.equal(await guards.CanFreezeResearchReplication(x.binding, x.operator), false);
  await x.freeze();
  assert.equal((await x.inspect()).reason, 'pending_arms');
  assert.equal(await guards.CanFreezeResearchReplication(x.binding, x.research), false);
  await x.complete();
  const result = await x.inspect(x.evaluator);
  assert.equal(result.reason, 'independent_review_required');
  assert.equal(result.firstNetLiftUsd, '0.0000000000000000000000000001');
  assert.equal(result.consumed, true);
  assert.equal(await queries.InspectCexReplay({ runId: x.run.id }, x.evaluator).then(r => r.status), 'blocked');
  const report = { run: x.run, receiptDigest: result.receiptDigest, auditDigest: digestReplay('audit') };
  for (const principal of [x.research, x.operator, { ...x.evaluator, principal: { ...x.evaluator.principal, actorOwner: 'usr:approval' } }]) {
    assert.equal(await guards.CanAttestResearchReplication(report, principal), false);
  }
  assert.equal(await guards.CanAttestResearchReplication({ ...report, receiptDigest: digestReplay('wrong') }, x.evaluator), false);
  await x.apply('AttestResearchReplication', report, x.evaluator);
  assert.equal((await x.inspect()).verdict, 'supported');
  assert.equal((await x.inspect()).feedbackEligible, false);
  assert.equal(await guards.CanAttestResearchReplication(report, x.evaluator), false);
  x.dir.properties.status = 'superseded';
  assert.equal((await x.inspect()).verdict, 'inconclusive');
});

test('replication refuses embargo overlap, different treatments, late decisions and unaddressed directives', async () => {
  for (const options of [{ gapHours: 23 }, { threshold: 0.4 }]) {
    const x = experiment(options);
    await x.request();
    assert.equal(await guards.CanFreezeResearchReplication(x.binding, x.research), false);
  }
  const x = experiment();
  await x.request();
  const row = x.rows.get(x.run.id);
  row.properties.state = 'approved';
  row.properties.approvedBy = 'usr:approval';
  assert.equal(await guards.CanFreezeResearchReplication(x.binding, x.research), false);
  row.properties.state = 'requested';
  delete row.properties.approvedBy;
  x.dir.properties.recordedAt = '2026-06-25T00:00:00.000Z';
  assert.equal(await guards.CanFreezeResearchReplication(x.binding, x.research), false);
  x.dir.properties.recordedAt = '2026-05-01T00:00:00.000Z';
  x.rows.get(x.binding.replicationStudyId).properties.addressedDirectiveRefs = [];
  assert.equal(await guards.CanFreezeResearchReplication(x.binding, x.research), false);
});

test('synthetic, empty, open, mismatched and reused evidence stay inconclusive', async () => {
  for (const [patch, reason] of [
    [{}, 'synthetic_only'], [{ fillCount: 0 }, 'open_or_untraded'], [{ positionQty: '0.001' }, 'open_or_untraded'],
    [{ bboTraceSha256: digestReplay('changed') }, 'input_trace_mismatch'], [{ reuse: true }, 'duplicate_receipt'],
  ]) {
    const x = experiment({ mode: 'synthetic' });
    await x.request();
    await x.freeze();
    Object.assign(x.requests[3].receipt, patch.reuse ? { hostReceiptSha256: x.requests[0].receipt.hostReceiptSha256 } : patch);
    await x.complete();
    assert.equal((await x.inspect()).reason, reason);
    assert.equal((await x.inspect()).verdict, 'inconclusive');
  }
});

test('a worse independent-period result refutes the paired improvement', async () => {
  const x = experiment();
  await x.request();
  await x.freeze();
  x.requests[3].receipt.realizedPnlUsd = '-0.01';
  await x.complete();
  const result = await x.inspect();
  await x.apply('AttestResearchReplication', { run: x.run, receiptDigest: result.receiptDigest, auditDigest: digestReplay('negative') }, x.evaluator);
  assert.equal((await x.inspect()).verdict, 'refuted');
});

test('each period must preregister paired_net_lift_usd at zero even if both agree on another goal', async () => {
  for (const mode of ['historical', 'synthetic']) {
    const x = experiment({ mode });
    await x.request();
    const studies = [0, 2].map(i => x.rows.get(x.requests[i].request.study.id).properties);
    for (const [key, value] of [['targetMetric', 'synthetic_frames'], ['targetThreshold', 1], ['targetThreshold', -1]]) {
      for (const indexes of [[0, 1], [0], [1]]) {
        const original = studies[0][key];
        for (const i of indexes) studies[i][key] = value;
        assert.equal(await guards.CanFreezeResearchReplication(x.binding, x.research), false);
        for (const i of indexes) studies[i][key] = original;
      }
    }
    await x.freeze();
  }
});

test('only explicit two-trial replication modes are admitted, including on legacy rows', async () => {
  const x = experiment();
  const r = x.requests[0];
  const study = x.rows.get(r.request.study.id).properties;
  assert.equal(await guards.CanCreateStudy(study, x.research), true);
  await x.request();
  for (const [replication, maxTrials = 2] of [[false], [true], [0], [1], [''], ['other'], [null], ['historical', 3], ['synthetic', 1]]) {
    study.budgetCapJson = JSON.stringify({ maxTrials, replication });
    assert.equal(await guards.CanCreateStudy(study, x.research), false);
    assert.equal(await guards.CanRequestCexReplay(r.request, x.research), false);
    assert.equal(await guards.CanApproveResearchRun(r.approval, x.operator), false);
    assert.equal(await guards.CanFreezeResearchReplication(x.binding, x.research), false);
  }
});

test('blocked studies cannot discard or relabel replication to enter search feedback', async () => {
  const x = experiment({ mode: 'synthetic' });
  await x.request();
  await x.freeze();
  await x.complete();
  const recall = async () => (await queries.ListEligibleResearchFeedback({}, {
    objects: { query: spec => x.research.objects.query({ ...spec, filter: {} }) },
  })).recalledStudyIds;
  assert.deepEqual(await recall(), []);
  for (const i of [0, 2]) {
    const { study } = x.requests[i].request;
    await x.apply('AdvanceStudyState', { study, toState: 'Blocked' });
    const p = x.rows.get(study.id).properties;
    assert.equal(await guards.CanUpdateStudyPlan({ study, budgetCapJson: p.budgetCapJson }, x.research), true);
    for (const budgetCapJson of ['{"maxTrials":2}', '{"maxTrials":2,"replication":"historical"}', null]) {
      assert.equal(await guards.CanUpdateStudyPlan({ study, budgetCapJson }, x.research), false);
    }
  }
  assert.deepEqual(await recall(), []);
  // Positive control: the same unmarked training splits pass PIT without the reserved marker.
  const ids = [0, 2].map(i => x.requests[i].request.study.id);
  for (const id of ids) x.rows.get(id).properties.budgetCapJson = '{"maxTrials":2}';
  assert.deepEqual(await recall(), ids);
});

test('disjoint periods cannot reuse time-stamped BBO or execution traces, including across arms', async () => {
  for (const field of ['bboTraceSha256', 'executionEventsSha256']) {
    const x = experiment();
    await x.request();
    await x.freeze();
    const duplicate = x.requests[0].receipt[field];
    x.requests[3].receipt[field] = duplicate;
    if (field === 'bboTraceSha256') x.requests[2].receipt[field] = duplicate;
    await x.complete();
    const result = await x.inspect(x.evaluator);
    assert.equal(result.reason, field === 'bboTraceSha256' ? 'reused_bbo_trace' : 'reused_execution_trace');
    assert.equal(result.consumed, false);
    assert.equal(result.verdict, 'inconclusive');
    assert.equal(await guards.CanAttestResearchReplication({
      run: x.run, receiptDigest: digestReplay('receipts'), auditDigest: digestReplay('audit'),
    }, x.evaluator), false);
  }
});
