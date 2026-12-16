import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { document } from '../ontology/index.mjs';
import { strategyLineage } from '../integrations/strategy-lineage.mjs';

const sha = text => createHash('sha256').update(text).digest('hex');
const modelDigest = sha('model');
const first = '2025-01-01T03:00:00Z', second = '2025-01-01T06:00:00Z';
const sample = (id, arm, start, end, value) => ({
  observationId: id, trialRef: 't', source: 'test', title: 'Shadow (' + arm + ')',
  windowFrom: start, windowTo: end, returnSummary: value, volumeSummary: 'trades=0',
  costSummary: 'test', riskSummary: 'test', executionQuality: 'test',
});
function report(arm, rows, change) {
  const data = { schema: 'monday.shadow_arm_reconciliation.v1', versionRef: 'v', arm, modelDigest,
    ledgerStart: first, clockBasis: 'earliest_verified_process_start', evidenceDigest: sha('evidence'),
    observations: rows.map(o => ({
      observationId: o.observationId,
      observationDigest: sha(JSON.stringify([o.observationId, o.trialRef, o.source, o.windowFrom, o.windowTo,
        o.returnSummary, o.riskSummary, o.volumeSummary, o.costSummary, o.executionQuality])),
      processStart: o.windowFrom, asOf: o.windowTo, runId: 'r25:' + arm + ':' + o.windowFrom,
      closedTrades: 0, ledgerDigest: sha(''),
    })) };
  change?.(data);
  const summary = JSON.stringify(data);
  return { trialReportId: 'src:trial-report:r25-arm-v1:' + sha(summary), trialRef: 't', summary };
}

function records(change, sameArm = false) {
  const rows = [
    sample('one', 'arm0_control', first, '2025-01-01T03:01:00Z', 'zero'),
    sample('two', 'arm0_control', second, '2025-01-01T06:01:00Z', 'zero'),
    sample('three', 'arm1_test', second, '2025-01-01T06:01:00Z', 'positive'),
  ];
  if (sameArm) rows.push({ ...rows[2], observationId: 'four', returnSummary: 'negative' });
  return {
    StrategyVersion: [{ versionId: 'v', modelDigest }],
    TrialDeployment: [{ trialId: 't', versionRef: 'v', environment: 'shadow',
      windowFrom: second, windowTo: '2025-01-02T12:00:00Z' }],
    TrialReport: [report('arm0_control', rows.slice(0, 2), change), report('arm1_test', rows.slice(2))],
    PerformanceObservation: rows,
  };
}

async function read(data) {
  const health = { org: 'monday', ontology: 'MondayV2', activeRuntimeId: sha('runtime'), activeReleaseId: sha('release') };
  const client = { organization: 'monday', ontology: 'MondayV2', base: 'https://example.invalid',
    async service(name) {
      if (name === 'raw_definition') return document;
      assert.equal(name, 'list_model_artifacts');
      return { items: [] };
    },
    async query({ type }) {
      const key = document.objectTypes.find(t => t.apiName === type).primaryKey;
      return { items: (data[type] ?? []).map(properties => ({ ref: { type, id: properties[key] }, properties })) };
    },
  };
  const result = await strategyLineage(client, document, { fetchImpl: async () => Response.json({ extraSolutions: [health] }) });
  return result.versions[0].research;
}

test('complete reports separate controls and process starts without changing source records or approvals', async () => {
  const data = records();
  data.TrialReport.push({ trialReportId: 'other', trialRef: 't', summary: 'Ordinary notes' });
  const before = structuredClone(data);
  const result = await read(data);
  assert.deepEqual(data, before);
  const [trial] = result.trials, scope = trial.shadowReconciliation;
  assert.equal(trial.windowFrom, second);
  assert.equal(trial.observations.length, 3);
  assert.equal(scope.status, 'matched');
  assert.equal(scope.ledgerStart, first);
  assert.deepEqual(scope.arms.map(a => [a.arm, a.observations.length, a.modelUse]),
    [['arm0_control', 2, 'unverified'], ['arm1_test', 1, 'unverified']]);
  assert.deepEqual(scope.originalWindowIssues.map(i => i.reason), ['outside_trial_window', 'conflicting_summaries']);
  assert.deepEqual(trial.windowIssues, []);
  assert.equal(result.expectationAssessment, 'not_evaluated');
  assert.ok(result.gaps.some(g => g.reason === 'no_linked_validation_conclusion'));
});

test('conflicting owners block only their trial even when reports cover every unambiguous row', async () => {
  const data = records();
  const conflict = { ...data.PerformanceObservation[0], observationId: 'dual', deploymentRef: 'deployment' };
  data.PerformanceObservation.push(conflict);
  const result = await read(data);
  const [trial] = result.trials;
  assert.deepEqual(trial.shadowReconciliation, { status: 'unresolved', reason: 'conflicting_observation_owners' });
  assert.deepEqual(trial.windowIssues.map(i => i.reason), ['outside_trial_window', 'conflicting_summaries']);
  assert.ok(result.gaps.some(g => g.reason === 'conflicting_observation_owners' && g.source === 'dual'));
  assert.ok(result.gaps.some(g => g.reason === 'unresolved_shadow_reconciliation' && g.source === 't'));

  conflict.trialRef = 'other';
  data.TrialDeployment.push({ ...data.TrialDeployment[0], trialId: 'other' });
  const other = await read(data);
  assert.equal(other.trials.find(t => t.trialId === 't').shadowReconciliation.status, 'matched');
});

test('same-arm disagreements within one run and observations after trial end remain visible', async () => {
  const data = records(undefined, true);
  data.TrialDeployment[0].windowTo = second;
  const [trial] = (await read(data)).trials;
  assert.equal(trial.shadowReconciliation.status, 'matched');
  assert.equal(trial.windowIssues.filter(i => i.reason === 'outside_trial_window').length, 3);
  assert.deepEqual(trial.windowIssues.at(-1), { reason: 'conflicting_summaries', observationIds: ['three', 'four'] });
});

test('invalid, incomplete or competing reports cannot hide conflicts', async () => {
  const cases = [
    d => { d.TrialDeployment[0].environment = 'paper'; },
    d => { d.TrialReport.pop(); },
    d => { d.TrialReport[0].trialRef = 'other'; },
    d => { d.TrialReport[0].summary += ' '; },
    d => { d.PerformanceObservation[0].executionQuality = 'changed'; },
    d => { d.PerformanceObservation[0].title = 'Shadow (arm1_test)'; },
    d => { d.TrialReport.push(report('arm0_control', d.PerformanceObservation.slice(1, 2))); },
  ];
  const claims = [
    r => { r.versionRef = 'other'; }, r => { r.modelDigest = sha('other'); },
    r => { r.evidenceDigest = sha('other'); }, r => { r.ledgerStart = second; },
    r => { r.observations.push(r.observations[0]); }, r => { r.observations[0].processStart = second; },
    r => { r.observations[0].asOf = second; }, r => { r.observations[0].runId = 'other'; },
    r => { r.observations[0].closedTrades = 3; }, r => { r.observations[0].ledgerDigest = 'invalid'; },
  ];
  for (const data of [...cases.map(fn => { const d = records(); fn(d); return d; }), ...claims.map(fn => records(fn))]) {
    const result = await read(data);
    const [trial] = result.trials;
    assert.equal(trial.shadowReconciliation.status, 'unresolved');
    assert.deepEqual(trial.windowIssues.map(i => i.reason), ['outside_trial_window', 'conflicting_summaries']);
    assert.ok(result.gaps.some(g => g.reason === 'unresolved_shadow_reconciliation'));
  }
});
