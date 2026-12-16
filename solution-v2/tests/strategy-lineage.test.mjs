import assert from 'node:assert/strict';
import { test } from 'node:test';
import { document } from '../ontology/index.mjs';
import { strategyLineage as readLineage } from '../integrations/strategy-lineage.mjs';

const digest = '1'.repeat(64), hash = '2'.repeat(64);
const scope = { owner: 'org:monday', ontology: 'MondayV2' };
const runtime = { org: 'monday', ontology: 'MondayV2', activeReleaseId: digest, activeRuntimeId: hash };
const health = entries => Response.json({ extraSolutions: entries });
const strategyLineage = (client, candidate) => readLineage(client, candidate, { fetchImpl: async () => health([runtime]) });
const model = { ...scope, id: 'a', modelName: 'm', modelVersion: 'v', trainingRunId: 'training', artifactDigest: digest };
const run = { ...scope, id: 'training', modelName: 'm', targetVersion: 'v', status: 'succeeded', datasetSnapshotDigest: hash };
const dataset = { snapshotId: 'snapshot', hash };
const version = { versionId: 'first', modelDigest: digest, proposalRef: 'proposal' };
function reader({ models = [model], training = run, datasets = [dataset], versions = [version], after = document } = {}) {
  let reads = 0;
  const calls = [];
  return {
    calls, organization: 'monday', ontology: 'MondayV2', base: 'https://foundry.invalid',
    async service(name, input) {
      calls.push(name);
      if (name === 'raw_definition') return reads++ ? after : document;
      if (name === 'list_model_artifacts') {
        assert.deepEqual(input, { artifactDigest: digest, limit: 2 });
        return { items: models };
      }
      assert.equal(name, 'get_training_run');
      assert.equal(input.trainingRunId, 'training');
      if (training instanceof Error) throw training;
      return training;
    },
    async query({ type, cursor }) {
      const data = { StrategyVersion: versions, DatasetVersion: datasets };
      const rows = data[type] ?? [];
      const key = document.objectTypes.find(t => t.apiName === type).primaryKey;
      const i = Number(cursor ?? 0);
      return { items: rows.slice(i, i + 1).map(properties => ({ ref: { type, id: properties[key] }, properties })),
        cursor: rows.length > i + 1 ? String(i + 1) : undefined };
    },
  };
}
test('two versions share one verified registry path, not one trial or an implicit local file read', async () => {
  const client = reader({ versions: [version, { ...version, versionId: 'second' }],
    models: [{ ...model, artifactUri: 'file:///never/read' }],
    datasets: [{ snapshotId: 'other', hash: digest }, dataset] });
  const result = await strategyLineage(client, document);
  assert.deepEqual(client.calls, ['raw_definition', 'list_model_artifacts', 'get_training_run', 'raw_definition']);
  assert.deepEqual(result.versions.map(r => r.versionId), ['first', 'second']);
  const first = result.versions[0];
  assert.deepEqual(first.sharedProposalWith, ['second']);
  assert.equal(first.model.registry.status, 'matched');
  assert.deepEqual(first.model.registry.datasets, [dataset]);
  assert.equal(first.model.bytes.status, 'unchecked');
  assert.deepEqual(first.research.trials, []);
  assert.ok(!JSON.stringify(result).includes('never/read'));
});
test('ambiguous, missing and contradictory evidence stay unresolved', async () => {
  const missing = Object.assign(new Error(), { status: 404 });
  for (const [args, expected] of [
    [{ models: [] }, 'no_visible_artifact'], [{ models: [model, model] }, 'ambiguous_artifact'],
    [{ models: [{ ...model, owner: 'other' }] }, 'artifact_mismatch'],
    [{ models: [{ ...model, artifactDigest: hash }] }, 'artifact_mismatch'],
    [{ training: missing }, 'no_visible_training_run'],
    [{ training: { ...run, targetVersion: 'wrong' } }, 'training_mismatch'],
    [{ training: { ...run, status: 'failed' } }, 'training_not_succeeded'],
    [{ datasets: [] }, 'missing_dataset'],
    [{ datasets: [dataset, { ...dataset, snapshotId: 'duplicate' }] }, 'ambiguous_dataset'],
    [{ versions: [{ versionId: 'plain' }] }, 'undeclared'],
  ]) {
    const result = await strategyLineage(reader(args), document);
    assert.equal(result.versions[0].model.registry.status, expected);
  }
});
test('never represent permission failure, duplicate pages or definition drift as missing data', async () => {
  await assert.rejects(strategyLineage(reader({ training: Object.assign(new Error('access'), { status: 403 }) }), document), /access/);
  await assert.rejects(strategyLineage(reader({ versions: [version, version] }), document), /identity/);
  await assert.rejects(strategyLineage(reader({ after: { ...document, version: '9.0.0' } }), document), /changed/);
});

test('simultaneous claims and trial restarts remain visible without choosing a winner', async () => {
  const client = reader();
  const query = client.query;
  const first = { observationId: 'o1', trialRef: 't', source: 'a', returnSummary: 'positive',
    windowFrom: '2025-01-01T10:00:00Z', windowTo: '2025-01-01T11:00:00Z' };
  client.query = async input => {
    const items = (rows, key) => ({ items: rows.map(properties => ({ ref: { type: input.type, id: properties[key] }, properties })) });
    if (input.type === 'TrialDeployment') return items([{ trialId: 't', versionRef: 'first', environment: 'shadow',
      windowFrom: '2025-01-01T10:00:00Z', windowTo: '2025-01-02T10:00:00Z' }], 'trialId');
    if (input.type === 'PerformanceObservation') return items([first, { ...first, observationId: 'o2', executionQuality: 'queue delay' },
      { ...first, observationId: 'o3', windowFrom: '2024-12-31T10:00:00Z' }], 'observationId');
    return query(input);
  };
  const result = await strategyLineage(client, document);
  const [trial] = result.versions[0].research.trials;
  assert.equal(trial.observations.length, 3);
  assert.deepEqual(trial.windowIssues, [{ reason: 'outside_trial_window', observationId: 'o3' },
    { reason: 'conflicting_summaries', observationIds: ['o1', 'o2'] }]);
});

test('a runtime-only rebind cannot silently mix releases under the same definition', async () => {
  let reads = 0;
  await assert.rejects(readLineage(reader(), document, { fetchImpl: async () =>
    health([reads++ ? { ...runtime, activeReleaseId: hash } : runtime]) }), /runtime changed/);
  await assert.rejects(readLineage(reader(), document, { fetchImpl: async () => health([runtime, runtime]) }), /unique/);
  await assert.rejects(readLineage({ ...reader(), organization: 'other' }, document), /scope/);
});
