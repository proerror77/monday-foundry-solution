import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { workflowEvidence } from '../research-pipeline/workflow_evidence.mjs';

async function fixture(t, overrides = {}) {
  const dir = await mkdtemp(join(tmpdir(), 'workflow-evidence-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, 'zero-fit.json');
  const studyId = 'study:fixture';
  const planVersionId = 'plan:fixture:v1';
  const datasetVersionRef = 'dataset:train';
  const snapshotDigest = 'a'.repeat(64);
  const planDigest = 'b'.repeat(64);
  const primary = { roundTripBps: 10, meanCostBps: 5, meanNetBps: -2 };
  const stress = { roundTripBps: 20, meanCostBps: 10, meanNetBps: -7 };
  const diagnostic = { studyId, planVersionId, datasetVersionRef, snapshotDigest, planDigest, startMs: 1, endMs: 2,
    scope: 'train', method: 'zero_fit', diagnosticOnly: true, sampleCount: 2, executedCount: 1,
    meanGrossBps: 3, primary, stress, privateText: 'never return', ...overrides };
  const bytes = JSON.stringify(diagnostic) + '\n';
  await writeFile(file, bytes);
  const digest = createHash('sha256').update(bytes).digest('hex');
  const train = { datasetVersionId: datasetVersionRef, snapshotDigest, startMs: 1, endMs: 2 };
  const datasetVersionRefs = [datasetVersionRef];
  const properties = {
    Study: { studyId, state: 'AwaitingPlanApproval', datasetVersionRefs },
    ResearchPlanVersion: { planVersionId, approvalState: 'proposed', studyRef: studyId, datasetVersionRefs,
      dependencies: JSON.stringify({ train, planDigest, sealedFromMs: 3 }) },
    DatasetVersion: { snapshotId: datasetVersionRef, hash: snapshotDigest,
      coverageFrom: new Date(1).toISOString(), coverageTo: new Date(2).toISOString(),
      lineage: JSON.stringify({ split: 'train', sealedFromMs: 3 }) },
    Evidence: { evidenceId: 'e:1', digest, studyRef: studyId, reportRef: 'r:1',
      kind: 'zero_fit_pre_compute_baseline', source: 'file:///private' },
    BacktestReport: { reportId: 'r:1', datasetVersionRef, method: 'zero_fit', markings: [],
      returnSummary: JSON.stringify({ plan: planVersionId, digest, grossBps: 3, meanNetBps: -2, stressNetBps: -7 }),
      volumeSummary: JSON.stringify({ opportunities: 2, simulated: 1 }), riskSummary: JSON.stringify({ primary, stress }) },
  };
  const ids = { Study: studyId, ResearchPlanVersion: planVersionId, DatasetVersion: datasetVersionRef,
    Evidence: 'e:1', BacktestReport: 'r:1' };
  const queries = [];
  const client = {
    async query(q) {
      queries.push(q);
      return { items: [{ ref: { type: q.type, id: ids[q.type] }, properties: properties[q.type] }] };
    },
  };
  return { file, client, digest, properties, queries, bytes };
}

test('joins a train diagnostic to its immutable plan and unmarked report without a model or job', async t => {
  const { client, file, digest, queries } = await fixture(t);
  assert.deepEqual(await workflowEvidence(client, file), {
    studyId: 'study:fixture', planVersionId: 'plan:fixture:v1', scope: 'train', method: 'zero_fit', diagnosticOnly: true,
    state: 'AwaitingPlanApproval', approvalState: 'proposed', zeroFitSha256: digest, sampleCount: 2,
    meanNetBps: -2, stressNetBps: -7,
  });
  const study = { type: 'Study', id: 'study:fixture' };
  assert.deepEqual(queries.filter(q => q.from).map(q => q.from), [
    { object: study, link: 'planVersions' }, { object: study, link: 'evidence' },
    { object: { type: 'Evidence', id: 'e:1' }, link: 'report' },
  ]);
  assert.deepEqual(queries.find(q => q.type === 'Evidence').where, { digest });
  const filter = queries.find(q => q.type === 'BacktestReport').filter;
  assert.deepEqual(filter.predicates.map(p => p.predicate.value).sort(), ['FOLD_VALIDATION', 'SEALED_HOLDOUT']);
});

test('uses the file bytes and rejects incomplete, ambiguous or mismatched records', async t => {
  const { client, file, bytes } = await fixture(t);
  await writeFile(file, bytes.trim());
  await assert.rejects(workflowEvidence(client, file), /Evidence binding/);
  for (const response of [{ items: [] }, { items: [{}, {}] }, { items: [{}], cursor: 'next' }]) {
    await assert.rejects(workflowEvidence({ query: async () => response }, file), /Missing or ambiguous/);
  }
});

test('rejects protected, unlinked, inconsistent or non-diagnostic results', async t => {
  for (const change of [{ scope: 'inner_development' }, { diagnosticOnly: false }, { method: 'fit' },
    { markings: ['SEALED_HOLDOUT'] }, { planDigest: 'c'.repeat(64) }, { endMs: 4 },
    { primary: { roundTripBps: 10, meanCostBps: 5, meanNetBps: 2 } }]) {
    const { client, file } = await fixture(t, change);
    await assert.rejects(workflowEvidence(client, file));
  }
  for (const [type, change] of [
    ['Study', { studyId: 'other' }], ['ResearchPlanVersion', { studyRef: 'other' }],
    ['ResearchPlanVersion', { datasetVersionRefs: [] }], ['DatasetVersion', { hash: 'c'.repeat(64) }],
    ['DatasetVersion', { lineage: '{"split":"inner_development","sealedFromMs":3}' }],
    ['Evidence', { studyRef: 'other' }], ['Evidence', { reportRef: 'other' }], ['Evidence', { kind: 'other' }],
    ['BacktestReport', { markings: ['FOLD_VALIDATION'] }], ['BacktestReport', { markings: undefined }],
    ['BacktestReport', { datasetVersionRef: 'other' }], ['BacktestReport', { returnSummary: '{}' }],
    ['BacktestReport', { riskSummary: '{"primary":{"meanNetBps":-2,"meanCostBps":0}}' }],
    ['BacktestReport', { volumeSummary: '{"opportunities":9000}' }],
  ]) {
    const { client, file, properties } = await fixture(t);
    Object.assign(properties[type], change);
    await assert.rejects(workflowEvidence(client, file), /Invalid|Expected|Inconsistent/);
  }
});
