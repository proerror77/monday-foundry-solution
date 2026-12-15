// Project only verified train diagnostics into a process evaluation. Never dispatch or infer authorization.
import { readFile } from 'node:fs/promises';
import { key, sha256 } from '../solution-v2/ontology/define.mjs';
import { research } from '../solution-v2/ontology/research/index.mjs';
import { check, sha } from './research_outputs.mjs';

const fields = type => research.types.find(entry => entry.apiName === type).properties;
const unmarkedReport = { op: 'all', predicates: fields('BacktestReport').markings.schema.items.enum.map(value => ({
  op: 'not', predicate: { op: 'contains', property: 'markings', value },
})) };
const matches = (schema, value) => typeof value === 'string' && new RegExp(schema.pattern).test(value);
const unmarked = row => row.markings === undefined || (Array.isArray(row.markings) && !row.markings.length);

function parse(value) {
  try { return JSON.parse(value); }
  catch { throw new Error('Invalid workflow evidence JSON'); }
}

async function read(client, type, idKey, where, from) {
  const { items, cursor } = await client.query({ type, where, ...(from && { from }), limit: 2,
    ...(type === 'BacktestReport' && { filter: unmarkedReport }) });
  check(items?.length === 1 && !cursor, 'Missing or ambiguous ' + type);
  const [{ ref, properties: p }] = items;
  check(ref?.type === type && matches(key, ref.id) && ref.id === p?.[idKey] && unmarked(p) &&
    Object.entries(where).every(([field, expected]) => p[field] === expected), 'Invalid ' + type + ' binding');
  return p;
}

export async function workflowEvidence(client, file) {
  const bytes = await readFile(file);
  const zeroFitSha256 = sha(bytes);
  const diagnostic = parse(bytes);
  const { studyId, planVersionId, datasetVersionRef, snapshotDigest, planDigest, startMs, endMs,
    scope, method, diagnosticOnly, sampleCount, executedCount, meanGrossBps, primary, stress } = diagnostic;
  check(scope === 'train' && method === 'zero_fit' && diagnosticOnly === true && unmarked(diagnostic) &&
    [studyId, planVersionId, datasetVersionRef].every(id => matches(key, id)) &&
    [snapshotDigest, planDigest].every(hash => matches(sha256, hash)) &&
    Number.isSafeInteger(startMs) && Number.isSafeInteger(endMs) && startMs < endMs &&
    Number.isSafeInteger(sampleCount) && sampleCount > 0 && Number.isSafeInteger(executedCount) &&
    executedCount >= 0 && executedCount <= sampleCount, 'Expected a train-only zero-fit diagnostic');

  const object = { type: 'Study', id: studyId };
  const study = await read(client, 'Study', 'studyId', { studyId });
  const plan = await read(client, 'ResearchPlanVersion', 'planVersionId', { planVersionId }, { object, link: 'planVersions' });
  const { state } = study;
  const { approvalState } = plan;
  const { train, sealedFromMs, planDigest: pinned } = parse(plan.dependencies);
  check(plan.studyRef === studyId && [study, plan].every(p => Array.isArray(p.datasetVersionRefs) &&
    p.datasetVersionRefs.includes(datasetVersionRef)) && pinned === planDigest &&
    train.datasetVersionId === datasetVersionRef && train.snapshotDigest === snapshotDigest &&
    train.startMs === startMs && train.endMs === endMs && Number.isSafeInteger(sealedFromMs) && endMs <= sealedFromMs &&
    fields('Study').state.schema.enum.includes(state) &&
    fields('ResearchPlanVersion').approvalState.schema.enum.includes(approvalState), 'Invalid study or plan scope');
  const dataset = await read(client, 'DatasetVersion', 'snapshotId', { snapshotId: datasetVersionRef });
  const lineage = parse(dataset.lineage);
  check(dataset.hash === snapshotDigest && lineage.split === scope && lineage.sealedFromMs === sealedFromMs &&
    Date.parse(dataset.coverageFrom) === startMs && Date.parse(dataset.coverageTo) === endMs, 'Invalid train snapshot');

  const evidence = await read(client, 'Evidence', 'evidenceId', { digest: zeroFitSha256 }, { object, link: 'evidence' });
  check(evidence.studyRef === studyId && evidence.kind === 'zero_fit_pre_compute_baseline' &&
    matches(key, evidence.reportRef), 'Expected linked zero-fit evidence');
  const report = await read(client, 'BacktestReport', 'reportId', { reportId: evidence.reportRef },
    { object: { type: 'Evidence', id: evidence.evidenceId }, link: 'report' });
  check(Array.isArray(report.markings) && report.datasetVersionRef === datasetVersionRef && report.method === method,
    'Expected unmarked zero-fit report');
  const summary = parse(report.returnSummary);
  const risk = parse(report.riskSummary);
  const volume = parse(report.volumeSummary);
  check(summary.digest === zeroFitSha256 && summary.plan === planVersionId && volume.opportunities === sampleCount &&
    volume.simulated === executedCount && Number.isFinite(meanGrossBps) && summary.grossBps === meanGrossBps &&
    summary.meanNetBps === primary.meanNetBps && summary.stressNetBps === stress.meanNetBps &&
    stress.roundTripBps > primary.roundTripBps, 'Inconsistent zero-fit report');
  for (const [scenario, recorded] of [[primary, risk.primary], [stress, risk.stress]]) {
    const { meanNetBps, meanCostBps, roundTripBps } = scenario;
    check([meanNetBps, meanCostBps, roundTripBps].every(Number.isFinite) && roundTripBps >= 0 &&
      meanCostBps === roundTripBps * executedCount / sampleCount && Math.abs(meanGrossBps - meanCostBps - meanNetBps) < 1e-8 &&
      recorded.meanNetBps === meanNetBps && recorded.meanCostBps === meanCostBps && recorded.roundTripBps === roundTripBps,
    'Inconsistent cost or net return');
  }
  return { scope, method, diagnosticOnly, sampleCount, studyId, planVersionId, state, approvalState, zeroFitSha256,
    meanNetBps: primary.meanNetBps, stressNetBps: stress.meanNetBps };
}
