// Compose visible Monday records and native Registry reads. A digest match
// identifies bytes. Only the registry can identify the producing TrainingRun.
import { isDeepStrictEqual } from 'node:util';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { compareDefinitions } from './definition-comparison.mjs';
import { shadowReconciliation } from './shadow-reconciliation.mjs';
import { verifyModelBytes } from './model-bytes.mjs';
import { researchCoverage, researchPath, researchTypes } from './research-path.mjs';
import { redactText, FORBIDDEN_FIELD_RE } from './redact.mjs';

const sha = value => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);
const present = value => typeof value === 'string' && !!value.trim();
const fields = (row, names) => Object.fromEntries(names.split(' ').filter(k => row[k] != null).map(k => [k, row[k]]));
const datasetFields = 'snapshotId datasetRef title hash asOf coverageFrom coverageTo';

async function visible(client, type, key) {
  const rows = [], cursors = new Set(), ids = new Set();
  let cursor;
  do {
    const page = await client.query({ type, limit: 100, cursor });
    for (const { ref, properties } of page.items) {
      if (ref.type !== type || !present(ref.id) || ref.id !== properties[key] || ids.has(ref.id)) {
        throw new Error('Unexpected or repeated identity in ' + type);
      }
      ids.add(ref.id);
      rows.push(properties);
    }
    cursor = page.cursor;
    if (cursor && cursors.has(cursor)) throw new Error('Repeated cursor in ' + type);
    cursors.add(cursor);
  } while (cursor);
  return rows;
}

async function registryPath(client, digest, organization, records) {
  const matches = (await client.service('list_model_artifacts', { artifactDigest: digest, limit: 2 })).items;
  if (!matches.length) return { status: 'no_visible_artifact' };
  if (matches.length !== 1) return { status: 'ambiguous_artifact' };
  const [model] = matches;
  const scoped = row => row.owner === 'org:' + organization && row.ontology === 'MondayV2';
  if (!scoped(model) || model.artifactDigest !== digest || !present(model.id)
      || !present(model.modelName) || !present(model.modelVersion)) return { status: 'artifact_mismatch' };
  const artifact = fields(model, 'id modelName modelVersion artifactDigest artifactKind trainingRunId');
  if (!present(model.trainingRunId)) return { artifact, status: 'missing_training_ref' };
  let run;
  try {
    run = await client.service('get_training_run', { trainingRunId: model.trainingRunId });
  } catch (error) {
    if (error.status !== 404) throw error;
    return { artifact, status: 'no_visible_training_run' };
  }
  if (!scoped(run) || run.id !== model.trainingRunId || run.modelName !== model.modelName
      || run.targetVersion !== model.modelVersion) return { artifact, status: 'training_mismatch' };
  const training = fields(run, 'id status completedAt datasetSnapshotDigest pipelineBuildId inputSnapshotId featureSpecDigest');
  if (run.status !== 'succeeded') return { artifact, training, status: 'training_not_succeeded' };
  const declared = fields(run.metadata ?? {}, 'hypothesis studyId cohort');
  const datasets = sha(run.datasetSnapshotDigest)
    ? records.DatasetVersion.filter(d => d.hash === run.datasetSnapshotDigest).map(d => fields(d, datasetFields)) : [];
  const status = datasets.length > 1 ? 'ambiguous_dataset' : datasets.length ? 'matched' : 'missing_dataset';
  return { artifact, training, declared, datasets, status };
}

// Trial IDs can span restarts. Preserve competing observations and never
// pick a winner by row order, source title or lexicographic object ID.
function windowIssues(trial, scope) {
  const groups = new Map(), issues = [];
  const start = Date.parse(scope?.ledgerStart ?? trial.windowFrom), end = Date.parse(trial.windowTo);
  const byObservation = new Map();
  for (const arm of scope?.arms ?? []) {
    for (const observation of arm.observations) byObservation.set(observation.observationId, arm.arm);
  }
  for (const row of trial.observations) {
    const from = Date.parse(row.windowFrom), to = Date.parse(row.windowTo);
    if (!Number.isFinite(from) || !Number.isFinite(to) || from > to) {
      issues.push({ reason: 'invalid_window', observationId: row.observationId });
      continue;
    }
    if (from < start || to > end) issues.push({ reason: 'outside_trial_window', observationId: row.observationId });
    const key = JSON.stringify([row.source, byObservation.get(row.observationId), from, to]);
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(row);
  }
  for (const rows of groups.values()) {
    if (rows.length === 1) continue;
    const summaries = new Set(rows.map(o => JSON.stringify([o.returnSummary, o.costSummary, o.volumeSummary, o.riskSummary, o.executionQuality])));
    issues.push({ reason: summaries.size > 1 ? 'conflicting_summaries' : 'repeated_window',
      observationIds: rows.map(o => o.observationId) });
  }
  return issues;
}

// A shared Foundry runtime can be rebound without changing the definition.
export async function readRuntime(base, fetchImpl = fetch) {
  const response = await fetchImpl(base + '/health?strict=1', { redirect: 'error', signal: AbortSignal.timeout(15000) });
  if (!response.ok) throw new Error('Unified Foundry health unavailable');
  const health = await response.json();
  const matches = health.extraSolutions.filter(x => x.org === 'monday' && x.ontology === 'MondayV2');
  const [entry] = matches;
  if (matches.length !== 1 || !sha(entry.activeReleaseId) || !sha(entry.activeRuntimeId)) {
    throw new Error('No unique active MondayV2 release');
  }
  return fields(entry, 'activeReleaseId activeRuntimeId expectedRuntimeId runtimeIdMatch definitionMatch bindingsMatch actionReady');
}

export async function strategyLineage(client, candidate, { files = {}, fetchImpl } = {}) {
  const organization = 'monday';
  if (client.organization !== organization || client.ontology !== 'MondayV2') throw new Error('Wrong Foundry scope');
  const runtime = await readRuntime(client.base, fetchImpl);
  const startedAt = new Date().toISOString();
  const live = await client.service('raw_definition');
  const definitions = compareDefinitions(live, candidate);
  const keys = new Map(live.objectTypes.map(t => [t.apiName, t.primaryKey]));
  const records = {};
  for (const type of [...researchTypes, 'DatasetVersion', 'Strategy']) {
    if (!keys.has(type)) throw new Error('Missing runtime type ' + type);
    records[type] = await visible(client, type, keys.get(type));
  }
  const models = new Map(), versions = [];
  for (const version of records.StrategyVersion) {
    const { modelDigest: digest } = version;
    if (!models.has(digest)) {
      const registry = sha(digest) ? await registryPath(client, digest, organization, records)
        : { status: digest == null ? 'undeclared' : 'invalid_digest' };
      const bytes = sha(digest) && Object.hasOwn(files, digest)
        ? await verifyModelBytes(digest, files[digest]) : { status: 'unchecked' };
      const researchArtifacts = sha(digest) ? records.ResearchArtifact.filter(r => r.digest === digest)
        .map(r => fields(r, 'artifactId kind runRef')) : [];
      models.set(digest, { registry, bytes, researchArtifacts });
    }
    const model = models.get(digest);
    const strategy = records.Strategy.find(s => s.strategyId === version.strategyRef);
    const research = researchPath(version, records);
    for (const trial of research.trials) {
      trial.windowIssues = windowIssues(trial);
      const scope = shadowReconciliation(trial, version);
      if (!scope) continue;
      trial.shadowReconciliation = scope;
      if (scope.status === 'matched') {
        scope.originalWindowIssues = trial.windowIssues;
        trial.windowIssues = windowIssues(trial, scope);
      } else {
        research.gaps.push({ source: trial.trialId, reason: 'unresolved_shadow_reconciliation', detail: scope.reason });
      }
    }
    // A plan describes intended inputs. It cannot certify use by a training job.
    const planDatasets = [];
    const linkedStudies = new Set(research.studies.map(s => s.studyId));
    for (const report of research.reports) for (const artifact of report.artifacts ?? []) {
      const plan = artifact.run?.experiment?.plan;
      for (const ref of plan?.datasetVersionRefs ?? []) {
        const dataset = records.DatasetVersion.find(d => d.snapshotId === ref);
        planDatasets.push({ report: report.reportId, plan: plan.planVersionId, study: plan.studyRef, ref, dataset: dataset ? fields(dataset, datasetFields) : null });
      }
    }
    const studyContext = [];
    for (const [source, id] of [['manifest', model.bytes.studyId], ['training_metadata', model.registry.declared?.studyId]]) {
      if (!present(id)) continue;
      const ref = source === 'manifest' && !id.startsWith('study:') ? 'study:' + id : id;
      studyContext.push({ source, ref, visible: records.Study.some(s => s.studyId === ref), linked: linkedStudies.has(ref) });
    }
    const sharedProposalWith = records.StrategyVersion.filter(v => v.versionId !== version.versionId
      && version.proposalRef && v.proposalRef === version.proposalRef).map(v => v.versionId);
    versions.push({ ...fields(version, 'versionId title scope strategyRef modelDigest codeDigest parameterDigest evidenceRefs'),
      strategy: strategy ? fields(strategy, 'strategyId title objective methodCategory') : null,
      model, research, planDatasets, studyContext, sharedProposalWith });
  }
  if (new Ontology(await client.service('raw_definition')).digest !== definitions.live.digest) {
    throw new Error('MondayV2 definition changed during query');
  }
  if (!isDeepStrictEqual(runtime, await readRuntime(client.base, fetchImpl))) {
    throw new Error('MondayV2 runtime changed during query');
  }
  return JSON.parse(JSON.stringify({ runtime, organization, ontology: 'MondayV2', startedAt, finishedAt: new Date().toISOString(),
    scope: 'visible_records_across_reads', definitions, coverage: researchCoverage(records), versions }, (k, v) =>
    FORBIDDEN_FIELD_RE.test(k) ? undefined : typeof v === 'string' ? redactText(v) : v));
}
