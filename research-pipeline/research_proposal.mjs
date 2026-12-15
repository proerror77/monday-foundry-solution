// Both adapters submit through the same four Ontology actions. Only an independent reviewer can approve.
import { spawnSync } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import { dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { key, sha256, text } from '../solution-v2/ontology/define.mjs';
import { check, sha } from './research_outputs.mjs';

const isKey = value => typeof value === 'string' && new RegExp(key.pattern).test(value);
const isHash = value => typeof value === 'string' && new RegExp(sha256.pattern).test(value);
const isText = value => typeof value === 'string' && value.trim() && value.length <= text.maxLength;

// Resolve transport failures to a response so unifiedClient cannot retry a lost write.
export const singleFetch = (url, init, timeoutMs = 30000) => fetch(url, { ...init, redirect: 'error', signal: AbortSignal.timeout(timeoutMs) })
  .catch(() => Response.json({ error: 'Unknown Foundry response. Reconcile before retrying.' }, { status: 503 }));

async function read(client, type, where, expected = {}) {
  const { items, cursor } = await client.query({ type, where, limit: 2 });
  check(Array.isArray(items) && items.length <= 1 && !cursor, 'Ambiguous ' + type);
  if (!items.length) return;
  const [{ ref, properties }] = items;
  check(ref?.type === type && ref.id === Object.values(where)[0] && properties &&
    Object.entries({ ...where, ...expected }).every(([k, v]) => isDeepStrictEqual(properties[k], v)),
  type + ' does not bind these inputs');
  return properties;
}

export async function activeDirectives(client) {
  const ids = new Set();
  const seen = new Set();
  let cursor;
  do {
    const page = await client.query({
      type: 'LearningDirective', where: { status: 'active' }, limit: 100, cursor,
      filter: { op: 'all', predicates: ['SEALED_HOLDOUT', 'FOLD_VALIDATION'].map(value => ({
        op: 'not', predicate: { op: 'contains', property: 'markings', value },
      })) },
    });
    for (const { ref, properties } of page.items) {
      check(isKey(ref?.id) && !ids.has(ref.id) && properties?.status === 'active' &&
        properties.directiveId === ref.id && !properties.markings?.length, 'Invalid active directive');
      ids.add(ref.id);
    }
    cursor = page.cursor;
    check(!seen.has(cursor), 'Repeated directive cursor');
    seen.add(cursor);
  } while (cursor);
  return ids;
}

// Older studies retain their original method label. The plan version alone selects the training recipe.
async function existingHypothesis(client, studyRef, { method, ...identity }) {
  const row = await read(client, 'Hypothesis', { hypothesisId: identity.hypothesisId }, { ...identity, studyRef });
  check(!row || row.method === method || (method === 'model_training' && row.method === 'Evolve'),
    'Hypothesis does not bind these inputs');
  return row;
}

export async function submitProposal(client, studyInput, hypothesisInput, planInput) {
  const { studyId } = studyInput;
  const { hypothesisId } = hypothesisInput;
  const { planVersionId, codeDigest } = planInput;
  const study = { type: 'Study', id: studyId };
  const readStudy = () => read(client, 'Study', { studyId }, studyInput);
  const readPlan = () => read(client, 'ResearchPlanVersion', { planVersionId }, { ...planInput, studyRef: studyId });
  // On an interrupted write, the next submission reconciles these identities before doing anything else.
  const apply = (action, input) => client.apply(action, input, digest({ action, input, planVersionId }));
  let [current, hypothesis, plan] = await Promise.all([readStudy(), existingHypothesis(client, studyId, hypothesisInput), readPlan()]);
  if (!plan) {
    check(!current ? !hypothesis : current.state === 'Proposed' || (current.state === 'Planning' && hypothesis),
      'Inconsistent proposal state');
    if (!current) {
      await apply('CreateStudy', studyInput);
      current = await readStudy();
      check(current?.state === 'Proposed', 'Study creation not confirmed');
    }
    if (!hypothesis) {
      await apply('RegisterHypothesis', { study, ...hypothesisInput });
      hypothesis = await read(client, 'Hypothesis', { hypothesisId }, { ...hypothesisInput, studyRef: studyId });
      check(hypothesis, 'Hypothesis not confirmed');
    }
    if (current.state === 'Proposed') {
      await apply('StartStudyPlanning', { study });
      check((await readStudy())?.state === 'Planning', 'Planning not confirmed');
    }
    await apply('SubmitResearchPlan', { study, ...planInput });
    [current, plan] = await Promise.all([readStudy(), readPlan()]);
    check(plan?.approvalState === 'proposed', 'Proposal not confirmed');
  }
  check(current && hypothesis && plan.approvalState &&
    (plan.approvalState !== 'proposed' || current.state === 'AwaitingPlanApproval'), 'Inconsistent proposal readback');
  return { studyId, planVersionId, codeDigest, state: plan.approvalState };
}

async function registeredView(client, split, plan) {
  const { datasetVersionId, snapshotDigest, startMs, endMs } = plan[split];
  check(isKey(datasetVersionId) && isHash(snapshotDigest) &&
    Number.isSafeInteger(startMs) && Number.isSafeInteger(endMs) && startMs >= 0 && startMs < endMs &&
    endMs <= plan.sealedFromMs, 'Invalid ' + split + ' window or snapshot');
  const row = await read(client, 'DatasetVersion', { snapshotId: datasetVersionId }, { hash: snapshotDigest });
  check(row && Date.parse(row.coverageFrom) === startMs && Date.parse(row.coverageTo) === endMs,
    'Missing or inconsistent ' + split + ' coverage');
  check(isText(row.lineage), 'Missing ' + split + ' lineage');
  const lineage = JSON.parse(row.lineage);
  check(lineage?.split === split && lineage.feature === plan.feature &&
    lineage.sealedFromMs === plan.sealedFromMs && isKey(lineage.parent) &&
    lineage.parent !== datasetVersionId && isHash(lineage.parentHash), 'Unexpected ' + split + ' lineage');
  return { parent: lineage.parent, parentHash: lineage.parentHash };
}

async function trainingInputs(client, file) {
  const raw = await readFile(file);
  const plan = JSON.parse(raw);
  const { trainingStages } = plan;
  check(!('modelKind' in plan) && Array.isArray(trainingStages) && trainingStages.length &&
    trainingStages.every(isText), 'Expected ordered trainingStages without modelKind');
  const { studyId, hypothesisId, planVersionId, title, problem, hypothesis, version, budgetRef, methods,
    dependencies, validationProtocol, addressedDirectiveRefs, directiveComplianceRationale,
    train, inner_development: dev, purgeMs, sealedFromMs, feature } = plan;
  check([studyId, hypothesisId, planVersionId, budgetRef].every(isKey) &&
    [title, problem, hypothesis, version, methods, dependencies, validationProtocol, directiveComplianceRationale,
      feature].every(isText), 'Incomplete training proposal');
  check([train, dev].every(view => view && isDeepStrictEqual(Object.keys(view).sort(),
    ['datasetVersionId', 'endMs', 'snapshotDigest', 'startMs'])), 'Invalid snapshot fields');
  check(train.datasetVersionId !== dev.datasetVersionId && train.snapshotDigest !== dev.snapshotDigest &&
    Number.isSafeInteger(sealedFromMs) && Number.isSafeInteger(purgeMs) && purgeMs >= 86400000 &&
    dev.startMs - train.endMs >= purgeMs, 'Expected distinct snapshots and a full purge');
  check(Array.isArray(addressedDirectiveRefs) && addressedDirectiveRefs.every(isKey) &&
    new Set(addressedDirectiveRefs).size === addressedDirectiveRefs.length, 'Invalid directive list');
  const [budget, active, source, developmentSource, worker, transport] = await Promise.all([
    read(client, 'Budget', { budgetId: budgetRef }), activeDirectives(client),
    registeredView(client, 'train', plan), registeredView(client, 'inner_development', plan),
    readFile(new URL('./evolve_endpoint.py', import.meta.url)), readFile(new URL('./evolve_colab.py', import.meta.url)),
  ]);
  check(budget, 'Missing budget');
  check(isDeepStrictEqual(active, new Set(addressedDirectiveRefs)), 'Expected exactly the active directives');
  check(isDeepStrictEqual(source, developmentSource), 'Different view sources');
  const parent = await read(client, 'DatasetVersion', { snapshotId: source.parent }, { hash: source.parentHash });
  check(parent && Date.parse(parent.coverageFrom) <= train.startMs && Date.parse(parent.coverageTo) >= dev.endMs,
    'Missing or incomplete parent coverage');
  const workerDigest = sha(worker);
  const transportDigest = sha(transport);
  const codeDigest = digest({ workerDigest, transportDigest });
  const planDigest = sha(raw);
  const datasetVersionRefs = [train.datasetVersionId, dev.datasetVersionId];
  const summary = JSON.stringify({ dependencies, trainingStages, planDigest, workerDigest, transportDigest, ...source, feature, purgeMs,
    sealedFromMs, train, inner_development: dev });
  check(isText(summary), 'Training dependencies exceed the Ontology limit');
  return {
    study: { studyId, title, problem, owner: 'research-agent', budgetRef, datasetVersionRefs,
      constraints: JSON.stringify({ hypothesisId, feature, purgeMs, sealedFromMs }) },
    hypothesis: { hypothesisId, title, statement: hypothesis, method: 'model_training' },
    plan: { planVersionId, title, version, proposedBy: 'research-agent', methods, dependencies: summary,
      datasetVersionRefs, codeDigest, budgetRef, validationProtocol, addressedDirectiveRefs, directiveComplianceRationale },
    views: { train, inner_development: dev, feature, sealedFromMs, workerDigest, trainingStages },
    digests: { planDigest, workerDigest, transportDigest },
  };
}

const validator = fileURLToPath(new URL('./validate_evolve_views.py', import.meta.url));
function validateViews(file, views) {
  const result = spawnSync('python3', ['-I', validator, dirname(file)], { input: JSON.stringify(views) });
  check(result.status === 0, 'Training view validation failed or unsupported trainingStages');
  return result.stdout;
}

export async function proposeTraining(client, file) {
  const { study, hypothesis, plan, views, digests } = await trainingInputs(client, file);
  validateViews(file, views);
  const receipt = await submitProposal(client, study, hypothesis, plan);
  return { ...receipt, hypothesisId: hypothesis.hypothesisId, ...digests };
}

export async function zeroFitTraining(client, file) {
  const { study, hypothesis, plan, views, digests } = await trainingInputs(client, file);
  const { studyId } = study;
  const { planVersionId, codeDigest } = plan;
  const [current, registered, version] = await Promise.all([
    read(client, 'Study', { studyId }, study),
    existingHypothesis(client, studyId, hypothesis),
    read(client, 'ResearchPlanVersion', { planVersionId }, { ...plan, studyRef: studyId }),
  ]);
  check(current && registered && version && (
    (current.state === 'AwaitingPlanApproval' && version.approvalState === 'proposed' && !version.approvedBy) ||
    (current.state === 'Executing' && version.approvalState === 'approved' &&
      isText(version.approvedBy) && version.approvedBy !== version.proposedBy)
  ), 'Inconsistent zero-fit study or plan state');

  // The development snapshot is checked in the catalogue only. Never pass its view to the diagnostic.
  const { train, feature, sealedFromMs, workerDigest, trainingStages } = views;
  const result = validateViews(file, { train, feature, sealedFromMs, workerDigest, trainingStages, zeroFit: true });
  return {
    studyId, planVersionId, codeDigest, ...digests, datasetVersionRef: train.datasetVersionId,
    snapshotDigest: train.snapshotDigest, feature, startMs: train.startMs, endMs: train.endMs,
    method: 'zero_fit', scope: 'train', diagnosticOnly: true, algorithm: 'sign_signal_v1',
    diagnosticDigest: sha(await readFile(validator)), ...JSON.parse(result),
  };
}
