// Four precommitted research experiments, never a trading authorization or an input to search.
import { cexReplayActor, replayHash } from './cex-replay.mjs';
import { canonicalJsonBoundary, sha256HexBoundary } from './protected-window-boundary.mjs';
import {
  isAuthorizedP3ActionGuardPrincipal, inspectTrial, replaySplits, studyTrials, trialBudget,
  replicationReviewBlocked, oneVariableChange, replicationUnmarkedFilter,
} from './guards.mjs';
import { queries } from './queries.mjs';

// Reserve the marker at creation. Malformed values stay quarantined even on older rows.
export function replicationBudgetMode(budget) {
  if (!budget || !Object.hasOwn(budget, 'replication')) return undefined;
  return budget.maxTrials === 2 && ['historical', 'synthetic'].includes(budget.replication)
    ? budget.replication : 'invalid';
}

export function replicationMode(study) {
  try { return replicationBudgetMode(JSON.parse(study.budgetCapJson)); } catch { return undefined; }
}

const replicationHash = value => sha256HexBoundary(canonicalJsonBoundary(value));
const replicationPrincipal = (ctx, role, action) => Boolean(cexReplayActor(ctx.principal))
  && !ctx.scenarioEvaluation && !ctx.objects?.model?.scenario
  && isAuthorizedP3ActionGuardPrincipal(ctx.principal, ctx.objects, new Set([role]), action);

async function eligibleLesson(objects, directiveId, datasetFamily, asOf) {
  // Limit privileged callers to the same unmarked inputs as the research principal.
  const reader = {
    query(spec) {
      if (!['ValidationSplit', 'EvaluationReport', 'LearningDirective'].includes(spec.type)) return objects.query(spec);
      return objects.query({ ...spec, filter: replicationUnmarkedFilter() });
    },
  };
  const { eligibleDirectives } = await queries.ListEligibleResearchDirectives({ datasetFamily, asOf }, { objects: reader });
  return eligibleDirectives.find(d => d.directiveId === directiveId && d.scope === datasetFamily);
}

async function replicationPair(objects, studyId, splits, directiveId) {
  const study = await objects.read({ type: 'Study', id: studyId });
  const p = study?.properties;
  if (p?.studyId !== studyId || !['historical', 'synthetic'].includes(replicationMode(p))
      || p.targetMetric !== 'paired_net_lift_usd' || p.targetThreshold !== 0
      || trialBudget(p) !== 2 || !p.addressedDirectiveRefs?.includes(directiveId)
      || !['Executing', 'AwaitingEvidence', 'Reviewing', 'Concluded'].includes(p.state)
      || await replicationReviewBlocked(objects, studyId)) return null;

  const rows = await studyTrials(objects, studyId);
  if (rows?.length !== 2) return null;
  const arms = ['unguided_control', 'guided'].map(arm => rows.find(row => row.properties.arm === arm));
  const requests = [];
  for (const row of arms) {
    const r = row?.properties;
    if (!r || r.studyRef !== studyId || r.maxTrials !== 2
        || !(Date.parse(p.knownAt) <= Date.parse(r.knownAt) && Date.parse(r.knownAt) <= Date.now())) return null;
    const view = await inspectTrial(row.ref.id, r, objects, { study, splits, reviewBlocked: false });
    if (view.status === 'blocked') return null;
    requests.push(JSON.parse(r.requestJson));
  }
  const [base, guided] = arms.map(a => a.properties);
  if (base.variable !== 'baseline' || base.engineSha256 !== guided.engineSha256
      || base.studyRevision !== guided.studyRevision || !oneVariableChange(base, requests[1], guided.variable)) return null;
  return { arms, p, requests };
}

function comparableInputs({ studyId, splitId, tapeSha256, fromUs, toUs, ...inputs }) {
  return { ...inputs, durationUs: toUs - fromUs };
}

// Use the same authoritative scope for freezing, attestation and every subsequent read.
async function replicationPlan(objects, run, directiveId, replicationStudyId) {
  const anchor = (await objects.read(run))?.properties;
  if (!anchor || run.type !== 'ResearchRun' || anchor.arm !== 'guided' || anchor.studyRef === replicationStudyId) return null;
  const splits = await replaySplits(objects);
  if (!splits) return null;
  const first = await replicationPair(objects, anchor.studyRef, splits, directiveId);
  const later = await replicationPair(objects, replicationStudyId, splits, directiveId);
  if (!first || !later || first.arms[1].ref.id !== run.id || later.p.parentStudyRef !== first.p.studyId
      || first.p.parentStudyRef || first.p.datasetFamily !== later.p.datasetFamily
      || first.p.hypothesisAxis !== later.p.hypothesisAxis || first.p.paradigm !== later.p.paradigm
      || replicationHash(JSON.parse(first.p.budgetCapJson)) !== replicationHash(JSON.parse(later.p.budgetCapJson))
      || replicationHash(first.requests.map(comparableInputs)) !== replicationHash(later.requests.map(comparableInputs))) return null;
  const a = first.requests[0], b = later.requests[0];
  if (a.tapeSha256 === b.tapeSha256 || a.splitId === b.splitId || b.fromUs < a.toUs + 86_400_000_000) return null;
  // The later holdback cannot be a renamed tape or overlap another visible split in this family.
  // Restricted time spans are checked via the authoritative boundary in inspectTrial.
  for (const { properties: s } of splits) {
    if (s.role === 'boundary_projection' || [a.splitId, b.splitId].includes(s.splitId)) continue;
    if (s.evidenceDigest === b.tapeSha256) return null;
    if (s.datasetFamily !== first.p.datasetFamily) continue;
    const from = Date.parse(s.rangeFrom) * 1000, to = Date.parse(s.rangeTo) * 1000;
    if (!(from < to && (to + 86_400_000_000 <= b.fromUs || b.toUs + 86_400_000_000 <= from))) return null;
  }
  const rows = [...first.arms, ...later.arms];
  const trials = rows.map(r => r.properties);
  if (new Set(trials.map(t => t.engineSha256)).size !== 1) return null;
  if (replicationMode(first.p) === 'historical' && [first.p, later.p].some(p =>
    /synthetic|fixture/i.test([p.studyId, p.title, p.owner, p.problem, p.targetMetric].join(' ')))) return null;
  const lesson = await eligibleLesson(objects, directiveId, first.p.datasetFamily, first.p.knownAt);
  if (!lesson || !(Date.parse(lesson.recordedAt) <= a.fromUs / 1000)
      || !(Date.parse(first.p.knownAt) <= Date.parse(later.p.knownAt))) return null;
  const digest = replicationHash({
    protocol: 'monday.net_replay_replication.v1', lesson,
    budget: JSON.parse(first.p.budgetCapJson),
    trials: trials.map(t => [t.runId, t.arm, t.variable, t.requestSha256, t.engineSha256, t.studyRevision, t.splitRevision]),
  });
  const actors = new Set([first.p.owner, later.p.owner, lesson.recordedBy,
    ...trials.flatMap(t => [t.requestedBy, t.approvedBy])]);
  return { digest, rows, trials, actors, mode: replicationMode(first.p) };
}

export const canFreezeReplication = async ({ run, directiveId, replicationStudyId }, ctx) => {
  if (run?.type !== 'ResearchRun' || !replicationPrincipal(ctx, 'research-agent', 'FreezeResearchReplication')
      || replicationPrincipal(ctx, 'operator', 'ApproveResearchRun')) return false;
  const plan = await replicationPlan(ctx.objects, run, directiveId, replicationStudyId);
  return Boolean(plan) && plan.trials.every(t => t.state === 'requested' && !t.replicationDigest
    && t.requestedBy === cexReplayActor(ctx.principal));
};

export const freezeReplication = ({ run, directiveId, replicationStudyId }, ctx) =>
  ctx.edit(run, async graph => {
    const plan = await replicationPlan(graph, run, directiveId, replicationStudyId);
    if (!plan) throw new Error('Replication inputs changed');
    const replicationFrozenAt = new Date().toISOString();
    for (const row of plan.rows) {
      await graph.edit(row.ref, row.revision, {
        replicationAnchorId: run.id, replicationDigest: plan.digest, replicationFrozenAt,
        ...(row.ref.id === run.id ? { adoptedDirectiveId: directiveId, replicationStudyId } : {}),
      });
    }
  });

// Rust decimals have at most 28 fractional digits. The ledger already deducts fees.
function replicationUnits(value) {
  const [whole, fraction = ''] = value.split('.');
  return BigInt(whole + fraction.padEnd(28, '0'));
}
function replicationLift(base, guided) {
  const delta = replicationUnits(guided.realizedPnlUsd) - replicationUnits(base.realizedPnlUsd);
  const digits = (delta < 0n ? -delta : delta).toString().padStart(29, '0');
  return (delta < 0n ? '-' : '') + digits.slice(0, -28) + '.' + digits.slice(-28);
}

async function replicationEvidence(objects, run) {
  const unavailable = {
    adopted: false, consumed: false, feedbackEligible: false, verdict: 'inconclusive', reason: 'unavailable_or_not_frozen',
  };
  const anchor = (await objects.read(run))?.properties;
  if (!anchor?.adoptedDirectiveId || anchor.replicationAnchorId !== run.id) return { view: unavailable };
  const plan = await replicationPlan(objects, run, anchor.adoptedDirectiveId, anchor.replicationStudyId);
  if (!plan || !plan.trials.every(t => t.replicationDigest === plan.digest && t.replicationAnchorId === run.id
      && t.replicationFrozenAt === anchor.replicationFrozenAt && Date.parse(t.knownAt) <= Date.parse(t.replicationFrozenAt)
      && Date.parse(t.replicationFrozenAt) <= Date.now())) return { view: unavailable };
  const { trials, actors } = plan;
  const view = {
    ...unavailable, adopted: true, directiveId: anchor.adoptedDirectiveId,
    variable: anchor.variable, replicationDigest: plan.digest,
    arms: trials.map(t => ({ runId: t.runId, arm: t.arm, studyId: t.studyRef, state: t.state })),
  };
  const gap = reason => ({ view: { ...view, reason } });
  if (!trials.every(t => t.state === 'completed')) return gap(trials.some(t => t.state === 'failed') ? 'failed_arm' : 'pending_arms');
  const results = trials.map(t => JSON.parse(t.receiptJson));
  if (new Set(results.map(r => r.hostReceiptSha256)).size !== 4) return gap('duplicate_receipt');
  for (const i of [0, 2]) {
    const pair = results.slice(i, i + 2);
    if (['frameCount', 'eventCount', 'minEventTsUs', 'maxEventTsUs', 'bboTraceSha256']
      .some(k => pair[0][k] !== pair[1][k])) return gap('input_trace_mismatch');
  }
  // ReplayDriver hashes frame timestamps and each order/fill timestamp. Final ledger states can coincide.
  if (results[0].bboTraceSha256 === results[2].bboTraceSha256) return gap('reused_bbo_trace');
  const traded = r => r.orderCount > 0 || r.fillCount > 0;
  const firstTraces = new Set(results.slice(0, 2).filter(traded).map(r => r.executionEventsSha256));
  if (results.slice(2).some(r => traded(r) && firstTraces.has(r.executionEventsSha256))) return gap('reused_execution_trace');
  view.consumed = true;
  if (results.some(r => !r.fillCount || !r.orderCount || replicationUnits(r.positionQty) !== 0n)) return gap('open_or_untraded');
  view.firstNetLiftUsd = replicationLift(results[0], results[1]);
  view.laterNetLiftUsd = replicationLift(results[2], results[3]);
  if (plan.mode === 'synthetic') return gap('synthetic_only');
  view.receiptDigest = replicationHash({ protocol: plan.digest, receipts: trials.map(t => t.receiptSha256) });
  if (!anchor.replicationEvaluator) return { view: { ...view, reason: 'independent_review_required' }, actors };
  if (actors.has(anchor.replicationEvaluator) || anchor.replicationReceiptDigest !== view.receiptDigest
      || !replayHash(anchor.replicationAuditDigest)) return gap('attestation_mismatch');
  const positive = [view.firstNetLiftUsd, view.laterNetLiftUsd].every(n => replicationUnits(n) > 0n);
  return { view: { ...view, verdict: positive ? 'supported' : 'refuted',
    reason: 'reviewed_net_lift', auditDigest: anchor.replicationAuditDigest } };
}

export const inspectReplication = async ({ runId }, ctx) => {
  try {
    if (!replicationPrincipal(ctx, 'research-agent', 'FreezeResearchReplication')
        && !replicationPrincipal(ctx, 'independent-evaluator', 'AttestResearchReplication')
        && !replicationPrincipal(ctx, 'operator', 'ApproveResearchRun')) throw new Error('not available');
    return (await replicationEvidence(ctx.objects, { type: 'ResearchRun', id: runId })).view;
  } catch {
    return { adopted: false, consumed: false, feedbackEligible: false, verdict: 'inconclusive', reason: 'unavailable_or_not_frozen' };
  }
};

export const canAttestReplication = async ({ run, receiptDigest, auditDigest }, ctx) => {
  if (run?.type !== 'ResearchRun' || !replicationPrincipal(ctx, 'independent-evaluator', 'AttestResearchReplication')
      || replicationPrincipal(ctx, 'operator', 'ApproveResearchRun')
      || !replayHash(auditDigest) || !replayHash(receiptDigest) || auditDigest === receiptDigest) return false;
  const { view, actors } = await replicationEvidence(ctx.objects, run);
  return view.reason === 'independent_review_required' && receiptDigest === view.receiptDigest
    && !actors.has(cexReplayActor(ctx.principal));
};

export const attestReplication = ({ run, receiptDigest, auditDigest }, ctx) =>
  ctx.edit(run, async graph => {
    const row = await graph.read(run);
    if (row.properties.replicationEvaluator) throw new Error('Already attested');
    await graph.edit(run, row.revision, {
      replicationEvaluator: cexReplayActor(ctx.principal), replicationReceiptDigest: receiptDigest,
      replicationAuditDigest: auditDigest,
    });
  });
