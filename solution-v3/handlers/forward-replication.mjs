// A forward reservation predates both tapes. It contains no tape or executable path.
// The second review binds the archived bytes, after observation and before approval.
import { CEX_REPLAY_FAMILIES, cexReplayActor, parseForwardRecipe, replayHash } from './cex-replay.mjs';
import { canonicalJsonBoundary, resolveDatasetBoundaryProjection, sha256HexBoundary } from './protected-window-boundary.mjs';
import {
  forwardStudyRows, replayKnownMs, replaySplits, replicationReviewBlocked, splitWindowViolatesHoldoutGuard,
  replaySplitForRequest, replayTime, SOURCE_MIRROR_KEY_RE, studyTrials, trialBudget, trialDesign, validReplayRefs,
} from './guards.mjs';
import {
  eligibleLesson, frozenReplication, replicationHash, replicationMode, replicationPrincipal,
} from './replication.mjs';

const FORWARD_DAY_MS = 86_400_000;
const forwardExample = /synthetic|fixture|example/i;
const forwardState = p => ['Executing', 'AwaitingEvidence', 'Reviewing', 'Concluded'].includes(p.state);
const forwardGap = (a, b) => a.toUs + FORWARD_DAY_MS * 1000 <= b.fromUs || b.toUs + FORWARD_DAY_MS * 1000 <= a.fromUs;
const sameForwardFamily = (stored, family) => typeof stored !== 'string' || !stored.trim() || stored.trim() === family;
const forwardRange = p => ({ fromUs: replayKnownMs(p.rangeFrom) * 1000, toUs: replayKnownMs(p.rangeTo) * 1000 });

function forwardStudyPlan(p) {
  const { forwardDigest, forwardPlanJson, forwardCommittedAt, forwardCommittedBy, ...design } = trialDesign(p);
  return replicationHash(design);
}

function forwardWindowPair(input, first, later) {
  const control = parseForwardRecipe(input.controlJson);
  const guided = parseForwardRecipe(input.guidedJson);
  if (!control || !guided || !['train', 'inner_dev'].includes(input.splitRole)
      || !replayHash(input.selectionDigest) || !replayHash(input.engineSha256) || input.selectionDigest === input.engineSha256
      || first.studyId !== control.studyId || input.study.id !== control.studyId || input.replicationStudyId !== later.studyId
      || first.parentStudyRef || later.parentStudyRef !== first.studyId || later.studyId === first.studyId
      || first.datasetFamily !== CEX_REPLAY_FAMILIES.get(control.venue) || first.datasetFamily !== later.datasetFamily
      || first.paradigm !== later.paradigm || first.hypothesisAxis !== later.hypothesisAxis
      || replicationHash(JSON.parse(first.budgetCapJson)) !== replicationHash(JSON.parse(later.budgetCapJson))
      || !replayTime(first.periodFrom, control.fromUs) || !replayTime(first.periodTo, control.toUs)
      || control.splitId === input.replicationSplitId) return null;
  const changed = Object.keys(control).filter(k => canonicalJsonBoundary(control[k]) !== canonicalJsonBoundary(guided[k]));
  if (changed.length !== 1 || !['latencyMs', 'intervalMs', 'threshold', 'formula'].includes(changed[0])) return null;
  const second = {
    studyId: later.studyId, splitId: input.replicationSplitId,
    fromUs: replayKnownMs(later.periodFrom) * 1000, toUs: replayKnownMs(later.periodTo) * 1000,
  };
  if (!(second.fromUs >= control.toUs + FORWARD_DAY_MS * 1000)
      || second.toUs - second.fromUs !== control.toUs - control.fromUs
      || !replayTime(later.periodFrom, second.fromUs) || !replayTime(later.periodTo, second.toUs)
      || ![control, guided].every(r => parseForwardRecipe(JSON.stringify({ ...r, ...second })))) return null;
  return { windows: [control, { ...control, ...second }], guided, variable: changed[0] };
}

function forwardWindowsClear(pair, family, splits, reserving) {
  const boundary = resolveDatasetBoundaryProjection(family, splits);
  if (!boundary.ok) return false;
  for (const w of pair.windows) {
    if (!validReplayRefs(w) || [w.studyId, w.splitId].some(id => SOURCE_MIRROR_KEY_RE.test(id)
        || boundary.restrictedRefDigests.has(sha256HexBoundary(id)))
        || splitWindowViolatesHoldoutGuard(new Date(w.fromUs / 1000).toISOString(), new Date(w.toUs / 1000).toISOString(),
          family, splits, new Map(), { purgeGapSeconds: 86_400, dynamicProtectedWindows: boundary.windows })) return false;
  }
  const ids = pair.windows.map(w => w.splitId);
  const tapes = new Set();
  for (const { properties: s } of splits) {
    const i = ids.indexOf(s.splitId);
    if (s.role === 'boundary_projection') {
      if (i !== -1) return false;
      continue;
    }
    if (i !== -1) {
      if (reserving || s.studyRef !== pair.windows[i].studyId || s.datasetFamily !== family
          || !replayHash(s.evidenceDigest) || tapes.has(s.evidenceDigest)) return false;
      tapes.add(s.evidenceDigest);
    } else if (sameForwardFamily(s.datasetFamily, family)) {
      const range = forwardRange(s);
      if (!(range.fromUs < range.toUs) || pair.windows.some(w => !forwardGap(range, w))) return false;
    }
  }
  return !splits.some(({ properties: s }) => !ids.includes(s.splitId) && tapes.has(s.evidenceDigest));
}

// ValidationSplit keys are global. Both studies carry the reservation before either tape exists.
// Only the named study may register its own reserved key, and only for its original role.
export function forwardSplitConflict(study, keys, registration) {
  if (!study?.forwardDigest) return false;
  let plan;
  try { plan = JSON.parse(study.forwardPlanJson); } catch { return true; }
  const control = parseForwardRecipe(plan?.controlJson);
  if (!control || !plan.replicationStudyId || !plan.replicationSplitId) return true;
  const conflict = (id, owner) => keys.includes(id)
    && (!registration || registration.studyRef !== owner || registration.role !== plan.splitRole);
  return conflict(control.splitId, control.studyId) || conflict(plan.replicationSplitId, plan.replicationStudyId);
}

async function forwardDesign(objects, input, splits, actor, committedAt, reserving) {
  if (input?.study?.type !== 'Study' || !actor || !splits) return null;
  const rows = [];
  const at = replayKnownMs(committedAt);
  for (const id of [input.study.id, input.replicationStudyId]) {
    const row = await objects.read({ type: 'Study', id });
    const p = row?.properties;
    if (!p || p.studyId !== id || replicationMode(p) !== 'forward' || trialBudget(p) !== 2
        || p.targetMetric !== 'paired_net_lift_usd' || p.targetThreshold !== 0
        || !p.forwardPlanApprover || [actor, p.owner].includes(p.forwardPlanApprover)
        || !p.falsifiableHypothesis?.trim() || !p.acceptanceCriteria?.trim()
        || !p.addressedDirectiveRefs?.includes(input.directiveId) || !forwardState(p)
        || !(replayKnownMs(p.knownAt) <= at && at <= Date.now())
        || Object.keys(p).some(k => k.startsWith('cexReplay'))
        || forwardExample.test([p.studyId, p.title, p.owner, p.problem, p.falsifiableHypothesis, p.acceptanceCriteria].join(' '))
        || await replicationReviewBlocked(objects, id)) return null;
    if (reserving && (p.state !== 'Executing' || p.forwardDigest || p.forwardPlanJson || p.forwardCommittedAt
        || p.forwardCommittedBy || (await studyTrials(objects, id))?.length !== 0)) return null;
    rows.push(row);
  }
  const [first, later] = rows.map(row => row.properties);
  const pair = forwardWindowPair(input, first, later);
  if (!pair || !(at * 1000 < pair.windows[0].fromUs) || replayKnownMs(first.knownAt) > replayKnownMs(later.knownAt)
      || forwardExample.test([actor, input.directiveId, ...pair.windows.map(w => w.splitId)].join(' '))
      || !forwardWindowsClear(pair, first.datasetFamily, splits, reserving)) return null;
  // Do not reserve multiple treatments for one period and choose a winner after observation.
  const reservedKeys = pair.windows.map(w => w.splitId);
  const others = await forwardStudyRows(objects);
  if (!others || others.some(({ properties: other }) => {
    if (!other.forwardDigest || [first.studyId, later.studyId].includes(other.studyId)) return false;
    if (reserving && forwardSplitConflict(other, reservedKeys)) return true;
    if (!sameForwardFamily(other.datasetFamily, first.datasetFamily)) return false;
    const range = forwardRange({ rangeFrom: other.periodFrom, rangeTo: other.periodTo });
    return !(range.fromUs < range.toUs) || pair.windows.some(w => !forwardGap(range, w));
  })) return null;
  const lesson = await eligibleLesson(objects, input.directiveId, first.datasetFamily, first.knownAt, true);
  if (!lesson?.registeredBy || lesson.registeredBy.startsWith('org:')
      || !(replayKnownMs(lesson.registeredAt) <= replayKnownMs(first.knownAt))
      || !(replayKnownMs(lesson.recordedAt) <= replayKnownMs(first.knownAt)) || !lesson.recordedBy
      || forwardExample.test([lesson.title, lesson.summary, lesson.falsifiedClaim, lesson.recordedBy, lesson.registeredBy].join(' '))) return null;
  const forwardPlanJson = canonicalJsonBoundary(input);
  if (forwardPlanJson.length > 65_536) return null;
  const forwardDigest = replicationHash({
    protocol: 'monday.forward_precommit.v1', actor, committedAt, input, lesson,
    studies: [first, later].map(forwardStudyPlan),
  });
  const patch = { forwardPlanJson, forwardDigest, forwardCommittedBy: actor, forwardCommittedAt: committedAt };
  if (!reserving && [first, later].some(p => Object.entries(patch).some(([k, v]) => p[k] !== v))) return null;
  return { rows, patch, ...pair, input, actor, registeredBy: lesson.registeredBy };
}

export const canPrecommitForward = async (input, ctx) => {
  if (!replicationPrincipal(ctx, 'research-agent', 'PrecommitForwardReplication')
      || replicationPrincipal(ctx, 'operator', 'ApproveResearchRun')) return false;
  const splits = await replaySplits(ctx.objects);
  return Boolean(await forwardDesign(ctx.objects, input, splits, cexReplayActor(ctx.principal), new Date().toISOString(), true));
};

export const precommitForward = (input, ctx) => ctx.edit(input.study, async graph => {
  const splits = await replaySplits(graph);
  const plan = await forwardDesign(graph, input, splits, cexReplayActor(ctx.principal), new Date().toISOString(), true);
  if (!plan || Date.now() * 1000 >= plan.windows[0].fromUs) throw new Error('Forward reservation unavailable');
  for (const row of plan.rows) await graph.edit(row.ref, row.revision, plan.patch);
});

export const readForwardDesign = async (objects, study, splits) => {
  let input;
  try { input = JSON.parse(study.forwardPlanJson); } catch { return null; }
  const design = await forwardDesign(objects, input, splits, study.forwardCommittedBy, study.forwardCommittedAt, false);
  if (!design || design.patch.forwardDigest !== study.forwardDigest
      || design.windows[1].toUs > Date.now() * 1000) return null;
  // Both tapes must be available before any of the four requests can consume a trial.
  const now = new Date().toISOString();
  for (const [i, w] of design.windows.entries()) {
    const split = splits.find(row => row.properties.splitId === w.splitId)?.properties;
    if (!split || split.role !== design.input.splitRole || !(replayKnownMs(split.knownAt) * 1000 >= w.toUs)
        || forwardExample.test([split.title, split.rule, split.inputSnapshotResourceId].join(' '))
        || !await replaySplitForRequest(objects, design.rows[i].properties, { ...w, tapeSha256: split.evidenceDigest }, splits, now)) return null;
  }
  return design;
};

export function matchesForwardRecipe(design, req, run) {
  const w = design?.windows.find(window => window.studyId === req.studyId);
  if (!w || run.requestedBy !== design.actor || run.engineSha256 !== design.input.engineSha256
      || !(replayKnownMs(run.knownAt) * 1000 >= design.windows[1].toUs)) return false;
  const { tapeSha256, ...recipe } = req;
  if (run.arm === 'unguided_control' && run.variable === 'baseline') return replicationHash(recipe) === replicationHash(w);
  if (run.arm !== 'guided' || run.variable !== design.variable) return false;
  return replicationHash(recipe) === replicationHash({ ...w, [design.variable]: design.guided[design.variable] });
}

export function forwardSplitAllowed(p, s) {
  let input;
  try { input = JSON.parse(p.forwardPlanJson); } catch { return false; }
  const first = parseForwardRecipe(input?.controlJson);
  const splitId = first?.studyId === p.studyId ? first.splitId : input?.replicationSplitId;
  return Boolean(first && p.state === 'Executing' && p.forwardDigest && s.knownAt === undefined && s.frozen !== false
    && replayHash(s.evidenceDigest) && s.splitId === splitId && s.role === input.splitRole
    && s.rangeFrom === p.periodFrom && s.rangeTo === p.periodTo && replayKnownMs(p.periodTo) <= Date.now()
    && ['PUBLIC', 'INTERNAL'].includes(s.dataClassification?.sensitivity)
    && s.markings?.length === 0 && s.dataClassification?.compartments?.length === 0);
}

function forwardInputDigests(plan) {
  return new Set([plan.digest, plan.forward.patch.forwardDigest, plan.forward.input.selectionDigest,
    ...plan.forward.rows.map(r => r.properties.screeningSpecDigest),
    ...plan.trials.flatMap(t => [t.engineSha256, t.requestSha256, t.tapeSha256, t.planDigest, t.formulaDigest])]);
}

// An outcome audit is a separate artifact. Check the same exclusions on submission and every verdict read.
export function distinctForwardOutcomeAudit(plan, results, receiptDigest, auditDigest) {
  if (receiptDigest === auditDigest || forwardInputDigests(plan).has(auditDigest)) return false;
  return plan.trials.every((t, i) => ![t.forwardAuditDigest, t.forwardReviewDigest, t.forwardPermitSha256,
    t.receiptSha256, results[i].hostReceiptSha256, results[i].bboTraceSha256, results[i].executionEventsSha256,
    results[i].ledgerCheckpointDigest].includes(auditDigest));
}

// Only digests cross the Ontology boundary. The independently keyed offline verifier
// validates each detached permit against the executable and the exact request bytes.
function reviewedInputs(plan, reviewer, reviewedAt, auditDigest, permits) {
  if (!reviewer || plan.actors.has(reviewer) || !replayHash(auditDigest)
      || !Array.isArray(permits) || permits.length !== 4 || !permits.every(p => replayHash(p?.permitSha256))
      || new Set(permits.map(p => p.permitSha256)).size !== 4
      || !(replayKnownMs(plan.trials[0].replicationFrozenAt) <= replayKnownMs(reviewedAt)
        && replayKnownMs(reviewedAt) <= Date.now())) return null;
  const reserved = forwardInputDigests(plan);
  if (reserved.has(auditDigest)) return null;
  const files = plan.trials.map(t => permits.find(p => p.runId === t.runId));
  if (files.some(p => !p || p.permitSha256 === auditDigest || reserved.has(p.permitSha256))) return null;
  const forwardReviewDigest = replicationHash({
    protocol: 'monday.forward_review.v1', replicationDigest: plan.digest, auditDigest, reviewer, reviewedAt, permits: files,
  });
  return files.map(file => ({
    forwardReviewDigest, forwardReviewer: reviewer, forwardReviewedAt: reviewedAt,
    forwardAuditDigest: auditDigest, forwardPermitSha256: file.permitSha256,
  }));
}

async function newForwardReview(objects, input, actor) {
  const plan = await frozenReplication(objects, input.run);
  if (!plan?.forward || plan.digest !== input.replicationDigest || !plan.trials.every(t =>
    t.state === 'requested' && !t.approvedBy && !Object.keys(t).some(k => k.startsWith('forward')))) return null;
  const patches = reviewedInputs(plan, actor, new Date().toISOString(), input.auditDigest, input.permits);
  return patches && { rows: plan.rows, patches };
}

export const canVerifyForward = async (input, ctx) =>
  input.run?.type === 'ResearchRun' && replicationPrincipal(ctx, 'independent-evaluator', 'VerifyForwardReplicationInputs')
  && !replicationPrincipal(ctx, 'operator', 'ApproveResearchRun')
  && !replicationPrincipal(ctx, 'research-agent', 'RequestCexReplay')
  && Boolean(await newForwardReview(ctx.objects, input, cexReplayActor(ctx.principal)));

export const verifyForward = (input, ctx) => ctx.edit(input.run, async graph => {
  const review = await newForwardReview(graph, input, cexReplayActor(ctx.principal));
  if (!review) throw new Error('Forward inputs changed or already reviewed');
  for (const [i, row] of review.rows.entries()) await graph.edit(row.ref, row.revision, review.patches[i]);
});

export function validForwardReview(plan) {
  if (!plan?.forward) return false;
  const [first] = plan.trials;
  const permits = plan.trials.map(t => ({ runId: t.runId, permitSha256: t.forwardPermitSha256 }));
  const patches = reviewedInputs(plan, first.forwardReviewer, first.forwardReviewedAt, first.forwardAuditDigest, permits);
  return Boolean(patches) && plan.trials.every((t, i) => Object.entries(patches[i]).every(([k, v]) => t[k] === v));
}

// Recompute all four runs and both protected intervals. Never use an old review
// as a replacement for a currently valid, unmarked input set.
export const reviewedForwardRun = async (objects, p) => {
  if (!p.replicationAnchorId || !p.forwardReviewer) return false;
  const plan = await frozenReplication(objects, { type: 'ResearchRun', id: p.replicationAnchorId });
  return validForwardReview(plan) && plan.trials.some(t => t.runId === p.runId && replicationHash(p) === replicationHash(t));
};
