// Pure, zero-import MondayV3 P4 Researcher Self-Improvement validator, canonicalizer,
// efficiency recomputation, anti-overlap / anti-feedback-leakage / anti-future-knowledge engine,
// and pre-registered adoption threshold evaluator.
// Bundled verbatim into `solution-v3/package/implementation.mjs` by `scripts/build.mjs`.

import {
  canonicalJsonBoundary,
  sha256HexBoundary,
  windowViolatesDynamicBoundaries,
} from './protected-window-boundary.mjs';
import {
  FORBIDDEN_MONOLITHIC_SHARD_DIGESTS,
  detectInlineMatrixOrWeightBlob,
  validateReferenceUriOnly,
} from './factor-assets-validator.mjs';

export const RESEARCHER_VERSION_STATUSES = new Set([
  'candidate',
  'active',
  'retired',
  'rolled_back',
]);

export const RESEARCH_TRAJECTORY_STOP_REASONS = new Set([
  'completed_queue',
  'budget_exhausted',
  'wall_timeout',
  'fail_closed_gate_error',
]);

export const IMPROVEMENT_DECISION_VERDICTS = new Set([
  'adopt',
  'reject',
  'rollback',
]);

export const P4_MIN_PURGE_HOURS = 24;
export const P4_MAX_DIRECTIVE_REFS = 64;
export const P4_MAX_CONSUMED_INTERVALS = 256;
export const P4_MAX_TRAJECTORIES_PER_EFFICIENCY = 64;
export const P4_SHA256_RE = /^[a-f0-9]{64}$/;
export const P4_COMMIT_SHA_RE = /^[a-f0-9]{7,64}$/;
export const P4_STRICT_ISO_UTC_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/;
export const P4_LOCAL_PATH_RE = /(?:^|[\s"'`])(?:\/Users\/|\/home\/|[A-Za-z]:\\Users\\)/;

export const P4_ADOPTION_THRESHOLDS = Object.freeze({
  minNetLiftBps: 2.0,
  minAbsoluteNetReturnBps: 0.0,
  minRepeatedFailureReductionAbs: 0.05,
  minValidYieldLiftFallback: 0.05,
  maxWallClockRatio: 1.25,
  maxCostResidualAbs: 1e-6,
  metricDriftTolerance: 1e-5,
});

function isStrictIsoP4(raw) {
  if (typeof raw !== 'string') return false;
  const trimmed = raw.trim();
  if (!P4_STRICT_ISO_UTC_RE.test(trimmed)) return false;
  return Number.isFinite(Date.parse(trimmed));
}

function normIsoP4(raw) {
  return new Date(Date.parse(String(raw).trim())).toISOString();
}

function roundP4(val, digits = 6) {
  if (typeof val !== 'number' || !Number.isFinite(val)) return Number.NaN;
  const factor = 10 ** digits;
  const r = Math.round(val * factor) / factor;
  return Object.is(r, -0) ? 0 : r;
}

export function canonicalizeJsonStringP4(raw) {
  const parsed = typeof raw === 'string' ? JSON.parse(raw) : raw;
  return canonicalJsonBoundary(parsed);
}

export function computeResearcherConfigDigest(policySpecJson) {
  return sha256HexBoundary(canonicalizeJsonStringP4(policySpecJson));
}

export function computeResearchTrajectoryDigest(payload) {
  return sha256HexBoundary(canonicalJsonBoundary({
    schema: 'monday.v3.research_trajectory.v1',
    trajectoryId: payload.trajectoryId,
    studyRef: payload.studyRef,
    researcherVersionRef: payload.researcherVersionRef,
    factoryRunRef: payload.factoryRunRef ?? null,
    datasetFamily: payload.datasetFamily,
    datasetSourceDigest: payload.datasetSourceDigest,
    datasetSourceUri: payload.datasetSourceUri,
    evalSplitRef: payload.evalSplitRef,
    evalLabelRangeFrom: payload.evalLabelRangeFrom,
    evalLabelRangeTo: payload.evalLabelRangeTo,
    evalLabelHorizonHours: payload.evalLabelHorizonHours,
    evalPurgeHours: payload.evalPurgeHours,
    seed: payload.seed,
    trialsPlanned: payload.trialsPlanned,
    trialsExecuted: payload.trialsExecuted,
    validCount: payload.validCount,
    falsifiedCount: payload.falsifiedCount,
    preEvalEliminatedCount: payload.preEvalEliminatedCount,
    repeatedFailureCount: payload.repeatedFailureCount,
    cpuSecondsUsed: payload.cpuSecondsUsed,
    cpuSecondsCap: payload.cpuSecondsCap,
    wallClockSecondsUsed: payload.wallClockSecondsUsed,
    wallClockSecondsCap: payload.wallClockSecondsCap,
    stopReason: payload.stopReason,
    costAccounting: payload.costAccounting,
    netReturnBps: payload.netReturnBps,
    orthogonalizedIncrementalNetBps: payload.orthogonalizedIncrementalNetBps,
    cumulativeTrialsDenominator: payload.cumulativeTrialsDenominator,
    startedAt: payload.startedAt,
    completedAt: payload.completedAt,
    knownAt: payload.knownAt,
  }));
}

export function computeResearchEfficiencyDigest(payload) {
  return sha256HexBoundary(canonicalJsonBoundary({
    schema: 'monday.v3.research_efficiency.v1',
    efficiencyId: payload.efficiencyId,
    studyRef: payload.studyRef,
    researcherVersionRef: payload.researcherVersionRef,
    baselineVersionRef: payload.baselineVersionRef ?? null,
    datasetFamily: payload.datasetFamily,
    benchmarkId: payload.benchmarkId,
    frozenProtocolDigest: payload.frozenProtocolDigest,
    trajectoryRefs: payload.trajectoryRefs,
    datasetSourceDigest: payload.datasetSourceDigest,
    evalCoverageFrom: payload.evalCoverageFrom,
    evalCoverageTo: payload.evalCoverageTo,
    evalLabelHorizonHours: payload.evalLabelHorizonHours,
    evalPurgeHours: payload.evalPurgeHours,
    seedCount: payload.seedCount,
    totalTrialsExecuted: payload.totalTrialsExecuted,
    validYieldPerTrial: payload.validYieldPerTrial,
    validYieldPerCpuSec: payload.validYieldPerCpuSec,
    repeatedFailureRate: payload.repeatedFailureRate,
    preEvalWasteRate: payload.preEvalWasteRate,
    meanNetReturnBps: payload.meanNetReturnBps,
    meanOrthogonalizedIncrementalNetBps: payload.meanOrthogonalizedIncrementalNetBps,
    totalCpuSeconds: payload.totalCpuSeconds,
    totalWallClockSeconds: payload.totalWallClockSeconds,
    cumulativeTrialsDenominator: payload.cumulativeTrialsDenominator,
    evaluatedAt: payload.evaluatedAt,
    knownAt: payload.knownAt,
  }));
}

export function computeImprovementDecisionDigest(payload) {
  return sha256HexBoundary(canonicalJsonBoundary({
    schema: 'monday.v3.improvement_decision.v1',
    decisionId: payload.decisionId,
    studyRef: payload.studyRef,
    family: payload.family,
    datasetFamily: payload.datasetFamily,
    benchmarkId: payload.benchmarkId,
    frozenProtocolDigest: payload.frozenProtocolDigest,
    baselineVersionRef: payload.baselineVersionRef,
    candidateVersionRef: payload.candidateVersionRef,
    baselineEfficiencyRef: payload.baselineEfficiencyRef,
    candidateEfficiencyRef: payload.candidateEfficiencyRef,
    verdict: payload.verdict,
    rationale: payload.rationale,
    overlapAudit: payload.overlapAudit,
    decidedAt: payload.decidedAt,
    knownAt: payload.knownAt,
  }));
}

export function validateResearcherPolicySpecJson(raw) {
  if (typeof raw !== 'string' || raw.length < 2 || raw.length > 65536) {
    return { ok: false, reason: 'invalid_policy_spec_json_length' };
  }
  if (P4_LOCAL_PATH_RE.test(raw)) {
    return { ok: false, reason: 'local_path_forbidden_in_policy_spec' };
  }
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { ok: false, reason: 'malformed_policy_spec_json' };
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return { ok: false, reason: 'policy_spec_must_be_object' };
  }
  if (Object.keys(parsed).length === 0 || Object.keys(parsed).length > 64) {
    return { ok: false, reason: 'policy_spec_key_count_invalid' };
  }
  if (detectInlineMatrixOrWeightBlob(parsed)) {
    return { ok: false, reason: 'inline_blob_forbidden_in_policy_spec' };
  }
  if (typeof parsed.policySchema !== 'string' || !parsed.policySchema.trim()) {
    return { ok: false, reason: 'missing_policy_schema' };
  }
  const canonicalJsonStr = canonicalJsonBoundary(parsed);
  return {
    ok: true,
    value: parsed,
    canonicalJson: canonicalJsonStr,
    configDigest: sha256HexBoundary(canonicalJsonStr),
  };
}

export function validateAddressedDirectiveRefsJson(raw) {
  if (typeof raw !== 'string' || raw.length < 2 || raw.length > 16384) {
    return { ok: false, reason: 'invalid_addressed_directive_refs_json' };
  }
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { ok: false, reason: 'malformed_addressed_directive_refs_json' };
  }
  if (!Array.isArray(parsed) || parsed.length > P4_MAX_DIRECTIVE_REFS) {
    return { ok: false, reason: 'addressed_directive_refs_must_be_bounded_array' };
  }
  const seen = new Set();
  const clean = [];
  for (const item of parsed) {
    if (typeof item !== 'string' || !item.trim() || item.trim().length > 200) {
      return { ok: false, reason: 'invalid_directive_ref_entry' };
    }
    const id = item.trim();
    if (seen.has(id)) return { ok: false, reason: 'duplicate_directive_ref_entry' };
    seen.add(id);
    clean.push(id);
  }
  clean.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return {
    ok: true,
    refs: clean,
    canonicalJson: JSON.stringify(clean),
  };
}

export function validateFeedbackLineageJson(raw, { requireCompleteForAdoption = false } = {}) {
  if (typeof raw !== 'string' || raw.length < 2 || raw.length > 65536) {
    return { ok: false, reason: 'missing_independence_evidence' };
  }
  if (P4_LOCAL_PATH_RE.test(raw)) {
    return { ok: false, reason: 'local_path_forbidden_in_feedback_lineage' };
  }
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { ok: false, reason: 'missing_independence_evidence' };
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return { ok: false, reason: 'missing_independence_evidence' };
  }
  if (detectInlineMatrixOrWeightBlob(parsed)) {
    return { ok: false, reason: 'inline_blob_forbidden_in_feedback_lineage' };
  }
  const datasetFamily = typeof parsed.datasetFamily === 'string' && parsed.datasetFamily.trim()
    ? parsed.datasetFamily.trim()
    : null;
  if (!datasetFamily) {
    return { ok: false, reason: 'missing_independence_evidence' };
  }

  const parseIdList = (arr, fieldName) => {
    if (!Array.isArray(arr) || arr.length > 128) return { ok: false, reason: `invalid_${fieldName}` };
    const set = new Set();
    for (const v of arr) {
      if (typeof v !== 'string' || !v.trim() || v.trim().length > 200) {
        return { ok: false, reason: `invalid_${fieldName}_entry` };
      }
      set.add(v.trim());
    }
    return { ok: true, values: [...set].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0)) };
  };

  const studyRefs = parseIdList(parsed.studyRefs, 'studyRefs');
  const factoryRunRefs = parseIdList(parsed.factoryRunRefs, 'factoryRunRefs');
  const evaluationReportRefs = parseIdList(parsed.evaluationReportRefs, 'evaluationReportRefs');
  const directiveRefs = parseIdList(parsed.directiveRefs, 'directiveRefs');
  if (!studyRefs.ok || !factoryRunRefs.ok || !evaluationReportRefs.ok || !directiveRefs.ok) {
    return { ok: false, reason: 'missing_independence_evidence' };
  }

  if (!Array.isArray(parsed.consumedIntervals) || parsed.consumedIntervals.length > P4_MAX_CONSUMED_INTERVALS) {
    return { ok: false, reason: 'missing_independence_evidence' };
  }
  const normalizedIntervals = [];
  for (const iv of parsed.consumedIntervals) {
    if (!iv || typeof iv !== 'object' || Array.isArray(iv)) {
      return { ok: false, reason: 'missing_independence_evidence' };
    }
    const digest = typeof iv.datasetSourceDigest === 'string' ? iv.datasetSourceDigest.trim().toLowerCase() : '';
    if (!P4_SHA256_RE.test(digest)) {
      return { ok: false, reason: 'missing_independence_evidence' };
    }
    if (!isStrictIsoP4(iv.rangeFrom) || !isStrictIsoP4(iv.rangeTo) || !isStrictIsoP4(iv.knownAt)) {
      return { ok: false, reason: 'missing_independence_evidence' };
    }
    const fromMs = Date.parse(iv.rangeFrom.trim());
    const toMs = Date.parse(iv.rangeTo.trim());
    const knownMs = Date.parse(iv.knownAt.trim());
    if (fromMs >= toMs) {
      return { ok: false, reason: 'invalid_consumed_interval_range' };
    }
    const horizonHours = Number(iv.labelHorizonHours);
    const purgeHours = Number(iv.purgeHours);
    if (!Number.isFinite(horizonHours) || horizonHours <= 0 || !Number.isFinite(purgeHours) || purgeHours < 0) {
      return { ok: false, reason: 'invalid_consumed_interval_horizon_or_purge' };
    }
    const sourceUri = typeof iv.datasetSourceUri === 'string' && iv.datasetSourceUri.trim()
      ? iv.datasetSourceUri.trim()
      : null;
    if (sourceUri && !validateReferenceUriOnly(sourceUri).ok) {
      return { ok: false, reason: 'invalid_consumed_interval_source_uri' };
    }
    normalizedIntervals.push({
      datasetSourceDigest: digest,
      ...(sourceUri ? { datasetSourceUri: sourceUri } : {}),
      ...(typeof iv.marketScope === 'string' && iv.marketScope.trim() ? { marketScope: iv.marketScope.trim() } : {}),
      rangeFrom: normIsoP4(iv.rangeFrom),
      rangeTo: normIsoP4(iv.rangeTo),
      labelHorizonHours: horizonHours,
      purgeHours,
      knownAt: normIsoP4(iv.knownAt),
      fromMs,
      toMs,
      knownMs,
    });
  }

  const isBaselineZeroPriorFeedback = parsed.isBaselineZeroPriorFeedback === true;
  const hasAnyLineage = (
    studyRefs.values.length > 0
    || factoryRunRefs.values.length > 0
    || evaluationReportRefs.values.length > 0
    || directiveRefs.values.length > 0
    || normalizedIntervals.length > 0
  );

  let latestFeedbackKnownAt = null;
  if (parsed.latestFeedbackKnownAt !== undefined && parsed.latestFeedbackKnownAt !== null) {
    if (!isStrictIsoP4(parsed.latestFeedbackKnownAt)) {
      return { ok: false, reason: 'invalid_latest_feedback_known_at' };
    }
    latestFeedbackKnownAt = normIsoP4(parsed.latestFeedbackKnownAt);
  }

  if (requireCompleteForAdoption) {
    if (isBaselineZeroPriorFeedback) {
      return { ok: false, reason: 'missing_independence_evidence' };
    }
    if (!hasAnyLineage) {
      return { ok: false, reason: 'missing_independence_evidence' };
    }
  }
  if (hasAnyLineage && !latestFeedbackKnownAt) {
    return { ok: false, reason: 'missing_independence_evidence' };
  }

  const canonicalObj = {
    datasetFamily,
    isBaselineZeroPriorFeedback,
    studyRefs: studyRefs.values,
    factoryRunRefs: factoryRunRefs.values,
    evaluationReportRefs: evaluationReportRefs.values,
    directiveRefs: directiveRefs.values,
    consumedIntervals: normalizedIntervals.map(({ fromMs: _f, toMs: _t, knownMs: _k, ...rest }) => rest),
    ...(latestFeedbackKnownAt ? { latestFeedbackKnownAt } : {}),
  };

  return {
    ok: true,
    value: {
      ...canonicalObj,
      intervalsWithMs: normalizedIntervals,
    },
    canonicalJson: canonicalJsonBoundary(canonicalObj),
  };
}

export function validateResearchTrajectoryCostAccountingJson(raw, expectedNetReturnBps) {
  if (typeof raw !== 'string' || raw.length < 2 || raw.length > 16384) {
    return { ok: false, reason: 'invalid_cost_accounting_json' };
  }
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { ok: false, reason: 'malformed_cost_accounting_json' };
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return { ok: false, reason: 'cost_accounting_must_be_object' };
  }
  if (parsed.grossAccountingBasis !== 'pre_all_costs') {
    return { ok: false, reason: 'cost_accounting_must_be_pre_all_costs' };
  }
  const gross = Number(parsed.grossReturnBps);
  const fee = Number(parsed.feeBps);
  const slippage = Number(parsed.slippageBps);
  const totalCost = Number(parsed.totalCostBps);
  const net = Number(parsed.netReturnBps);
  const residual = Number(parsed.residualBps);
  if (![gross, fee, slippage, totalCost, net, residual].every((n) => typeof n === 'number' && Number.isFinite(n))) {
    return { ok: false, reason: 'non_finite_cost_accounting_field' };
  }
  if (fee < 0 || slippage < 0 || totalCost < 0) {
    return { ok: false, reason: 'negative_friction_cost_forbidden' };
  }
  if (Math.abs((fee + slippage) - totalCost) > P4_ADOPTION_THRESHOLDS.maxCostResidualAbs) {
    return { ok: false, reason: 'cost_sum_mismatch' };
  }
  const computedResidual = (gross - fee - slippage) - net;
  if (Math.abs(computedResidual) > P4_ADOPTION_THRESHOLDS.maxCostResidualAbs) {
    return { ok: false, reason: 'pre_all_costs_identity_violation' };
  }
  if (Math.abs(residual) > P4_ADOPTION_THRESHOLDS.maxCostResidualAbs || residual !== 0) {
    return { ok: false, reason: 'non_zero_cost_residual' };
  }
  if (typeof expectedNetReturnBps === 'number' && Number.isFinite(expectedNetReturnBps)) {
    if (Math.abs(net - expectedNetReturnBps) > P4_ADOPTION_THRESHOLDS.maxCostResidualAbs) {
      return { ok: false, reason: 'net_return_bps_mismatch' };
    }
  }
  const canonicalObj = {
    grossAccountingBasis: 'pre_all_costs',
    grossReturnBps: gross,
    feeBps: fee,
    slippageBps: slippage,
    totalCostBps: totalCost,
    netReturnBps: net,
    residualBps: 0,
  };
  return {
    ok: true,
    value: canonicalObj,
    canonicalJson: canonicalJsonBoundary(canonicalObj),
  };
}

export function recomputeResearchEfficiencyFromTrajectories(trajectories) {
  if (!Array.isArray(trajectories) || trajectories.length === 0) {
    return { ok: false, reason: 'empty_trajectories' };
  }
  let totalTrialsExecuted = 0;
  let totalValid = 0;
  let totalFalsified = 0;
  let totalPreEvalElim = 0;
  let totalRepeatedFail = 0;
  let totalCpuSeconds = 0;
  let totalWallClockSeconds = 0;
  let sumNetBps = 0;
  let sumOrthoBps = 0;
  let maxCumulativeTrials = 0;
  let minCoverageFromMs = Number.POSITIVE_INFINITY;
  let maxCoverageToMs = Number.NEGATIVE_INFINITY;
  let maxCompletedOrKnownMs = Number.NEGATIVE_INFINITY;
  const seeds = new Set();

  for (const t of trajectories) {
    const p = t?.properties ?? t;
    if (!p || typeof p !== 'object') return { ok: false, reason: 'invalid_trajectory_row' };
    const seed = typeof p.seed === 'string' ? p.seed.trim() : '';
    if (!seed || seeds.has(seed)) return { ok: false, reason: 'duplicate_or_missing_seed' };
    seeds.add(seed);

    const trialsExec = Number(p.trialsExecuted);
    const valid = Number(p.validCount);
    const falsified = Number(p.falsifiedCount);
    const preEval = Number(p.preEvalEliminatedCount);
    const repeated = Number(p.repeatedFailureCount);
    const cpu = Number(p.cpuSecondsUsed);
    const wall = Number(p.wallClockSecondsUsed);
    const netBps = Number(p.netReturnBps);
    const orthoBps = Number(p.orthogonalizedIncrementalNetBps);
    const cumTrials = Number(p.cumulativeTrialsDenominator);
    if (![trialsExec, valid, falsified, preEval, repeated, cpu, wall, netBps, orthoBps, cumTrials].every((n) => Number.isFinite(n))) {
      return { ok: false, reason: 'non_finite_trajectory_metric' };
    }
    if (valid + falsified !== trialsExec) return { ok: false, reason: 'trajectory_funnel_mismatch' };
    totalTrialsExecuted += trialsExec;
    totalValid += valid;
    totalFalsified += falsified;
    totalPreEvalElim += preEval;
    totalRepeatedFail += repeated;
    totalCpuSeconds += cpu;
    totalWallClockSeconds += wall;
    sumNetBps += netBps;
    sumOrthoBps += orthoBps;
    if (cumTrials > maxCumulativeTrials) maxCumulativeTrials = cumTrials;

    const fMs = Date.parse(p.evalLabelRangeFrom ?? '');
    const tMs = Date.parse(p.evalLabelRangeTo ?? '');
    const cMs = Date.parse(p.completedAt ?? '');
    const kMs = Date.parse(p.knownAt ?? '');
    if (!Number.isFinite(fMs) || !Number.isFinite(tMs) || !Number.isFinite(cMs) || !Number.isFinite(kMs)) {
      return { ok: false, reason: 'invalid_trajectory_timestamps' };
    }
    if (fMs < minCoverageFromMs) minCoverageFromMs = fMs;
    if (tMs > maxCoverageToMs) maxCoverageToMs = tMs;
    if (Math.max(cMs, kMs) > maxCompletedOrKnownMs) maxCompletedOrKnownMs = Math.max(cMs, kMs);
  }

  const seedCount = trajectories.length;
  const totalElims = totalFalsified + totalPreEvalElim;
  const totalCandidatesSeen = totalTrialsExecuted + totalPreEvalElim;

  return {
    ok: true,
    metrics: {
      seedCount,
      seedsSorted: [...seeds].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0)),
      totalTrialsExecuted,
      validYieldPerTrial: totalTrialsExecuted > 0 ? roundP4(totalValid / totalTrialsExecuted, 6) : 0,
      validYieldPerCpuSec: totalCpuSeconds > 0 ? roundP4(totalValid / totalCpuSeconds, 6) : 0,
      repeatedFailureRate: totalElims > 0 ? roundP4(totalRepeatedFail / totalElims, 6) : 0,
      preEvalWasteRate: totalCandidatesSeen > 0 ? roundP4(totalPreEvalElim / totalCandidatesSeen, 6) : 0,
      meanNetReturnBps: roundP4(sumNetBps / seedCount, 6),
      meanOrthogonalizedIncrementalNetBps: roundP4(sumOrthoBps / seedCount, 6),
      totalCpuSeconds: roundP4(totalCpuSeconds, 6),
      totalWallClockSeconds: roundP4(totalWallClockSeconds, 6),
      cumulativeTrialsDenominator: maxCumulativeTrials,
      evalCoverageFrom: new Date(minCoverageFromMs).toISOString(),
      evalCoverageTo: new Date(maxCoverageToMs).toISOString(),
      maxCompletedOrKnownMs,
    },
  };
}

function intervalsOverlapWithPurgeP4(aStartMs, aEffectiveEndMs, aPurgeMs, bStartMs, bEffectiveEndMs, bPurgeMs) {
  const effPurgeMs = Math.max(aPurgeMs, bPurgeMs);
  return aStartMs < (bEffectiveEndMs + effPurgeMs) && bStartMs < (aEffectiveEndMs + effPurgeMs);
}

export function evaluateP4OverlapAndCausality({
  candidateLineage,
  candidateAddressedDirectiveRefs = [],
  candidateCreatedAt = null,
  candidateKnownAt = null,
  evalCoverageFrom,
  evalCoverageTo,
  evalLabelHorizonHours,
  evalPurgeHours,
  datasetSourceDigest,
  datasetFamily,
  decidedAt,
  studyById = new Map(),
  factoryRunById = new Map(),
  evalReportById = new Map(),
  splitById = new Map(),
  directiveById = new Map(),
  allFactoryRuns = [],
  allEvalReports = [],
  allTrajectories = [],
  allEfficiencies = [],
  currentTrajectoryIds = new Set(),
  currentEfficiencyIds = new Set(),
  dynamicProtectedWindows = [],
}) {
  if (!candidateLineage || typeof candidateLineage !== 'object') {
    return { ok: false, reason: 'missing_independence_evidence', overlaps: [], futureKnowledgeLeaks: [] };
  }
  const evalStartMs = Date.parse(evalCoverageFrom ?? '');
  const evalEndMs = Date.parse(evalCoverageTo ?? '');
  const decidedMs = Date.parse(decidedAt ?? '');
  const horizonHours = Number(evalLabelHorizonHours);
  const purgeHours = Number(evalPurgeHours);
  const normSourceDigest = typeof datasetSourceDigest === 'string' ? datasetSourceDigest.trim().toLowerCase() : '';
  if (
    !Number.isFinite(evalStartMs)
    || !Number.isFinite(evalEndMs)
    || !Number.isFinite(decidedMs)
    || evalStartMs >= evalEndMs
    || !Number.isFinite(horizonHours) || horizonHours <= 0
    || !Number.isFinite(purgeHours) || purgeHours < P4_MIN_PURGE_HOURS
    || !P4_SHA256_RE.test(normSourceDigest)
    || FORBIDDEN_MONOLITHIC_SHARD_DIGESTS.has(normSourceDigest)
  ) {
    return { ok: false, reason: 'missing_independence_evidence', overlaps: [], futureKnowledgeLeaks: [] };
  }

  const evalHorizonMs = horizonHours * 3600_000;
  const evalPurgeMs = Math.max(P4_MIN_PURGE_HOURS, purgeHours) * 3600_000;
  const evalEffectiveEndMs = evalEndMs + evalHorizonMs;

  const overlaps = [];
  const futureKnowledgeLeaks = [];

  // 0. Strict Candidate Pre-Registration Causality (`createdAt <= evalStartMs` AND `knownAt <= evalStartMs`)
  let candKnownMs = Number.NaN;
  if (candidateCreatedAt !== null && candidateCreatedAt !== undefined) {
    if (!isStrictIsoP4(candidateCreatedAt)) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
    const ccMs = Date.parse(candidateCreatedAt.trim());
    if (ccMs > evalStartMs || ccMs > decidedMs) {
      futureKnowledgeLeaks.push({
        kind: 'ResearcherVersion.createdAt',
        refId: 'candidateVersion.createdAt',
        knownAt: normIsoP4(candidateCreatedAt),
        evalCoverageFrom,
      });
    }
  }
  if (candidateKnownAt !== null && candidateKnownAt !== undefined) {
    if (!isStrictIsoP4(candidateKnownAt)) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
    candKnownMs = Date.parse(candidateKnownAt.trim());
    if (candKnownMs > evalStartMs || candKnownMs > decidedMs) {
      futureKnowledgeLeaks.push({
        kind: 'ResearcherVersion.knownAt',
        refId: 'candidateVersion.knownAt',
        knownAt: normIsoP4(candidateKnownAt),
        evalCoverageFrom,
      });
    }
  }

  // 1. Check ProtectedWindowBoundary with 24h minimum purge floor on [evalStartMs, evalEffectiveEndMs]
  const dynCheck = windowViolatesDynamicBoundaries(
    evalStartMs,
    evalEffectiveEndMs,
    Math.round(evalPurgeMs / 1000),
    dynamicProtectedWindows,
  );
  if (dynCheck.violated) {
    overlaps.push({
      source: 'protected_window_boundary',
      refId: dynCheck.window?.windowId ?? 'unknown',
      kind: dynCheck.kind,
    });
  }

  // 2. Check candidateLineage.latestFeedbackKnownAt <= evalStartMs and <= decidedMs
  if (candidateLineage.latestFeedbackKnownAt) {
    const lfMs = Date.parse(candidateLineage.latestFeedbackKnownAt);
    if (!Number.isFinite(lfMs) || lfMs > evalStartMs || lfMs > decidedMs) {
      futureKnowledgeLeaks.push({
        kind: 'latestFeedbackKnownAt',
        refId: 'feedbackLineage.latestFeedbackKnownAt',
        knownAt: candidateLineage.latestFeedbackKnownAt,
        evalCoverageFrom,
      });
    }
  }

  // 3. Check explicit consumedIntervals in candidateLineage
  for (let idx = 0; idx < (candidateLineage.intervalsWithMs ?? []).length; idx += 1) {
    const iv = candidateLineage.intervalsWithMs[idx];
    if (iv.knownMs > evalStartMs || iv.knownMs > decidedMs) {
      futureKnowledgeLeaks.push({
        kind: 'consumedInterval',
        refId: `consumedIntervals[${idx}]`,
        knownAt: iv.knownAt,
        evalCoverageFrom,
      });
    }
    const ivEffEndMs = iv.toMs + (iv.labelHorizonHours * 3600_000);
    const ivPurgeMs = Math.max(P4_MIN_PURGE_HOURS, iv.purgeHours) * 3600_000;
    if (iv.datasetSourceDigest === normSourceDigest) {
      if (intervalsOverlapWithPurgeP4(evalStartMs, evalEffectiveEndMs, evalPurgeMs, iv.fromMs, ivEffEndMs, ivPurgeMs)) {
        overlaps.push({
          source: 'feedback_lineage_consumed_interval',
          refId: `consumedIntervals[${idx}]`,
          datasetSourceDigest: iv.datasetSourceDigest,
          rangeFrom: iv.rangeFrom,
          rangeTo: iv.rangeTo,
        });
      }
    }
  }

  // 4. Transitive check of referenced LearningDirectives (from addressedDirectiveRefs AND feedbackLineage.directiveRefs)
  const allDirIds = new Set([
    ...(candidateAddressedDirectiveRefs ?? []),
    ...(candidateLineage.directiveRefs ?? []),
  ]);
  for (const dirId of allDirIds) {
    const dirDoc = directiveById.get(dirId);
    if (!dirDoc) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
    const dp = dirDoc.properties ?? dirDoc;
    const rawTs = dp.recordedAt ?? dp.knownAt;
    const dirKnownMs = isStrictIsoP4(rawTs) ? Date.parse(rawTs.trim()) : Number.NaN;
    if (!Number.isFinite(dirKnownMs)) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
    if (dirKnownMs > evalStartMs || dirKnownMs > decidedMs) {
      futureKnowledgeLeaks.push({
        kind: 'LearningDirective',
        refId: dirId,
        knownAt: new Date(dirKnownMs).toISOString(),
        evalCoverageFrom,
      });
    }
  }

  // Helper to check a ValidationSplit interval against eval window.
  // Matches whenever EITHER split/source digest matches normSourceDigest OR split.datasetFamily matches datasetFamily!
  const checkSplitOverlap = (splitId, sourceKind, sourceRefId, knownSourceDigest = null) => {
    if (typeof splitId !== 'string' || !splitId.trim()) return { missing: true };
    const spDoc = splitById.get(splitId.trim());
    if (!spDoc) return { missing: true };
    const sp = spDoc.properties ?? spDoc;
    const sFromMs = Date.parse(sp.rangeFrom ?? '');
    const sToMs = Date.parse(sp.rangeTo ?? '');
    if (!Number.isFinite(sFromMs) || !Number.isFinite(sToMs) || sFromMs >= sToMs) return { missing: true };
    const spDigest = typeof knownSourceDigest === 'string' && P4_SHA256_RE.test(knownSourceDigest.toLowerCase())
      ? knownSourceDigest.toLowerCase()
      : (typeof sp.evidenceDigest === 'string' && P4_SHA256_RE.test(sp.evidenceDigest.toLowerCase())
        ? sp.evidenceDigest.toLowerCase()
        : null);
    const sameSourceOrFamily = Boolean(
      (spDigest && spDigest === normSourceDigest)
      || (Boolean(datasetFamily) && sp.datasetFamily === datasetFamily),
    );
    if (sameSourceOrFamily) {
      const priorEffEndMs = sToMs + evalHorizonMs;
      if (intervalsOverlapWithPurgeP4(evalStartMs, evalEffectiveEndMs, evalPurgeMs, sFromMs, priorEffEndMs, evalPurgeMs)) {
        overlaps.push({
          source: sourceKind,
          refId: sourceRefId,
          splitId: splitId.trim(),
          rangeFrom: sp.rangeFrom,
          rangeTo: sp.rangeTo,
        });
      }
    }
    return { missing: false };
  };

  // 5. Transitive check of referenced Studies (mandatory knownAt + cross-family periodTo causality!)
  for (const stId of candidateLineage.studyRefs ?? []) {
    const stDoc = studyById.get(stId);
    if (!stDoc) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
    const stp = stDoc.properties ?? stDoc;
    if (!isStrictIsoP4(stp.knownAt)) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
    const stKnownMs = Date.parse(stp.knownAt.trim());
    if (stKnownMs > evalStartMs || stKnownMs > decidedMs) {
      futureKnowledgeLeaks.push({
        kind: 'Study',
        refId: stId,
        knownAt: normIsoP4(stp.knownAt),
        evalCoverageFrom,
      });
    }
    if (stp.periodTo !== undefined && stp.periodTo !== null) {
      const pToMs = Date.parse(stp.periodTo);
      if (!Number.isFinite(pToMs)) {
        return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
      }
      if (pToMs > evalStartMs) {
        futureKnowledgeLeaks.push({
          kind: 'Study.periodTo',
          refId: stId,
          knownAt: normIsoP4(stp.periodTo),
          evalCoverageFrom,
        });
      }
    }
    if (stp.periodFrom && stp.periodTo) {
      const pFromMs = Date.parse(stp.periodFrom);
      const pToMs = Date.parse(stp.periodTo);
      if (Number.isFinite(pFromMs) && Number.isFinite(pToMs)) {
        if (!stp.datasetFamily || stp.datasetFamily === datasetFamily) {
          if (intervalsOverlapWithPurgeP4(evalStartMs, evalEffectiveEndMs, evalPurgeMs, pFromMs, pToMs + evalHorizonMs, evalPurgeMs)) {
            overlaps.push({
              source: 'feedback_lineage_study',
              refId: stId,
              rangeFrom: stp.periodFrom,
              rangeTo: stp.periodTo,
            });
          }
        }
      }
    }
  }

  // 6. Transitive check of referenced FactorFactoryRuns (fail closed if train/innerDev split is missing or marked!)
  for (const runId of candidateLineage.factoryRunRefs ?? []) {
    const runDoc = factoryRunById.get(runId);
    if (!runDoc) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
    const rp = runDoc.properties ?? runDoc;
    const runKnownMs = isStrictIsoP4(rp.knownAt) ? Date.parse(rp.knownAt.trim()) : Number.NaN;
    if (!Number.isFinite(runKnownMs)) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
    if (runKnownMs > evalStartMs || runKnownMs > decidedMs) {
      futureKnowledgeLeaks.push({
        kind: 'FactorFactoryRun',
        refId: runId,
        knownAt: normIsoP4(rp.knownAt),
        evalCoverageFrom,
      });
    }
    const trRes = checkSplitOverlap(rp.trainSplitRef, 'feedback_lineage_factory_run_train', runId, rp.sourceShardDigest);
    const devRes = checkSplitOverlap(rp.innerDevSplitRef, 'feedback_lineage_factory_run_inner_dev', runId, rp.sourceShardDigest);
    if (trRes.missing || devRes.missing) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
  }

  // 7. Transitive check of referenced EvaluationReports (require resolvable unmarked splitRef!)
  for (const repId of candidateLineage.evaluationReportRefs ?? []) {
    const repDoc = evalReportById.get(repId);
    if (!repDoc) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
    const ep = repDoc.properties ?? repDoc;
    const repKnownMs = isStrictIsoP4(ep.knownAt) ? Date.parse(ep.knownAt.trim()) : Number.NaN;
    if (!Number.isFinite(repKnownMs)) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
    if (repKnownMs > evalStartMs || repKnownMs > decidedMs) {
      futureKnowledgeLeaks.push({
        kind: 'EvaluationReport',
        refId: repId,
        knownAt: normIsoP4(ep.knownAt),
        evalCoverageFrom,
      });
    }
    const repSplitRes = checkSplitOverlap(ep.splitRef, 'feedback_lineage_eval_report', repId, null);
    if (repSplitRes.missing) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
  }

  // 8. Scan ALL prior unmarked FactorFactoryRuns & EvaluationReports on SAME datasetSourceDigest OR datasetFamily (knownAt <= decidedMs)
  for (const runDoc of allFactoryRuns ?? []) {
    const rp = runDoc?.properties ?? runDoc;
    const runId = runDoc?.ref?.id ?? rp?.factoryRunId ?? 'unknown';
    if (!rp) continue;
    const runDigest = typeof rp.sourceShardDigest === 'string' ? rp.sourceShardDigest.trim().toLowerCase() : '';
    const matchesRun = runDigest === normSourceDigest || (Boolean(datasetFamily) && rp.datasetFamily === datasetFamily);
    if (!matchesRun) continue;
    const rkMs = Date.parse(rp.knownAt ?? '');
    if (Number.isFinite(rkMs) && rkMs > decidedMs) continue;
    const trRes = checkSplitOverlap(rp.trainSplitRef, 'prior_factory_run_same_source', runId, rp.sourceShardDigest);
    const devRes = checkSplitOverlap(rp.innerDevSplitRef, 'prior_factory_run_same_source', runId, rp.sourceShardDigest);
    if (trRes.missing || devRes.missing) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
  }

  for (const repDoc of allEvalReports ?? []) {
    const ep = repDoc?.properties ?? repDoc;
    const repId = repDoc?.ref?.id ?? ep?.reportId ?? 'unknown';
    if (!ep || !ep.splitRef) continue;
    const rkMs = Date.parse(ep.knownAt ?? '');
    if (Number.isFinite(rkMs) && rkMs > decidedMs) continue;
    const spDoc = splitById.get(ep.splitRef);
    if (!spDoc) {
      // If an unmarked EvaluationReport references a missing/marked split in this study/family, fail closed!
      const stDoc = ep.studyRef ? studyById.get(ep.studyRef) : null;
      const stFam = stDoc?.properties?.datasetFamily ?? stDoc?.datasetFamily ?? null;
      if (Boolean(datasetFamily) && stFam === datasetFamily) {
        return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
      }
      continue;
    }
    const sp = spDoc?.properties ?? spDoc;
    const spDigest = typeof sp.evidenceDigest === 'string' ? sp.evidenceDigest.trim().toLowerCase() : '';
    const matchesRep = spDigest === normSourceDigest || (Boolean(datasetFamily) && sp.datasetFamily === datasetFamily);
    if (!matchesRep) continue;
    const repRes = checkSplitOverlap(ep.splitRef, 'prior_eval_report_same_source', repId, spDigest || null);
    if (repRes.missing) {
      return { ok: false, reason: 'missing_independence_evidence', overlaps, futureKnowledgeLeaks };
    }
  }

  // 9. Prior P4 ResearchTrajectory / ResearchEfficiency Reuse Guard:
  //    Any prior trajectory/efficiency on the same datasetSourceDigest or datasetFamily completed/known
  //    at or before candidate creation (`<= candKnownMs`) MUST NOT overlap the candidate's evalCoverage!
  if (Number.isFinite(candKnownMs)) {
    for (const trajDoc of allTrajectories ?? []) {
      const tp = trajDoc?.properties ?? trajDoc;
      const tid = trajDoc?.ref?.id ?? tp?.trajectoryId ?? '';
      if (!tp || !tid || currentTrajectoryIds.has(tid)) continue;
      const tDigest = typeof tp.datasetSourceDigest === 'string' ? tp.datasetSourceDigest.trim().toLowerCase() : '';
      const matchesTraj = tDigest === normSourceDigest || (Boolean(datasetFamily) && tp.datasetFamily === datasetFamily);
      if (!matchesTraj) continue;
      const tCompMs = Date.parse(tp.completedAt ?? '');
      const tKnownMs = Date.parse(tp.knownAt ?? '');
      const earliestObsMs = Math.min(
        Number.isFinite(tCompMs) ? tCompMs : Number.POSITIVE_INFINITY,
        Number.isFinite(tKnownMs) ? tKnownMs : Number.POSITIVE_INFINITY,
      );
      if (earliestObsMs > candKnownMs) continue;
      const tfMs = Date.parse(tp.evalLabelRangeFrom ?? '');
      const ttMs = Date.parse(tp.evalLabelRangeTo ?? '');
      if (!Number.isFinite(tfMs) || !Number.isFinite(ttMs)) continue;
      const tEffEndMs = ttMs + (Number(tp.evalLabelHorizonHours ?? horizonHours) * 3600_000);
      const tPurgeMs = Math.max(P4_MIN_PURGE_HOURS, Number(tp.evalPurgeHours ?? purgeHours)) * 3600_000;
      if (intervalsOverlapWithPurgeP4(evalStartMs, evalEffectiveEndMs, evalPurgeMs, tfMs, tEffEndMs, tPurgeMs)) {
        overlaps.push({
          source: 'prior_research_trajectory_reuse',
          refId: tid,
          rangeFrom: tp.evalLabelRangeFrom,
          rangeTo: tp.evalLabelRangeTo,
        });
      }
    }

    for (const effDoc of allEfficiencies ?? []) {
      const ep = effDoc?.properties ?? effDoc;
      const eid = effDoc?.ref?.id ?? ep?.efficiencyId ?? '';
      if (!ep || !eid || currentEfficiencyIds.has(eid)) continue;
      const eDigest = typeof ep.datasetSourceDigest === 'string' ? ep.datasetSourceDigest.trim().toLowerCase() : '';
      const matchesEff = eDigest === normSourceDigest || (Boolean(datasetFamily) && ep.datasetFamily === datasetFamily);
      if (!matchesEff) continue;
      const eEvalMs = Date.parse(ep.evaluatedAt ?? '');
      const eKnownMs = Date.parse(ep.knownAt ?? '');
      const earliestObsMs = Math.min(
        Number.isFinite(eEvalMs) ? eEvalMs : Number.POSITIVE_INFINITY,
        Number.isFinite(eKnownMs) ? eKnownMs : Number.POSITIVE_INFINITY,
      );
      if (earliestObsMs > candKnownMs) continue;
      const efMs = Date.parse(ep.evalCoverageFrom ?? '');
      const etMs = Date.parse(ep.evalCoverageTo ?? '');
      if (!Number.isFinite(efMs) || !Number.isFinite(etMs)) continue;
      const eEffEndMs = etMs + (Number(ep.evalLabelHorizonHours ?? horizonHours) * 3600_000);
      const ePurgeMs = Math.max(P4_MIN_PURGE_HOURS, Number(ep.evalPurgeHours ?? purgeHours)) * 3600_000;
      if (intervalsOverlapWithPurgeP4(evalStartMs, evalEffectiveEndMs, evalPurgeMs, efMs, eEffEndMs, ePurgeMs)) {
        overlaps.push({
          source: 'prior_research_efficiency_reuse',
          refId: eid,
          rangeFrom: ep.evalCoverageFrom,
          rangeTo: ep.evalCoverageTo,
        });
      }
    }
  }

  if (overlaps.length > 0) {
    return {
      ok: false,
      reason: 'eval_window_overlaps_prior_or_feedback_lineage',
      overlaps,
      futureKnowledgeLeaks,
    };
  }
  if (futureKnowledgeLeaks.length > 0) {
    return {
      ok: false,
      reason: 'future_knowledge_leak_in_candidate_lineage',
      overlaps,
      futureKnowledgeLeaks,
    };
  }
  return {
    ok: true,
    reason: null,
    overlaps: [],
    futureKnowledgeLeaks: [],
  };
}

export function validateP4OverlapAuditJson(raw, {
  verdict,
  expectedDatasetSourceDigest,
  expectedPurgeHours = P4_MIN_PURGE_HOURS,
} = {}) {
  if (typeof raw !== 'string' || raw.length < 2 || raw.length > 65536) {
    return { ok: false, reason: 'invalid_overlap_audit_json' };
  }
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { ok: false, reason: 'malformed_overlap_audit_json' };
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return { ok: false, reason: 'overlap_audit_must_be_object' };
  }
  if (verdict === 'adopt') {
    if (parsed.nonOverlapping !== true) {
      return { ok: false, reason: 'overlap_audit_nonOverlapping_must_be_true' };
    }
    if (parsed.causalityVerified !== true) {
      return { ok: false, reason: 'overlap_audit_causalityVerified_must_be_true' };
    }
    const purgeVal = Number(parsed.purgeHoursVerified);
    if (
      typeof parsed.purgeHoursVerified !== 'number'
      || !Number.isFinite(purgeVal)
      || purgeVal < P4_MIN_PURGE_HOURS
      || (Number.isFinite(expectedPurgeHours) && purgeVal > expectedPurgeHours)
    ) {
      return { ok: false, reason: 'overlap_audit_invalid_purgeHoursVerified' };
    }
    if (!Array.isArray(parsed.overlaps) || parsed.overlaps.length !== 0) {
      return { ok: false, reason: 'overlap_audit_overlaps_must_be_empty_array' };
    }
    if (!Array.isArray(parsed.futureKnowledgeLeaks) || parsed.futureKnowledgeLeaks.length !== 0) {
      return { ok: false, reason: 'overlap_audit_futureKnowledgeLeaks_must_be_empty_array' };
    }
    const normDigest = typeof parsed.datasetSourceDigest === 'string'
      ? parsed.datasetSourceDigest.trim().toLowerCase()
      : '';
    if (!expectedDatasetSourceDigest || normDigest !== String(expectedDatasetSourceDigest).trim().toLowerCase()) {
      return { ok: false, reason: 'overlap_audit_datasetSourceDigest_mismatch' };
    }
  }
  return {
    ok: true,
    value: parsed,
    canonicalJson: canonicalJsonBoundary(parsed),
  };
}

export function evaluateP4AdoptionThresholds(baselineEff, candidateEff, thresholds = P4_ADOPTION_THRESHOLDS) {
  const bp = baselineEff?.properties ?? baselineEff;
  const cp = candidateEff?.properties ?? candidateEff;
  const failures = [];
  if (!bp || !cp) {
    return { ok: false, failures: ['missing_efficiency_records'] };
  }
  const baseNet = Number(bp.meanNetReturnBps);
  const candNet = Number(cp.meanNetReturnBps);
  const baseOrtho = Number(bp.meanOrthogonalizedIncrementalNetBps);
  const candOrtho = Number(cp.meanOrthogonalizedIncrementalNetBps);
  const baseRepFail = Number(bp.repeatedFailureRate);
  const candRepFail = Number(cp.repeatedFailureRate);
  const baseYield = Number(bp.validYieldPerTrial);
  const candYield = Number(cp.validYieldPerTrial);
  const baseWall = Number(bp.totalWallClockSeconds);
  const candWall = Number(cp.totalWallClockSeconds);
  const candTrials = Number(cp.totalTrialsExecuted);
  const candSeeds = Number(cp.seedCount);

  if (![baseNet, candNet, baseOrtho, candOrtho, baseRepFail, candRepFail, baseYield, candYield, baseWall, candWall, candTrials, candSeeds].every((n) => Number.isFinite(n))) {
    return { ok: false, failures: ['non_finite_efficiency_metrics'] };
  }
  if (candSeeds < 1 || candTrials < candSeeds) {
    failures.push(`insufficient_executed_trials:${candTrials}<${candSeeds}`);
  }
  if (!(candYield > 0)) {
    failures.push(`candidate_valid_yield_non_positive:${candYield}`);
  }
  if (!(candNet > thresholds.minAbsoluteNetReturnBps)) {
    failures.push(`candidate_net_return_non_positive:${candNet}`);
  }
  if (candNet < (baseNet + thresholds.minNetLiftBps - 1e-9)) {
    failures.push(`insufficient_net_lift_bps:${roundP4(candNet - baseNet, 4)}<${thresholds.minNetLiftBps}`);
  }
  if (candOrtho < (baseOrtho - 1e-9)) {
    failures.push(`orthogonalized_incremental_net_regressed:${candOrtho}<${baseOrtho}`);
  }
  if (candRepFail > (baseRepFail + 1e-9)) {
    failures.push(`repeated_failure_rate_regressed:${candRepFail}>${baseRepFail}`);
  }
  const repFailReduction = baseRepFail - candRepFail;
  const yieldLift = candYield - baseYield;
  if (
    repFailReduction < (thresholds.minRepeatedFailureReductionAbs - 1e-9)
    && yieldLift < (thresholds.minValidYieldLiftFallback - 1e-9)
  ) {
    failures.push(`insufficient_efficiency_improvement:repFailReduction=${roundP4(repFailReduction, 4)},yieldLift=${roundP4(yieldLift, 4)}`);
  }
  if (baseWall > 0) {
    const wallRatio = candWall / baseWall;
    if (wallRatio > (thresholds.maxWallClockRatio + 1e-9)) {
      failures.push(`wall_clock_ratio_exceeded:${roundP4(wallRatio, 4)}>${thresholds.maxWallClockRatio}`);
    }
  }
  return {
    ok: failures.length === 0,
    failures,
  };
}
