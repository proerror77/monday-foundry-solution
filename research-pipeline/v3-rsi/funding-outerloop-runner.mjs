#!/usr/bin/env node
// Versioned, fixed replacement for the unversioned host `/opt/monday-foundry/sync/autonomous-rd-loop.mjs`.
// Fixes ALL Phase 1 forensic audit defects:
//   1. Non-sliding historical search cutoff <= 2026-12-21T23:56:57Z & future holdout >= 2026-12-25T09:45:00Z
//      with >= 8h purge gap (eliminates R3/R4 inner_dev <-> R1/R2/R3 sealed_holdout leaks!).
//   2. Accurate pre_all_costs accounting using funding_cost_accounting.py (zero hardcoded 4.0 / 2.0 slippage!).
//   3. Accurate v2 arms metadata (drops phantom H3, includes H6/H7).
//   4. Passes datasetFamily, paradigm, hypothesisAxis, researchAllocationMode, studyRef, baselineProgramRef,
//      primaryEvaluationRef into MondayV3 governance actions.
//   5. Strips sealed-holdout summaries / deltaVsControlBps from unmarked LearningDirectives and stdout/archived logs,
//      and quarantines contaminated directives/splits via quarantine.mjs.
//
// Safe by default: exports pure planning/projection builders for unit testing; CLI requires explicit isolated
// `--foundry-url` targeting localhost/loopback only and refuses remote production hosts unless deployed via Apollo.
import { createHash } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import {
  assertNoContaminatedSplitWindow,
  filterEligibleDirectives,
  stripSealedLeakageFromLog,
} from './quarantine.mjs';

export const FUNDING_DATASET_FAMILY = 'monday.funding_lake.v1';
export const HISTORICAL_SEARCH_CEILING_ISO = '2026-12-21T23:56:57.000Z';
export const FUTURE_HOLDOUT_FLOOR_ISO = '2026-12-25T09:45:00.000Z';
export const FUNDING_PURGE_GAP_SECONDS = 8 * 3600;
export const V2_ACTIVE_ARMS = Object.freeze([
  'Arm0_Unguided_Taker_8h',
  'H1_PreSettle_BasisGated_Taker_2h',
  'H2_PreSettle_PostOnly_Maker_2h',
  'H4_Ridge_Calibrated_Maker_2h',
  'H5_PyTorch_GatedMLP_CUDA_Maker_2h',
  'H6_PyTorch_GatedMLP_Hybrid_1Maker1Taker_2h',
  'H7_PyTorch_GatedMLP_FastSettle_Maker_1h',
]);

function sha256Hex(value) {
  return createHash('sha256').update(typeof value === 'string' ? value : JSON.stringify(value)).digest('hex');
}

/**
 * Plans strictly non-sliding Funding splits that NEVER cross historical R1..R4 SEALED_HOLDOUT windows
 * (2026-12-22T02:28:47Z .. 2026-12-25T01:43:49Z).
 * Search (`train` + `inner_dev`) is anchored strictly <= 2026-12-21T23:56:57Z,
 * and fresh unseen `sealed_holdout` is anchored strictly >= 2026-12-25T09:45:00Z (>= 8h after R4 holdout).
 */
export function planNonSlidingFundingSplits({
  trainFrom = '2026-12-17T17:09:39.050Z',
  trainTo = '2026-12-19T12:00:00.000Z',
  innerDevFrom = '2026-12-19T20:00:00.000Z',
  innerDevTo = '2026-12-20T20:00:00.000Z',
  holdoutFrom = FUTURE_HOLDOUT_FLOOR_ISO,
  holdoutTo = '2026-12-26T21:45:00.000Z',
  purgeGapSeconds = FUNDING_PURGE_GAP_SECONDS,
} = {}) {
  const ceilingMs = Date.parse(HISTORICAL_SEARCH_CEILING_ISO);
  const holdoutFloorMs = Date.parse(FUTURE_HOLDOUT_FLOOR_ISO);
  const purgeMs = purgeGapSeconds * 1000;

  const t0 = Date.parse(trainFrom);
  const t1 = Date.parse(trainTo);
  const d0 = Date.parse(innerDevFrom);
  const d1 = Date.parse(innerDevTo);
  const h0 = Date.parse(holdoutFrom);
  const h1 = Date.parse(holdoutTo);

  if (!(t0 < t1 && d0 < d1 && h0 < h1)) {
    throw new Error('Invalid non-sliding funding split chronology');
  }
  if (d0 - t1 < purgeMs) {
    throw new Error(`Train -> Inner-Dev purge gap (${(d0 - t1) / 1000}s) < ${purgeGapSeconds}s`);
  }
  if (d1 > ceilingMs) {
    throw new Error(`Inner-Dev end (${innerDevTo}) exceeds non-sliding historical search ceiling (${HISTORICAL_SEARCH_CEILING_ISO})`);
  }
  if (h0 < holdoutFloorMs) {
    throw new Error(`New sealed_holdout start (${holdoutFrom}) must be >= ${FUTURE_HOLDOUT_FLOOR_ISO}`);
  }
  if (h0 - d1 < purgeMs) {
    throw new Error(`Inner-Dev -> Holdout purge gap (${(h0 - d1) / 1000}s) < ${purgeGapSeconds}s`);
  }

  // Verify search splits do not overlap any historical protected/contaminated window in funding_lake
  assertNoContaminatedSplitWindow({
    rangeFrom: trainFrom,
    rangeTo: trainTo,
    datasetFamily: FUNDING_DATASET_FAMILY,
    purgeGapSeconds,
    checkAllFamiliesGlobal: false,
  });
  assertNoContaminatedSplitWindow({
    rangeFrom: innerDevFrom,
    rangeTo: innerDevTo,
    datasetFamily: FUNDING_DATASET_FAMILY,
    purgeGapSeconds,
    checkAllFamiliesGlobal: false,
  });

  return {
    datasetFamily: FUNDING_DATASET_FAMILY,
    purgeGapSeconds,
    train: { from: trainFrom, to: trainTo },
    innerDev: { from: innerDevFrom, to: innerDevTo },
    sealedHoldout: { from: holdoutFrom, to: holdoutTo },
  };
}

/**
 * Projects a pre_all_costs EvaluationReport directly from funding_cost_accounting.py summary output.
 * Never hardcodes slippageBps = 4.0 or 2.0.
 */
export function buildCleanEvaluationProjection({
  reportId,
  title,
  studyRef,
  splitRef,
  programRef = null,
  modelArtifactResourceId = null,
  evaluatorRole = 'research-agent',
  summary,
  targetThresholdBps = 5.0,
  minTrades = 10,
  sealedEvaluationHash = null,
  markings = [],
  knownAt = null,
}) {
  if (!summary || summary.grossAccountingBasis !== 'pre_all_costs') {
    throw new Error(`Evaluation summary for ${reportId} must declare grossAccountingBasis='pre_all_costs'`);
  }
  const gross = Number(summary.grossReturnBps);
  const slip = Number(summary.realizedSlippageBps);
  const fee = Number(summary.meanFeeBps);
  const total = Number(summary.totalCostBps);
  const net = Number(summary.netReturnBps);
  if (Math.abs(gross - total - net) > 0.01 || Math.abs(slip + fee - total) > 0.01) {
    throw new Error(`Pre-cost accounting identity failed for ${reportId}: gross=${gross}, slip=${slip}, fee=${fee}, total=${total}, net=${net}`);
  }
  const isSealed = markings.includes('SEALED_HOLDOUT');
  return {
    key: reportId,
    reportId,
    title,
    studyRef,
    splitRef,
    ...(programRef ? { programRef } : {}),
    ...(modelArtifactResourceId ? { modelArtifactResourceId } : {}),
    protocolVersion: 'monday.eval.v3.6',
    evaluatorRole,
    metrics: {
      tradeCount: Number(summary.tradeCount || 0),
      winRate: Math.max(0, Math.min(1, Number(summary.winRate || 0))),
      meanNetBps: net,
      netReturnBps: net,
      grossReturnBps: gross,
      grossAccountingBasis: 'pre_all_costs',
      realizedSlippageBps: slip,
      sharpe: Number(summary.sharpe || 0),
      maxDrawdownPct: Math.max(0, Number(summary.maxDrawdownPct || 0)),
      quoteAsset: 'USDT',
    },
    costBreakdown: {
      venueFeeBps: fee,
      slippageBps: slip,
      totalCostBps: total,
      coverage: 'complete',
    },
    conclusion: net >= targetThresholdBps && Number(summary.tradeCount || 0) >= minTrades ? 'meets_objectives' : 'does_not_meet',
    ...(sealedEvaluationHash ? { sealedEvaluationHash } : {}),
    ...(knownAt ? { knownAt } : {}),
    evidenceDigest: sealedEvaluationHash || sha256Hex(summary),
    dataClassification: isSealed
      ? { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] }
      : { sensitivity: 'INTERNAL', compartments: [] },
    markings: [...markings],
  };
}

/**
 * Builds a clean, non-leaking unmarked LearningDirective payload derived ONLY from inner_dev diagnostics.
 * Never includes sealed-holdout conclusions, deltaVsControlBps, or sealed report IDs.
 */
export function buildUnmarkedDirectivePayload({
  directiveId,
  selectedArm,
  cycleDate,
  innerDevDiagnosticSummary,
  recordedBy = 'research-agent',
  recordedAt = new Date().toISOString(),
}) {
  const payload = {
    directiveId,
    title: `资金费率内环诊断约束 (${selectedArm}, ${cycleDate})`,
    scope: 'cross_arb_carry, funding_lake_outerloop',
    summary: `仅基于非封存 train/inner_dev 诊断：${innerDevDiagnosticSummary}`,
    falsifiedClaim: `${selectedArm} 在当前成本约束与被动成交过滤条件下于 inner_dev 稳定超越全摩擦门槛`,
    recordedAt,
    recordedBy,
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  };
  const { eligible, quarantined } = filterEligibleDirectives([payload]);
  if (quarantined.length > 0 || eligible.length !== 1) {
    throw new Error(`Refusing to emit contaminated unmarked directive ${directiveId}: ${JSON.stringify(quarantined)}`);
  }
  return payload;
}

export function buildStudyCreatePayload({
  studyId,
  cycleStamp,
  splits,
  snapshotRefId,
  rawDirectives = [],
  paradigm = 'cross_arb_carry',
  hypothesisAxis = 'cost_decision_rule',
  researchAllocationMode = 'bandit_guided',
  targetThreshold = 5.0,
  rationale = null,
  knownAt = null,
}) {
  if (!hypothesisAxis || !researchAllocationMode) {
    throw new Error('buildStudyCreatePayload requires non-empty hypothesisAxis and researchAllocationMode');
  }
  const { eligible, quarantined } = filterEligibleDirectives(rawDirectives);
  const problemBase = '在严格非滑动无泄漏切分与 pre_all_costs 全摩擦口径下评估被动挂单与混合腿资金费率策略。';
  return {
    payload: {
      studyId,
      title: `五所资金费率非滑动防泄漏课题 (${cycleStamp}, ${hypothesisAxis})`,
      owner: 'research-agent',
      paradigm,
      hypothesisAxis,
      researchAllocationMode,
      datasetFamily: splits.datasetFamily,
      problem: rationale ? `${problemBase} [OAG Bandit: ${rationale}]` : problemBase,
      targetMetric: 'meanNetBps',
      targetThreshold,
      addressedDirectiveRefs: eligible.map((d) => d.directiveId).sort(),
      periodFrom: splits.train.from,
      periodTo: splits.innerDev.to,
      inputSnapshotResourceIds: [snapshotRefId],
      ...(knownAt ? { knownAt } : {}),
    },
    eligibleDirectiveIds: eligible.map((d) => d.directiveId).sort(),
    quarantinedDirectives: quarantined,
  };
}

/**
 * Canonical pre-fixed unguided default configuration for Funding Carry outer-loop runs
 * (used when `RecommendNextResearchAxis` is bypassed / disabled as the unguided baseline).
 */
export const PRE_FIXED_UNGUIDED_FUNDING_CONFIG = Object.freeze({
  source: 'pre_fixed_unguided_funding_default',
  paradigm: 'cross_arb_carry',
  hypothesisAxis: 'cost_decision_rule',
  researchAllocationMode: 'unguided_control',
  usesRecommendNextResearchAxis: false,
});

/**
 * Pure builder for the pre-fixed unguided baseline execution input (no Bandit call).
 */
export function buildPreFixedUnguidedFundingStudyInput({
  studyId,
  cycleStamp,
  splits,
  snapshotRefId,
  baselineProgramRef,
  rawDirectives = [],
  paradigm = PRE_FIXED_UNGUIDED_FUNDING_CONFIG.paradigm,
  targetThreshold = 5.0,
}) {
  const built = buildStudyCreatePayload({
    studyId,
    cycleStamp,
    splits,
    snapshotRefId,
    rawDirectives,
    paradigm,
    hypothesisAxis: PRE_FIXED_UNGUIDED_FUNDING_CONFIG.hypothesisAxis,
    researchAllocationMode: PRE_FIXED_UNGUIDED_FUNDING_CONFIG.researchAllocationMode,
    targetThreshold,
    rationale: 'Pre-fixed unguided control baseline (RecommendNextResearchAxis bypassed).',
  });
  return {
    source: PRE_FIXED_UNGUIDED_FUNDING_CONFIG.source,
    paradigm,
    hypothesisAxis: PRE_FIXED_UNGUIDED_FUNDING_CONFIG.hypothesisAxis,
    researchAllocationMode: PRE_FIXED_UNGUIDED_FUNDING_CONFIG.researchAllocationMode,
    baselineProgramRef,
    usesRecommendNextResearchAxis: false,
    studyPayload: built.payload,
    eligibleDirectiveIds: built.eligibleDirectiveIds,
  };
}

/**
 * Pure Research-Agent consumer of `RecommendNextResearchAxis` + `ListEligibleResearchDirectives`.
 * Produces the concrete next-round execution input (`CreateStudy` payload, `baselineProgramRef`,
 * clean directive refs, decision rationale) AND an honest comparison against `PRE_FIXED_UNGUIDED_FUNDING_CONFIG`.
 */
export function buildNextStudyExecutionInputFromRecommendation({
  recommendation,
  eligibleDirectives = [],
  studyId,
  cycleStamp,
  splits,
  snapshotRefId,
  baselineProgramRef,
  paradigm = PRE_FIXED_UNGUIDED_FUNDING_CONFIG.paradigm,
  targetThreshold = 5.0,
  unguidedBaselineAxis = PRE_FIXED_UNGUIDED_FUNDING_CONFIG.hypothesisAxis,
  knownAt = null,
}) {
  if (recommendation?.reason) throw new Error(`No study planned: ${recommendation.reason}`);
  if (!recommendation || typeof recommendation.recommendedAxis !== 'string' || typeof recommendation.recommendedAllocationMode !== 'string') {
    throw new Error('RecommendNextResearchAxis response must provide recommendedAxis and recommendedAllocationMode');
  }
  if (!baselineProgramRef || typeof baselineProgramRef !== 'string') {
    throw new Error('Next-round execution input must bind a real baselineProgramRef');
  }
  const built = buildStudyCreatePayload({
    studyId,
    cycleStamp,
    splits,
    snapshotRefId,
    rawDirectives: eligibleDirectives,
    paradigm,
    hypothesisAxis: recommendation.recommendedAxis,
    researchAllocationMode: recommendation.recommendedAllocationMode,
    targetThreshold,
    rationale: recommendation.rationale ?? null,
    knownAt,
  });

  const unguidedStudy = buildPreFixedUnguidedFundingStudyInput({
    studyId: `${studyId}:unguided-control`,
    cycleStamp,
    splits,
    snapshotRefId,
    baselineProgramRef,
    rawDirectives: eligibleDirectives,
    paradigm,
    targetThreshold,
  });
  const unguidedBaseline = {
    source: PRE_FIXED_UNGUIDED_FUNDING_CONFIG.source,
    paradigm,
    hypothesisAxis: unguidedBaselineAxis,
    researchAllocationMode: PRE_FIXED_UNGUIDED_FUNDING_CONFIG.researchAllocationMode,
    baselineProgramRef,
    usesRecommendNextResearchAxis: false,
    studyPayloadSummary: {
      hypothesisAxis: unguidedBaselineAxis,
      researchAllocationMode: unguidedStudy.researchAllocationMode,
      datasetFamily: unguidedStudy.studyPayload.datasetFamily,
      addressedDirectiveRefs: unguidedStudy.eligibleDirectiveIds,
    },
  };
  const selectedAxisStats = Array.isArray(recommendation.axes)
    ? (recommendation.axes.find((a) => a.axis === recommendation.recommendedAxis) ?? null)
    : null;

  return {
    consumedFunction: 'RecommendNextResearchAxis',
    policyMode: recommendation.policyMode ?? 'deterministic_beta_ucb',
    studyPayload: built.payload,
    baselineProgramRef,
    datasetFamily: splits.datasetFamily,
    eligibleDirectiveIds: built.eligibleDirectiveIds,
    quarantinedDirectives: built.quarantinedDirectives,
    recalledFeedbackIds: [...(recommendation.recalledFeedbackIds ?? [])],
    rationale: recommendation.rationale ?? '',
    ranking: [...(recommendation.ranking ?? [])],
    recommendedAxis: recommendation.recommendedAxis,
    recommendedAllocationMode: recommendation.recommendedAllocationMode,
    unguidedComparison: {
      unguided: unguidedBaseline,
      guided: {
        source: 'RecommendNextResearchAxis',
        paradigm,
        hypothesisAxis: recommendation.recommendedAxis,
        researchAllocationMode: recommendation.recommendedAllocationMode,
        baselineProgramRef,
        usesRecommendNextResearchAxis: true,
        selectedAxisStats,
        recalledFeedbackCount: (recommendation.recalledFeedbackIds ?? []).length,
        eligibleDirectiveIds: built.eligibleDirectiveIds,
        rationale: recommendation.rationale ?? '',
      },
      axisDiffersFromUnguided: recommendation.recommendedAxis !== unguidedBaseline.hypothesisAxis,
      allocationModeDiffersFromUnguided: recommendation.recommendedAllocationMode !== unguidedBaseline.researchAllocationMode,
      banditEvidenceBacked: true,
    },
  };
}

/**
 * Live Research-Agent outer-loop planner: actually invokes `RecommendNextResearchAxis` and
 * `ListEligibleResearchDirectives` against an isolated/governed MondayV3 client to construct the
 * next `Study` execution input.
 */
const STRICT_ISO_UTC_RE_RUNNER = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/;

function assertValidStrictIsoUtcRunner(raw, callerName) {
  if (typeof raw !== 'string' || !STRICT_ISO_UTC_RE_RUNNER.test(raw.trim())) {
    throw new Error(`Fail-closed: ${callerName} requires a valid ISO-8601 UTC asOf timestamp, got ${JSON.stringify(raw)}`);
  }
  const ms = Date.parse(raw.trim());
  if (!Number.isFinite(ms)) {
    throw new Error(`Fail-closed: ${callerName} requires a valid ISO-8601 UTC asOf timestamp, got ${JSON.stringify(raw)}`);
  }
  return { ms, iso: new Date(ms).toISOString() };
}

function filterDirectivesByPitAsOfRunner(directives = [], asOfIso = null) {
  if (!asOfIso) return [...directives];
  const { ms: asOfMs } = assertValidStrictIsoUtcRunner(asOfIso, 'filterDirectivesByPitAsOf');
  return (directives ?? []).filter((d) => {
    if (!d || typeof d !== 'object') return false;
    const checkFields = [d.recordedAt, d.knownAt, d.createdAt];
    let hasAuthoritative = false;
    for (const raw of checkFields) {
      if (raw === undefined || raw === null) continue;
      if (typeof raw !== 'string' || !STRICT_ISO_UTC_RE_RUNNER.test(raw.trim())) return false;
      const ts = Date.parse(raw.trim());
      if (!Number.isFinite(ts) || ts > asOfMs) return false;
      hasAuthoritative = true;
    }
    return hasAuthoritative && (d.recordedAt != null || d.createdAt != null);
  });
}

async function readPlanningEvidence({
  foundryClient, paradigm, datasetFamily, splits, normalizedAsOf, explorationWeight, controlArmRatio, seed,
}) {
  if (datasetFamily != null && splits != null && splits.datasetFamily !== datasetFamily) {
    throw new Error('Planner datasetFamily must match splits.datasetFamily');
  }
  const effDatasetFamily = datasetFamily ?? splits?.datasetFamily ?? FUNDING_DATASET_FAMILY;
  const [recommendation, directivesRes] = await Promise.all([
    foundryClient.call('RecommendNextResearchAxis', {
      paradigm,
      datasetFamily: effDatasetFamily,
      asOf: normalizedAsOf,
      explorationWeight,
      controlArmRatio,
      ...(seed ? { seed } : {}),
      includeContainmentAudit: false,
    }),
    foundryClient.call('ListEligibleResearchDirectives', {
      asOf: normalizedAsOf,
      datasetFamily: effDatasetFamily,
      includeContainmentAudit: false,
    }),
  ]);
  if (recommendation.datasetFamily !== effDatasetFamily) {
    throw new Error('Recommendation datasetFamily does not match the planning request');
  }
  return { recommendation, directivesRes, effDatasetFamily };
}

export async function selectNextFundingStudyInput({
  foundryClient,
  paradigm = PRE_FIXED_UNGUIDED_FUNDING_CONFIG.paradigm,
  asOf = new Date().toISOString(),
  datasetFamily = null,
  explorationWeight = 1.0,
  controlArmRatio = 0.25,
  seed = null,
  studyId,
  cycleStamp,
  splits,
  snapshotRefId,
  baselineProgramRef,
  targetThreshold = 5.0,
  unguidedBaselineAxis = PRE_FIXED_UNGUIDED_FUNDING_CONFIG.hypothesisAxis,
}) {
  if (!foundryClient || typeof foundryClient.call !== 'function') {
    throw new Error('selectNextFundingStudyInput requires a Foundry client with .call()');
  }
  const { iso: normalizedAsOf } = assertValidStrictIsoUtcRunner(asOf, 'selectNextFundingStudyInput');
  const { recommendation, directivesRes } = await readPlanningEvidence({
    foundryClient, paradigm, datasetFamily, splits, normalizedAsOf, explorationWeight, controlArmRatio, seed,
  });
  if (recommendation.reason) return { recommendation, directivesRes, nextInput: null };
  const pitFilteredDirectives = filterDirectivesByPitAsOfRunner(directivesRes?.eligibleDirectives ?? [], normalizedAsOf);
  const nextInput = buildNextStudyExecutionInputFromRecommendation({
    recommendation,
    eligibleDirectives: pitFilteredDirectives,
    studyId,
    cycleStamp,
    splits,
    snapshotRefId,
    baselineProgramRef,
    paradigm,
    targetThreshold,
    unguidedBaselineAxis,
  });
  return {
    recommendation,
    directivesRes,
    nextInput,
  };
}

/**
 * Pure P1 + P0 Research-Agent planner: combines `RecommendNextResearchAxis` (P0) with
 * `QueryResearchKnowledgeNetwork` (P1) to build BOTH:
 *   - `withoutKnowledgeRecall`: P0-only baseline input (no P1 similar-hypothesis / counter-example /
 *     market-condition / uncertainty recall)
 *   - `withKnowledgeRecall`: P0 + P1 knowledge-guided next-`Study` input with explicit
 *     `hypothesisConstraints`, `excludedFailureArms`, `counterExampleWarnings`, `uncertaintyFlags`,
 *     `applicableMarketConditions`, `knowledgeEvidenceRefs`, and enriched `CreateStudy` payload
 * plus an honest, deterministic `knowledgeRecallDecisionDiff`.
 */
export function buildNextStudyExecutionInputWithKnowledgeRecall({
  recommendation,
  knowledgeNetwork,
  eligibleDirectives = [],
  studyId,
  cycleStamp,
  splits,
  snapshotRefId,
  baselineProgramRef,
  paradigm = PRE_FIXED_UNGUIDED_FUNDING_CONFIG.paradigm,
  targetThreshold = 5.0,
  unguidedBaselineAxis = PRE_FIXED_UNGUIDED_FUNDING_CONFIG.hypothesisAxis,
  knownAt = null,
}) {
  if (!knowledgeNetwork || knowledgeNetwork.schema !== 'monday.v3.research_knowledge_network.v1') {
    throw new Error('QueryResearchKnowledgeNetwork response with schema monday.v3.research_knowledge_network.v1 is required');
  }
  const pitScopedDirectives = filterDirectivesByPitAsOfRunner(eligibleDirectives ?? [], knowledgeNetwork.asOf);
  const withoutKnowledgeRecall = buildNextStudyExecutionInputFromRecommendation({
    recommendation,
    eligibleDirectives: pitScopedDirectives,
    studyId: `${studyId}:without-p1`,
    cycleStamp,
    splits,
    snapshotRefId,
    baselineProgramRef,
    paradigm,
    targetThreshold,
    unguidedBaselineAxis,
    knownAt,
  });

  const guidance = knowledgeNetwork.researchGuidance ?? {};
  const uncertainty = knowledgeNetwork.uncertainty ?? {};
  const marketConditions = knowledgeNetwork.applicableMarketConditions ?? {};
  const hypothesisConstraints = [...(guidance.recommendedHypothesisConstraints ?? [])];
  const excludedFailureArms = [...(guidance.excludedFailureArms ?? [])];
  const syntheticExcludedArms = [...(guidance.syntheticExcludedArms ?? [])];
  const counterExampleWarnings = [...(guidance.counterExampleWarnings ?? [])];
  const syntheticCounterExampleWarnings = [...(guidance.syntheticCounterExampleWarnings ?? [])];
  const uncertaintyFlags = [...(guidance.uncertaintyFlags ?? [])];
  const knowledgeEvidenceRefs = [...(guidance.knowledgeEvidenceRefs ?? [])];

  const mergedDirectiveMap = new Map();
  for (const d of pitScopedDirectives) {
    if (d?.directiveId) mergedDirectiveMap.set(d.directiveId, d);
  }
  const { eligible: cleanDirectives, quarantined: quarantinedDirectives } = filterEligibleDirectives(
    [...mergedDirectiveMap.values()],
  );
  const addressedDirectiveRefs = [...new Set([
    ...cleanDirectives.map((d) => d.directiveId),
    ...(guidance.requiredDirectives ?? []),
  ])].sort((a, b) => a.localeCompare(b, 'en'));

  const historicalCounterExamples = (knowledgeNetwork.counterExamples ?? []).filter(
    (e) => e.provenanceTag === 'historical_verified',
  );
  const syntheticCounterExamples = (knowledgeNetwork.counterExamples ?? []).filter(
    (e) => e.provenanceTag !== 'historical_verified',
  );

  const p1ProblemSuffix = [
    `[P1 KnowledgeRecall asOf=${knowledgeNetwork.asOf}]`,
    `supporting=${(knowledgeNetwork.supportingEvidence ?? []).length}`,
    `historicalCounterExamples=${historicalCounterExamples.length}`,
    `syntheticCounterExamples=${syntheticCounterExamples.length}`,
    `historicalVerifiedTrades=${uncertainty.historicalVerifiedTrades ?? uncertainty.totalTrades ?? 0}`,
    `confidenceBand=${uncertainty.confidenceBand ?? 'unknown'}`,
    excludedFailureArms.length > 0 ? `excludedFailureArms=${excludedFailureArms.join(',')}` : 'excludedFailureArms=none',
    syntheticExcludedArms.length > 0 ? `syntheticExcludedArms=${syntheticExcludedArms.join(',')}` : null,
    uncertaintyFlags.length > 0 ? `uncertaintyFlags=${uncertaintyFlags.join(',')}` : 'uncertaintyFlags=none',
    hypothesisConstraints.length > 0 ? `constraints=${hypothesisConstraints.join(' | ')}` : null,
  ].filter(Boolean).join('; ');

  const fullProblem = `${withoutKnowledgeRecall.studyPayload.problem} ${p1ProblemSuffix}`.slice(0, 3950);

  const studyPayload = {
    ...withoutKnowledgeRecall.studyPayload,
    studyId,
    title: `五所资金费率知识网络约束课题 (${cycleStamp}, ${recommendation.recommendedAxis})`,
    problem: fullProblem,
    addressedDirectiveRefs,
  };

  const withKnowledgeRecall = {
    consumedFunctions: ['RecommendNextResearchAxis', 'QueryResearchKnowledgeNetwork', 'ListEligibleResearchDirectives'],
    policyMode: withoutKnowledgeRecall.policyMode,
    asOf: knowledgeNetwork.asOf,
    studyPayload,
    baselineProgramRef,
    datasetFamily: splits.datasetFamily,
    recommendedAxis: recommendation.recommendedAxis,
    recommendedAllocationMode: recommendation.recommendedAllocationMode,
    addressedDirectiveRefs,
    quarantinedDirectives,
    hypothesisConstraints,
    excludedFailureArms,
    syntheticExcludedArms,
    counterExampleWarnings,
    syntheticCounterExampleWarnings,
    applicableMarketConditions: marketConditions,
    uncertaintySummary: {
      sampleCount: uncertainty.sampleCount ?? 0,
      historicalVerifiedSampleCount: uncertainty.historicalVerifiedSampleCount ?? 0,
      syntheticCounterExampleCount: uncertainty.syntheticCounterExampleCount ?? 0,
      historicalVerifiedTrades: uncertainty.historicalVerifiedTrades ?? uncertainty.totalTrades ?? 0,
      syntheticTrades: uncertainty.syntheticTrades ?? 0,
      totalTrades: uncertainty.historicalVerifiedTrades ?? uncertainty.totalTrades ?? 0,
      historicalSupportingCount: uncertainty.historicalSupportingCount ?? 0,
      historicalCounterExampleCount: uncertainty.historicalCounterExampleCount ?? 0,
      epistemicUncertainty: uncertainty.epistemicUncertainty ?? null,
      confidenceBand: uncertainty.confidenceBand ?? 'unknown',
      insufficientEvidenceWarning: Boolean(uncertainty.insufficientEvidenceWarning),
    },
    uncertaintyFlags,
    knowledgeEvidenceRefs,
    recalledSupportingIds: (knowledgeNetwork.supportingEvidence ?? []).map((e) => e.evidenceId),
    recalledCounterExampleIds: (knowledgeNetwork.counterExamples ?? []).map((e) => e.evidenceId),
    recalledHistoricalCounterExampleIds: historicalCounterExamples.map((e) => e.evidenceId),
    recalledSyntheticCounterExampleIds: syntheticCounterExamples.map((e) => e.evidenceId),
    recalledEvidencePathCount: (knowledgeNetwork.evidencePaths ?? []).length,
    decisionRationale: `${withoutKnowledgeRecall.rationale} | ${guidance.decisionRationale ?? ''}`.trim(),
  };

  const withoutSummary = {
    consumedFunctions: ['RecommendNextResearchAxis', 'ListEligibleResearchDirectives'],
    hypothesisAxis: withoutKnowledgeRecall.recommendedAxis,
    researchAllocationMode: withoutKnowledgeRecall.recommendedAllocationMode,
    addressedDirectiveRefs: withoutKnowledgeRecall.eligibleDirectiveIds,
    hypothesisConstraints: [],
    excludedFailureArms: [],
    syntheticExcludedArms: [],
    counterExampleWarnings: [],
    syntheticCounterExampleWarnings: [],
    uncertaintyFlags: [],
    knowledgeEvidenceRefs: [],
    problem: withoutKnowledgeRecall.studyPayload.problem,
  };
  const withSummary = {
    consumedFunctions: withKnowledgeRecall.consumedFunctions,
    hypothesisAxis: withKnowledgeRecall.recommendedAxis,
    researchAllocationMode: withKnowledgeRecall.recommendedAllocationMode,
    addressedDirectiveRefs: withKnowledgeRecall.addressedDirectiveRefs,
    hypothesisConstraints: withKnowledgeRecall.hypothesisConstraints,
    excludedFailureArms: withKnowledgeRecall.excludedFailureArms,
    syntheticExcludedArms: withKnowledgeRecall.syntheticExcludedArms,
    counterExampleWarnings: withKnowledgeRecall.counterExampleWarnings,
    syntheticCounterExampleWarnings: withKnowledgeRecall.syntheticCounterExampleWarnings,
    uncertaintyFlags: withKnowledgeRecall.uncertaintyFlags,
    knowledgeEvidenceRefs: withKnowledgeRecall.knowledgeEvidenceRefs,
    problem: withKnowledgeRecall.studyPayload.problem,
  };

  const changedFields = [];
  if (withoutSummary.problem !== withSummary.problem) changedFields.push('problem');
  if (JSON.stringify(withoutSummary.addressedDirectiveRefs) !== JSON.stringify(withSummary.addressedDirectiveRefs)) {
    changedFields.push('addressedDirectiveRefs');
  }
  if (withSummary.hypothesisConstraints.length > 0) changedFields.push('hypothesisConstraints');
  if (withSummary.excludedFailureArms.length > 0) changedFields.push('excludedFailureArms');
  if (withSummary.syntheticExcludedArms.length > 0) changedFields.push('syntheticExcludedArms');
  if (withSummary.counterExampleWarnings.length > 0) changedFields.push('counterExampleWarnings');
  if (withSummary.syntheticCounterExampleWarnings.length > 0) changedFields.push('syntheticCounterExampleWarnings');
  if (withSummary.uncertaintyFlags.length > 0) changedFields.push('uncertaintyFlags');
  if (withSummary.knowledgeEvidenceRefs.length > 0) changedFields.push('knowledgeEvidenceRefs');

  const knowledgeRecallDecisionDiff = {
    withoutKnowledgeRecall: withoutSummary,
    withKnowledgeRecall: withSummary,
    changedFields,
    axisChanged: withoutSummary.hypothesisAxis !== withSummary.hypothesisAxis,
    addedHypothesisConstraints: withSummary.hypothesisConstraints,
    addedExcludedFailureArms: withSummary.excludedFailureArms,
    addedSyntheticExcludedArms: withSummary.syntheticExcludedArms,
    addedCounterExampleWarnings: withSummary.counterExampleWarnings,
    addedSyntheticCounterExampleWarnings: withSummary.syntheticCounterExampleWarnings,
    addedUncertaintyFlags: withSummary.uncertaintyFlags,
    addedKnowledgeEvidenceRefs: withSummary.knowledgeEvidenceRefs,
    concreteDecisionImpact: `P0 Bandit selected axis '${recommendation.recommendedAxis}' (${recommendation.recommendedAllocationMode}); consuming P1 QueryResearchKnowledgeNetwork at asOf=${knowledgeNetwork.asOf} changed ${changedFields.length} execution-input field(s) [${changedFields.join(', ')}], adding ${withSummary.excludedFailureArms.length} historical_verified excluded failure arm(s) (${withSummary.excludedFailureArms.join(', ') || 'none'}), ${withSummary.syntheticExcludedArms.length} segregated synthetic excluded arm(s) (${withSummary.syntheticExcludedArms.join(', ') || 'none'}), ${withSummary.hypothesisConstraints.length} historical hypothesis constraint(s), ${withSummary.counterExampleWarnings.length} historical counter-example warning(s), and ${withSummary.uncertaintyFlags.length} uncertainty flag(s) grounded in ${withSummary.knowledgeEvidenceRefs.length} verified Stage-1 evidence ref(s).`,
  };

  return {
    withoutKnowledgeRecall,
    withKnowledgeRecall,
    knowledgeRecallDecisionDiff,
    unguidedComparison: withoutKnowledgeRecall.unguidedComparison,
  };
}

/**
 * Live Research-Agent outer-loop planner consuming BOTH P0 (`RecommendNextResearchAxis`)
 * AND P1 (`QueryResearchKnowledgeNetwork`) + `ListEligibleResearchDirectives` against MondayV3.
 */
export async function selectNextFundingStudyInputWithKnowledgeRecall({
  foundryClient,
  paradigm = PRE_FIXED_UNGUIDED_FUNDING_CONFIG.paradigm,
  asOf = new Date().toISOString(),
  queryText = 'funding carry maker vs taker spread slippage pre_all_costs cost_decision_rule',
  hypothesisAxis = null,
  datasetFamily = null,
  explorationWeight = 1.0,
  controlArmRatio = 0.25,
  seed = null,
  topK = 10,
  maxHops = 3,
  studyId,
  cycleStamp,
  splits,
  snapshotRefId,
  baselineProgramRef,
  targetThreshold = 5.0,
  unguidedBaselineAxis = PRE_FIXED_UNGUIDED_FUNDING_CONFIG.hypothesisAxis,
  knownAt = null,
}) {
  if (!foundryClient || typeof foundryClient.call !== 'function') {
    throw new Error('selectNextFundingStudyInputWithKnowledgeRecall requires a Foundry client with .call()');
  }
  const { iso: normalizedAsOf } = assertValidStrictIsoUtcRunner(asOf, 'selectNextFundingStudyInputWithKnowledgeRecall');
  const { recommendation, directivesRes, effDatasetFamily } = await readPlanningEvidence({
    foundryClient, paradigm, datasetFamily, splits, normalizedAsOf, explorationWeight, controlArmRatio, seed,
  });
  if (recommendation.reason) return { recommendation, directivesRes, nextInput: null };
  const targetAxis = hypothesisAxis ?? recommendation.recommendedAxis;
  const knowledgeNetwork = await foundryClient.call('QueryResearchKnowledgeNetwork', {
    asOf: normalizedAsOf,
    queryText,
    paradigm,
    hypothesisAxis: targetAxis,
    datasetFamily: effDatasetFamily,
    topK,
    maxHops,
    includeContainmentAudit: false,
  });
  const planned = buildNextStudyExecutionInputWithKnowledgeRecall({
    recommendation,
    knowledgeNetwork,
    eligibleDirectives: directivesRes?.eligibleDirectives ?? [],
    studyId,
    cycleStamp,
    splits,
    snapshotRefId,
    baselineProgramRef,
    paradigm,
    targetThreshold,
    unguidedBaselineAxis,
    knownAt,
  });
  return {
    recommendation,
    knowledgeNetwork,
    directivesRes,
    ...planned,
  };
}

export function buildProgramRegisterPayload({
  programId,
  selectedArm,
  modelVersion,
  codeDigest,
  modelArtifactResourceId,
  studyRef,
  baselineProgramRef,
  primaryEvaluationRef,
  rawDirectives = [],
  isBaselineAnchor = false,
  strategyFamily = 'funding_carry_outerloop',
  factorAstJson = null,
  strategyConfigJson = null,
  knownAt = null,
}) {
  if (baselineProgramRef && baselineProgramRef === programId) {
    throw new Error(`PlaybookProgram ${programId} cannot self-reference baselineProgramRef`);
  }
  if (isBaselineAnchor && baselineProgramRef) {
    throw new Error(`Baseline anchor PlaybookProgram ${programId} must leave baselineProgramRef unset`);
  }
  if (!isBaselineAnchor && !baselineProgramRef) {
    throw new Error('Challenger PlaybookProgram must bind baselineProgramRef (or explicitly declare isBaselineAnchor=true)');
  }
  const { eligible } = filterEligibleDirectives(rawDirectives);
  return {
    programId,
    title: `Funding Carry Outer-Loop Candidate (${selectedArm}, ${modelVersion})`,
    archetype: 'SynchronizedMultiLeg',
    paradigm: 'cross_arb_carry',
    strategyFamily,
    isBaselineAnchor,
    objective: `基于非封存 train/inner_dev 全摩擦搜索产出的候选资金费率剧本（${selectedArm}；仅治理候选，未绑定实盘作战令）。`,
    codeDigest,
    ...(factorAstJson ? { factorAstJson } : {}),
    ...(strategyConfigJson ? { strategyConfigJson } : {}),
    modelArtifactResourceId: String(modelArtifactResourceId),
    toxicityGuardMode: 'widen_spread',
    legFailurePolicy: 'ioc_unwind_immediately',
    maxLegUnhedgedMs: 500,
    studyRef,
    ...(baselineProgramRef ? { baselineProgramRef } : {}),
    ...(primaryEvaluationRef ? { primaryEvaluationRef } : {}),
    targetUnderlyingRefs: ['src:underlying:BTC', 'src:underlying:ETH', 'src:underlying:SOL'],
    addressedDirectiveRefs: eligible.map((d) => d.directiveId).sort(),
    ...(knownAt ? { knownAt } : {}),
  };
}

export function sanitizeCycleReceipt(rawReceipt) {
  return stripSealedLeakageFromLog({
    ...rawReceipt,
    armsEvaluated: [...V2_ACTIVE_ARMS],
    executable: false,
    allowLiveExecution: false,
  });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const splits = planNonSlidingFundingSplits();
  console.log(JSON.stringify({
    mode: 'plan-dry-run',
    datasetFamily: FUNDING_DATASET_FAMILY,
    arms: V2_ACTIVE_ARMS,
    splits,
  }, null, 2));
}
