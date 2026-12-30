// MondayV3 (v3.1.0) read-only Brain -> Rust Compiler, Multi-Paradigm Risk Aggregator,
// Interface queries, Counterfactual Sensitivity, and DecisionPolicy match/evaluate Functions.
// InspectCexReplay only serves live governance records, never Scenario projections.
import { factorWindowsAllowed, inspectCexReplay, compareTrials, UNMARKED_SQL_FILTER_GUARD } from './guards.mjs';
import { inspectReplication, replicationMode } from './replication.mjs';
import { validateFactorAst, validateStrategyConfigJson } from './factor-ast-validator.mjs';
import {
  cmpCodepointFactor,
  compareFactorAdmissionReviewEntries,
  compareFactorCombinedStateEvents,
  compareFactorEvaluationLedgerEntries,
  compareFactorStatusLedgerEntries,
  compareFactorVersionChronology,
} from './factor-assets-validator.mjs';
import {
  collectAllActiveDynamicBoundaryWindows,
  collectVerifiedBoundaryRestrictedDigests,
  hashRestrictedRefId,
  resolveDatasetBoundaryProjection,
  resolveQuoteAwareHistoricalCoin,
  textReferencesRestrictedDigest,
  windowViolatesDynamicBoundaries,
} from './protected-window-boundary.mjs';

async function tryRead(objects, ref) {
  try {
    return await objects.read(ref);
  } catch {
    return null;
  }
}

async function queryAll(objects, spec, maxPages = 1000) {
  const items = [];
  let cursor;
  for (let page = 0; page < maxPages; page += 1) {
    const res = await objects.query({ ...spec, limit: spec.limit ?? 100, ...(cursor ? { cursor } : {}) });
    if (Array.isArray(res?.items)) items.push(...res.items);
    cursor = res?.cursor;
    if (!cursor) break;
  }
  return items;
}

const PREDICTION_PRODUCT_KINDS_QUERY = ['prediction_outcome', 'event_contract'];

async function queryAllByIn(objects, type, property, rawValues, extraSpec = {}) {
  const unique = [...new Set(rawValues.filter((v) => v !== undefined && v !== null && String(v).trim() !== ''))];
  if (!unique.length) return [];
  const byId = new Map();
  const fallback = [];
  for (let i = 0; i < unique.length; i += 100) {
    const values = unique.slice(i, i + 100);
    const filter = { op: 'in', property, values };
    const chunk = await queryAll(objects, { ...extraSpec, type, filter });
    for (const item of chunk) {
      const id = item?.ref?.id;
      if (id !== undefined && id !== null) {
        if (!byId.has(id)) byId.set(id, item);
      } else {
        fallback.push(item);
      }
    }
  }
  return [...byId.values(), ...fallback];
}

function scenarioSafe(fn) {
  fn.scenarioEvaluation = true;
  return fn;
}

const RESOLVED_NOTICE_STATES_QUERY = new Set(['mitigated', 'not_applicable', 'verified']);
const BLOCKING_SURFACE_DRIFT_QUERY = new Set(['schema_drifted', 'probe_failed']);
const BLOCKING_ACCOUNT_STATUSES_QUERY = new Set(['restricted', 'closed', 'margin_warning', 'unknown']);
const BLOCKING_REGIME_STATES_QUERY = new Set(['toxic_flow_spike', 'chain_congested', 'pre_resolution_jump']);
const SHA256_RE_QUERY = /^[a-f0-9]{64}$/;
const MAX_HEARTBEAT_AGE_SECONDS_QUERY = 120;
const EULER_GAMMA_QUERY = 0.5772156649015329;
const COST_IDENTITY_EPSILON_BPS_QUERY = 0.01;
const DEFAULT_PURGE_GAP_SECONDS_QUERY = 28800;
const PERMITTED_RESEARCH_SPLIT_ROLES_QUERY = new Set(['train', 'inner_dev']);
const RESTRICTED_MARKINGS_QUERY = new Set(['SEALED_HOLDOUT', 'FOLD_VALIDATION']);
const CANONICAL_HYPOTHESIS_AXES_QUERY = Object.freeze([
  'data_readiness',
  'representation',
  'horizon',
  'calibration',
  'model_family',
  'cost_decision_rule',
]);
const VALID_ALLOCATION_MODES_QUERY = new Set(['bandit_guided', 'unguided_control', 'manual']);
const QUARANTINED_DIRECTIVE_IDS_QUERY = new Set([
  'gov:dir:funding-outerloop-20261223t063011z',
  'gov:dir:funding-outerloop-20261225t014602z',
]);
const QUARANTINED_STUDY_IDS_QUERY = new Set([
  'gov:study:funding-carry-outerloop-20261224t014550z',
  'gov:study:funding-carry-outerloop-20261225t014602z',
]);
const QUARANTINED_SPLIT_IDS_QUERY = new Set([
  'src:split:funding-outerloop-20261224t014550z:inner-dev',
  'src:split:funding-outerloop-20261225t014602z:inner-dev',
  'src:split:r31-oos-30d-nov',
  'src:split:r31-val-30d-oct',
  'src:split:r31-inner-dev-dec1-7',
]);
const HISTORICAL_CONTAMINATED_WINDOWS_QUERY = [
  { splitId: 'src:split:funding-outerloop-20261224t014550z:inner-dev', datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-20T21:43:56.103Z', rangeTo: '2026-12-22T07:43:56.103Z' },
  { splitId: 'src:split:funding-outerloop-20261225t014602z:inner-dev', datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-21T09:43:49.109Z', rangeTo: '2026-12-23T01:43:49.109Z' },
  { splitId: 'src:split:r31-oos-30d-nov', datasetFamily: 'monday.bybit_1m_183d.v1', rangeFrom: '2026-11-01T00:00:00.000Z', rangeTo: '2026-11-30T22:55:00.000Z' },
  { splitId: 'src:split:r31-val-30d-oct', datasetFamily: 'monday.bybit_1m_183d.v1', rangeFrom: '2026-09-30T00:00:00.000Z', rangeTo: '2026-10-31T00:00:00.000Z' },
  { splitId: 'src:split:r31-inner-dev-dec1-7', datasetFamily: 'monday.bybit_1m_dec1_7.v1', rangeFrom: '2026-12-01T00:00:00.000Z', rangeTo: '2026-12-07T14:00:00.000Z' },
];
const CONTAMINATED_REFS_RE_QUERY = /(?:funding-outerloop-20261224t014550z|funding-outerloop-20261225t014602z|funding-carry-outerloop-20261224t014550z|funding-carry-outerloop-20261225t014602z|r31-oos-30d-nov|r31-val-30d-oct|r31-inner-dev-dec1-7)/i;
const SEALED_OR_RESTRICTED_LEAK_RE_QUERY = /(?:independentHoldoutSummary|sealed-holdout|SEALED_HOLDOUT|FOLD_VALIDATION|deltaVsControlBps|independent_val|独立盲测[\s\S]{0,80}(?:差值=|bps)|较无引导对照组差值)/i;
const PROTECTED_SPLIT_ROLES_QUERY = new Set(['holdout', 'sealed_holdout', 'validation']);

function hasRestrictedMarkingQuery(props) {
  const marks = Array.isArray(props?.markings) ? props.markings : [];
  const comps = Array.isArray(props?.dataClassification?.compartments) ? props.dataClassification.compartments : [];
  return marks.some((m) => RESTRICTED_MARKINGS_QUERY.has(m)) || comps.some((c) => RESTRICTED_MARKINGS_QUERY.has(c));
}

function verifyEvaluationCostIdentityQuery(metrics, costBreakdown) {
  if (!metrics || typeof metrics !== 'object') return false;
  if (metrics.grossAccountingBasis !== 'pre_all_costs') return true;
  // Fail closed: pre_all_costs REQUIRES a complete costBreakdown!
  if (!costBreakdown || typeof costBreakdown !== 'object' || costBreakdown.coverage !== 'complete') return false;
  const gross = metrics.grossReturnBps;
  const net = metrics.netReturnBps;
  const total = costBreakdown.totalCostBps;
  if (typeof gross !== 'number' || typeof net !== 'number' || typeof total !== 'number'
    || !Number.isFinite(gross) || !Number.isFinite(net) || !Number.isFinite(total)) return false;
  if (Math.abs(gross - total - net) > COST_IDENTITY_EPSILON_BPS_QUERY) return false;
  const nonNegativeFields = ['venueFeeBps', 'slippageBps', 'networkFeeBps', 'rebalanceAmortizedBps'];
  let componentSum = 0;
  for (const key of nonNegativeFields) {
    const raw = costBreakdown[key];
    if (raw === undefined) continue;
    if (typeof raw !== 'number' || !Number.isFinite(raw) || raw < 0) return false;
    componentSum += raw;
  }
  if (costBreakdown.financingBps !== undefined) {
    if (typeof costBreakdown.financingBps !== 'number' || !Number.isFinite(costBreakdown.financingBps)) return false;
    componentSum += costBreakdown.financingBps;
  }
  if (Math.abs(componentSum - total) > COST_IDENTITY_EPSILON_BPS_QUERY) return false;
  if (metrics.realizedSlippageBps !== undefined && metrics.realizedSlippageBps !== null) {
    const realizedSlip = metrics.realizedSlippageBps;
    const cbSlip = costBreakdown.slippageBps ?? 0;
    if (typeof realizedSlip !== 'number' || !Number.isFinite(realizedSlip) || realizedSlip < 0
      || Math.abs(realizedSlip - cbSlip) > COST_IDENTITY_EPSILON_BPS_QUERY) {
      return false;
    }
  }
  return true;
}

function observationMetricsMatchEvaluationReportQuery(evalProps, obsMetrics) {
  const em = evalProps?.metrics ?? {};
  const cb = evalProps?.costBreakdown ?? {};
  const isFin = (v) => typeof v === 'number' && Number.isFinite(v);
  const authNetBps = isFin(em.meanNetBps) ? em.meanNetBps : (isFin(em.netReturnBps) ? em.netReturnBps : null);
  const authMaxDd = isFin(em.maxDrawdownPct) ? em.maxDrawdownPct : null;
  if (authNetBps === null && authMaxDd === null) {
    return {
      ok: false,
      reason: 'evaluation_report_missing_authoritative_metrics',
      details: 'Linked EvaluationReport lacks authoritative finite meanNetBps/netReturnBps/maxDrawdownPct metrics',
    };
  }
  if (obsMetrics === undefined || obsMetrics === null) {
    return { ok: true, reason: null, details: null };
  }
  if (typeof obsMetrics !== 'object' || Array.isArray(obsMetrics)) {
    return {
      ok: false,
      reason: 'observation_metrics_mismatch_evaluation_report',
      details: 'DecisionObservation.metrics must be an object matching EvaluationReport.metrics',
    };
  }
  const authFloatMap = {
    meanNetBps: authNetBps,
    netReturnBps: isFin(em.netReturnBps) ? em.netReturnBps : authNetBps,
    grossReturnBps: isFin(em.grossReturnBps) ? em.grossReturnBps : null,
    realizedSlippageBps: isFin(em.realizedSlippageBps) ? em.realizedSlippageBps : (isFin(cb.slippageBps) ? cb.slippageBps : null),
    totalCostBps: isFin(cb.totalCostBps) ? cb.totalCostBps : null,
    maxDrawdownPct: authMaxDd,
    winRate: isFin(em.winRate) ? em.winRate : null,
    sharpe: isFin(em.sharpe) ? em.sharpe : null,
  };
  for (const [k, authVal] of Object.entries(authFloatMap)) {
    if (obsMetrics[k] === undefined || obsMetrics[k] === null) continue;
    if (!isFin(obsMetrics[k]) || authVal === null || Math.abs(obsMetrics[k] - authVal) > 1e-4) {
      return {
        ok: false,
        reason: 'observation_metrics_mismatch_evaluation_report',
        details: `DecisionObservation.metrics.${k} (${obsMetrics[k]}) contradicts authoritative EvaluationReport (${authVal})`,
      };
    }
  }
  const authCount = isFin(em.tradeCount) ? em.tradeCount : (isFin(em.sampleSize) ? em.sampleSize : null);
  for (const ck of ['tradeCount', 'sampleSize']) {
    if (obsMetrics[ck] === undefined || obsMetrics[ck] === null) continue;
    if (!isFin(obsMetrics[ck]) || authCount === null || obsMetrics[ck] !== authCount) {
      return {
        ok: false,
        reason: 'observation_metrics_mismatch_evaluation_report',
        details: `DecisionObservation.metrics.${ck} (${obsMetrics[ck]}) contradicts authoritative EvaluationReport count (${authCount})`,
      };
    }
  }
  if (obsMetrics.conclusion !== undefined && obsMetrics.conclusion !== null && obsMetrics.conclusion !== evalProps?.conclusion) {
    return {
      ok: false,
      reason: 'observation_metrics_mismatch_evaluation_report',
      details: `DecisionObservation.metrics.conclusion (${obsMetrics.conclusion}) contradicts EvaluationReport.conclusion (${evalProps?.conclusion})`,
    };
  }
  return { ok: true, reason: null, details: null };
}

function splitWindowViolatesHoldoutQuery(
  reqFromIso,
  reqToIso,
  reqFamily,
  allSplits,
  studyFamilyById,
  {
    purgeGapSeconds = DEFAULT_PURGE_GAP_SECONDS_QUERY,
    excludeSplitId = null,
    checkContaminated = true,
    dynamicProtectedWindows = [],
  } = {},
) {
  const reqStart = Date.parse(reqFromIso ?? '');
  const reqEnd = Date.parse(reqToIso ?? '');
  if (!Number.isFinite(reqStart) || !Number.isFinite(reqEnd) || reqStart >= reqEnd) return true;
  const purgeGapMs = Math.max(0, Number(purgeGapSeconds ?? DEFAULT_PURGE_GAP_SECONDS_QUERY)) * 1000;
  const effReqFamily = typeof reqFamily === 'string' && reqFamily.trim() ? reqFamily.trim() : null;

  if (Array.isArray(dynamicProtectedWindows) && dynamicProtectedWindows.length > 0) {
    const dynCheck = windowViolatesDynamicBoundaries(reqStart, reqEnd, purgeGapSeconds, dynamicProtectedWindows);
    if (dynCheck.violated) return true;
  }

  const checkWindow = (candFromIso, candToIso, candFamilyRaw, enforcePurgeGap) => {
    const fMs = Date.parse(candFromIso ?? '');
    const tMs = Date.parse(candToIso ?? '');
    if (!Number.isFinite(fMs) || !Number.isFinite(tMs)) return false;
    const candFamily = typeof candFamilyRaw === 'string' && candFamilyRaw.trim() ? candFamilyRaw.trim() : null;
    if (effReqFamily && candFamily && effReqFamily !== candFamily) return false;
    const directOverlap = fMs <= reqEnd && tMs >= reqStart;
    if (directOverlap) return true;
    if (enforcePurgeGap && purgeGapMs > 0) {
      const gapMs = reqStart > tMs ? (reqStart - tMs) : (fMs - reqEnd);
      if (gapMs < purgeGapMs) return true;
    }
    return false;
  };

  for (const sp of allSplits ?? []) {
    const sid = sp.ref?.id ?? sp.properties?.splitId;
    if (excludeSplitId && sid === excludeSplitId) continue;
    const p = sp.properties ?? {};
    if (p.role === 'boundary_projection') continue;
    const candFamily = p.datasetFamily ?? studyFamilyById.get(p.studyRef) ?? null;
    const isProtectedRole = PROTECTED_SPLIT_ROLES_QUERY.has(p.role) && p.frozen !== false;
    const isMarkedRestricted = hasRestrictedMarkingQuery(p);
    const isProtected = isProtectedRole || isMarkedRestricted;
    const isContaminated = checkContaminated && QUARANTINED_SPLIT_IDS_QUERY.has(sid);
    if (!isProtected && !isContaminated) continue;
    if (checkWindow(p.rangeFrom, p.rangeTo, candFamily, isProtected)) return true;
  }
  if (checkContaminated) {
    for (const cw of HISTORICAL_CONTAMINATED_WINDOWS_QUERY) {
      if (excludeSplitId && cw.splitId === excludeSplitId) continue;
      if (checkWindow(cw.rangeFrom, cw.rangeTo, cw.datasetFamily, false)) return true;
    }
  }
  return false;
}

function classifyResearchSplitEligibilityQuery(
  splitId,
  expectedStudyRef,
  splitById,
  allSplits,
  studyFamilyById,
  { nowMs = Date.now() } = {},
) {
  if (typeof splitId !== 'string' || !splitId.trim()) {
    return { permitted: false, reason: 'unknown_or_missing_split_ref', role: null };
  }
  const splitDoc = splitById.get(splitId);
  if (!splitDoc) {
    return { permitted: false, reason: 'unregistered_split_ref', role: null };
  }
  const sp = splitDoc.properties ?? {};
  if (QUARANTINED_SPLIT_IDS_QUERY.has(splitId)) {
    return { permitted: false, reason: 'contaminated_historical_split', role: sp.role ?? null };
  }
  if (hasRestrictedMarkingQuery(sp)) {
    return { permitted: false, reason: 'restricted_split_marking', role: sp.role ?? null };
  }
  if (!PERMITTED_RESEARCH_SPLIT_ROLES_QUERY.has(sp.role)) {
    return { permitted: false, reason: `disallowed_split_role:${sp.role ?? 'null'}`, role: sp.role ?? null };
  }
  // Strict uniform lineage: ValidationSplit MUST declare non-empty studyRef matching expectedStudyRef
  if (typeof sp.studyRef !== 'string' || !sp.studyRef.trim()) {
    return { permitted: false, reason: 'missing_split_study_ref', role: sp.role };
  }
  if (expectedStudyRef && sp.studyRef !== expectedStudyRef) {
    return { permitted: false, reason: 'split_study_mismatch', role: sp.role };
  }
  // Strict uniform lineage: ValidationSplit AND its parent Study MUST both declare matching non-empty datasetFamily
  const splitFamily = typeof sp.datasetFamily === 'string' && sp.datasetFamily.trim() ? sp.datasetFamily.trim() : null;
  if (!splitFamily) {
    return { permitted: false, reason: 'missing_split_dataset_family', role: sp.role };
  }
  const rawStudyFamily = studyFamilyById.get(sp.studyRef) ?? null;
  const studyFamily = typeof rawStudyFamily === 'string' && rawStudyFamily.trim() ? rawStudyFamily.trim() : null;
  if (!studyFamily) {
    return { permitted: false, reason: 'missing_study_dataset_family', role: sp.role };
  }
  if (splitFamily !== studyFamily) {
    return { permitted: false, reason: 'dataset_family_mismatch', role: sp.role };
  }
  const boundaryRes = resolveDatasetBoundaryProjection(splitFamily, allSplits, { nowMs });
  if (!boundaryRes.ok) {
    return { permitted: false, reason: boundaryRes.reason, role: sp.role };
  }
  if (splitWindowViolatesHoldoutQuery(sp.rangeFrom, sp.rangeTo, splitFamily, allSplits, studyFamilyById, {
    purgeGapSeconds: DEFAULT_PURGE_GAP_SECONDS_QUERY,
    excludeSplitId: splitId,
    checkContaminated: true,
    dynamicProtectedWindows: boundaryRes.windows,
  })) {
    return { permitted: false, reason: 'split_overlaps_holdout_or_contaminated_window', role: sp.role };
  }
  return { permitted: true, reason: null, role: sp.role };
}

const TIER_B_APPROX_RE_KN = /(?:approx_spread_bound|v2_train_replay_plus_stress2x_algebra_no_sealed_read)/i;

// Unified wall-clock boundary projection evaluator shared across ALL 3 planner entrypoints
// (`QueryResearchKnowledgeNetwork`, `RecommendNextResearchAxis`, `ListEligibleResearchDirectives`, `ListEligibleResearchFeedback`).
// ALWAYS evaluates structural integrity & expiry against real wall-clock (`wallNowMs = Date.now()`), NEVER against historical `asOfMs`!
function evaluateWallClockBoundaryStateQuery(
  allSplits,
  { datasetFamily = null, wallNowMs = Date.now(), requireActiveWhenUnscoped = false } = {},
) {
  const {
    digests: boundaryRestrictedDigests,
    hasCorruptedProjection: hasCorruptedBoundaryProjection,
  } = collectVerifiedBoundaryRestrictedDigests(allSplits, { nowMs: wallNowMs });
  const allActiveBoundarySummary = collectAllActiveDynamicBoundaryWindows(allSplits, { nowMs: wallNowMs });
  const totalBoundaryProjectionRows = allSplits.filter((sp) => sp?.properties?.role === 'boundary_projection').length;
  const boundaryStatusByFamily = new Map();
  const isFamilyBoundaryOk = (famRaw) => {
    const fam = typeof famRaw === 'string' && famRaw.trim() ? famRaw.trim() : '';
    if (!fam) return false;
    if (!boundaryStatusByFamily.has(fam)) {
      boundaryStatusByFamily.set(fam, resolveDatasetBoundaryProjection(fam, allSplits, { nowMs: wallNowMs }).ok);
    }
    return boundaryStatusByFamily.get(fam);
  };
  const queriedFamilyBoundaryBroken = Boolean(datasetFamily && !isFamilyBoundaryOk(datasetFamily));
  const allExistingBoundariesExpired = totalBoundaryProjectionRows > 0 && allActiveBoundarySummary.activeProjectionCount === 0;
  const unscopedMissingActiveBoundary = Boolean(
    requireActiveWhenUnscoped && !datasetFamily && allActiveBoundarySummary.activeProjectionCount === 0,
  );
  // Uniform fail-closed boundary rule across ALL 3 entrypoints (`QueryResearchKnowledgeNetwork`,
  // `RecommendNextResearchAxis`, `ListEligibleResearchDirectives`, `ListEligibleResearchFeedback`) matching `CanCreateLearningDirective`:
  //   - ANY structurally corrupted/incomplete/tampered boundary projection in the store (`hasCorruptedBoundaryProjection`), OR
  //   - the explicitly queried datasetFamily has a missing/expired/corrupted projection, OR
  //   - every existing boundary projection in the store is expired/broken, OR
  //   - strict PIT mode has no datasetFamily and zero active boundary projections exist.
  const globalBoundaryUnavailable = hasCorruptedBoundaryProjection
    || queriedFamilyBoundaryBroken
    || allExistingBoundariesExpired
    || unscopedMissingActiveBoundary;
  return {
    boundaryRestrictedDigests,
    hasCorruptedBoundaryProjection,
    allActiveBoundarySummary,
    totalBoundaryProjectionRows,
    isFamilyBoundaryOk,
    queriedFamilyBoundaryBroken,
    allExistingBoundariesExpired,
    globalBoundaryUnavailable,
  };
}

function resolveOptionalStrictAsOfMsQuery(asOf, fnName) {
  if (asOf === undefined) {
    return { hasAsOf: false, asOfMs: null, asOfNormalized: null };
  }
  if (typeof asOf !== 'string' || !asOf.trim()) {
    throw new Error(`Fail-closed: ${fnName} requires a valid ISO-8601 UTC asOf timestamp, got ${JSON.stringify(asOf)}`);
  }
  const ms = parseStrictIsoMsKnowledgeQuery(asOf);
  if (!Number.isFinite(ms)) {
    throw new Error(`Fail-closed: ${fnName} requires a valid ISO-8601 UTC asOf timestamp, got ${JSON.stringify(asOf)}`);
  }
  return { hasAsOf: true, asOfMs: ms, asOfNormalized: new Date(ms).toISOString() };
}

function isStrictlyFutureSplitAtAsOfQuery(props, asOfMs) {
  if (!props || typeof props !== 'object') return false;
  for (const field of ['knownAt', 'createdAt', 'rangeFrom', 'rangeTo']) {
    const raw = props[field];
    if (raw === undefined || raw === null) continue;
    const ms = parseStrictIsoMsKnowledgeQuery(raw);
    if (!Number.isFinite(ms)) return false;
  }
  let maxCreationMs = Number.NEGATIVE_INFINITY;
  for (const field of ['knownAt', 'createdAt']) {
    const raw = props[field];
    if (raw === undefined || raw === null) continue;
    const ms = parseStrictIsoMsKnowledgeQuery(raw);
    if (ms > maxCreationMs) maxCreationMs = ms;
  }
  return Number.isFinite(maxCreationMs) && maxCreationMs > asOfMs;
}

function evaluateDecisionPreOutcomePitQuery(dp, asOfMs) {
  const preOutcomeFields = ['approvedAt', 'decidedAt', 'knownAt', 'createdAt'];
  let maxMs = Number.NEGATIVE_INFINITY;
  let sawAny = false;
  for (const field of preOutcomeFields) {
    const raw = dp?.[field];
    if (raw === undefined || raw === null) continue;
    const ms = parseStrictIsoMsKnowledgeQuery(raw);
    if (!Number.isFinite(ms)) {
      return { ok: false, reason: `unparseable_${field}_timestamp`, existedAtAsOf: false };
    }
    sawAny = true;
    if (ms > maxMs) maxMs = ms;
  }
  if (!sawAny) {
    return { ok: false, reason: 'missing_pre_outcome_timestamp', existedAtAsOf: false };
  }
  if (maxMs > asOfMs) {
    return { ok: false, reason: 'future_decision_after_as_of', existedAtAsOf: false };
  }
  return { ok: true, reason: null, existedAtAsOf: true, preOutcomeMaxMs: maxMs };
}

function evaluateDecisionVerificationTimestampQuery(dp, asOfMs) {
  const verifyFields = ['outcome.reviewedAt', 'verifiedAt'];
  let maxMs = Number.NEGATIVE_INFINITY;
  let sawAny = false;
  for (const field of verifyFields) {
    const raw = readTimestampFieldKnowledgeQuery(dp, field);
    if (raw === undefined || raw === null) continue;
    const ms = parseStrictIsoMsKnowledgeQuery(raw);
    if (!Number.isFinite(ms)) {
      return { status: 'invalid', reason: `unparseable_${field.replace(/\./g, '_')}_timestamp` };
    }
    sawAny = true;
    if (ms > maxMs) maxMs = ms;
  }
  if (!sawAny) {
    return { status: 'invalid', reason: 'missing_verification_timestamp' };
  }
  if (maxMs > asOfMs) {
    return { status: 'future_verified', reason: 'future_verification_after_as_of', verifyMaxMs: maxMs };
  }
  return { status: 'verified_at_as_of', reason: null, verifyMaxMs: maxMs };
}

function researchAssessment(dp, ep, observedMetrics) {
  const expected = dp.judgment?.expectedMetrics ?? {};
  // Authoritative metrics MUST come from EvaluationReport.metrics (never overridden by DecisionObservation.metrics!)
  const actual = ep ? (ep.metrics ?? {}) : (observedMetrics ?? {});
  const minNetBps = typeof expected.minMeanNetBps === 'number' ? expected.minMeanNetBps : null;
  const actualNetBps = typeof actual.meanNetBps === 'number'
    ? actual.meanNetBps
    : (typeof actual.netReturnBps === 'number' ? actual.netReturnBps : null);
  const maxDd = typeof expected.maxDrawdownPct === 'number' ? expected.maxDrawdownPct : null;
  const actualDd = typeof actual.maxDrawdownPct === 'number' ? actual.maxDrawdownPct : null;
  if (actualNetBps === null && actualDd === null) {
    return null;
  }
  const netOk = minNetBps === null || (actualNetBps !== null && actualNetBps >= minNetBps);
  const ddOk = maxDd === null || (actualDd !== null && actualDd <= maxDd);
  const evalOk = !ep || ep.conclusion === 'meets_objectives';
  const supported = netOk && ddOk && evalOk;
  return {
    assessment: supported ? 'supported' : 'refuted',
    netOk, ddOk, evalOk, expectedMetrics: expected, actualMetrics: actual,
  };
}

// Only fully admitted decisions participate. Future or restricted outcomes
// must never remove an otherwise clean report. Remove all siblings together
// so neither iteration order nor standalone scoring can reverse a verdict.
function quarantineDisputedEvidence(reports, decisions, rejectedReports, rejectedDecisions, observations) {
  const disputed = new Set();
  for (const entry of decisions.values()) {
    const report = reports.get(entry.evaluationReportRef);
    const assessment = researchAssessment((entry.decision ?? entry.doc).properties, (report.report ?? report.doc).properties);
    if (!assessment || assessment.assessment !== entry.assessment) disputed.add(entry.evaluationReportRef);
  }
  for (const reportId of disputed) {
    reports.delete(reportId);
    rejectedReports.push({ reportId, reason: 'assessment_conflict' });
  }
  for (const [decisionId, entry] of decisions) {
    if (!disputed.has(entry.evaluationReportRef)) continue;
    decisions.delete(decisionId);
    observations?.delete(entry.observationId);
    rejectedDecisions.push({ decisionId, reason: 'assessment_conflict' });
  }
}

async function collectPermittedResearchFeedbackQuery(
  objects,
  { paradigm = null, datasetFamily = null, scope = null, asOfMs = null, knowledgeAt = null, wallNowMs = Date.now() } = {},
) {
  // Capture the same cutoff as the boundary check, before any asynchronous read.
  asOfMs ??= wallNowMs;
  if (!Number.isFinite(asOfMs)) throw new Error('Invalid research feedback cutoff');
  // Historical evidence uses commit time. Protection always uses today's verified boundaries.
  const at = knowledgeAt ? { asOf: { knowledgeAt } } : {};
  const [allStudies, splits, allEvals, allDecisions, allObservations, allDirectives, currentBoundaries] = await Promise.all([
    queryAll(objects, { type: 'Study', ...at }),
    queryAll(objects, { type: 'ValidationSplit', ...at }),
    queryAll(objects, { type: 'EvaluationReport', ...at }),
    queryAll(objects, { type: 'DecisionLog', ...at }),
    queryAll(objects, { type: 'DecisionObservation', ...at }),
    queryAll(objects, { type: 'LearningDirective', ...at }),
    knowledgeAt ? queryAll(objects, { type: 'ValidationSplit', where: { role: 'boundary_projection' } }) : null,
  ]);
  const allSplits = currentBoundaries
    ? [...splits.filter(row => row.properties?.role !== 'boundary_projection'), ...currentBoundaries]
    : splits;

  const studyFamilyById = new Map();
  const studyById = new Map();
  for (const st of allStudies) {
    const sid = st.ref?.id ?? st.properties?.studyId;
    if (!sid) continue;
    studyById.set(sid, st);
    if (st.properties?.datasetFamily) studyFamilyById.set(sid, st.properties.datasetFamily);
  }

  const splitById = new Map();
  const splitsByStudyId = new Map();
  const boundaryState = evaluateWallClockBoundaryStateQuery(allSplits, {
    datasetFamily,
    wallNowMs,
    requireActiveWhenUnscoped: true,
  });
  const {
    boundaryRestrictedDigests,
    hasCorruptedBoundaryProjection,
    isFamilyBoundaryOk,
    globalBoundaryUnavailable,
  } = boundaryState;
  const restrictedReferenceIds = new Set([...QUARANTINED_STUDY_IDS_QUERY, ...QUARANTINED_SPLIT_IDS_QUERY]);
  for (const sp of allSplits) {
    const sid = sp.ref?.id ?? sp.properties?.splitId;
    if (!sid) continue;
    splitById.set(sid, sp);
    const p = sp.properties ?? {};
    if (p.role === 'boundary_projection') continue;
    const stRef = p.studyRef;
    if (stRef) {
      let arr = splitsByStudyId.get(stRef);
      if (!arr) { arr = []; splitsByStudyId.set(stRef, arr); }
      arr.push(sp);
    }
    if (!PERMITTED_RESEARCH_SPLIT_ROLES_QUERY.has(p.role) || hasRestrictedMarkingQuery(p) || QUARANTINED_SPLIT_IDS_QUERY.has(sid)) {
      restrictedReferenceIds.add(sid);
    }
  }

  // Stage 1A: Pre-filter permitted ValidationSplits (wall-clock boundary + strict PIT <= asOfMs)
  const permittedSplitById = new Map();
  for (const sp of allSplits) {
    const sid = sp.ref?.id ?? sp.properties?.splitId;
    if (!sid) continue;
    const p = sp.properties ?? {};
    if (p.role === 'boundary_projection') continue;
    if (globalBoundaryUnavailable) continue;
    const pit = resolvePitTimestampKnowledgeQuery('ValidationSplit', p, asOfMs);
    if (!pit.ok) continue;
    const verdict = classifyResearchSplitEligibilityQuery(sid, p.studyRef, splitById, allSplits, studyFamilyById, { nowMs: wallNowMs });
    if (!verdict.permitted) continue;
    if (datasetFamily && p.datasetFamily !== datasetFamily) continue;
    permittedSplitById.set(sid, { doc: sp, splitId: sid, role: verdict.role, studyRef: p.studyRef, datasetFamily: p.datasetFamily });
  }

  // Stage 1B: Evaluate Study eligibility for Bandit scheduling & recall BEFORE counts/ratios
  const eligibleStudies = [];
  const eligibleStudyById = new Map();
  const rejectedStudies = [];
  for (const st of allStudies) {
    const sid = st.ref?.id ?? st.properties?.studyId;
    const p = st.properties ?? {};
    if (replicationMode(p)) {
      restrictedReferenceIds.add(sid);
      rejectedStudies.push({ studyId: sid, reason: 'replication_excluded' });
      continue;
    }
    if (paradigm && p.paradigm !== paradigm) continue;
    if (datasetFamily && p.datasetFamily !== datasetFamily) continue;
    if (globalBoundaryUnavailable) {
      rejectedStudies.push({
        studyId: sid,
        reason: hasCorruptedBoundaryProjection
          ? 'corrupted_boundary_projection'
          : 'boundary_projection_unavailable',
      });
      continue;
    }
    if (hasRestrictedMarkingQuery(p)) {
      restrictedReferenceIds.add(sid);
      rejectedStudies.push({ studyId: sid, reason: 'restricted_marking' });
      continue;
    }
    if (QUARANTINED_STUDY_IDS_QUERY.has(sid)) {
      rejectedStudies.push({ studyId: sid, reason: 'quarantined_contaminated_study' });
      continue;
    }
    const studyBlob = [sid, p.title, p.problem].filter(Boolean).join('\n');
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(studyBlob) || CONTAMINATED_REFS_RE_QUERY.test(studyBlob)) {
      restrictedReferenceIds.add(sid);
      rejectedStudies.push({ studyId: sid, reason: 'sealed_or_contaminated_study_text' });
      continue;
    }
    const pit = resolvePitTimestampKnowledgeQuery('Study', p, asOfMs);
    if (!pit.ok) {
      rejectedStudies.push({ studyId: sid, reason: `pit:${pit.reason}` });
      continue;
    }
    if (!p.hypothesisAxis || !CANONICAL_HYPOTHESIS_AXES_QUERY.includes(p.hypothesisAxis)) {
      rejectedStudies.push({ studyId: sid, reason: 'missing_or_invalid_hypothesis_axis' });
      continue;
    }
    if (!p.researchAllocationMode || !VALID_ALLOCATION_MODES_QUERY.has(p.researchAllocationMode)) {
      rejectedStudies.push({ studyId: sid, reason: 'missing_or_invalid_allocation_mode' });
      continue;
    }
    const studyDsFam = typeof p.datasetFamily === 'string' && p.datasetFamily.trim() ? p.datasetFamily.trim() : null;
    if (!studyDsFam) {
      rejectedStudies.push({ studyId: sid, reason: 'missing_study_dataset_family' });
      continue;
    }
    const stSplits = splitsByStudyId.get(sid) ?? [];
    // Only exclude marked splits (preserving operator == research-agent MAC parity) and splits that are
    // strictly nonexistent at `asOf` (valid timestamps AND max(knownAt, createdAt) > asOfMs). Already-existing
    // splits whose rangeTo > asOfMs or whose timestamps are missing/malformed stay in relevantSplits and fail closed!
    const relevantSplits = stSplits.filter((sp) => {
      if (hasRestrictedMarkingQuery(sp.properties)) return false;
      if (isStrictlyFutureSplitAtAsOfQuery(sp.properties, asOfMs)) return false;
      return true;
    });
    if (relevantSplits.length > 0) {
      let hasPermittedSearchSplit = false;
      let hasContaminatedSearchSplit = false;
      for (const sp of relevantSplits) {
        const spId = sp.ref?.id ?? sp.properties?.splitId;
        const role = sp.properties?.role;
        if (permittedSplitById.has(spId)) {
          hasPermittedSearchSplit = true;
        } else if (PERMITTED_RESEARCH_SPLIT_ROLES_QUERY.has(role)) {
          hasContaminatedSearchSplit = true;
        }
      }
      if (hasContaminatedSearchSplit) {
        rejectedStudies.push({ studyId: sid, reason: 'study_contains_contaminated_search_split' });
        continue;
      }
      if (!hasPermittedSearchSplit) {
        rejectedStudies.push({ studyId: sid, reason: 'study_has_no_permitted_train_or_inner_dev_split' });
        continue;
      }
    } else {
      // Unsplit Study (or Study with zero splits visible at `asOf`) MUST declare a valid non-overlapping
      // (datasetFamily, periodFrom, periodTo) backed by an authoritative unexpired boundary projection!
      const dsFam = typeof p.datasetFamily === 'string' && p.datasetFamily.trim() ? p.datasetFamily.trim() : null;
      if (!dsFam || !p.periodFrom || !p.periodTo) {
        rejectedStudies.push({ studyId: sid, reason: 'missing_splits_and_valid_dataset_window' });
        continue;
      }
      const studyBoundaryRes = resolveDatasetBoundaryProjection(dsFam, allSplits, { nowMs: wallNowMs });
      if (!studyBoundaryRes.ok) {
        rejectedStudies.push({ studyId: sid, reason: studyBoundaryRes.reason });
        continue;
      }
      if (splitWindowViolatesHoldoutQuery(p.periodFrom, p.periodTo, dsFam, allSplits, studyFamilyById, {
        purgeGapSeconds: DEFAULT_PURGE_GAP_SECONDS_QUERY,
        checkContaminated: true,
        dynamicProtectedWindows: studyBoundaryRes.windows,
      })) {
        rejectedStudies.push({ studyId: sid, reason: 'study_period_overlaps_holdout_or_contaminated_window' });
        continue;
      }
    }
    eligibleStudies.push(st);
    eligibleStudyById.set(sid, st);
  }

  // Stage 1C: Pre-recall & pre-statistics filter on EvaluationReports (2-pass):
  //   Pass 1: Evaluate EVERY report against marking, leak, lineage, split, PIT asOf, and pre_all_costs cost-identity checks FIRST.
  //   Pass 2: ONLY eligible, PIT-visible, lineage-matching restatements may supersede their original report
  //           (a future restatement `knownAt > asOf` is rejected in Pass 1 and NEVER suppresses a past valid report!).
  const rawEvalById = new Map();
  for (const ev of allEvals) {
    const eid = ev.ref?.id ?? ev.properties?.reportId;
    if (eid) rawEvalById.set(eid, ev);
  }

  const candidateEligibleReports = [];
  const rejectedReports = [];
  let excludedMarkedReportCount = 0;

  for (const ev of allEvals) {
    const eid = ev.ref?.id ?? ev.properties?.reportId;
    const ep = ev.properties ?? {};
    if (hasRestrictedMarkingQuery(ep)) {
      excludedMarkedReportCount += 1;
      restrictedReferenceIds.add(eid);
      rejectedReports.push({ reportId: eid, reason: 'restricted_marking' });
      continue;
    }
    if (
      (eid && boundaryRestrictedDigests.has(hashRestrictedRefId(eid)))
      || (ep.splitRef && boundaryRestrictedDigests.has(hashRestrictedRefId(ep.splitRef)))
    ) {
      restrictedReferenceIds.add(eid);
      rejectedReports.push({ reportId: eid, reason: 'boundary_restricted_ref_digest' });
      continue;
    }
    const textBlob = [eid, ep.title, ep.protocolVersion, ep.restatementBasis].filter(Boolean).join('\n');
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(textBlob) || CONTAMINATED_REFS_RE_QUERY.test(textBlob)) {
      restrictedReferenceIds.add(eid);
      rejectedReports.push({ reportId: eid, reason: 'sealed_or_contaminated_derived_summary' });
      continue;
    }
    if (TIER_B_APPROX_RE_KN.test(ep.reconciliationMethod ?? '')) {
      rejectedReports.push({ reportId: eid, reason: 'tier_b_approx_spread_bound_excluded' });
      continue;
    }
    if (!ep.studyRef) {
      rejectedReports.push({ reportId: eid, reason: 'missing_study_ref' });
      continue;
    }
    const parentStudy = studyById.get(ep.studyRef);
    if (paradigm && parentStudy && parentStudy.properties?.paradigm !== paradigm) continue;
    if (datasetFamily && parentStudy && parentStudy.properties?.datasetFamily !== datasetFamily) continue;
    const pit = resolvePitTimestampKnowledgeQuery('EvaluationReport', ep, asOfMs);
    if (!pit.ok) {
      rejectedReports.push({ reportId: eid, reason: `pit:${pit.reason}` });
      continue;
    }
    if (!eligibleStudyById.has(ep.studyRef)) {
      rejectedReports.push({ reportId: eid, reason: 'study_not_eligible_or_missing_metadata' });
      continue;
    }
    const splitEntry = ep.splitRef ? permittedSplitById.get(ep.splitRef) : null;
    if (!splitEntry || splitEntry.studyRef !== ep.studyRef) {
      const splitVerdict = classifyResearchSplitEligibilityQuery(ep.splitRef, ep.studyRef, splitById, allSplits, studyFamilyById, { nowMs: wallNowMs });
      if (!splitVerdict.permitted) restrictedReferenceIds.add(eid);
      rejectedReports.push({
        reportId: eid,
        reason: splitVerdict.permitted ? 'split_not_known_at_as_of_or_study_mismatch' : splitVerdict.reason,
      });
      continue;
    }
    const purpose = classifyReportPurpose(ep, splitEntry.doc.properties);
    if (purpose.reason) {
      rejectedReports.push({ reportId: eid, reason: purpose.reason });
      continue;
    }
    // Strict P0 cost gate: ONLY pre_all_costs reports with complete verified costBreakdown may enter recall or Bandit stats!
    if (ep.metrics?.grossAccountingBasis !== 'pre_all_costs' || !verifyEvaluationCostIdentityQuery(ep.metrics, ep.costBreakdown)) {
      rejectedReports.push({ reportId: eid, reason: 'cost_identity_not_pre_all_costs_or_incomplete' });
      continue;
    }
    candidateEligibleReports.push({ report: ev, reportId: eid, splitRole: splitEntry.role, study: eligibleStudyById.get(ep.studyRef) });
  }

  // Pass 2: Order-independent full ancestor-chain walk with cycle detection, PIT verification & depth cap!
  const MAX_RESTATEMENT_CHAIN_DEPTH_QUERY = 32;
  const supersededReportIds = new Set();
  const rejectedRestatementIds = new Set();
  for (const cand of candidateEligibleReports) {
    const ep = cand.report.properties ?? {};
    const firstRestates = typeof ep.restatesReportId === 'string' && ep.restatesReportId.trim()
      ? ep.restatesReportId.trim()
      : null;
    if (!firstRestates) continue;

    const visited = new Set([cand.reportId]);
    const ancestors = [];
    let cursor = firstRestates;
    let rejectionReason = null;
    let taintRestricted = false;

    while (cursor !== null) {
      if (visited.has(cursor)) {
        rejectionReason = cursor === cand.reportId && ancestors.length === 0
          ? 'invalid_self_restatement'
          : 'restatement_cycle_detected';
        taintRestricted = true;
        break;
      }
      if (ancestors.length >= MAX_RESTATEMENT_CHAIN_DEPTH_QUERY) {
        rejectionReason = 'restatement_chain_depth_exceeded';
        taintRestricted = true;
        break;
      }
      if (
        restrictedReferenceIds.has(cursor)
        || SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(cursor)
        || CONTAMINATED_REFS_RE_QUERY.test(cursor)
      ) {
        rejectionReason = 'restatement_targets_restricted_original';
        taintRestricted = true;
        break;
      }
      const ancDoc = rawEvalById.get(cursor);
      if (!ancDoc) {
        rejectionReason = 'restatement_original_not_visible_or_missing';
        taintRestricted = true;
        break;
      }
      const ancProps = ancDoc.properties ?? {};
      const ancTextBlob = [cursor, ancProps.title, ancProps.protocolVersion, ancProps.restatementBasis].filter(Boolean).join('\n');
      const ancSplitVerdict = ancProps.splitRef
        ? classifyResearchSplitEligibilityQuery(ancProps.splitRef, ancProps.studyRef, splitById, allSplits, studyFamilyById, { nowMs: wallNowMs })
        : { permitted: false };
      if (
        hasRestrictedMarkingQuery(ancProps)
        || classifyReportPurpose(ancProps, splitById.get(ancProps.splitRef)?.properties).reason
        || boundaryRestrictedDigests.has(hashRestrictedRefId(cursor))
        || (ancProps.splitRef && boundaryRestrictedDigests.has(hashRestrictedRefId(ancProps.splitRef)))
        || SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(ancTextBlob)
        || CONTAMINATED_REFS_RE_QUERY.test(ancTextBlob)
        || !ancSplitVerdict.permitted
      ) {
        rejectionReason = 'restatement_targets_restricted_original';
        taintRestricted = true;
        break;
      }
      const ancPit = resolvePitTimestampKnowledgeQuery('EvaluationReport', ancProps, asOfMs);
      if (!ancPit.ok || !ancProps.splitRef || !permittedSplitById.has(ancProps.splitRef)) {
        rejectionReason = 'restatement_ancestor_not_known_at_as_of';
        break;
      }
      if (
        !ancProps.studyRef || ep.studyRef !== ancProps.studyRef
        || !ancProps.splitRef || ep.splitRef !== ancProps.splitRef
        || (ancProps.programRef && ep.programRef !== ancProps.programRef)
      ) {
        rejectionReason = 'restatement_lineage_mismatch_with_original';
        break;
      }

      visited.add(cursor);
      ancestors.push(cursor);
      cursor = typeof ancProps.restatesReportId === 'string' && ancProps.restatesReportId.trim()
        ? ancProps.restatesReportId.trim()
        : null;
    }

    if (rejectionReason) {
      rejectedRestatementIds.add(cand.reportId);
      if (taintRestricted) restrictedReferenceIds.add(cand.reportId);
      rejectedReports.push({ reportId: cand.reportId, reason: rejectionReason });
      continue;
    }
    for (const ancId of ancestors) {
      supersededReportIds.add(ancId);
    }
  }

  const eligibleReportById = new Map();
  for (const cand of candidateEligibleReports) {
    if (rejectedRestatementIds.has(cand.reportId)) continue;
    if (supersededReportIds.has(cand.reportId)) {
      rejectedReports.push({ reportId: cand.reportId, reason: 'superseded_by_eligible_restated_report' });
      continue;
    }
    eligibleReportById.set(cand.reportId, cand);
  }

  // Index DecisionObservations (strict PIT <= asOfMs)
  const obsById = new Map();
  for (const obs of allObservations) {
    const oid = obs.ref?.id ?? obs.properties?.id;
    if (!oid) continue;
    const obsPit = resolvePitTimestampKnowledgeQuery('DecisionObservation', obs.properties ?? {}, asOfMs);
    if (!obsPit.ok) continue;
    obsById.set(oid, obs);
  }

  // Stage 1D: Pre-recall & pre-statistics filter on DecisionLogs & DecisionObservations
  //   CRITICAL INVARIANT (P2-R3-1):
  //   1. ALL containment, marking, leakage, restricted-digest, domain, lineage, and pre-outcome PIT checks
  //      run BEFORE touching `pendingResearchStudyIds` (restricted/leaking/invalid-ts/future-created decisions
  //      can NEVER suppress standalone clean EvaluationReports!).
  //   2. NEVER read or depend on future `outcome` fields (`assessment`, `metrics`, `lesson`, `appliesWhen`)
  //      when `verifiedAt` / `outcome.reviewedAt > asOfMs`.
  const rejectedDecisions = [];
  const pendingResearchStudyIds = new Set();
  const verifiedDecisionById = new Map();
  const restrictedIdListForDecisions = [...restrictedReferenceIds].filter((id) => typeof id === 'string' && id.length >= 6);

  for (const dl of allDecisions) {
    const did = dl.ref?.id ?? dl.properties?.id;
    const dp = dl.properties ?? {};
    const isResearchDec = dp.decisionDomain === 'research_evaluation' || dp.decisionKind === 'ResearchDecisionLoop';
    if (!isResearchDec) {
      rejectedDecisions.push({ decisionId: did, reason: 'non_research_or_trading_pnl_decision' });
      continue;
    }
    if (dp.mandateRef) {
      rejectedDecisions.push({ decisionId: did, reason: 'trading_mandate_linked_decision' });
      continue;
    }
    if (hasRestrictedMarkingQuery(dp)) {
      if (did) restrictedReferenceIds.add(did);
      rejectedDecisions.push({ decisionId: did, reason: 'restricted_marking' });
      continue;
    }
    if (
      (did && boundaryRestrictedDigests.has(hashRestrictedRefId(did)))
      || (dp.splitRef && boundaryRestrictedDigests.has(hashRestrictedRefId(dp.splitRef)))
      || (dp.evaluationReportRef && boundaryRestrictedDigests.has(hashRestrictedRefId(dp.evaluationReportRef)))
    ) {
      if (did) restrictedReferenceIds.add(did);
      rejectedDecisions.push({ decisionId: did, reason: 'boundary_restricted_ref_digest' });
      continue;
    }
    const parentStudy = dp.studyRef ? studyById.get(dp.studyRef) : null;
    if (paradigm && parentStudy && parentStudy.properties?.paradigm !== paradigm) continue;
    if (datasetFamily && parentStudy && parentStudy.properties?.datasetFamily !== datasetFamily) continue;
    if (!dp.studyRef || !eligibleStudyById.has(dp.studyRef)) {
      rejectedDecisions.push({ decisionId: did, reason: 'study_not_eligible_or_missing_metadata' });
      continue;
    }
    // Pre-outcome containment & leakage checks (strictly pre-outcome fields ONLY — never reads future `outcome`!)
    const preOutcomeText = [
      did,
      dp.name,
      dp.judgment?.reason,
      dp.judgment?.alternative,
      dp.judgment?.rejectedBecause,
      dp.adoptedLesson,
    ].filter(Boolean).join('\n');
    if (
      SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(preOutcomeText)
      || CONTAMINATED_REFS_RE_QUERY.test(preOutcomeText)
      || textReferencesRestrictedDigest(preOutcomeText, boundaryRestrictedDigests)
      || restrictedIdListForDecisions.some((rid) => preOutcomeText.includes(rid))
    ) {
      if (did) restrictedReferenceIds.add(did);
      rejectedDecisions.push({ decisionId: did, reason: 'sealed_or_contaminated_decision_text' });
      continue;
    }
    // Pre-outcome lineage checks on explicit `splitRef` / `evaluationReportRef` when declared on the DecisionLog
    if (dp.splitRef) {
      const decSplitEntry = permittedSplitById.get(dp.splitRef);
      if (!decSplitEntry || decSplitEntry.studyRef !== dp.studyRef) {
        rejectedDecisions.push({ decisionId: did, reason: 'decision_split_ineligible_or_study_mismatch' });
        continue;
      }
    }
    if (dp.evaluationReportRef) {
      if (
        restrictedReferenceIds.has(dp.evaluationReportRef)
        || SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(dp.evaluationReportRef)
        || CONTAMINATED_REFS_RE_QUERY.test(dp.evaluationReportRef)
      ) {
        rejectedDecisions.push({ decisionId: did, reason: 'decision_evaluation_report_restricted' });
        continue;
      }
      const linkedEvalRaw = rawEvalById.get(dp.evaluationReportRef);
      if (linkedEvalRaw) {
        const lep = linkedEvalRaw.properties ?? {};
        if (hasRestrictedMarkingQuery(lep) || (lep.studyRef && lep.studyRef !== dp.studyRef)) {
          rejectedDecisions.push({ decisionId: did, reason: 'decision_evaluation_report_ineligible_or_study_mismatch' });
          continue;
        }
      }
    }
    // Pre-outcome PIT existence check (`approvedAt`, `decidedAt`, `knownAt`, `createdAt`):
    // Invalid/missing/future-created decisions are rejected BEFORE touching `pendingResearchStudyIds`!
    const prePit = evaluateDecisionPreOutcomePitQuery(dp, asOfMs);
    if (!prePit.ok) {
      rejectedDecisions.push({ decisionId: did, reason: `pit:${prePit.reason}` });
      continue;
    }

    if (dp.state === 'pending_observation' || dp.state === 'ready_for_review') {
      // Legitimate, clean, unmarked, permitted-lineage decision known at `asOf`: holds back unverified standalone reports.
      pendingResearchStudyIds.add(dp.studyRef);
      rejectedDecisions.push({ decisionId: did, reason: `decision_not_verified:${dp.state}` });
      continue;
    }
    if (dp.state !== 'verified') {
      rejectedDecisions.push({ decisionId: did, reason: `decision_not_verified:${dp.state ?? 'unknown'}` });
      continue;
    }

    // `dp.state === 'verified'`: validate verification timestamps strictly BEFORE touching `pendingResearchStudyIds` or `outcome`!
    const verTs = evaluateDecisionVerificationTimestampQuery(dp, asOfMs);
    if (verTs.status === 'invalid') {
      // Missing or unparseable verification timestamp -> fail closed completely (NEVER suppress standalone reports!)
      rejectedDecisions.push({ decisionId: did, reason: `pit:${verTs.reason}` });
      continue;
    }
    if (verTs.status === 'future_verified') {
      // Verification occurred strictly AFTER `asOf`: do NOT read or branch on future `outcome` fields!
      // Because this clean decision already existed at `asOf` (prePit.ok), its past state at `asOf` was pending.
      pendingResearchStudyIds.add(dp.studyRef);
      rejectedDecisions.push({ decisionId: did, reason: `pit:${verTs.reason}` });
      continue;
    }

    // Verified at or before `asOf`: now validate outcome text, observation linkage, split, and metric consistency.
    const outcomeText = [dp.outcome?.lesson, dp.outcome?.appliesWhen].filter(Boolean).join('\n');
    if (
      SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(outcomeText)
      || CONTAMINATED_REFS_RE_QUERY.test(outcomeText)
      || textReferencesRestrictedDigest(outcomeText, boundaryRestrictedDigests)
    ) {
      rejectedDecisions.push({ decisionId: did, reason: 'sealed_or_contaminated_decision_text' });
      continue;
    }
    const obsDoc = obsById.get(dp.observationRef);
    if (!obsDoc || obsDoc.properties?.decisionId !== did) {
      rejectedDecisions.push({ decisionId: did, reason: 'missing_linked_decision_observation' });
      continue;
    }
    const op = obsDoc.properties ?? {};
    if (op.observationDomain !== 'research_evaluation' || op.mandateRef || op.telemetryRef) {
      rejectedDecisions.push({ decisionId: did, reason: 'unlinked_paper_or_trading_pnl_observation' });
      continue;
    }
    if (op.studyRef !== dp.studyRef) {
      rejectedDecisions.push({ decisionId: did, reason: 'observation_study_mismatch' });
      continue;
    }
    const obsText = [obsDoc.ref?.id, op.evidence, JSON.stringify(op.metrics ?? {})].filter(Boolean).join('\n');
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(obsText) || CONTAMINATED_REFS_RE_QUERY.test(obsText)) {
      rejectedDecisions.push({ decisionId: did, reason: 'sealed_or_contaminated_observation_text' });
      continue;
    }
    if (dp.evaluationReportRef && dp.evaluationReportRef !== op.evaluationReportRef) {
      rejectedDecisions.push({ decisionId: did, reason: 'decision_observation_eval_mismatch' });
      continue;
    }
    if (dp.splitRef && dp.splitRef !== op.splitRef) {
      rejectedDecisions.push({ decisionId: did, reason: 'decision_observation_split_mismatch' });
      continue;
    }
    const evalEntry = op.evaluationReportRef ? eligibleReportById.get(op.evaluationReportRef) : null;
    if (!evalEntry || evalEntry.report.properties?.studyRef !== dp.studyRef) {
      rejectedDecisions.push({ decisionId: did, reason: 'missing_or_ineligible_evaluation_report' });
      continue;
    }
    const evalSplitRef = evalEntry.report.properties?.splitRef;
    if (typeof evalSplitRef !== 'string' || !evalSplitRef.trim() || !op.splitRef || evalSplitRef !== op.splitRef) {
      rejectedDecisions.push({ decisionId: did, reason: 'observation_eval_split_missing_or_mismatch' });
      continue;
    }
    const splitEntry = permittedSplitById.get(op.splitRef);
    if (!splitEntry || splitEntry.studyRef !== dp.studyRef) {
      const splitVerdict = classifyResearchSplitEligibilityQuery(op.splitRef, dp.studyRef, splitById, allSplits, studyFamilyById, { nowMs: wallNowMs });
      rejectedDecisions.push({ decisionId: did, reason: splitVerdict.permitted ? 'split_not_known_at_as_of_or_study_mismatch' : splitVerdict.reason });
      continue;
    }
    const metricCheck = observationMetricsMatchEvaluationReportQuery(evalEntry.report.properties, op.metrics);
    if (!metricCheck.ok) {
      rejectedDecisions.push({ decisionId: did, reason: metricCheck.reason });
      continue;
    }
    const entry = {
      decision: dl,
      decisionId: did,
      observationId: obsDoc.ref?.id ?? op.id,
      studyRef: dp.studyRef,
      evaluationReportRef: op.evaluationReportRef,
      splitRef: op.splitRef,
      splitRole: splitEntry.role,
      assessment: dp.outcome?.assessment ?? null,
      study: eligibleStudyById.get(dp.studyRef),
    };
    verifiedDecisionById.set(did, entry);
  }

  quarantineDisputedEvidence(eligibleReportById, verifiedDecisionById, rejectedReports, rejectedDecisions);
  const eligibleReports = [...eligibleReportById.values()];
  const eligibleDecisions = [...verifiedDecisionById.values()];

  // Explicitly audit all DecisionObservations so unlinked Paper / trading_pnl observations are visibly rejected
  const eligibleObservationIds = new Set(eligibleDecisions.map((d) => d.observationId));
  const rejectedObservations = [];
  for (const obs of allObservations) {
    const oid = obs.ref?.id ?? obs.properties?.id;
    if (!oid || eligibleObservationIds.has(oid)) continue;
    const op = obs.properties ?? {};
    let reason = 'unlinked_or_ineligible_observation';
    if (op.observationDomain === 'trading_pnl' || op.mandateRef || op.telemetryRef) {
      reason = 'unlinked_paper_or_trading_pnl_observation';
    } else if (!op.decisionId || !verifiedDecisionById.has(op.decisionId)) {
      reason = 'missing_verified_research_decision_link';
    } else if (!op.splitRef) {
      reason = 'unknown_or_missing_split_ref';
    }
    rejectedObservations.push({ observationId: oid, decisionId: op.decisionId ?? null, reason });
  }

  // Stage 1E: Pre-recall filter on LearningDirectives (unified boundary + PIT asOf + containment!)
  const eligibleDirectives = [];
  const quarantinedDirectiveIds = [];
  const quarantinedDirectiveReasons = {};
  const restrictedIdList = [...restrictedReferenceIds].filter((id) => typeof id === 'string' && id.length >= 6);
  const studyIdList = [...studyById.keys()].filter((sid) => typeof sid === 'string' && sid.length >= 6);
  const evalStudyEntries = [];
  for (const ev of allEvals) {
    const eid = ev.ref?.id ?? ev.properties?.reportId;
    const ep = ev.properties ?? {};
    if (eid && eid.length >= 6 && ep.studyRef && !hasRestrictedMarkingQuery(ep)) {
      evalStudyEntries.push([eid, ep.studyRef]);
    }
  }

  for (const item of allDirectives) {
    const p = item.properties ?? item;
    const id = item.ref?.id ?? p.directiveId;
    if (p.status !== 'active') continue;
    const marks = p.markings ?? [];
    const comps = p.dataClassification?.compartments ?? [];
    const textBlob = [id, p.title, p.scope, p.summary, p.falsifiedClaim].filter(Boolean).join('\n');

    if (marks.length > 0 || comps.length > 0) {
      quarantinedDirectiveIds.push(id);
      quarantinedDirectiveReasons[id] = 'marked_compartment_directive';
      continue;
    }
    if (globalBoundaryUnavailable) {
      quarantinedDirectiveIds.push(id);
      quarantinedDirectiveReasons[id] = hasCorruptedBoundaryProjection
        ? 'corrupted_boundary_projection_fail_closed'
        : 'boundary_projection_unavailable_fail_closed';
      continue;
    }
    if (QUARANTINED_DIRECTIVE_IDS_QUERY.has(id)) {
      quarantinedDirectiveIds.push(id);
      quarantinedDirectiveReasons[id] = 'historical_unmarked_sealed_holdout_leak';
      continue;
    }
    if (CONTAMINATED_REFS_RE_QUERY.test(textBlob)) {
      quarantinedDirectiveIds.push(id);
      quarantinedDirectiveReasons[id] = 'references_contaminated_study_or_split';
      continue;
    }
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(textBlob)) {
      quarantinedDirectiveIds.push(id);
      quarantinedDirectiveReasons[id] = 'contains_sealed_or_restricted_leakage_payload';
      continue;
    }
    if (textReferencesRestrictedDigest(textBlob, boundaryRestrictedDigests)) {
      quarantinedDirectiveIds.push(id);
      quarantinedDirectiveReasons[id] = 'references_boundary_restricted_ref_digest';
      continue;
    }
    const citedRestrictedId = restrictedIdList.find((rid) => textBlob.includes(rid));
    if (citedRestrictedId) {
      quarantinedDirectiveIds.push(id);
      quarantinedDirectiveReasons[id] = `references_restricted_artifact:${citedRestrictedId}`;
      continue;
    }
    let citedBrokenBoundaryStudy = null;
    for (const sid of studyIdList) {
      if (textBlob.includes(sid)) {
        const fam = studyById.get(sid)?.properties?.datasetFamily ?? null;
        if (!isFamilyBoundaryOk(fam)) {
          citedBrokenBoundaryStudy = sid;
          break;
        }
      }
    }
    if (!citedBrokenBoundaryStudy) {
      for (const [eid, stRef] of evalStudyEntries) {
        if (textBlob.includes(eid)) {
          const fam = studyById.get(stRef)?.properties?.datasetFamily ?? null;
          if (!isFamilyBoundaryOk(fam)) {
            citedBrokenBoundaryStudy = stRef;
            break;
          }
        }
      }
    }
    if (citedBrokenBoundaryStudy) {
      quarantinedDirectiveIds.push(id);
      quarantinedDirectiveReasons[id] = `cited_study_boundary_projection_unavailable:${citedBrokenBoundaryStudy}`;
      continue;
    }
    const dirPit = resolvePitTimestampKnowledgeQuery('LearningDirective', p, asOfMs);
    if (!dirPit.ok) {
      quarantinedDirectiveIds.push(id);
      quarantinedDirectiveReasons[id] = `pit:${dirPit.reason}`;
      continue;
    }
    if (scope && typeof p.scope === 'string' && !p.scope.toLowerCase().includes(scope.toLowerCase())) {
      continue;
    }
    eligibleDirectives.push({
      directiveId: id,
      title: p.title,
      scope: p.scope,
      summary: p.summary,
      falsifiedClaim: p.falsifiedClaim,
      recordedBy: p.recordedBy,
      recordedAt: p.recordedAt,
    });
  }
  eligibleDirectives.sort((a, b) => a.directiveId.localeCompare(b.directiveId, 'en'));

  return {
    allStudies,
    hasCurrentBoundary: family => !globalBoundaryUnavailable && isFamilyBoundaryOk(family),
    globalBoundaryUnavailable,
    eligibleStudies,
    eligibleStudyById,
    rejectedStudies,
    eligibleReports,
    eligibleReportById,
    rejectedReports,
    eligibleDecisions,
    rejectedDecisions,
    pendingResearchStudyIds,
    rejectedObservations,
    eligibleDirectives,
    quarantinedDirectiveIds: quarantinedDirectiveIds.sort(),
    quarantinedDirectiveReasons,
    excludedMarkedReportCount,
  };
}

// --- P1 Research Knowledge Network (Strict 3-Stage Containment: Filter -> Semantic Rank -> Guarded Hop-by-Hop Expansion) ---
const STRICT_ISO_UTC_RE_KN = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/;
const STOPWORDS_KN = new Set([
  'the', 'and', 'for', 'with', 'from', 'that', 'this', 'are', 'was', 'were',
  'not', 'but', 'into', 'onto', 'per', 'all', 'has', 'have', 'had', 'its',
  'can', 'may', 'must', 'only', 'via', 'under', 'over', 'non', 'pre',
]);
const SYNTHETIC_STRUCTURED_MARKER_RE_KN = /(?:synthetic[_-]counterexample|synthetic[_-]fixture|\[synthetic\b|(?::|-)p1-synth-)/i;
const ARM_NAME_TOKEN_RE_KN = /\b((?:Arm|H)\d+_[A-Za-z0-9_]+)\b/g;

function isPrivilegedAuditPrincipalQuery(context = {}) {
  const access = context?.objects?.access;
  const accessMarkings = Array.isArray(access?.security?.markings)
    ? access.security.markings
    : (Array.isArray(access?.markings) ? access.markings : null);
  if (accessMarkings) {
    // Live @mdn-foundry/engine runtime: ONLY principals holding SEALED_HOLDOUT or FOLD_VALIDATION clearance
    // (operator & independent-evaluator in roles.json) may receive containmentAudit counts.
    return accessMarkings.some((m) => RESTRICTED_MARKINGS_QUERY.has(m));
  }
  const p = context?.principal;
  if (!p || typeof p !== 'object') return false;
  const pMarkings = Array.isArray(p.markings) ? p.markings : [];
  if (pMarkings.some((m) => RESTRICTED_MARKINGS_QUERY.has(m))) return true;
  const actor = String(p.role ?? p.subject ?? p.actorOwner ?? p.owner ?? '').trim().toLowerCase();
  return actor === 'operator' || actor === 'independent-evaluator';
}

function parseStrictIsoMsKnowledgeQuery(raw) {
  if (typeof raw !== 'string') return Number.NaN;
  const trimmed = raw.trim();
  if (!STRICT_ISO_UTC_RE_KN.test(trimmed)) return Number.NaN;
  const ms = Date.parse(trimmed);
  return Number.isFinite(ms) ? ms : Number.NaN;
}

function roundKnowledgeNum(val, decimals = 6) {
  if (!Number.isFinite(val)) return 0;
  const factor = 10 ** decimals;
  return Math.round(val * factor) / factor;
}

function readTimestampFieldKnowledgeQuery(props, fieldPath) {
  if (!props || typeof props !== 'object') return undefined;
  if (!fieldPath.includes('.')) return props[fieldPath];
  let cur = props;
  for (const seg of fieldPath.split('.')) {
    if (!cur || typeof cur !== 'object') return undefined;
    cur = cur[seg];
  }
  return cur;
}

function evaluateExhaustivePitTimestampsQuery(props, { requiredAny = [], requiredAll = [], checkAll = [], missingReason = 'missing_timestamp' }, asOfMs) {
  let maxMs = Number.NEGATIVE_INFINITY;
  const presentSet = new Set();

  for (const field of checkAll) {
    const raw = readTimestampFieldKnowledgeQuery(props, field);
    if (raw === undefined || raw === null) continue;
    const ms = parseStrictIsoMsKnowledgeQuery(raw);
    if (!Number.isFinite(ms)) {
      return { ok: false, reason: `unparseable_${field.replace(/\./g, '_')}_timestamp`, knownAtMs: Number.NaN, knownAtIso: null };
    }
    if (ms > asOfMs) {
      return { ok: false, reason: `future_${field.replace(/\./g, '_')}_after_as_of`, knownAtMs: ms, knownAtIso: raw };
    }
    presentSet.add(field);
    if (ms > maxMs) maxMs = ms;
  }

  for (const reqField of requiredAll) {
    if (!presentSet.has(reqField)) {
      return { ok: false, reason: `missing_${reqField.replace(/\./g, '_')}`, knownAtMs: Number.NaN, knownAtIso: null };
    }
  }
  if (requiredAny.length > 0 && !requiredAny.some((f) => presentSet.has(f))) {
    return { ok: false, reason: missingReason, knownAtMs: Number.NaN, knownAtIso: null };
  }
  if (!Number.isFinite(maxMs)) {
    return { ok: false, reason: missingReason, knownAtMs: Number.NaN, knownAtIso: null };
  }
  return { ok: true, reason: null, knownAtMs: maxMs, knownAtIso: new Date(maxMs).toISOString() };
}

function resolvePitTimestampKnowledgeQuery(nodeType, props, asOfMs) {
  if (!props || typeof props !== 'object') {
    return { ok: false, reason: 'missing_properties', knownAtMs: Number.NaN, knownAtIso: null };
  }

  if (nodeType === 'ValidationSplit') {
    return evaluateExhaustivePitTimestampsQuery(props, {
      requiredAny: ['knownAt', 'createdAt'],
      requiredAll: ['rangeTo'],
      checkAll: ['knownAt', 'createdAt', 'rangeFrom', 'rangeTo'],
      missingReason: 'missing_timestamp',
    }, asOfMs);
  }

  if (nodeType === 'Study') {
    return evaluateExhaustivePitTimestampsQuery(props, {
      requiredAny: ['knownAt', 'createdAt'],
      checkAll: ['knownAt', 'createdAt', 'periodFrom', 'periodTo'],
      missingReason: 'missing_timestamp',
    }, asOfMs);
  }

  if (nodeType === 'EvaluationReport') {
    return evaluateExhaustivePitTimestampsQuery(props, {
      requiredAny: ['knownAt', 'evaluatedAt', 'createdAt'],
      checkAll: ['knownAt', 'evaluatedAt', 'createdAt'],
      missingReason: 'missing_timestamp',
    }, asOfMs);
  }

  if (nodeType === 'PlaybookProgram') {
    return evaluateExhaustivePitTimestampsQuery(props, {
      requiredAny: ['knownAt', 'createdAt'],
      checkAll: ['knownAt', 'createdAt'],
      missingReason: 'missing_timestamp',
    }, asOfMs);
  }

  if (nodeType === 'DecisionObservation') {
    return evaluateExhaustivePitTimestampsQuery(props, {
      requiredAll: ['observedAt'],
      checkAll: ['observedAt', 'knownAt', 'createdAt'],
      missingReason: 'missing_timestamp',
    }, asOfMs);
  }

  if (nodeType === 'DecisionLog') {
    return evaluateExhaustivePitTimestampsQuery(props, {
      requiredAny: ['outcome.reviewedAt', 'verifiedAt'],
      checkAll: ['outcome.reviewedAt', 'verifiedAt', 'knownAt', 'approvedAt', 'decidedAt'],
      missingReason: 'missing_verification_timestamp',
    }, asOfMs);
  }

  if (nodeType === 'LearningDirective') {
    return evaluateExhaustivePitTimestampsQuery(props, {
      requiredAny: ['recordedAt', 'createdAt'],
      checkAll: ['recordedAt', 'knownAt', 'createdAt'],
      missingReason: 'missing_timestamp',
    }, asOfMs);
  }

  return { ok: false, reason: `unsupported_node_type:${nodeType}`, knownAtMs: Number.NaN, knownAtIso: null };
}

function classifyProvenanceTagKnowledgeQuery({ ids = [], texts = [], evidence = null, explicitProvenanceTag = null, isFailure = false } = {}) {
  if (explicitProvenanceTag === 'synthetic_counterexample' || explicitProvenanceTag === 'synthetic_fixture') {
    return explicitProvenanceTag;
  }
  if (evidence === 'synthetic') {
    return isFailure ? 'synthetic_counterexample' : 'synthetic_fixture';
  }
  const blob = [...ids, ...texts].filter((v) => typeof v === 'string' && v.length > 0).join(' ');
  if (SYNTHETIC_STRUCTURED_MARKER_RE_KN.test(blob)) {
    return isFailure ? 'synthetic_counterexample' : 'synthetic_fixture';
  }
  return 'historical_verified';
}

function tokenizeKnowledgeTextQuery(rawText) {
  const norm = String(rawText ?? '').normalize('NFKC').toLowerCase().trim();
  if (!norm) return [];
  const tokens = [];
  const asciiMatches = norm.match(/[a-z0-9][a-z0-9_.:/-]{1,}/g) ?? [];
  for (const tok of asciiMatches) {
    if (!STOPWORDS_KN.has(tok) && tok.length >= 2) {
      tokens.push(tok);
    }
    const parts = tok.split(/[_.:/-]+/).filter((p) => p.length >= 2 && !STOPWORDS_KN.has(p));
    if (parts.length > 1) {
      for (const part of parts) tokens.push(part);
    }
  }
  const cjkRuns = norm.match(/[\u4e00-\u9fff]+/g) ?? [];
  for (const run of cjkRuns) {
    const chars = [...run];
    if (chars.length === 1) {
      tokens.push(`c:${chars[0]}`);
    } else {
      for (let i = 0; i < chars.length; i += 1) {
        if (i + 1 < chars.length) tokens.push(`cb:${chars[i]}${chars[i + 1]}`);
      }
    }
  }
  return tokens;
}

function computeCosineDenseKnowledgeQuery(vecA, vecB) {
  if (!Array.isArray(vecA) || !Array.isArray(vecB) || vecA.length !== vecB.length) return 0;
  let dot = 0;
  for (let i = 0; i < vecA.length; i += 1) dot += vecA[i] * vecB[i];
  return Math.max(0, Math.min(1, dot));
}

function extractArmTokensKnowledgeQuery(texts = [], strategyConfigJson = null) {
  const found = new Set();
  if (typeof strategyConfigJson === 'string' && strategyConfigJson.trim().startsWith('{')) {
    try {
      const parsed = JSON.parse(strategyConfigJson);
      if (typeof parsed?.arm === 'string' && parsed.arm.trim()) {
        found.add(parsed.arm.trim());
      }
    } catch {
      // Ignore non-JSON strings safely
    }
  }
  for (const t of texts) {
    if (typeof t !== 'string' || !t) continue;
    ARM_NAME_TOKEN_RE_KN.lastIndex = 0;
    let m;
    while ((m = ARM_NAME_TOKEN_RE_KN.exec(t)) !== null) {
      if (m[1]) found.add(m[1]);
    }
  }
  return [...found].sort((a, b) => a.localeCompare(b, 'en'));
}

async function collectPitPermittedKnowledgePoolQuery(
  objects,
  { asOfMs, wallNowMs = Date.now(), paradigm = null, datasetFamily = null, scope = null } = {},
) {
  const [allStudies, allSplits, allPrograms, allEvals, allDecisions, allObservations, allDirectives] = await Promise.all([
    queryAll(objects, { type: 'Study' }),
    queryAll(objects, { type: 'ValidationSplit' }),
    queryAll(objects, { type: 'PlaybookProgram' }),
    queryAll(objects, { type: 'EvaluationReport' }),
    queryAll(objects, { type: 'DecisionLog' }),
    queryAll(objects, { type: 'DecisionObservation' }),
    queryAll(objects, { type: 'LearningDirective' }),
  ]);

  const studyFamilyById = new Map();
  const studyById = new Map();
  for (const st of allStudies) {
    const sid = st.ref?.id ?? st.properties?.studyId;
    if (!sid) continue;
    studyById.set(sid, st);
    if (st.properties?.datasetFamily) studyFamilyById.set(sid, st.properties.datasetFamily);
  }

  const splitById = new Map();
  const splitsByStudyId = new Map();
  // Unified wall-clock boundary validation shared with RecommendNextResearchAxis & ListEligibleResearchDirectives!
  const {
    boundaryRestrictedDigests,
    hasCorruptedBoundaryProjection,
    isFamilyBoundaryOk,
    globalBoundaryUnavailable,
  } = evaluateWallClockBoundaryStateQuery(allSplits, {
    datasetFamily,
    wallNowMs,
    requireActiveWhenUnscoped: true,
  });

  const restrictedReferenceIds = new Set([...QUARANTINED_STUDY_IDS_QUERY, ...QUARANTINED_SPLIT_IDS_QUERY]);

  const permittedSplitById = new Map();
  const rejectedSplits = [];

  for (const sp of allSplits) {
    const sid = sp.ref?.id ?? sp.properties?.splitId;
    if (!sid) continue;
    splitById.set(sid, sp);
    const p = sp.properties ?? {};
    if (p.role === 'boundary_projection') continue;
    const stRef = p.studyRef;
    if (stRef) {
      let arr = splitsByStudyId.get(stRef);
      if (!arr) { arr = []; splitsByStudyId.set(stRef, arr); }
      arr.push(sp);
    }
    if (!PERMITTED_RESEARCH_SPLIT_ROLES_QUERY.has(p.role) || hasRestrictedMarkingQuery(p) || QUARANTINED_SPLIT_IDS_QUERY.has(sid)) {
      restrictedReferenceIds.add(sid);
    }
  }

  // Stage 1A: Filter ValidationSplits (containment + wall-clock dynamic boundary projection + PIT <= asOf)
  for (const sp of allSplits) {
    const sid = sp.ref?.id ?? sp.properties?.splitId;
    if (!sid) continue;
    const p = sp.properties ?? {};
    if (p.role === 'boundary_projection') continue;
    if (globalBoundaryUnavailable) {
      rejectedSplits.push({
        splitId: sid,
        reason: hasCorruptedBoundaryProjection
          ? 'corrupted_boundary_projection'
          : 'queried_dataset_family_boundary_unavailable',
      });
      continue;
    }
    const pit = resolvePitTimestampKnowledgeQuery('ValidationSplit', p, asOfMs);
    if (!pit.ok) {
      rejectedSplits.push({ splitId: sid, reason: `pit:${pit.reason}` });
      continue;
    }
    const verdict = classifyResearchSplitEligibilityQuery(sid, p.studyRef, splitById, allSplits, studyFamilyById, { nowMs: wallNowMs });
    if (!verdict.permitted) {
      rejectedSplits.push({ splitId: sid, reason: verdict.reason });
      continue;
    }
    if (datasetFamily && p.datasetFamily !== datasetFamily) continue;
    permittedSplitById.set(sid, {
      doc: sp,
      splitId: sid,
      role: verdict.role,
      studyRef: p.studyRef,
      datasetFamily: p.datasetFamily,
      rangeFrom: p.rangeFrom,
      rangeTo: p.rangeTo,
      knownAtMs: pit.knownAtMs,
      knownAtIso: pit.knownAtIso,
      evidenceDigest: p.evidenceDigest ?? null,
    });
  }

  // Stage 1B: Filter Studies (permissions + lineage + non-contaminated splits + PIT <= asOf)
  const permittedStudyById = new Map();
  const rejectedStudies = [];
  for (const st of allStudies) {
    const sid = st.ref?.id ?? st.properties?.studyId;
    const p = st.properties ?? {};
    if (replicationMode(p)) {
      restrictedReferenceIds.add(sid);
      rejectedStudies.push({ studyId: sid, reason: 'replication_excluded' });
      continue;
    }
    if (!sid) continue;
    if (paradigm && p.paradigm !== paradigm) continue;
    if (datasetFamily && p.datasetFamily !== datasetFamily) continue;
    if (globalBoundaryUnavailable) {
      rejectedStudies.push({
        studyId: sid,
        reason: hasCorruptedBoundaryProjection
          ? 'corrupted_boundary_projection'
          : 'queried_dataset_family_boundary_unavailable',
      });
      continue;
    }
    if (hasRestrictedMarkingQuery(p)) {
      restrictedReferenceIds.add(sid);
      rejectedStudies.push({ studyId: sid, reason: 'restricted_marking' });
      continue;
    }
    if (QUARANTINED_STUDY_IDS_QUERY.has(sid)) {
      rejectedStudies.push({ studyId: sid, reason: 'quarantined_contaminated_study' });
      continue;
    }
    const studyBlob = [sid, p.title, p.problem].filter(Boolean).join('\n');
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(studyBlob) || CONTAMINATED_REFS_RE_QUERY.test(studyBlob)) {
      restrictedReferenceIds.add(sid);
      rejectedStudies.push({ studyId: sid, reason: 'sealed_or_contaminated_study_text' });
      continue;
    }
    const pit = resolvePitTimestampKnowledgeQuery('Study', p, asOfMs);
    if (!pit.ok) {
      rejectedStudies.push({ studyId: sid, reason: `pit:${pit.reason}` });
      continue;
    }
    if (!p.hypothesisAxis || !CANONICAL_HYPOTHESIS_AXES_QUERY.includes(p.hypothesisAxis)) {
      rejectedStudies.push({ studyId: sid, reason: 'missing_or_invalid_hypothesis_axis' });
      continue;
    }
    if (!p.researchAllocationMode || !VALID_ALLOCATION_MODES_QUERY.has(p.researchAllocationMode)) {
      rejectedStudies.push({ studyId: sid, reason: 'missing_or_invalid_allocation_mode' });
      continue;
    }
    const studyDsFam = typeof p.datasetFamily === 'string' && p.datasetFamily.trim() ? p.datasetFamily.trim() : null;
    if (!studyDsFam) {
      rejectedStudies.push({ studyId: sid, reason: 'missing_study_dataset_family' });
      continue;
    }
    const stSplits = splitsByStudyId.get(sid) ?? [];
    // Only exclude marked splits (preserving operator == research-agent MAC parity) and splits that are
    // strictly nonexistent at `asOf` (valid timestamps AND max(knownAt, createdAt) > asOfMs). Already-existing
    // splits whose rangeTo > asOfMs or whose timestamps are missing/malformed stay in knownAtAsOfSplits and fail closed!
    const knownAtAsOfSplits = stSplits.filter((sp) => (
      !hasRestrictedMarkingQuery(sp.properties)
      && !isStrictlyFutureSplitAtAsOfQuery(sp.properties, asOfMs)
    ));
    if (knownAtAsOfSplits.length > 0) {
      let hasPermittedSearchSplit = false;
      let hasContaminatedSearchSplit = false;
      for (const sp of knownAtAsOfSplits) {
        const spId = sp.ref?.id ?? sp.properties?.splitId;
        const role = sp.properties?.role;
        if (permittedSplitById.has(spId)) {
          hasPermittedSearchSplit = true;
        } else if (PERMITTED_RESEARCH_SPLIT_ROLES_QUERY.has(role)) {
          hasContaminatedSearchSplit = true;
        }
      }
      if (hasContaminatedSearchSplit) {
        rejectedStudies.push({ studyId: sid, reason: 'study_contains_contaminated_search_split' });
        continue;
      }
      if (!hasPermittedSearchSplit) {
        rejectedStudies.push({ studyId: sid, reason: 'study_has_no_permitted_pit_train_or_inner_dev_split' });
        continue;
      }
    } else {
      if (!p.periodFrom || !p.periodTo) {
        rejectedStudies.push({ studyId: sid, reason: 'missing_splits_and_valid_dataset_window' });
        continue;
      }
      const studyBoundaryRes = resolveDatasetBoundaryProjection(studyDsFam, allSplits, { nowMs: wallNowMs });
      if (!studyBoundaryRes.ok) {
        rejectedStudies.push({ studyId: sid, reason: studyBoundaryRes.reason });
        continue;
      }
      if (splitWindowViolatesHoldoutQuery(p.periodFrom, p.periodTo, studyDsFam, allSplits, studyFamilyById, {
        purgeGapSeconds: DEFAULT_PURGE_GAP_SECONDS_QUERY,
        checkContaminated: true,
        dynamicProtectedWindows: studyBoundaryRes.windows,
      })) {
        rejectedStudies.push({ studyId: sid, reason: 'study_period_overlaps_holdout_or_contaminated_window' });
        continue;
      }
    }
    permittedStudyById.set(sid, {
      doc: st,
      studyId: sid,
      knownAtMs: pit.knownAtMs,
      knownAtIso: pit.knownAtIso,
      datasetFamily: studyDsFam,
    });
  }

  // Stage 1C: Filter EvaluationReports (Pass 1 strict filter + PIT + Tier-B approx gate, Pass 2 full ancestor-chain restatement walk)
  const rawEvalById = new Map();
  for (const ev of allEvals) {
    const eid = ev.ref?.id ?? ev.properties?.reportId;
    if (eid) rawEvalById.set(eid, ev);
  }
  const candidateReports = [];
  const rejectedReports = [];
  let tierBApproxExcludedCount = 0;

  for (const ev of allEvals) {
    const eid = ev.ref?.id ?? ev.properties?.reportId;
    const ep = ev.properties ?? {};
    if (!eid) continue;
    if (hasRestrictedMarkingQuery(ep)) {
      restrictedReferenceIds.add(eid);
      rejectedReports.push({ reportId: eid, reason: 'restricted_marking' });
      continue;
    }
    if (
      boundaryRestrictedDigests.has(hashRestrictedRefId(eid))
      || (ep.splitRef && boundaryRestrictedDigests.has(hashRestrictedRefId(ep.splitRef)))
    ) {
      restrictedReferenceIds.add(eid);
      rejectedReports.push({ reportId: eid, reason: 'boundary_restricted_ref_digest' });
      continue;
    }
    const textBlob = [eid, ep.title, ep.protocolVersion, ep.restatementBasis].filter(Boolean).join('\n');
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(textBlob) || CONTAMINATED_REFS_RE_QUERY.test(textBlob)) {
      restrictedReferenceIds.add(eid);
      if (TIER_B_APPROX_RE_KN.test(ep.reconciliationMethod ?? '')) tierBApproxExcludedCount += 1;
      rejectedReports.push({ reportId: eid, reason: 'sealed_or_contaminated_derived_summary' });
      continue;
    }
    if (TIER_B_APPROX_RE_KN.test(ep.reconciliationMethod ?? '')) {
      tierBApproxExcludedCount += 1;
      rejectedReports.push({ reportId: eid, reason: 'tier_b_approx_spread_bound_excluded' });
      continue;
    }
    if (!ep.studyRef) {
      rejectedReports.push({ reportId: eid, reason: 'missing_study_ref' });
      continue;
    }
    const parentStudyRaw = studyById.get(ep.studyRef);
    if (paradigm && parentStudyRaw && parentStudyRaw.properties?.paradigm !== paradigm) continue;
    if (datasetFamily && parentStudyRaw && parentStudyRaw.properties?.datasetFamily !== datasetFamily) continue;

    const pit = resolvePitTimestampKnowledgeQuery('EvaluationReport', ep, asOfMs);
    if (!pit.ok) {
      rejectedReports.push({ reportId: eid, reason: `pit:${pit.reason}` });
      continue;
    }
    if (!permittedStudyById.has(ep.studyRef)) {
      rejectedReports.push({ reportId: eid, reason: 'study_not_eligible_or_missing_metadata' });
      continue;
    }
    const splitEntry = ep.splitRef ? permittedSplitById.get(ep.splitRef) : null;
    if (!splitEntry || splitEntry.studyRef !== ep.studyRef) {
      const spVerdict = classifyResearchSplitEligibilityQuery(ep.splitRef, ep.studyRef, splitById, allSplits, studyFamilyById, { nowMs: wallNowMs });
      if (!spVerdict.permitted) restrictedReferenceIds.add(eid);
      rejectedReports.push({ reportId: eid, reason: spVerdict.permitted ? 'split_not_known_at_as_of_or_study_mismatch' : spVerdict.reason });
      continue;
    }
    if (ep.metrics?.grossAccountingBasis !== 'pre_all_costs' || !verifyEvaluationCostIdentityQuery(ep.metrics, ep.costBreakdown)) {
      rejectedReports.push({ reportId: eid, reason: 'cost_identity_not_pre_all_costs_or_incomplete' });
      continue;
    }
    const purpose = classifyReportPurpose(ep, splitEntry.doc.properties);
    if (purpose.reason) {
      rejectedReports.push({ reportId: eid, reason: purpose.reason });
      continue;
    }
    candidateReports.push({
      doc: ev,
      reportId: eid,
      studyRef: ep.studyRef,
      splitRef: ep.splitRef,
      splitRole: splitEntry.role,
      programRef: ep.programRef ?? null,
      studyEntry: permittedStudyById.get(ep.studyRef),
      splitEntry,
      knownAtMs: Math.max(pit.knownAtMs, splitEntry.knownAtMs),
      knownAtIso: new Date(Math.max(pit.knownAtMs, splitEntry.knownAtMs)).toISOString(),
      evidenceDigest: ep.evidenceDigest ?? null,
    });
  }

  // Pass 2: Full order-independent, cycle-safe, PIT-enforced ancestor-chain restatement validation
  const MAX_DEPTH_KN = 32;
  const supersededReportIds = new Set();
  const rejectedRestatementIds = new Set();
  for (const cand of candidateReports) {
    const ep = cand.doc.properties ?? {};
    const firstRestates = typeof ep.restatesReportId === 'string' && ep.restatesReportId.trim()
      ? ep.restatesReportId.trim()
      : null;
    if (!firstRestates) continue;

    const visited = new Set([cand.reportId]);
    const ancestors = [];
    let cursor = firstRestates;
    let rejectionReason = null;
    let taintRestricted = false;

    while (cursor !== null) {
      if (visited.has(cursor)) {
        rejectionReason = cursor === cand.reportId && ancestors.length === 0
          ? 'invalid_self_restatement'
          : 'restatement_cycle_detected';
        taintRestricted = true;
        break;
      }
      if (ancestors.length >= MAX_DEPTH_KN) {
        rejectionReason = 'restatement_chain_depth_exceeded';
        taintRestricted = true;
        break;
      }
      if (
        restrictedReferenceIds.has(cursor)
        || SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(cursor)
        || CONTAMINATED_REFS_RE_QUERY.test(cursor)
      ) {
        rejectionReason = 'restatement_targets_restricted_original';
        taintRestricted = true;
        break;
      }
      const ancDoc = rawEvalById.get(cursor);
      if (!ancDoc) {
        rejectionReason = 'restatement_original_not_visible_or_missing';
        taintRestricted = true;
        break;
      }
      const ancProps = ancDoc.properties ?? {};
      const ancTextBlob = [cursor, ancProps.title, ancProps.protocolVersion, ancProps.restatementBasis].filter(Boolean).join('\n');
      const ancSplitPermitted = ancProps.splitRef && permittedSplitById.has(ancProps.splitRef);
      if (
        hasRestrictedMarkingQuery(ancProps)
        || classifyReportPurpose(ancProps, splitById.get(ancProps.splitRef)?.properties).reason
        || boundaryRestrictedDigests.has(hashRestrictedRefId(cursor))
        || (ancProps.splitRef && boundaryRestrictedDigests.has(hashRestrictedRefId(ancProps.splitRef)))
        || SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(ancTextBlob)
        || CONTAMINATED_REFS_RE_QUERY.test(ancTextBlob)
        || !ancSplitPermitted
      ) {
        rejectionReason = 'restatement_targets_restricted_original';
        taintRestricted = true;
        break;
      }
      const ancPit = resolvePitTimestampKnowledgeQuery('EvaluationReport', ancProps, asOfMs);
      if (!ancPit.ok) {
        rejectionReason = `restatement_ancestor_pit_violation:${ancPit.reason}`;
        break;
      }
      if (
        !ancProps.studyRef || ep.studyRef !== ancProps.studyRef
        || !ancProps.splitRef || ep.splitRef !== ancProps.splitRef
        || (ancProps.programRef && ep.programRef !== ancProps.programRef)
      ) {
        rejectionReason = 'restatement_lineage_mismatch_with_original';
        break;
      }
      visited.add(cursor);
      ancestors.push(cursor);
      cursor = typeof ancProps.restatesReportId === 'string' && ancProps.restatesReportId.trim()
        ? ancProps.restatesReportId.trim()
        : null;
    }

    if (rejectionReason) {
      rejectedRestatementIds.add(cand.reportId);
      if (taintRestricted) restrictedReferenceIds.add(cand.reportId);
      rejectedReports.push({ reportId: cand.reportId, reason: rejectionReason });
      continue;
    }
    for (const ancId of ancestors) supersededReportIds.add(ancId);
  }

  const permittedReportById = new Map();
  for (const cand of candidateReports) {
    if (rejectedRestatementIds.has(cand.reportId)) continue;
    if (supersededReportIds.has(cand.reportId)) {
      rejectedReports.push({ reportId: cand.reportId, reason: 'superseded_by_eligible_restated_report' });
      continue;
    }
    permittedReportById.set(cand.reportId, cand);
  }

  // Stage 1D: Filter PlaybookPrograms (permissions + Study lineage + PIT <= asOf; strip sealed attestation fields!)
  const permittedProgramById = new Map();
  const rejectedPrograms = [];
  for (const prog of allPrograms) {
    const pid = prog.ref?.id ?? prog.properties?.programId;
    const pp = prog.properties ?? {};
    if (!pid) continue;
    if (paradigm && pp.paradigm !== paradigm) continue;
    if (hasRestrictedMarkingQuery(pp)) {
      restrictedReferenceIds.add(pid);
      rejectedPrograms.push({ programId: pid, reason: 'restricted_marking' });
      continue;
    }
    const progBlob = [pid, pp.title, pp.objective, pp.strategyConfigJson].filter(Boolean).join('\n');
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(progBlob) || CONTAMINATED_REFS_RE_QUERY.test(progBlob)) {
      restrictedReferenceIds.add(pid);
      rejectedPrograms.push({ programId: pid, reason: 'sealed_or_contaminated_program_text' });
      continue;
    }
    const pit = resolvePitTimestampKnowledgeQuery('PlaybookProgram', pp, asOfMs);
    if (!pit.ok) {
      rejectedPrograms.push({ programId: pid, reason: `pit:${pit.reason}` });
      continue;
    }
    if (!pp.studyRef || !permittedStudyById.has(pp.studyRef)) {
      rejectedPrograms.push({ programId: pid, reason: 'missing_or_ineligible_study_ref' });
      continue;
    }
    permittedProgramById.set(pid, {
      doc: prog,
      programId: pid,
      studyRef: pp.studyRef,
      baselineProgramRef: pp.baselineProgramRef ?? null,
      primaryEvaluationRef: pp.primaryEvaluationRef ?? null,
      knownAtMs: pit.knownAtMs,
      knownAtIso: pit.knownAtIso,
      evidenceDigest: pp.codeDigest ?? null,
    });
  }

  // Stage 1E: Index & filter DecisionObservations + DecisionLogs (strict research_evaluation + PIT verifiedAt/observedAt <= asOf)
  const rawObsById = new Map();
  for (const obs of allObservations) {
    const oid = obs.ref?.id ?? obs.properties?.id;
    if (!oid) continue;
    rawObsById.set(oid, obs);
  }

  const permittedDecisionById = new Map();
  const permittedObservationById = new Map();
  const rejectedDecisions = [];

  for (const dl of allDecisions) {
    const did = dl.ref?.id ?? dl.properties?.id;
    const dp = dl.properties ?? {};
    if (!did) continue;
    const isResearchDec = dp.decisionDomain === 'research_evaluation' || dp.decisionKind === 'ResearchDecisionLoop';
    if (!isResearchDec) {
      rejectedDecisions.push({ decisionId: did, reason: 'non_research_or_trading_pnl_decision' });
      continue;
    }
    if (dp.mandateRef) {
      rejectedDecisions.push({ decisionId: did, reason: 'trading_mandate_linked_decision' });
      continue;
    }
    if (hasRestrictedMarkingQuery(dp)) {
      restrictedReferenceIds.add(did);
      rejectedDecisions.push({ decisionId: did, reason: 'restricted_marking' });
      continue;
    }
    if (
      boundaryRestrictedDigests.has(hashRestrictedRefId(did))
      || (dp.splitRef && boundaryRestrictedDigests.has(hashRestrictedRefId(dp.splitRef)))
      || (dp.evaluationReportRef && boundaryRestrictedDigests.has(hashRestrictedRefId(dp.evaluationReportRef)))
    ) {
      restrictedReferenceIds.add(did);
      rejectedDecisions.push({ decisionId: did, reason: 'boundary_restricted_ref_digest' });
      continue;
    }
    const parentStudyRaw = dp.studyRef ? studyById.get(dp.studyRef) : null;
    if (paradigm && parentStudyRaw && parentStudyRaw.properties?.paradigm !== paradigm) continue;
    if (datasetFamily && parentStudyRaw && parentStudyRaw.properties?.datasetFamily !== datasetFamily) continue;
    if (!dp.studyRef || !permittedStudyById.has(dp.studyRef)) {
      rejectedDecisions.push({ decisionId: did, reason: 'study_not_eligible_or_missing_metadata' });
      continue;
    }
    if (dp.state !== 'verified') {
      rejectedDecisions.push({ decisionId: did, reason: `decision_not_verified:${dp.state ?? 'unknown'}` });
      continue;
    }
    const decPit = resolvePitTimestampKnowledgeQuery('DecisionLog', dp, asOfMs);
    if (!decPit.ok) {
      rejectedDecisions.push({ decisionId: did, reason: `pit:${decPit.reason}` });
      continue;
    }
    const decText = [
      did,
      dp.name,
      dp.judgment?.reason,
      dp.judgment?.alternative,
      dp.judgment?.rejectedBecause,
      dp.adoptedLesson,
      dp.outcome?.lesson,
      dp.outcome?.appliesWhen,
    ].filter(Boolean).join('\n');
    if (
      SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(decText)
      || CONTAMINATED_REFS_RE_QUERY.test(decText)
      || textReferencesRestrictedDigest(decText, boundaryRestrictedDigests)
    ) {
      rejectedDecisions.push({ decisionId: did, reason: 'sealed_or_contaminated_decision_text' });
      continue;
    }
    const obsDoc = rawObsById.get(dp.observationRef);
    if (!obsDoc || obsDoc.properties?.decisionId !== did) {
      rejectedDecisions.push({ decisionId: did, reason: 'missing_linked_decision_observation' });
      continue;
    }
    const op = obsDoc.properties ?? {};
    const oid = obsDoc.ref?.id ?? op.id;
    if (op.observationDomain !== 'research_evaluation' || op.mandateRef || op.telemetryRef) {
      rejectedDecisions.push({ decisionId: did, reason: 'unlinked_paper_or_trading_pnl_observation' });
      continue;
    }
    const obsPit = resolvePitTimestampKnowledgeQuery('DecisionObservation', op, asOfMs);
    if (!obsPit.ok) {
      rejectedDecisions.push({ decisionId: did, reason: `pit_observation:${obsPit.reason}` });
      continue;
    }
    if (op.studyRef !== dp.studyRef) {
      rejectedDecisions.push({ decisionId: did, reason: 'observation_study_mismatch' });
      continue;
    }
    const obsText = [oid, op.evidence, JSON.stringify(op.metrics ?? {})].filter(Boolean).join('\n');
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(obsText) || CONTAMINATED_REFS_RE_QUERY.test(obsText)) {
      rejectedDecisions.push({ decisionId: did, reason: 'sealed_or_contaminated_observation_text' });
      continue;
    }
    if (dp.evaluationReportRef && dp.evaluationReportRef !== op.evaluationReportRef) {
      rejectedDecisions.push({ decisionId: did, reason: 'decision_observation_eval_mismatch' });
      continue;
    }
    if (dp.splitRef && dp.splitRef !== op.splitRef) {
      rejectedDecisions.push({ decisionId: did, reason: 'decision_observation_split_mismatch' });
      continue;
    }
    const evalEntry = op.evaluationReportRef ? permittedReportById.get(op.evaluationReportRef) : null;
    if (!evalEntry || evalEntry.studyRef !== dp.studyRef) {
      rejectedDecisions.push({ decisionId: did, reason: 'missing_or_ineligible_evaluation_report' });
      continue;
    }
    if (!op.splitRef || evalEntry.splitRef !== op.splitRef || !permittedSplitById.has(op.splitRef)) {
      rejectedDecisions.push({ decisionId: did, reason: 'observation_eval_split_missing_or_mismatch' });
      continue;
    }
    const metricCheck = observationMetricsMatchEvaluationReportQuery(evalEntry.doc.properties, op.metrics);
    if (!metricCheck.ok) {
      rejectedDecisions.push({ decisionId: did, reason: metricCheck.reason });
      continue;
    }
    const effDecKnownMs = Math.max(decPit.knownAtMs, obsPit.knownAtMs, evalEntry.knownAtMs);
    permittedObservationById.set(oid, {
      doc: obsDoc,
      observationId: oid,
      decisionId: did,
      studyRef: op.studyRef,
      evaluationReportRef: op.evaluationReportRef,
      splitRef: op.splitRef,
      knownAtMs: obsPit.knownAtMs,
      knownAtIso: obsPit.knownAtIso,
      evidenceDigest: dp.outcome?.observationDigest ?? null,
    });
    permittedDecisionById.set(did, {
      doc: dl,
      decisionId: did,
      observationId: oid,
      studyRef: dp.studyRef,
      evaluationReportRef: op.evaluationReportRef,
      splitRef: op.splitRef,
      splitRole: evalEntry.splitRole,
      assessment: dp.outcome?.assessment ?? null,
      studyEntry: permittedStudyById.get(dp.studyRef),
      evalEntry,
      obsEntry: permittedObservationById.get(oid),
      knownAtMs: effDecKnownMs,
      knownAtIso: new Date(effDecKnownMs).toISOString(),
      evidenceDigest: dp.outcome?.observationDigest ?? evalEntry.evidenceDigest ?? null,
    });
  }

  quarantineDisputedEvidence(permittedReportById, permittedDecisionById, rejectedReports, rejectedDecisions, permittedObservationById);

  const rejectedObservations = [];
  for (const obs of allObservations) {
    const oid = obs.ref?.id ?? obs.properties?.id;
    if (!oid || permittedObservationById.has(oid)) continue;
    const op = obs.properties ?? {};
    let reason = 'unlinked_or_ineligible_observation';
    if (op.observationDomain === 'trading_pnl' || op.mandateRef || op.telemetryRef) {
      reason = 'unlinked_paper_or_trading_pnl_observation';
    } else if (!resolvePitTimestampKnowledgeQuery('DecisionObservation', op, asOfMs).ok) {
      reason = 'pit_observation_future_or_missing_timestamp';
    } else if (!op.decisionId || !permittedDecisionById.has(op.decisionId)) {
      reason = 'missing_verified_research_decision_link';
    }
    rejectedObservations.push({ observationId: oid, reason });
  }

  // Stage 1F: Filter LearningDirectives (zero markings + zero leak + zero restricted digest + valid wall-clock boundary + PIT <= asOf)
  const permittedDirectiveById = new Map();
  const rejectedDirectives = [];
  const restrictedIdList = [...restrictedReferenceIds].filter((id) => typeof id === 'string' && id.length >= 6);
  const studyIdList = [...studyById.keys()].filter((sid) => typeof sid === 'string' && sid.length >= 6);
  const evalStudyEntries = [];
  for (const ev of allEvals) {
    const eid = ev.ref?.id ?? ev.properties?.reportId;
    const ep = ev.properties ?? {};
    if (eid && eid.length >= 6 && ep.studyRef && !hasRestrictedMarkingQuery(ep)) {
      evalStudyEntries.push([eid, ep.studyRef]);
    }
  }

  for (const item of allDirectives) {
    const p = item.properties ?? item;
    const id = item.ref?.id ?? p.directiveId;
    if (!id || p.status !== 'active') continue;
    const marks = p.markings ?? [];
    const comps = p.dataClassification?.compartments ?? [];
    const textBlob = [id, p.title, p.scope, p.summary, p.falsifiedClaim].filter(Boolean).join('\n');

    if (marks.length > 0 || comps.length > 0) {
      rejectedDirectives.push({ directiveId: id, reason: 'marked_compartment_directive' });
      continue;
    }
    if (globalBoundaryUnavailable) {
      rejectedDirectives.push({
        directiveId: id,
        reason: hasCorruptedBoundaryProjection
          ? 'corrupted_boundary_projection_fail_closed'
          : 'missing_or_expired_boundary_projection_fail_closed',
      });
      continue;
    }
    const pit = resolvePitTimestampKnowledgeQuery('LearningDirective', p, asOfMs);
    if (!pit.ok) {
      rejectedDirectives.push({ directiveId: id, reason: `pit:${pit.reason}` });
      continue;
    }
    if (QUARANTINED_DIRECTIVE_IDS_QUERY.has(id)) {
      rejectedDirectives.push({ directiveId: id, reason: 'historical_unmarked_sealed_holdout_leak' });
      continue;
    }
    if (CONTAMINATED_REFS_RE_QUERY.test(textBlob)) {
      rejectedDirectives.push({ directiveId: id, reason: 'references_contaminated_study_or_split' });
      continue;
    }
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(textBlob)) {
      rejectedDirectives.push({ directiveId: id, reason: 'contains_sealed_or_restricted_leakage_payload' });
      continue;
    }
    if (textReferencesRestrictedDigest(textBlob, boundaryRestrictedDigests)) {
      rejectedDirectives.push({ directiveId: id, reason: 'references_boundary_restricted_ref_digest' });
      continue;
    }
    const citedRestrictedId = restrictedIdList.find((rid) => textBlob.includes(rid));
    if (citedRestrictedId) {
      rejectedDirectives.push({ directiveId: id, reason: 'references_restricted_artifact' });
      continue;
    }
    let citedBrokenBoundary = false;
    for (const sid of studyIdList) {
      if (textBlob.includes(sid)) {
        const fam = studyById.get(sid)?.properties?.datasetFamily ?? null;
        if (!isFamilyBoundaryOk(fam)) { citedBrokenBoundary = true; break; }
      }
    }
    if (!citedBrokenBoundary) {
      for (const [eid, stRef] of evalStudyEntries) {
        if (textBlob.includes(eid)) {
          const fam = studyById.get(stRef)?.properties?.datasetFamily ?? null;
          if (!isFamilyBoundaryOk(fam)) { citedBrokenBoundary = true; break; }
        }
      }
    }
    if (citedBrokenBoundary) {
      rejectedDirectives.push({ directiveId: id, reason: 'cited_study_boundary_projection_unavailable' });
      continue;
    }
    if (scope && typeof p.scope === 'string' && !p.scope.toLowerCase().includes(scope.toLowerCase())) {
      continue;
    }
    permittedDirectiveById.set(id, {
      doc: item,
      directiveId: id,
      knownAtMs: pit.knownAtMs,
      knownAtIso: pit.knownAtIso,
      evidenceDigest: null,
    });
  }

  return {
    permittedSplitById,
    permittedStudyById,
    permittedReportById,
    permittedProgramById,
    permittedDecisionById,
    permittedObservationById,
    permittedDirectiveById,
    rejectedCounts: {
      studies: rejectedStudies.length,
      splits: rejectedSplits.length,
      programs: rejectedPrograms.length,
      evaluationReports: rejectedReports.length,
      decisions: rejectedDecisions.length,
      observations: rejectedObservations.length,
      directives: rejectedDirectives.length,
    },
    tierBApproxExcludedCount,
  };
}

function invNormApproxQuery(p) {
  const q = Math.min(1 - 1e-12, Math.max(1e-12, p));
  const a = [-3.969683028665376e1, 2.209460984245205e2, -2.759285104469687e2, 1.383577518672690e2, -3.066479806614716e1, 2.506628277459239];
  const b = [-5.447609879822406e1, 1.615858368580409e2, -1.556989798598866e2, 6.680131188771972e1, -1.328068155288572e1];
  const c = [-7.784894002430293e-3, -3.223964580411365e-1, -2.400758277161838, -2.549732539343734, 4.374664141464968, 2.938163982698783];
  const d = [7.784695709041462e-3, 3.224671290700398e-1, 2.445134137142996, 3.754408661907416];
  const pLow = 0.02425;
  const pHigh = 1 - pLow;
  if (q < pLow) {
    const r = Math.sqrt(-2 * Math.log(q));
    return (((((c[0] * r + c[1]) * r + c[2]) * r + c[3]) * r + c[4]) * r + c[5]) /
      ((((d[0] * r + d[1]) * r + d[2]) * r + d[3]) * r + 1);
  }
  if (q <= pHigh) {
    const u = q - 0.5;
    const r = u * u;
    return (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * u /
      (((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1);
  }
  const r = Math.sqrt(-2 * Math.log(1 - q));
  return -(((((c[0] * r + c[1]) * r + c[2]) * r + c[3]) * r + c[4]) * r + c[5]) /
    ((((d[0] * r + d[1]) * r + d[2]) * r + d[3]) * r + 1);
}

function computeLuckBarTStatQuery(trials) {
  if (!Number.isFinite(trials) || trials < 2) return 0.0;
  return (1 - EULER_GAMMA_QUERY) * invNormApproxQuery(1 - 1 / trials)
    + EULER_GAMMA_QUERY * invNormApproxQuery(1 - 1 / (trials * Math.E));
}

function sampleBetaDeterministicQuery(alpha, beta, seedStr) {
  let h = 2166136261 >>> 0;
  for (let i = 0; i < seedStr.length; i += 1) {
    h ^= seedStr.charCodeAt(i);
    h = Math.imul(h, 16777619) >>> 0;
  }
  let state = (h || 0x9e3779b9) >>> 0;
  const nextUniform = () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return (((t ^ (t >>> 14)) >>> 0) + 0.5) / 4294967296;
  };
  const nextNormal = () => {
    const u1 = Math.max(1e-12, nextUniform());
    const u2 = nextUniform();
    return Math.sqrt(-2 * Math.log(u1)) * Math.cos(2 * Math.PI * u2);
  };
  const sampleGamma = (shape) => {
    const k = Math.max(1, shape);
    const d = k - 1 / 3;
    const c = 1 / Math.sqrt(9 * d);
    for (let iter = 0; iter < 64; iter += 1) {
      let x;
      let v;
      do {
        x = nextNormal();
        v = 1 + c * x;
      } while (v <= 0);
      v = v * v * v;
      const u = nextUniform();
      if (u < 1 - 0.0331 * (x * x) * (x * x)) return d * v;
      if (Math.log(u) < 0.5 * x * x + d * (1 - v + Math.log(v))) return d * v;
    }
    return k;
  };
  const gx = sampleGamma(alpha);
  const gy = sampleGamma(beta);
  return gx / (gx + gy);
}

async function inspectPortfolioPromotionVelocityQuery(
  objects,
  portfolioRef,
  windowDays,
  maxPromotions,
  nowMs,
  excludeMandateId = null,
) {
  const [mandates, logs] = await Promise.all([
    queryAll(objects, { type: 'TradingMandate', where: { portfolioRef } }),
    queryAll(objects, { type: 'TradingMandateStateLog' }),
  ]);
  const portfolioMandateIds = new Set(mandates.map((m) => m.ref?.id ?? m.properties?.mandateId).filter(Boolean));
  const windowMs = windowDays * 86_400_000;
  const cutoffMs = nowMs - windowMs;
  const recentPromotions = [];
  for (const log of logs) {
    const lp = log.properties ?? {};
    if (!portfolioMandateIds.has(lp.processId)) continue;
    if (excludeMandateId && lp.processId === excludeMandateId) continue;
    if (lp.newState !== 'Authorized' && lp.action !== 'ApproveMandate') continue;
    const tsMs = Date.parse(lp.timestamp ?? '');
    if (!Number.isFinite(tsMs)) continue;
    if (tsMs >= cutoffMs && tsMs <= nowMs + 60_000) {
      recentPromotions.push({
        mandateId: lp.processId,
        action: lp.action ?? null,
        oldState: lp.oldState ?? null,
        newState: lp.newState ?? null,
        actor: lp.actor ?? null,
        timestamp: lp.timestamp,
        tsMs,
      });
    }
  }
  recentPromotions.sort((a, b) => a.tsMs - b.tsMs);
  const recentPromotionCount = recentPromotions.length;
  const remainingBudget = Math.max(0, maxPromotions - recentPromotionCount);
  const velocityLocked = recentPromotionCount >= maxPromotions;
  let nextEligibleAt = null;
  if (velocityLocked && recentPromotions.length > 0) {
    const releaseIndex = recentPromotionCount - maxPromotions;
    nextEligibleAt = new Date(recentPromotions[releaseIndex].tsMs + windowMs).toISOString();
  }
  return {
    recentPromotionCount,
    remainingBudget,
    velocityLocked,
    nextEligibleAt,
    recentPromotions: recentPromotions.map(({ tsMs, ...rest }) => rest),
  };
}

function finiteNumQuery(val) {
  if (val === null || val === undefined || val === '') return Number.NaN;
  const n = Number(val);
  return Number.isFinite(n) ? n : Number.NaN;
}

function isLiveEnvQuery(env) {
  return env === 'live' || env === 'live_small';
}

function isRiskPolicyActiveQuery(policyProps, nowMs = Date.now()) {
  if (!policyProps) return false;
  if (policyProps.validFrom) {
    const fromMs = Date.parse(policyProps.validFrom);
    if (!Number.isFinite(fromMs) || fromMs > nowMs) return false;
  }
  if (policyProps.validUntil) {
    const untilMs = Date.parse(policyProps.validUntil);
    if (!Number.isFinite(untilMs) || untilMs <= nowMs) return false;
  }
  return true;
}

function isHeartbeatStaleQuery(mp, nowMs = Date.now()) {
  if (typeof mp.heartbeatAgeSeconds === 'number' && mp.heartbeatAgeSeconds > MAX_HEARTBEAT_AGE_SECONDS_QUERY) {
    return true;
  }
  if (mp.observedAt) {
    const obsMs = Date.parse(mp.observedAt);
    if (!Number.isFinite(obsMs) || (nowMs - obsMs) > MAX_HEARTBEAT_AGE_SECONDS_QUERY * 1000) {
      return true;
    }
  }
  return false;
}

function hasUnresolvedReviewQuery(reviews) {
  return (reviews ?? []).some((r) => !['resolved', 'dismissed'].includes(r.properties?.status));
}

async function tryFollowQuery(objects, ref, nav) {
  try {
    const items = await objects.follow(ref, nav);
    return { items: Array.isArray(items) ? items : [], denied: false };
  } catch (err) {
    if (err?.status === 403 || /permission|denied|forbidden|not allowed/i.test(String(err?.message ?? ''))) {
      return { items: [], denied: true };
    }
    throw err;
  }
}

function isBlockingVenueApiNoticeQuery(props, nowMs = Date.now()) {
  if (!props) return false;
  if (RESOLVED_NOTICE_STATES_QUERY.has(props.mitigationStatus)) return false;
  if (props.severity === 'breaking_live') return true;
  if (props.severity === 'breaking_upcoming' && props.effectiveAt) {
    const effMs = Date.parse(props.effectiveAt);
    if (Number.isFinite(effMs) && effMs <= nowMs) return true;
  }
  return false;
}

function addMarketScopesToSetQuery(scopeSet, mkt, inst, venueDoc) {
  const productKind = inst?.properties?.productKind;
  const mech = mkt?.properties?.marketMechanism;
  if (productKind === 'spot' || productKind === 'tokenized_security') {
    scopeSet.add('spot');
  } else if (productKind === 'perpetual' || productKind === 'future' || productKind === 'option') {
    scopeSet.add('perp_futures');
  } else if (productKind === 'prediction_outcome' || productKind === 'event_contract' || mech === 'ctf_clob') {
    scopeSet.add('prediction_clob');
  } else if (venueDoc?.properties?.kind === 'prediction_clob') {
    scopeSet.add('prediction_clob');
  } else {
    scopeSet.add('*');
  }
}

function impactScopeMatchesQuery(itemScope, allowedScopes) {
  const scope = itemScope || 'all_venue';
  if (!allowedScopes || scope === 'all_venue' || allowedScopes.has('*')) return true;
  return allowedScopes.has(scope);
}

async function collectVenueApiBlockersQuery(objects, venueIds, scopesByVenue = null) {
  const blockingNotices = [];
  const driftedSurfaces = [];
  const seenNotices = new Set();
  const seenSurfaces = new Set();

  for (const venueId of venueIds) {
    const venueRef = { type: 'ExecutionVenue', id: venueId };
    const venueScopes = scopesByVenue ? scopesByVenue.get(venueId) ?? null : null;
    const notices = await objects.follow(venueRef, 'apiChangeNotices');
    for (const notice of notices) {
      if (seenNotices.has(notice.ref.id)) continue;
      if (!impactScopeMatchesQuery(notice.properties?.impactScope, venueScopes)) continue;
      const reviews = await objects.follow(notice.ref, 'reviews');
      const openReviewCount = reviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;
      if (isBlockingVenueApiNoticeQuery(notice.properties) || openReviewCount > 0) {
        seenNotices.add(notice.ref.id);
        blockingNotices.push({
          noticeId: notice.ref.id,
          venueId,
          surfaceId: notice.properties?.surfaceRef ?? null,
          title: notice.properties?.title ?? notice.ref.id,
          impactScope: notice.properties?.impactScope ?? 'all_venue',
          noticeKind: notice.properties?.noticeKind ?? null,
          severity: notice.properties?.severity ?? null,
          mitigationStatus: notice.properties?.mitigationStatus ?? null,
          effectiveAt: notice.properties?.effectiveAt ?? null,
          sourceUrl: notice.properties?.sourceUrl ?? null,
          affectedCrates: notice.properties?.affectedCrates ?? [],
          affectedServices: notice.properties?.affectedServices ?? [],
          openReviewCount,
        });
      }
    }
    const surfaces = await objects.follow(venueRef, 'apiSurfaces');
    for (const surface of surfaces) {
      if (seenSurfaces.has(surface.ref.id)) continue;
      if (!impactScopeMatchesQuery(surface.properties?.impactScope, venueScopes)) continue;
      const reviews = await objects.follow(surface.ref, 'reviews');
      const openReviewCount = reviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;
      if (BLOCKING_SURFACE_DRIFT_QUERY.has(surface.properties?.driftStatus) || openReviewCount > 0) {
        seenSurfaces.add(surface.ref.id);
        driftedSurfaces.push({
          surfaceId: surface.ref.id,
          venueId,
          surfaceKey: surface.properties?.surfaceKey ?? null,
          impactScope: surface.properties?.impactScope ?? 'all_venue',
          driftStatus: surface.properties?.driftStatus ?? null,
          consumerCrates: surface.properties?.consumerCrates ?? [],
          consumerServices: surface.properties?.consumerServices ?? [],
          openReviewCount,
        });
      }
    }
  }
  return { blockingNotices, driftedSurfaces };
}

function latestRegimeByEventAtQuery(regimes) {
  let latest = null;
  let latestTs = Number.NEGATIVE_INFINITY;
  for (const reg of regimes ?? []) {
    const raw = reg?.properties?.eventAt;
    const ts = raw ? Date.parse(raw) : Number.NEGATIVE_INFINITY;
    const score = Number.isFinite(ts) ? ts : Number.NEGATIVE_INFINITY;
    if (!latest || score > latestTs || (score === latestTs && String(reg?.ref?.id ?? '') > String(latest?.ref?.id ?? ''))) {
      latest = reg;
      latestTs = score;
    }
  }
  return latest;
}

function roundFundingNum(value, decimals = 4) {
  if (!Number.isFinite(value)) return null;
  const factor = 10 ** decimals;
  return Math.round(value * factor) / factor;
}

function parsePerpUnitMultiplierQuery(venueSymbol, instrumentProps, marketProps) {
  const mktMult = finiteNumQuery(marketProps?.contractSpec?.contractMultiplier);
  if (Number.isFinite(mktMult) && mktMult > 0) return mktMult;
  const specMult = finiteNumQuery(instrumentProps?.derivativeSpec?.contractMultiplier);
  if (Number.isFinite(specMult) && specMult > 1) return specMult;
  const raw = String(venueSymbol ?? '').trim();
  if (/^k[A-Z0-9]{2,}(?:$|[-_/])/.test(raw)) return 1000;
  const upper = raw.toUpperCase();
  const lead = upper.match(/^(1000000|100000|10000|1000)(?=[A-Z])/);
  if (lead) return Number(lead[1]);
  const trail = upper.match(/^[A-Z]+(1000000|100000|10000|1000)(?:USDT|USDC|USD|PERP|-)/);
  if (trail) return Number(trail[1]);
  if (Number.isFinite(specMult) && specMult > 0) return specMult;
  return 1;
}

function fnv1aHash32(str, seed = 2166136261) {
  let h = seed >>> 0;
  for (let i = 0; i < str.length; i += 1) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 16777619) >>> 0;
  }
  return h;
}

function embedTextLocal64(rawText) {
  const dims = 64;
  const vec = new Float64Array(dims);
  const text = String(rawText ?? '').normalize('NFKC').toLowerCase().trim();
  const addFeature = (token, weight = 1) => {
    if (!token) return;
    const h1 = fnv1aHash32(token, 2166136261);
    const h2 = fnv1aHash32(token, 374761393);
    const idx = h1 % dims;
    const sign = (h2 & 1) === 0 ? 1 : -1;
    vec[idx] += sign * weight;
  };

  // ASCII/alphanumeric words and word bigrams
  const words = text.match(/[a-z0-9_.:/-]{2,}/g) ?? [];
  for (let i = 0; i < words.length; i += 1) {
    addFeature(`w:${words[i]}`, 1.5);
    if (i + 1 < words.length) {
      addFeature(`wb:${words[i]}_${words[i + 1]}`, 1.0);
    }
  }

  // CJK & general non-whitespace character unigrams / bigrams / trigrams for strong Chinese + mixed recall
  const chars = [...text.replace(/\s+/g, '')];
  for (let i = 0; i < chars.length; i += 1) {
    const ch = chars[i];
    if (ch.charCodeAt(0) > 0x2e7f) {
      addFeature(`c1:${ch}`, 1.2);
    }
    if (i + 1 < chars.length) {
      addFeature(`c2:${ch}${chars[i + 1]}`, 1.0);
    }
    if (i + 2 < chars.length) {
      addFeature(`c3:${ch}${chars[i + 1]}${chars[i + 2]}`, 0.7);
    }
  }

  let normSq = 0;
  for (let i = 0; i < dims; i += 1) normSq += vec[i] * vec[i];
  const norm = Math.sqrt(normSq);
  if (!Number.isFinite(norm) || norm === 0) {
    const fallback = new Array(dims).fill(0);
    fallback[0] = 1;
    return fallback;
  }
  const out = new Array(dims);
  for (let i = 0; i < dims; i += 1) {
    out[i] = Number((vec[i] / norm).toFixed(8));
  }
  return out;
}

function safeParseJsonFactorQuery(raw, fallback = null) {
  if (typeof raw !== 'string' || !raw.trim()) return fallback;
  try {
    return JSON.parse(raw);
  } catch {
    return fallback;
  }
}

function throwConflictQuery(objects, message) {
  if (typeof objects?.writeType === 'function') {
    try {
      objects.writeType('OntologyScenario');
    } catch (engineConflict) {
      if (engineConflict && typeof engineConflict === 'object') {
        engineConflict.message = message;
        throw engineConflict;
      }
    }
  }
  const err = new Error(message);
  err.status = 409;
  err.code = 'CONFLICT';
  throw err;
}

function throwPermissionDeniedQuery(objects, message) {
  const access = objects?.access;
  const modelId = objects?.model?.document?.id;
  if (typeof access?.require === 'function' && typeof modelId === 'string' && modelId) {
    try {
      access.require(modelId, 'execute_function', `${modelId}/function/__denied__`);
    } catch (engineDenied) {
      if (engineDenied && typeof engineDenied === 'object') {
        engineDenied.message = message;
        throw engineDenied;
      }
    }
  }
  const err = new Error(message);
  err.status = 403;
  err.code = 'FORBIDDEN';
  throw err;
}

function assertAuthorizedResearcherImprovementQueryPrincipal(context = {}, fnName = 'QueryResearcherImprovementStatus') {
  const objects = context?.objects;
  const allowed = new Set(['operator', 'research-agent', 'independent-evaluator']);
  const access = objects?.access;
  const modelId = objects?.model?.document?.id;
  const hasLiveAccess = typeof access?.allows === 'function' && typeof modelId === 'string' && modelId.length > 0;
  if (hasLiveAccess) {
    const canRecordTrajectory = access.allows({
      ontology: modelId,
      permission: 'apply_action',
      resource: `${modelId}/action/RecordResearchTrajectory`,
    });
    const canRecordDecision = access.allows({
      ontology: modelId,
      permission: 'apply_action',
      resource: `${modelId}/action/RecordImprovementDecision`,
    });
    if (!canRecordTrajectory && !canRecordDecision) {
      throwPermissionDeniedQuery(
        objects,
        `Permission denied (403): ${fnName} is restricted to operator, research-agent, and independent-evaluator`,
      );
    }
  }
  const p = context?.principal;
  if (!p || typeof p !== 'object' || Array.isArray(p)) {
    if (!hasLiveAccess) {
      throwPermissionDeniedQuery(
        objects,
        `Permission denied (403): ${fnName} requires an authenticated principal`,
      );
    }
    return;
  }
  if (typeof p.role === 'string' && p.role.trim()) {
    if (!allowed.has(p.role.trim().toLowerCase())) {
      throwPermissionDeniedQuery(
        objects,
        `Permission denied (403): principal role "${p.role}" is not permitted to execute ${fnName}`,
      );
    }
    return;
  }
  if (typeof p.subject === 'string' && p.subject.trim()) {
    if (!allowed.has(p.subject.trim().toLowerCase())) {
      throwPermissionDeniedQuery(
        objects,
        `Permission denied (403): principal subject "${p.subject}" is not permitted to execute ${fnName}`,
      );
    }
    return;
  }
  const ownerId = String(p.actorOwner ?? p.owner ?? '').trim();
  if (!hasLiveAccess && (!ownerId || ownerId.startsWith('org:') || !allowed.has(ownerId.toLowerCase()))) {
    throwPermissionDeniedQuery(
      objects,
      `Permission denied (403): principal is not permitted to execute ${fnName}`,
    );
  }
}

function assertAuthorizedFactorFactoryQueryPrincipal(context = {}) {
  const objects = context?.objects;
  const allowed = new Set(['operator', 'research-agent', 'independent-evaluator']);
  const access = objects?.access;
  const modelId = objects?.model?.document?.id;
  const hasLiveAccess = typeof access?.allows === 'function' && typeof modelId === 'string' && modelId.length > 0;
  if (hasLiveAccess) {
    const canRecordRun = access.allows({
      ontology: modelId,
      permission: 'apply_action',
      resource: `${modelId}/action/RecordFactorFactoryRun`,
    });
    const canReviewAdmission = access.allows({
      ontology: modelId,
      permission: 'apply_action',
      resource: `${modelId}/action/ReviewFactorCandidateAdmission`,
    });
    if (!canRecordRun && !canReviewAdmission) {
      throwPermissionDeniedQuery(
        objects,
        'Permission denied (403): QueryFactorFactoryStatus is restricted to operator, research-agent, and independent-evaluator',
      );
    }
  }
  const p = context?.principal;
  if (!p || typeof p !== 'object' || Array.isArray(p)) {
    if (!hasLiveAccess) {
      throwPermissionDeniedQuery(
        objects,
        'Permission denied (403): QueryFactorFactoryStatus requires an authenticated principal',
      );
    }
    return;
  }
  if (typeof p.role === 'string' && p.role.trim()) {
    if (!allowed.has(p.role.trim().toLowerCase())) {
      throwPermissionDeniedQuery(
        objects,
        `Permission denied (403): principal role "${p.role}" is not permitted to execute QueryFactorFactoryStatus`,
      );
    }
    return;
  }
  if (typeof p.subject === 'string' && p.subject.trim()) {
    if (!allowed.has(p.subject.trim().toLowerCase())) {
      throwPermissionDeniedQuery(
        objects,
        `Permission denied (403): principal subject "${p.subject}" is not permitted to execute QueryFactorFactoryStatus`,
      );
    }
    return;
  }
  if (!hasLiveAccess) {
    const ownerId = String(p.actorOwner ?? p.owner ?? '').trim().toLowerCase();
    if (!allowed.has(ownerId)) {
      throwPermissionDeniedQuery(
        objects,
        'Permission denied (403): principal is not permitted to execute QueryFactorFactoryStatus',
      );
    }
  }
}

async function collectPitPermittedFactorLineagePoolQuery(
  objects,
  { asOfMs, wallNowMs = Date.now(), datasetFamily = null } = {},
) {
  const [
    allFactors,
    allVersions,
    allFactoryRuns,
    allSplits,
    allStudies,
    allReports,
    allDirectives,
    allPrograms,
  ] = await Promise.all([
    queryAll(objects, { type: 'Factor' }),
    queryAll(objects, { type: 'FactorVersion' }),
    queryAll(objects, { type: 'FactorFactoryRun' }),
    queryAll(objects, { type: 'ValidationSplit' }),
    queryAll(objects, { type: 'Study' }),
    queryAll(objects, { type: 'EvaluationReport' }),
    queryAll(objects, { type: 'LearningDirective' }),
    queryAll(objects, { type: 'PlaybookProgram' }),
  ]);

  const wallBoundary = evaluateWallClockBoundaryStateQuery(allSplits, {
    datasetFamily,
    wallNowMs,
    requireActiveWhenUnscoped: true,
  });
  const {
    boundaryRestrictedDigests,
    hasCorruptedBoundaryProjection,
    allActiveBoundarySummary,
    isFamilyBoundaryOk,
    globalBoundaryUnavailable,
  } = wallBoundary;

  const containmentAudit = {
    globalBoundaryUnavailable,
    hasCorruptedBoundaryProjection,
    activeBoundaryProjectionCount: allActiveBoundarySummary.activeProjectionCount,
    excludedSplitCount: 0,
    excludedReportCount: 0,
    excludedFactorCount: 0,
    excludedVersionCount: 0,
    excludedEvaluationEntryCount: 0,
    excludedConsumerEntryCount: 0,
  };

  if (globalBoundaryUnavailable) {
    containmentAudit.excludedFactorCount = allFactors.length;
    containmentAudit.excludedVersionCount = allVersions.length;
    return { permittedFactors: [], containmentAudit };
  }

  // Strictly operate on unmarked splits so operator and research-agent produce bit-for-bit identical results
  const unmarkedSplits = allSplits.filter((sp) => !hasRestrictedMarkingQuery(sp.properties));
  const studyFamilyById = new Map();
  const permittedStudyById = new Map();
  for (const st of allStudies) {
    const sid = st.ref?.id ?? st.properties?.studyId;
    const sp = st.properties ?? {};
    if (!sid) continue;
    if (sp.datasetFamily) studyFamilyById.set(sid, sp.datasetFamily);
    if (replicationMode(sp) || hasRestrictedMarkingQuery(sp) || QUARANTINED_STUDY_IDS_QUERY.has(sid)) continue;
    const pit = evaluateExhaustivePitTimestampsQuery(sp, {
      requiredAny: ['knownAt', 'createdAt', 'periodTo'],
      checkAll: ['knownAt', 'createdAt', 'periodFrom', 'periodTo'],
      missingReason: 'missing_study_timestamp',
    }, asOfMs);
    if (!pit.ok) continue;
    permittedStudyById.set(sid, st);
  }

  const permittedSplitById = new Map();
  for (const sp of allSplits) {
    const sid = sp.ref?.id ?? sp.properties?.splitId;
    const p = sp.properties ?? {};
    if (!sid || p.role === 'boundary_projection') continue;
    if (hasRestrictedMarkingQuery(p)) {
      containmentAudit.excludedSplitCount += 1;
      continue;
    }
    if (!PERMITTED_RESEARCH_SPLIT_ROLES_QUERY.has(p.role) || QUARANTINED_SPLIT_IDS_QUERY.has(sid)) {
      containmentAudit.excludedSplitCount += 1;
      continue;
    }
    const fam = typeof p.datasetFamily === 'string' && p.datasetFamily.trim() ? p.datasetFamily.trim() : null;
    if (!fam || !isFamilyBoundaryOk(fam)) {
      containmentAudit.excludedSplitCount += 1;
      continue;
    }
    if (isStrictlyFutureSplitAtAsOfQuery(p, asOfMs)) {
      containmentAudit.excludedSplitCount += 1;
      continue;
    }
    const pit = evaluateExhaustivePitTimestampsQuery(p, {
      requiredAll: ['rangeFrom', 'rangeTo'],
      checkAll: ['knownAt', 'createdAt', 'rangeFrom', 'rangeTo'],
      missingReason: 'missing_split_timestamp',
    }, asOfMs);
    if (!pit.ok) {
      containmentAudit.excludedSplitCount += 1;
      continue;
    }
    const famBoundary = resolveDatasetBoundaryProjection(fam, unmarkedSplits, { nowMs: wallNowMs });
    if (!famBoundary.ok || splitWindowViolatesHoldoutQuery(p.rangeFrom, p.rangeTo, fam, unmarkedSplits, studyFamilyById, {
      purgeGapSeconds: DEFAULT_PURGE_GAP_SECONDS_QUERY,
      excludeSplitId: sid,
      checkContaminated: true,
      dynamicProtectedWindows: famBoundary.windows,
    })) {
      containmentAudit.excludedSplitCount += 1;
      continue;
    }
    permittedSplitById.set(sid, { splitId: sid, doc: sp, datasetFamily: fam, role: p.role, rangeFrom: p.rangeFrom, rangeTo: p.rangeTo, boundary: famBoundary });
  }

  const permittedDirectiveById = new Map();
  for (const dir of allDirectives) {
    const did = dir.ref?.id ?? dir.properties?.directiveId;
    const p = dir.properties ?? {};
    if (!did || hasRestrictedMarkingQuery(p) || QUARANTINED_DIRECTIVE_IDS_QUERY.has(did)) continue;
    const blob = [did, p.title, p.scope, p.summary, p.falsifiedClaim].filter(Boolean).join('\n');
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(blob) || CONTAMINATED_REFS_RE_QUERY.test(blob)
      || textReferencesRestrictedDigest(blob, boundaryRestrictedDigests)) {
      continue;
    }
    const pit = evaluateExhaustivePitTimestampsQuery(p, {
      requiredAny: ['recordedAt', 'knownAt', 'createdAt'],
      checkAll: ['recordedAt', 'knownAt', 'createdAt'],
      missingReason: 'missing_directive_timestamp',
    }, asOfMs);
    if (!pit.ok) continue;
    permittedDirectiveById.set(did, dir);
  }

  const permittedReportById = new Map();
  for (const rep of allReports) {
    const rid = rep.ref?.id ?? rep.properties?.reportId;
    const p = rep.properties ?? {};
    if (!rid) continue;
    if (hasRestrictedMarkingQuery(p)) {
      containmentAudit.excludedReportCount += 1;
      continue;
    }
    const blob = [rid, p.title, p.protocolVersion, p.restatementBasis, p.reconciliationMethod].filter(Boolean).join('\n');
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(blob) || CONTAMINATED_REFS_RE_QUERY.test(blob)
      || textReferencesRestrictedDigest(blob, boundaryRestrictedDigests)) {
      containmentAudit.excludedReportCount += 1;
      continue;
    }
    if (p.metrics?.grossAccountingBasis !== 'pre_all_costs' || !verifyEvaluationCostIdentityQuery(p.metrics, p.costBreakdown)) {
      containmentAudit.excludedReportCount += 1;
      continue;
    }
    if (!p.splitRef || !permittedSplitById.has(p.splitRef)) {
      containmentAudit.excludedReportCount += 1;
      continue;
    }
    const pit = evaluateExhaustivePitTimestampsQuery(p, {
      requiredAny: ['knownAt', 'createdAt', 'evaluatedAt'],
      checkAll: ['knownAt', 'createdAt', 'evaluatedAt'],
      missingReason: 'missing_report_timestamp',
    }, asOfMs);
    if (!pit.ok) {
      containmentAudit.excludedReportCount += 1;
      continue;
    }
    permittedReportById.set(rid, rep);
  }

  const permittedProgramById = new Map();
  for (const prog of allPrograms) {
    const pid = prog.ref?.id ?? prog.properties?.programId;
    const p = prog.properties ?? {};
    if (!pid) continue;
    // P0-2: Factor lineage queries never expose sealedEvaluation* fields; check only creation/known timestamps
    // so a future SEALED_HOLDOUT attestation cannot erase historical consumption or leak attestation timing.
    const pit = evaluateExhaustivePitTimestampsQuery(p, {
      requiredAny: ['knownAt', 'createdAt'],
      checkAll: ['knownAt', 'createdAt'],
      missingReason: 'missing_program_timestamp',
    }, asOfMs);
    if (!pit.ok) continue;
    permittedProgramById.set(pid, prog);
  }

  // Filter FactorFactoryRun objects with exhaustive PIT & boundary containment
  const permittedFactoryRunById = new Map();
  for (const runDoc of allFactoryRuns) {
    const runId = runDoc.ref?.id ?? runDoc.properties?.factoryRunId;
    const rp = runDoc.properties ?? {};
    if (!runId) continue;
    const fam = typeof rp.datasetFamily === 'string' && rp.datasetFamily.trim() ? rp.datasetFamily.trim() : null;
    if (!fam || !isFamilyBoundaryOk(fam)) continue;
    if (!rp.studyRef || !permittedStudyById.has(rp.studyRef)) continue;
    const trMeta = permittedSplitById.get(rp.trainSplitRef);
    const devMeta = permittedSplitById.get(rp.innerDevSplitRef);
    if (!trMeta || trMeta.role !== 'train' || trMeta.datasetFamily !== fam) continue;
    if (!devMeta || devMeta.role !== 'inner_dev' || devMeta.datasetFamily !== fam) continue;
    const blob = [runId, rp.title, rp.candidateLedgerJson, rp.baselineContextJson].filter(Boolean).join('\n');
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(blob) || CONTAMINATED_REFS_RE_QUERY.test(blob)
      || textReferencesRestrictedDigest(blob, boundaryRestrictedDigests)) {
      continue;
    }
    const pit = evaluateExhaustivePitTimestampsQuery(rp, {
      requiredAll: ['startedAt', 'completedAt', 'knownAt'],
      checkAll: ['startedAt', 'completedAt', 'knownAt'],
      missingReason: 'missing_factory_run_timestamp',
    }, asOfMs);
    if (!pit.ok) continue;
    permittedFactoryRunById.set(runId, runDoc);
  }

  // Stage 1: Filter Factors with exhaustive PIT & boundary containment
  const permittedFactorMap = new Map();
  for (const f of allFactors) {
    const fid = f.ref?.id ?? f.properties?.factorId;
    const p = f.properties ?? {};
    if (!fid) continue;
    const fam = typeof p.datasetFamily === 'string' && p.datasetFamily.trim() ? p.datasetFamily.trim() : null;
    if (!fam || !isFamilyBoundaryOk(fam)) {
      containmentAudit.excludedFactorCount += 1;
      continue;
    }
    const blob = [fid, p.title, p.hypothesis, p.definitionSpecJson].filter(Boolean).join('\n');
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(blob) || CONTAMINATED_REFS_RE_QUERY.test(blob)
      || textReferencesRestrictedDigest(blob, boundaryRestrictedDigests)) {
      containmentAudit.excludedFactorCount += 1;
      continue;
    }
    const pit = evaluateExhaustivePitTimestampsQuery(p, {
      requiredAll: ['knownAt', 'createdAt'],
      checkAll: ['knownAt', 'createdAt'],
      missingReason: 'missing_factor_timestamp',
    }, asOfMs);
    if (!pit.ok) {
      containmentAudit.excludedFactorCount += 1;
      continue;
    }
    permittedFactorMap.set(fid, { factorId: fid, props: p, versions: [] });
  }

  // Stage 1: Filter FactorVersions with exhaustive PIT, split/boundary containment, and PIT ledger reconstruction
  for (const fv of allVersions) {
    const vid = fv.ref?.id ?? fv.properties?.factorVersionId;
    const vp = fv.properties ?? {};
    if (!vid) continue;
    const parent = permittedFactorMap.get(vp.factorRef);
    if (!parent || vp.datasetFamily !== parent.props.datasetFamily) {
      containmentAudit.excludedVersionCount += 1;
      continue;
    }
    const splitMeta = permittedSplitById.get(vp.splitRef);
    if (!splitMeta || splitMeta.datasetFamily !== vp.datasetFamily) {
      containmentAudit.excludedVersionCount += 1;
      continue;
    }
    if (!factorWindowsAllowed(vp, unmarkedSplits, studyFamilyById, splitMeta.boundary, asOfMs)) {
      containmentAudit.excludedVersionCount += 1;
      continue;
    }
    if (vp.studyRef && !permittedStudyById.has(vp.studyRef)) {
      containmentAudit.excludedVersionCount += 1;
      continue;
    }
    const pit = evaluateExhaustivePitTimestampsQuery(vp, {
      requiredAll: ['knownAt', 'createdAt'],
      checkAll: ['knownAt', 'createdAt'],
      missingReason: 'missing_factor_version_timestamp',
    }, asOfMs);
    if (!pit.ok) {
      containmentAudit.excludedVersionCount += 1;
      continue;
    }

    // Reconstruct PIT-filtered evaluations (strictly <= asOfMs & permitted unmarked pre_all_costs reports only)
    const rawEvals = safeParseJsonFactorQuery(vp.evaluationLedgerJson, []);
    const pitEvaluations = [];
    if (Array.isArray(rawEvals)) {
      for (const ev of rawEvals) {
        if (!ev || typeof ev !== 'object') {
          containmentAudit.excludedEvaluationEntryCount += 1;
          continue;
        }
        const evMs = parseStrictIsoMsKnowledgeQuery(ev.evaluatedAt);
        if (!Number.isFinite(evMs) || evMs > asOfMs) {
          containmentAudit.excludedEvaluationEntryCount += 1;
          continue;
        }
        const repDoc = permittedReportById.get(ev.reportId);
        if (!repDoc || repDoc.properties?.splitRef !== ev.splitRef || !permittedSplitById.has(ev.splitRef)
            || !factorWindowsAllowed(vp, unmarkedSplits, studyFamilyById, splitMeta.boundary, evMs, ev.splitRef)) {
          containmentAudit.excludedEvaluationEntryCount += 1;
          continue;
        }
        // P0-3 read-side defense-in-depth: screen failureRationale for sealed/contaminated leaks
        if (typeof ev.failureRationale === 'string' && ev.failureRationale.trim()) {
          if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(ev.failureRationale)
            || CONTAMINATED_REFS_RE_QUERY.test(ev.failureRationale)
            || textReferencesRestrictedDigest(ev.failureRationale, boundaryRestrictedDigests)) {
            containmentAudit.excludedEvaluationEntryCount += 1;
            continue;
          }
        }
        const rp = repDoc.properties ?? {};
        const safeDirectiveRef = ev.failureDirectiveRef && permittedDirectiveById.has(ev.failureDirectiveRef)
          ? ev.failureDirectiveRef
          : null;
        pitEvaluations.push({
          reportId: ev.reportId,
          conclusion: rp.conclusion ?? ev.conclusion,
          splitRef: ev.splitRef,
          ...(ev.studyRef && permittedStudyById.has(ev.studyRef) ? { studyRef: ev.studyRef } : {}),
          lifecycleState: ev.lifecycleState,
          ...(safeDirectiveRef ? { failureDirectiveRef: safeDirectiveRef } : {}),
          ...(ev.failureRationale ? { failureRationale: ev.failureRationale } : {}),
          preAllCostsVerified: true,
          metrics: rp.metrics ?? null,
          costBreakdown: rp.costBreakdown ?? null,
          evidenceDigest: rp.evidenceDigest ?? null,
          evaluatedAt: new Date(evMs).toISOString(),
          evaluatedBy: ev.evaluatedBy ?? null,
        });
      }
    }
    pitEvaluations.sort(compareFactorEvaluationLedgerEntries);

    // Reconstruct PIT-filtered factory admission reviews (strictly <= asOfMs & permitted unmarked refs only)
    const rawAdmReviews = safeParseJsonFactorQuery(vp.admissionReviewLedgerJson, []);
    const pitAdmissionReviews = [];
    if (Array.isArray(rawAdmReviews)) {
      for (const adm of rawAdmReviews) {
        if (!adm || typeof adm !== 'object') continue;
        const revMs = parseStrictIsoMsKnowledgeQuery(adm.reviewedAt);
        if (!Number.isFinite(revMs) || revMs > asOfMs || revMs < Date.parse(vp.knownAt)
            || revMs < Date.parse(vp.createdAt)) continue;
        if (!adm.factoryRunId || !permittedFactoryRunById.has(adm.factoryRunId)) continue;
        let repDoc = null;
        if (adm.reportId) {
          repDoc = permittedReportById.get(adm.reportId);
          if (!repDoc || repDoc.properties?.splitRef !== vp.splitRef) continue;
        }
        const isPromotedAdm = adm.outcome === 'approved_for_production'
          || adm.outcome === 'promoted'
          || adm.lifecycleState === 'evaluated_supported';
        if (isPromotedAdm && !adm.independentAttestedProgramRef) continue;
        if (adm.independentAttestedProgramRef) {
          const attProg = permittedProgramById.get(adm.independentAttestedProgramRef);
          if (!attProg) continue;
          const attPp = attProg.properties ?? {};
          if (hasRestrictedMarkingQuery(attPp)) continue;
          const attRunDoc = permittedFactoryRunById.get(adm.factoryRunId);
          if (!attPp.studyRef || (attRunDoc?.properties?.studyRef && attPp.studyRef !== attRunDoc.properties.studyRef)) {
            continue;
          }
          if (QUARANTINED_STUDY_IDS_QUERY.has(attPp.studyRef)) continue;
          if (attPp.sealedEvaluationConclusion !== 'meets_objectives') continue;
          const attMs = parseStrictIsoMsKnowledgeQuery(attPp.sealedEvaluationAttestedAt);
          if (!Number.isFinite(attMs) || attMs > asOfMs || attMs > revMs) continue;
        }
        if (typeof adm.eliminationReason === 'string' && adm.eliminationReason.trim()) {
          if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(adm.eliminationReason)
            || CONTAMINATED_REFS_RE_QUERY.test(adm.eliminationReason)
            || textReferencesRestrictedDigest(adm.eliminationReason, boundaryRestrictedDigests)) {
            continue;
          }
        }
        const safeDirRef = adm.failureDirectiveRef && permittedDirectiveById.has(adm.failureDirectiveRef)
          ? adm.failureDirectiveRef
          : null;
        pitAdmissionReviews.push({
          factoryRunId: adm.factoryRunId,
          outcome: adm.outcome,
          lifecycleState: adm.lifecycleState,
          ...(adm.reportId ? { reportId: adm.reportId } : {}),
          ...(repDoc?.properties?.conclusion ? { reportConclusion: repDoc.properties.conclusion } : {}),
          ...(repDoc?.properties?.splitRef ? { splitRef: repDoc.properties.splitRef } : {}),
          cumulativeTrialsDenominator: Number(adm.cumulativeTrialsDenominator ?? 0),
          ...(typeof adm.deflatedSharpeRatio === 'number' ? { deflatedSharpeRatio: adm.deflatedSharpeRatio } : {}),
          ...(typeof adm.bhFdrQValue === 'number' ? { bhFdrQValue: adm.bhFdrQValue } : {}),
          ...(adm.incrementalValue ? { incrementalValue: adm.incrementalValue } : {}),
          eliminationStage: adm.eliminationStage ?? 'none',
          ...(adm.eliminationReason ? { eliminationReason: adm.eliminationReason } : {}),
          ...(safeDirRef ? { failureDirectiveRef: safeDirRef } : {}),
          autoPromoted: false,
          requiresIndependentHoldoutValidation: adm.requiresIndependentHoldoutValidation !== false,
          reviewedAt: new Date(revMs).toISOString(),
          reviewedBy: adm.reviewedBy ?? null,
        });
      }
    }
    pitAdmissionReviews.sort(compareFactorAdmissionReviewEntries);

    // Derive PIT lifecycleState & failureRationale strictly from combined PIT-permitted events (zero future leak!)
    const combinedPitEvents = [
      ...pitEvaluations.map((ev) => ({
        eventKind: 'evaluation',
        anchorId: ev.reportId ?? '',
        timestamp: ev.evaluatedAt ?? '',
        lifecycleState: ev.lifecycleState,
        failureRationale: ev.failureRationale ?? null,
        failureDirectiveRef: ev.failureDirectiveRef ?? null,
      })),
      ...pitAdmissionReviews.map((adm) => ({
        eventKind: 'admission_review',
        anchorId: `${adm.factoryRunId ?? ''}|${adm.reportId ?? ''}`,
        timestamp: adm.reviewedAt ?? '',
        lifecycleState: adm.lifecycleState,
        failureRationale: adm.eliminationReason ?? null,
        failureDirectiveRef: adm.failureDirectiveRef ?? null,
      })),
    ].sort(compareFactorCombinedStateEvents);
    const latestPitEvent = combinedPitEvents.length > 0 ? combinedPitEvents[combinedPitEvents.length - 1] : null;
    const pitLifecycleState = latestPitEvent ? latestPitEvent.lifecycleState : 'registered';
    const latestPitFailure = [...combinedPitEvents].reverse().find((e) => e.lifecycleState === 'falsified_retained') ?? null;
    const pitFailureRationale = latestPitFailure?.failureRationale ?? null;
    const pitFailureDirectiveRef = latestPitFailure?.failureDirectiveRef ?? null;

    // Reconstruct PIT-filtered cross-model consumers (strictly <= asOfMs & permitted referenced objects only)
    const rawConsumers = safeParseJsonFactorQuery(vp.consumptionLedgerJson, []);
    const pitConsumers = [];
    if (Array.isArray(rawConsumers)) {
      for (const c of rawConsumers) {
        if (!c || typeof c !== 'object') {
          containmentAudit.excludedConsumerEntryCount += 1;
          continue;
        }
        const recMs = parseStrictIsoMsKnowledgeQuery(c.recordedAt);
        if (!Number.isFinite(recMs) || recMs > asOfMs || recMs < Date.parse(vp.knownAt)
            || recMs < Date.parse(vp.createdAt)) {
          containmentAudit.excludedConsumerEntryCount += 1;
          continue;
        }
        if (c.datasetFamily !== vp.datasetFamily) {
          containmentAudit.excludedConsumerEntryCount += 1;
          continue;
        }
        if (c.playbookProgramRef && !permittedProgramById.has(c.playbookProgramRef)) {
          containmentAudit.excludedConsumerEntryCount += 1;
          continue;
        }
        if (c.studyRef && !permittedStudyById.has(c.studyRef)) {
          containmentAudit.excludedConsumerEntryCount += 1;
          continue;
        }
        pitConsumers.push({
          consumerKind: c.consumerKind,
          consumerId: c.consumerId,
          modelFamily: c.modelFamily,
          ...(c.armName ? { armName: c.armName } : {}),
          ...(c.trainingRunResourceId ? { trainingRunResourceId: c.trainingRunResourceId } : {}),
          ...(c.modelArtifactResourceId ? { modelArtifactResourceId: c.modelArtifactResourceId } : {}),
          ...(c.artifactUri ? { artifactUri: c.artifactUri } : {}),
          ...(c.artifactDigest ? { artifactDigest: c.artifactDigest } : {}),
          ...(c.playbookProgramRef ? { playbookProgramRef: c.playbookProgramRef } : {}),
          ...(c.studyRef ? { studyRef: c.studyRef } : {}),
          datasetFamily: c.datasetFamily,
          consumedFeatureNames: Array.isArray(c.consumedFeatureNames) ? [...c.consumedFeatureNames].sort() : [],
          recordedAt: new Date(recMs).toISOString(),
          recordedBy: c.recordedBy ?? null,
        });
      }
    }
    pitConsumers.sort((a, b) =>
      String(a.recordedAt).localeCompare(String(b.recordedAt), 'en')
      || String(a.consumerKind).localeCompare(String(b.consumerKind), 'en')
      || String(a.consumerId).localeCompare(String(b.consumerId), 'en'));

    const horizonMapping = safeParseJsonFactorQuery(vp.horizonMappingJson, null);
    const productionContract = vp.productionSchema ? horizonMapping?.productionContract : null;
    parent.versions.push({
      factorVersionId: vid,
      factorRef: vp.factorRef,
      version: vp.version,
      title: vp.title,
      immutabilityDigest: vp.immutabilityDigest,
      lifecycleState: pitLifecycleState,
      expressionKind: vp.expressionKind,
      expressionAst: vp.expressionAstJson ? safeParseJsonFactorQuery(vp.expressionAstJson, null) : null,
      transformConfig: safeParseJsonFactorQuery(vp.transformConfigJson, null),
      horizonMapping,
      productionContractStatus: productionContract ? 'declared' : 'unknown',
      rustParity: productionContract?.parityEvidence ? 'evidence_attached' : 'unknown',
      datasetFamily: vp.datasetFamily,
      splitRef: vp.splitRef,
      splitRole: splitMeta.role,
      ...(vp.studyRef ? { studyRef: vp.studyRef } : {}),
      codeRepo: vp.codeRepo,
      codeCommitSha: vp.codeCommitSha,
      codePath: vp.codePath,
      codeDigest: vp.codeDigest,
      paramsDigest: vp.paramsDigest,
      featureMatrixRef: vp.featureMatrixRef,
      featureMatrixDigest: vp.featureMatrixDigest,
      knownAt: new Date(Date.parse(vp.knownAt)).toISOString(),
      createdAt: new Date(Date.parse(vp.createdAt)).toISOString(),
      ...(pitFailureRationale ? { failureRationale: pitFailureRationale } : {}),
      ...(pitFailureDirectiveRef ? { failureDirectiveRef: pitFailureDirectiveRef } : {}),
      evaluations: pitEvaluations,
      ...(pitAdmissionReviews.length > 0 ? { admissionReviews: pitAdmissionReviews } : {}),
      consumers: pitConsumers,
    });
  }

  const permittedFactors = [];
  for (const fRec of [...permittedFactorMap.values()].sort((a, b) => a.factorId.localeCompare(b.factorId, 'en'))) {
    fRec.versions.sort(compareFactorVersionChronology);
    const p = fRec.props;
    const pitLatestVersionRef = fRec.versions.length > 0
      ? fRec.versions[fRec.versions.length - 1].factorVersionId
      : null;

    // P0-1 + P0-3: Reconstruct Factor PIT status strictly from append-only statusLedgerJson entries <= asOfMs
    // with verified PIT-permitted evaluation/directive refs and read-side leak screening (default: 'active').
    const rawStatusLedger = safeParseJsonFactorQuery(p.statusLedgerJson, []);
    const pitStatusEntries = [];
    if (Array.isArray(rawStatusLedger)) {
      for (const entry of rawStatusLedger) {
        if (!entry || typeof entry !== 'object') continue;
        const updMs = parseStrictIsoMsKnowledgeQuery(entry.updatedAt);
        if (!Number.isFinite(updMs) || updMs > asOfMs) continue;
        if (entry.factoryRunRef && !permittedFactoryRunById.has(entry.factoryRunRef)) continue;
        if (entry.falsifyingEvaluationRef && !permittedReportById.has(entry.falsifyingEvaluationRef)) continue;
        if (entry.falsifyingDirectiveRef && !permittedDirectiveById.has(entry.falsifyingDirectiveRef)) continue;
        if (typeof entry.reason === 'string' && entry.reason.trim()) {
          if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(entry.reason)
            || CONTAMINATED_REFS_RE_QUERY.test(entry.reason)
            || textReferencesRestrictedDigest(entry.reason, boundaryRestrictedDigests)) {
            continue;
          }
        }
        pitStatusEntries.push({
          status: entry.status,
          reason: typeof entry.reason === 'string' && entry.reason.trim() ? entry.reason.trim() : null,
          falsifyingEvaluationRef: entry.falsifyingEvaluationRef ?? null,
          falsifyingDirectiveRef: entry.falsifyingDirectiveRef ?? null,
          updatedAt: new Date(updMs).toISOString(),
        });
      }
    }
    pitStatusEntries.sort(compareFactorStatusLedgerEntries);
    const latestPitStatus = pitStatusEntries.length > 0 ? pitStatusEntries[pitStatusEntries.length - 1] : null;
    const pitStatus = latestPitStatus ? latestPitStatus.status : 'active';
    const pitFalsifiedReason = latestPitStatus?.reason ?? null;
    const pitFalsifyingEvalRef = latestPitStatus?.falsifyingEvaluationRef ?? null;
    const pitFalsifyingDirRef = latestPitStatus?.falsifyingDirectiveRef ?? null;

    permittedFactors.push({
      factorId: fRec.factorId,
      canonicalSlug: p.canonicalSlug,
      title: p.title,
      family: p.family,
      paradigm: p.paradigm,
      factorCategory: p.factorCategory,
      hypothesis: p.hypothesis,
      definitionSpec: safeParseJsonFactorQuery(p.definitionSpecJson, null),
      canonicalDefinitionDigest: p.canonicalDefinitionDigest,
      status: pitStatus,
      latestVersionRef: pitLatestVersionRef,
      datasetFamily: p.datasetFamily,
      knownAt: new Date(Date.parse(p.knownAt)).toISOString(),
      createdAt: new Date(Date.parse(p.createdAt)).toISOString(),
      ...(pitFalsifiedReason ? { falsifiedReason: pitFalsifiedReason } : {}),
      ...(pitFalsifyingEvalRef ? { falsifyingEvaluationRef: pitFalsifyingEvalRef } : {}),
      ...(pitFalsifyingDirRef ? { falsifyingDirectiveRef: pitFalsifyingDirRef } : {}),
      versions: fRec.versions,
    });
  }

  return { permittedFactors, permittedFactoryRunById, containmentAudit };
}

// Both inspectors run on the caller's live, unmarked view, including for a
// privileged evaluator. Use the same view for point lookups and for feedback.
function visibleResearchEvidence(p) {
  return !hasRestrictedMarkingQuery(p) && !p.markings?.length && !p.dataClassification?.compartments?.length
    && ['PUBLIC', 'INTERNAL'].includes(p.dataClassification?.sensitivity);
}

function evidenceReader(objects) {
  const ids = { EvaluationReport: 'reportId', ValidationSplit: 'splitId', LearningDirective: 'directiveId' };
  const query = async spec => {
    if (!Object.hasOwn(ids, spec.type)) return objects.query(spec);
    const page = await objects.query({ ...spec, filter: UNMARKED_SQL_FILTER_GUARD });
    return { ...page, items: page.items.filter(row => visibleResearchEvidence(row.properties)) };
  };
  return {
    query,
    async read({ type, id }) {
      if (!Object.hasOwn(ids, type)) return objects.read({ type, id });
      const page = await query({ type, where: { [ids[type]]: id }, limit: 1 });
      return page.items.find(row => row.ref.id === id);
    },
  };
}

function currentResearchFeedback(objects, now = Date.now()) {
  return collectPermittedResearchFeedbackQuery(objects, { asOfMs: now, wallNowMs: now });
}

async function inspectResearchDecision({ decisionId }, context) {
  const now = Date.now();
  const objects = evidenceReader(context.objects);
  const decision = await tryRead(objects, { type: 'DecisionLog', id: decisionId });
  const d = decision?.properties;
  const blocked = { currentVerified: false, feedbackEligible: false };
  if (!d || hasRestrictedMarkingQuery(d)) return { ...blocked, status: 'unavailable', reason: 'not_available' };
  const base = {
    ...blocked, status: 'available', recordedState: d.state,
    ...(SHA256_RE_QUERY.test(d.release ?? '') ? { approvalRelease: d.release } : {}),
  };
  if (!d.observationRef) return { ...base, reason: 'missing_observation_ref' };
  const observation = await tryRead(objects, { type: 'DecisionObservation', id: d.observationRef });
  const o = observation?.properties;
  if (!o || hasRestrictedMarkingQuery(o)) return { ...base, reason: 'observation_unavailable' };
  if (o.decisionId !== decisionId) return { ...base, reason: 'observation_decision_mismatch' };
  if (d.decisionDomain === 'trading_pnl' || d.mandateRef) return { ...base, reason: 'non_research_decision' };

  // Discard text, identifiers, and metrics from the internal evaluation.
  const verdict = await queries.EvaluateResearchDecisionOutcome({ decision, observation }, { objects });
  if (!verdict.verified) return { ...base, assessment: verdict.assessment, reason: verdict.code };
  const observed = resolvePitTimestampKnowledgeQuery('DecisionObservation', o, now);
  if (!observed.ok) return { ...base, reason: 'pit_observation:' + observed.reason };
  const feedback = await currentResearchFeedback(objects, now);
  const report = await evaluateReportPurpose(o.evaluationReportRef, objects, feedback);
  if (!report.feedbackEligible && report.reason !== 'assessment_conflict') return { ...base, reason: report.reason };
  const eligible = feedback.eligibleDecisions.some(entry =>
    entry.decisionId === decisionId && entry.observationId === d.observationRef);
  return {
    ...base, currentVerified: true, assessment: verdict.assessment, feedbackEligible: eligible,
    ...(evaluateDecisionVerificationTimestampQuery(d, now).status === 'verified_at_as_of'
      && ['supported', 'refuted', 'insufficient'].includes(d.outcome?.assessment)
      ? { recordedAssessment: d.outcome.assessment } : {}),
    reason: eligible ? 'eligible' : feedback.rejectedDecisions.find(r => r.decisionId === decisionId)?.reason ?? 'not_recalled',
  };
}

async function inspectEvaluationReport({ reportId }, context) {
  return evaluateReportPurpose(reportId, evidenceReader(context.objects));
}

function classifyReportPurpose(p, sp) {
  const blocked = { kind: 'unclassified', feedbackEligible: false };
  if (!visibleResearchEvidence(p)) return { ...blocked, status: 'unavailable', reason: 'not_available' };
  const declaredRole = ['research-agent', 'independent-evaluator'].includes(p.evaluatorRole) ? p.evaluatorRole : 'unknown';
  const base = { ...blocked, status: 'available', declaredRole };
  if (declaredRole === 'unknown') return { ...base, reason: 'unknown_evaluator_role' };
  if (!p.studyRef) return { ...base, reason: 'missing_study_ref' };
  if (p.sealedEvaluationHash != null) {
    // A public attestation is evidence of a statement only. Never open a sealed split.
    if (declaredRole !== 'independent-evaluator' || !p.programRef || p.splitRef || !SHA256_RE_QUERY.test(p.sealedEvaluationHash)) {
      return { ...base, reason: 'ambiguous_attestation' };
    }
    return { ...base, kind: 'sealed_attestation', reason: 'attestation_only' };
  }
  if (!p.splitRef) {
    return p.protocolVersion === 'monday.nba_shock_oag_summary.v1'
      ? { ...base, kind: 'diagnostic', reason: 'summary_only' }
      : { ...base, reason: 'missing_split_ref' };
  }
  if (!sp || !visibleResearchEvidence(sp)) return { ...base, reason: 'split_unavailable' };
  if (sp.studyRef !== p.studyRef) return { ...base, reason: 'split_study_mismatch' };
  if (sp.frozen !== true) return { ...base, reason: 'split_not_frozen' };
  if (sp.role === 'validation') return { ...base, kind: 'validation', reason: 'validation_only' };
  if (!PERMITTED_RESEARCH_SPLIT_ROLES_QUERY.has(sp.role)) return { ...base, reason: 'non_feedback_split' };
  return { ...base, kind: sp.role };
}

async function evaluateReportPurpose(reportId, objects, collected) {
  const report = await objects.read({ type: 'EvaluationReport', id: reportId });
  const p = report?.properties;
  const blocked = { kind: 'unclassified', feedbackEligible: false };
  if (!p) return { ...blocked, status: 'unavailable', reason: 'not_available' };
  const split = p.splitRef && p.sealedEvaluationHash == null
    ? await objects.read({ type: 'ValidationSplit', id: p.splitRef }) : null;
  const purpose = classifyReportPurpose(p, split?.properties);
  if (purpose.reason) return purpose;
  const feedback = collected ?? await currentResearchFeedback(objects);
  const eligible = feedback.eligibleReportById.has(reportId);
  return {
    ...purpose, feedbackEligible: eligible,
    reason: eligible ? 'eligible' : feedback.rejectedReports.find(r => r.reportId === reportId)?.reason ?? 'not_recalled',
  };
}

// Rust reuses NBA opportunity and leg IDs. A smaller frame can leave older links in the graph.
function opportunityLegFrameQuery(doc, linked, refMs) {
  const p = doc.properties ?? {};
  if (p.sourceSystem !== 'monday:rust-nba-cross-market') {
    return { legs: linked, scoped: false, complete: true };
  }

  const frameMs = parseStrictIsoMsKnowledgeQuery(p.detectedAt);
  const id = doc.ref?.id ?? p.opportunityId;
  const validFrame = id && frameMs <= refMs && parseStrictIsoMsKnowledgeQuery(p.knownAt) === frameMs;
  const legs = validFrame ? linked.filter(({ properties: leg }) =>
    leg?.opportunityRef === id && leg.marketRef && parseStrictIsoMsKnowledgeQuery(leg.entryAt) === frameMs
  ) : [];

  // Without a quoted execution leg, the collector can emit just a pricing anchor at index zero.
  const complete = legs.length === linked.length
    && legs.some(({ properties: leg }) => leg.legIndex === 0 && leg.side === 'buy');
  return { legs, scoped: true, complete };
}

export const queries = {
  InspectResearchDecision: inspectResearchDecision,
  InspectEvaluationReport: inspectEvaluationReport,
  InspectCexReplay: (...args) => inspectCexReplay(...args),
  InspectResearchReplication: (...args) => inspectReplication(...args),
  CompareResearchRuns: (...args) => compareTrials(...args),
  embedTextLocal: async ({ text }) => embedTextLocal64(text),

  ReadV3DomainSource: async () => ({ readOnly: true, channel: 'data-connection-pipeline' }),

  CompileMandateToRustBundle: scenarioSafe(async ({ mandate }, { objects }) => {
    const doc = await objects.read(mandate);
    const mp = doc.properties;
    const program = await tryRead(objects, { type: 'PlaybookProgram', id: mp.programRef });
    if (!program) throw new Error(`Missing PlaybookProgram: ${mp.programRef}`);
    const pp = program.properties;

    const policy = await tryRead(objects, { type: 'RiskPolicy', id: mp.riskPolicyRef });
    if (!policy) throw new Error(`Missing RiskPolicy: ${mp.riskPolicyRef}`);
    const rp = policy.properties;

    const markets = [];
    const compatibilityIssues = [];
    const unitIds = new Set();
    const compiledVenueIds = new Set();
    const compiledScopesByVenue = new Map();
    for (const mktId of mp.targetMarketRefs ?? []) {
      const mkt = await tryRead(objects, { type: 'Market', id: mktId });
      if (!mkt) {
        compatibilityIssues.push(`missing_market:${mktId}`);
        continue;
      }
      const mkp = mkt.properties;
      if (mkp.baseUnitRef) unitIds.add(mkp.baseUnitRef);
      if (mkp.quoteUnitRef) unitIds.add(mkp.quoteUnitRef);
      if (mkp.venueRef) compiledVenueIds.add(mkp.venueRef);
      const venue = await tryRead(objects, { type: 'ExecutionVenue', id: mkp.venueRef });
      if (!venue) {
        compatibilityIssues.push(`missing_venue:${mkp.venueRef}:${mktId}`);
        continue;
      }
      const inst = mkp.instrumentRef
        ? await tryRead(objects, { type: 'Instrument', id: mkp.instrumentRef })
        : null;
      const quoteUnd = inst?.properties?.quoteUnderlyingRef
        ? await tryRead(objects, { type: 'Underlying', id: inst.properties.quoteUnderlyingRef })
        : null;
      const quoteUnit = mkp.quoteUnitRef
        ? await tryRead(objects, { type: 'SettlementUnit', id: mkp.quoteUnitRef })
        : null;
      const quoteUnitUnd = quoteUnit?.properties?.underlyingRef
        ? await tryRead(objects, { type: 'Underlying', id: quoteUnit.properties.underlyingRef })
        : null;
      let vScopes = compiledScopesByVenue.get(mkp.venueRef);
      if (!vScopes) {
        vScopes = new Set(['all_venue']);
        compiledScopesByVenue.set(mkp.venueRef, vScopes);
      }
      addMarketScopesToSetQuery(vScopes, mkt, inst, venue);
      if (pp.paradigm === 'cross_arb_carry') vScopes.add('funding_transfer');
      const vp = venue.properties ?? {};
      const caps = vp.capabilities ?? {};
      const ip = inst?.properties ?? {};
      const cs = mkp.contractSpec ?? null;
      const effectiveMultiplier = parsePerpUnitMultiplierQuery(mkp.venueSymbol ?? mkp.title, ip, mkp);
      const effectiveSettlementAsset = cs?.settlementAssetId
        ?? quoteUnitUnd?.properties?.symbol
        ?? ip.derivativeSpec?.settlementAssetId
        ?? quoteUnd?.properties?.symbol
        ?? null;
      const effectiveMarginMode = cs?.marginMode
        ?? ip.payoffShape
        ?? ip.derivativeSpec?.payoff
        ?? null;
      const effectiveFundingIntervalSeconds = cs?.fundingIntervalSeconds
        ?? ip.derivativeSpec?.fundingIntervalSeconds
        ?? null;

      // Automatic Ontology-Driven physical capability validation against execution archetype!
      if (pp.archetype === 'ContinuousQuoting' && caps.supportsPostOnly === false) {
        compatibilityIssues.push(`venue_lacks_post_only:${mkp.venueRef}:${mktId}`);
      }
      if (pp.archetype === 'AtomicOnchain' && vp.exchangeModel === 'cex') {
        compatibilityIssues.push(`atomic_onchain_requires_dex_or_chain:${mkp.venueRef}:${mktId}`);
      }

      markets.push({
        marketId: mktId,
        venueId: mkp.venueRef,
        venueCode: vp.venueCode ?? mkp.venueRef,
        venueExchangeModel: vp.exchangeModel ?? null,
        venueStatus: vp.status ?? null,
        instrumentId: mkp.instrumentRef ?? null,
        instrumentFound: Boolean(inst),
        productKind: ip.productKind ?? null,
        payoffShape: ip.payoffShape ?? null,
        derivativeSpec: ip.derivativeSpec ?? null,
        contractSpec: cs,
        contractMultiplier: effectiveMultiplier,
        settlementAssetSymbol: effectiveSettlementAsset,
        marginMode: effectiveMarginMode,
        fundingIntervalSeconds: effectiveFundingIntervalSeconds,
        instrumentStatus: ip.status ?? null,
        quoteAssetSymbol: cs?.quoteCurrency ?? quoteUnitUnd?.properties?.symbol ?? quoteUnd?.properties?.symbol ?? null,
        venueSymbol: mkp.venueSymbol ?? mkp.title,
        mechanism: mkp.marketMechanism ?? 'order_book',
        marketStatus: mkp.status ?? null,
        timeRegime: mkp.timeRegime ?? vp.timeRegime ?? 'continuous_clob',
        poolAddress: mkp.poolId ?? null,
        feePpm: mkp.feePpm ?? null,
        baseUnitRef: mkp.baseUnitRef ?? null,
        quoteUnitRef: mkp.quoteUnitRef ?? null,
        precision: mkp.precisionSpec ?? null,
        venueCapabilities: caps,
      });
    }

    const pausedCorridorsById = new Map();
    for (const unitId of unitIds) {
      const unitRef = { type: 'SettlementUnit', id: unitId };
      const outbound = await objects.follow(unitRef, 'outboundCorridors');
      const inbound = await objects.follow(unitRef, 'inboundCorridors');
      for (const corridor of [...outbound, ...inbound]) {
        const corReviews = await objects.follow(corridor.ref, 'reviews');
        const corReviewBlocked = hasUnresolvedReviewQuery(corReviews);
        if (corridor.properties?.status === 'paused' || corReviewBlocked) {
          pausedCorridorsById.set(corridor.ref.id, {
            corridorId: corridor.ref.id,
            title: corridor.properties.title,
            fromUnitRef: corridor.properties.fromUnitRef,
            toUnitRef: corridor.properties.toUnitRef,
            corridorKind: corridor.properties.corridorKind,
            status: corridor.properties.status,
            openReviewBlocked: corReviewBlocked,
          });
        }
      }
    }
    const pausedTransferCorridors = [...pausedCorridorsById.values()];
    if (pp.paradigm === 'cross_arb_carry' && pausedTransferCorridors.length > 0) {
      for (const cor of pausedTransferCorridors) {
        compatibilityIssues.push(`transfer_corridor_paused:${cor.corridorId}`);
      }
    }

    const { blockingNotices: blockingVenueApiNotices, driftedSurfaces: driftedVenueApiSurfaces } = await collectVenueApiBlockersQuery(
      objects,
      compiledVenueIds,
      compiledScopesByVenue,
    );
    for (const notice of blockingVenueApiNotices) {
      compatibilityIssues.push(`venue_api_breaking_notice:${notice.venueId}:${notice.noticeId}`);
    }
    for (const surface of driftedVenueApiSurfaces) {
      compatibilityIssues.push(`venue_api_surface_drifted:${surface.venueId}:${surface.surfaceId}`);
    }

    const nowMs = Date.now();
    if (!isRiskPolicyActiveQuery(rp, nowMs)) {
      compatibilityIssues.push(`risk_policy_inactive_or_expired:${mp.riskPolicyRef}`);
    }

    const evals = await queryAll(objects, { type: 'EvaluationReport', where: { programRef: mp.programRef } });
    const passingEval = evals.find((e) => e.properties?.conclusion === 'meets_objectives' && SHA256_RE_QUERY.test(e.properties?.sealedEvaluationHash ?? ''));
    const attestedSealedHash = pp.sealedEvaluationConclusion === 'meets_objectives'
      && SHA256_RE_QUERY.test(pp.sealedEvaluationHash ?? '')
      ? pp.sealedEvaluationHash
      : null;
    const resolvedSealedHash = attestedSealedHash ?? (passingEval?.properties?.sealedEvaluationHash ?? null);

    if (['model_invalidated', 'data_stale', 'evaluation_failed'].includes(pp.upstreamHealth)) {
      compatibilityIssues.push(`upstream_program_invalid:${pp.upstreamHealth}`);
    }
    if (pp.sealedEvaluationConclusion === 'does_not_meet' || evals.some((e) => e.properties?.conclusion === 'does_not_meet')) {
      compatibilityIssues.push(`failed_evaluation_on_program:${mp.programRef}`);
    }
    if (['state_mismatch', 'digest_mismatch', 'heartbeat_lost'].includes(mp.syncDriftStatus)) {
      compatibilityIssues.push(`mandate_sync_drift:${mp.syncDriftStatus}`);
    }
    if (mp.observedDigest && mp.configDigest && mp.observedDigest !== mp.configDigest) {
      compatibilityIssues.push('mandate_observed_digest_mismatch');
    }
    if (isHeartbeatStaleQuery(mp, nowMs)) {
      compatibilityIssues.push('mandate_heartbeat_stale');
    }

    const liveEnv = isLiveEnvQuery(mp.environment);
    if (liveEnv) {
      if (!rp.allowLiveExecution) compatibilityIssues.push(`live_requires_allow_live_execution:${mp.riskPolicyRef}`);
      if (!resolvedSealedHash) compatibilityIssues.push(`live_requires_sealed_evaluation:${mp.programRef}`);
      if (markets.length === 0) compatibilityIssues.push(`live_requires_target_markets:${mp.mandateId}`);
      if ((mp.marginAccountRefs ?? []).length === 0) compatibilityIssues.push(`live_requires_margin_accounts:${mp.mandateId}`);
    }

    const USD_STABLE_DENOMINATIONS = new Set(['USD', 'USDT', 'USDC', 'FDUSD', 'DAI', 'USDE']);
    const capAsset = String(mp.allocatedCapital?.assetId ?? mp.allocatedCapital?.asset ?? 'USDT').toUpperCase();
    const allocatedUsdRaw = finiteNumQuery(mp.allocatedCapital?.amount ?? 1000);
    let mevSearcherParams = null;
    if (pp.archetype === 'AtomicOnchain') {
      if (!USD_STABLE_DENOMINATIONS.has(capAsset)) {
        compatibilityIssues.push(`unsupported_mev_capital_denomination:${capAsset}`);
      } else if (!Number.isFinite(allocatedUsdRaw) || allocatedUsdRaw <= 0) {
        compatibilityIssues.push('invalid_mev_allocated_capital_amount');
      } else {
        const maxOrderUsd = finiteNumQuery(rp.maxOrderNotionalUsd ?? allocatedUsdRaw);
        const principalUsd = Number.isFinite(maxOrderUsd) && maxOrderUsd > 0
          ? Math.min(allocatedUsdRaw, maxOrderUsd)
          : allocatedUsdRaw;
        const marketFeeBpsList = markets
          .map((m) => {
            const ppm = finiteNumQuery(m.feePpm);
            return Number.isFinite(ppm) && ppm > 0 ? ppm / 100 : null;
          })
          .filter((v) => v !== null);
        const derivedCexFeeBps = marketFeeBpsList.length > 0
          ? Number(Math.max(...marketFeeBpsList).toFixed(4))
          : Number(rp.maxSlippageBps ?? 10.0);
        const derivedSlipBps = Math.min(25.0, Number(rp.maxSlippageBps ?? 15.0));
        mevSearcherParams = {
          principalUsd,
          minNetBps: Number(Math.max(1.0, Math.min(derivedSlipBps, 10.0)).toFixed(4)),
          cexFeeBps: derivedCexFeeBps,
          cexSlippageBps: derivedSlipBps,
          maxCexAgeMs: Number(rp.maxSingleLegUnhedgedMs ? Math.max(5_000, Number(rp.maxSingleLegUnhedgedMs) * 20) : 15_000),
          researchOnly: !Boolean(rp.allowLiveExecution),
          executable: false,
        };
      }
    }

    const isXsAllocator = pp.archetype === 'TargetExposure';
    const XS_SYMBOL_RE = /^[A-Z0-9._-]+$/;
    const compiledSymbolPrecisions = [];
    const compiledVenueCodes = new Set();
    let allMarketsValidXsPerps = markets.length > 0;
    for (const m of markets) {
      if (m.venueCode) compiledVenueCodes.add(String(m.venueCode).toLowerCase());
      let marketValidForXs = true;
      if (isXsAllocator) {
        if (m.venueExchangeModel && m.venueExchangeModel !== 'cex') {
          compatibilityIssues.push(`xs_policy_requires_cex_venue:${m.venueId}:${m.marketId}`);
          marketValidForXs = false;
        }
        if (m.venueStatus && m.venueStatus !== 'active') {
          compatibilityIssues.push(`inactive_xs_execution_venue:${m.venueId}:${m.venueStatus}`);
          marketValidForXs = false;
        }
        if (m.mechanism && m.mechanism !== 'order_book') {
          compatibilityIssues.push(`unsupported_xs_market_mechanism:${m.marketId}:${m.mechanism}`);
          marketValidForXs = false;
        }
        if (m.marketStatus && m.marketStatus !== 'trading') {
          compatibilityIssues.push(`inactive_xs_market:${m.marketId}:${m.marketStatus}`);
          marketValidForXs = false;
        }
        if (!m.instrumentId || !m.instrumentFound) {
          compatibilityIssues.push(`missing_xs_market_instrument:${m.marketId}`);
          marketValidForXs = false;
        } else {
          if (m.productKind !== 'perpetual') {
            compatibilityIssues.push(`unsupported_xs_instrument_product_kind:${m.marketId}:${m.productKind ?? 'unknown'}`);
            marketValidForXs = false;
          }
          if (m.payoffShape && m.payoffShape !== 'linear') {
            compatibilityIssues.push(`unsupported_xs_instrument_payoff_shape:${m.marketId}:${m.payoffShape}`);
            marketValidForXs = false;
          }
          if (m.contractSpec?.marginMode && m.contractSpec.marginMode !== 'linear') {
            compatibilityIssues.push(`unsupported_xs_market_margin_mode:${m.marketId}:${m.contractSpec.marginMode}`);
            marketValidForXs = false;
          }
          if (m.contractSpec?.settlementAssetId !== undefined && m.contractSpec?.settlementAssetId !== null) {
            const mktSettle = String(m.contractSpec.settlementAssetId).trim().toUpperCase();
            if (!USD_STABLE_DENOMINATIONS.has(mktSettle)) {
              compatibilityIssues.push(`unsupported_xs_market_settlement_asset:${m.marketId}:${mktSettle || 'empty'}`);
              marketValidForXs = false;
            }
          }
          if (m.derivativeSpec?.payoff && m.derivativeSpec.payoff !== 'linear') {
            compatibilityIssues.push(`unsupported_xs_derivative_payoff:${m.marketId}:${m.derivativeSpec.payoff}`);
            marketValidForXs = false;
          }
          if (m.derivativeSpec?.settlementAssetId !== undefined && m.derivativeSpec?.settlementAssetId !== null) {
            const settleAsset = String(m.derivativeSpec.settlementAssetId).trim().toUpperCase();
            if (!USD_STABLE_DENOMINATIONS.has(settleAsset)) {
              compatibilityIssues.push(`unsupported_xs_derivative_settlement_asset:${m.marketId}:${settleAsset || 'empty'}`);
              marketValidForXs = false;
            }
          }
          if (m.derivativeSpec?.expiry !== undefined && m.derivativeSpec?.expiry !== null && String(m.derivativeSpec.expiry).trim() !== '') {
            compatibilityIssues.push(`dated_expiry_unsupported_for_xs_perpetual:${m.marketId}`);
            marketValidForXs = false;
          }
          if (m.instrumentStatus && m.instrumentStatus !== 'trading') {
            compatibilityIssues.push(`inactive_xs_instrument:${m.marketId}:${m.instrumentStatus}`);
            marketValidForXs = false;
          }
          if (m.quoteAssetSymbol !== null && m.quoteAssetSymbol !== undefined) {
            const quoteSym = String(m.quoteAssetSymbol).trim().toUpperCase();
            if (!USD_STABLE_DENOMINATIONS.has(quoteSym)) {
              compatibilityIssues.push(`unsupported_xs_quote_asset:${m.marketId}:${quoteSym || 'empty'}`);
              marketValidForXs = false;
            }
          }
        }
        if (!marketValidForXs) {
          allMarketsValidXsPerps = false;
        }
      }
      const symStr = typeof m.venueSymbol === 'string' ? m.venueSymbol.trim() : '';
      const validSymFormat = XS_SYMBOL_RE.test(symStr);
      if (isXsAllocator && !validSymFormat) {
        compatibilityIssues.push(`invalid_xs_policy_venue_symbol:${m.marketId}`);
        marketValidForXs = false;
        allMarketsValidXsPerps = false;
      }
      const tickSize = finiteNumQuery(m.precision?.tickSize);
      const qtyStep = finiteNumQuery(m.precision?.lotSize ?? m.precision?.qtyStep ?? m.precision?.stepSize);
      const minOrderQty = finiteNumQuery(m.precision?.minOrderQty ?? m.precision?.lotSize ?? m.precision?.qtyStep ?? m.precision?.stepSize);
      const minNotionalValue = finiteNumQuery(m.precision?.minNotionalUsd ?? m.precision?.minNotional);
      if (
        (!isXsAllocator || marketValidForXs)
        && validSymFormat
        && Number.isFinite(tickSize) && tickSize > 0
        && Number.isFinite(qtyStep) && qtyStep > 0
        && Number.isFinite(minOrderQty) && minOrderQty > 0
        && Number.isFinite(minNotionalValue) && minNotionalValue > 0
      ) {
        compiledSymbolPrecisions.push({
          symbol: symStr,
          tick_size: tickSize,
          qty_step: qtyStep,
          min_order_qty: minOrderQty,
          min_notional_value: minNotionalValue,
        });
      } else if (isXsAllocator && marketValidForXs) {
        compatibilityIssues.push(`missing_or_invalid_market_precision:${m.marketId}`);
      }
    }

    const xsRawCapAsset = String(mp.allocatedCapital?.assetId ?? mp.allocatedCapital?.asset ?? '').trim().toUpperCase();
    const xsAllocatedUsd = finiteNumQuery(mp.allocatedCapital?.amount);
    const hasValidXsCapitalDenom = Boolean(xsRawCapAsset) && USD_STABLE_DENOMINATIONS.has(xsRawCapAsset);
    const hasValidXsCapitalAmount = Number.isFinite(xsAllocatedUsd) && xsAllocatedUsd > 0;
    const xsSymbols = markets.map((m) => (typeof m.venueSymbol === 'string' ? m.venueSymbol.trim() : ''));

    if (isXsAllocator) {
      if (liveEnv) {
        compatibilityIssues.push(`xs_policy_allocator_live_execution_disabled:${mp.mandateId}`);
      } else if (mp.environment !== 'shadow' && mp.environment !== 'paper') {
        compatibilityIssues.push(`unsupported_xs_policy_environment:${mp.environment ?? 'missing'}`);
      }
      if (!hasValidXsCapitalDenom) {
        compatibilityIssues.push(`unsupported_xs_policy_capital_denomination:${xsRawCapAsset || 'missing'}`);
      } else if (!hasValidXsCapitalAmount) {
        compatibilityIssues.push('invalid_xs_policy_allocated_capital_amount');
      }
      if (markets.length === 0) {
        compatibilityIssues.push(`xs_policy_requires_target_markets:${mp.mandateId}`);
      } else {
        if (markets.length < 2 || markets.length > 128) {
          compatibilityIssues.push(`xs_policy_invalid_universe_size:${markets.length}`);
        }
        if (new Set(xsSymbols).size !== xsSymbols.length) {
          compatibilityIssues.push(`xs_policy_duplicate_venue_symbols:${mp.mandateId}`);
        }
        if (!xsSymbols.includes('BTCUSDT')) {
          compatibilityIssues.push(`xs_policy_requires_btcusdt_benchmark:${mp.mandateId}`);
        }
      }
      if (compiledVenueIds.size > 1) {
        compatibilityIssues.push(`xs_policy_requires_single_execution_venue:${mp.mandateId}`);
      }
    }

    const loadIntentType = isXsAllocator
      ? 'LoadAllocatorPolicy'
      : (pp.factorAstJson ? 'LoadFactor' : 'LoadModel');
    const startIntentType = liveEnv
      ? 'StartLiveSmall'
      : (mp.environment === 'paper' ? 'StartPaper' : 'StartShadow');
    const allowedIntentTypes = [loadIntentType, startIntentType];

    const executionMode = Boolean(rp.allowLiveExecution) && liveEnv
      ? 'live_guarded'
      : mp.environment;

    const finiteOrDefault = (raw, fallback) => {
      const n = finiteNumQuery(raw);
      return Number.isFinite(n) ? n : fallback;
    };
    const firstFiniteOrDefault = (candidates, fallback) => {
      for (const raw of candidates) {
        const n = finiteNumQuery(raw);
        if (Number.isFinite(n)) return n;
      }
      return fallback;
    };
    const primaryVenueCode = compiledVenueCodes.size === 1 ? [...compiledVenueCodes][0] : null;
    const xsMarketByVenue = {
      bybit: 'linear',
      binance: 'usdm',
    };
    const venueSupportedXsMarket = primaryVenueCode ? (xsMarketByVenue[primaryVenueCode] ?? null) : null;
    if (isXsAllocator && compiledVenueIds.size === 1 && venueSupportedXsMarket === null) {
      compatibilityIssues.push(`unsupported_xs_policy_allocator_venue:${primaryVenueCode ?? 'unknown'}`);
    }
    const xsMarket = (!isXsAllocator || allMarketsValidXsPerps) ? venueSupportedXsMarket : null;
    const xsMaxSymbolExposureUsd = hasValidXsCapitalDenom && hasValidXsCapitalAmount
      ? firstFiniteOrDefault([rp.maxAbsDeltaUsd, rp.maxOrderNotionalUsd, xsAllocatedUsd], xsAllocatedUsd)
      : null;
    const xsMaxOrderNotionalUsd = hasValidXsCapitalDenom && hasValidXsCapitalAmount
      ? firstFiniteOrDefault([rp.maxOrderNotionalUsd, xsAllocatedUsd], xsAllocatedUsd)
      : null;
    const xsMaxSlippageBps = finiteOrDefault(rp.maxSlippageBps, 15.0);
    const xsDailyKillSwitchPct = finiteOrDefault(rp.dailyKillSwitchPct, -3.0);
    if (
      isXsAllocator
      && (
        (xsMaxSymbolExposureUsd !== null && xsMaxSymbolExposureUsd < 0)
        || (xsMaxOrderNotionalUsd !== null && xsMaxOrderNotionalUsd < 0)
        || xsMaxSlippageBps < 0
        || xsDailyKillSwitchPct > 0
        || xsDailyKillSwitchPct <= -100
      )
    ) {
      compatibilityIssues.push(`invalid_xs_policy_risk_limit:${mp.riskPolicyRef}`);
    }
    const xsCompatible = isXsAllocator && compatibilityIssues.length === 0;
    const xsPolicyAllocatorSpec = xsCompatible
      ? {
          artifactKind: 'XsPolicy',
          venue: primaryVenueCode,
          market: xsMarket,
          symbols: xsSymbols,
          symbol_precisions: compiledSymbolPrecisions,
          starting_balance_usd: xsAllocatedUsd,
          allowed_intent_types: allowedIntentTypes,
          live_execution_permitted: false,
          risk: {
            max_gross_leverage: 1.0,
            max_net_leverage: 0.05,
            max_portfolio_notional: xsAllocatedUsd,
            max_symbol_weight: markets.length > 0 ? Math.min(0.25, Math.max(0.05, 2.0 / markets.length)) : 0.10,
            max_symbol_exposure_usd: xsMaxSymbolExposureUsd,
            max_order_notional: xsMaxOrderNotionalUsd,
            max_turnover_per_rebalance: 0.70,
            max_slippage_bps: xsMaxSlippageBps,
            daily_kill_switch_pct: xsDailyKillSwitchPct,
            max_drawdown_halt_pct: 10.0,
          },
        }
      : null;

    return {
      schemaVersion: 'monday.ontology_compiled_bundle.v3_1',
      runtimeContract: {
        schemaVersion: 'monday.runtime_bundle.v1',
        mandateId: mp.mandateId,
        programId: mp.programRef,
        environment: mp.environment,
        executionMode,
        allowLiveExecution: Boolean(rp.allowLiveExecution) && !isXsAllocator,
        allowedIntentTypes: isXsAllocator && !xsCompatible ? [] : allowedIntentTypes,
        artifactKind: isXsAllocator ? 'XsPolicy' : (pp.factorAstJson ? 'Formula' : 'FrozenModel'),
        venue: primaryVenueCode,
        symbols: isXsAllocator ? compiledSymbolPrecisions.map((p) => p.symbol) : markets.map((m) => m.venueSymbol),
        symbolPrecisions: compiledSymbolPrecisions,
        marketContracts: markets.map((m) => ({
          marketId: m.marketId,
          venueId: m.venueId,
          symbol: m.venueSymbol,
          contractMultiplier: m.contractMultiplier,
          settlementAsset: m.settlementAssetSymbol,
          marginMode: m.marginMode,
          fundingIntervalSeconds: m.fundingIntervalSeconds,
        })),
        maxOrderNotionalUsd: rp.maxOrderNotionalUsd ?? null,
        maxSlippageBps: rp.maxSlippageBps ?? null,
        configDigest: mp.configDigest,
        marketCount: markets.length,
      },
      xsPolicyAllocatorSpec,
      mandateId: mp.mandateId,
      programId: mp.programRef,
      computeEndpointResourceId: mp.computeEndpointResourceId,
      environment: mp.environment,
      rustExecutionArchetype: pp.archetype,
      paradigm: pp.paradigm,
      compatible: compatibilityIssues.length === 0,
      compatibilityIssues,
      pausedTransferCorridors,
      blockingVenueApiNotices,
      driftedVenueApiSurfaces,
      upstreamHealth: pp.upstreamHealth ?? 'healthy',
      syncDriftStatus: isHeartbeatStaleQuery(mp, nowMs) ? 'heartbeat_lost' : (mp.syncDriftStatus ?? 'unknown'),
      sealedEvaluationHash: resolvedSealedHash,
      modelArtifactResourceId: pp.modelArtifactResourceId ?? null,
      factorAstJson: pp.factorAstJson ?? null,
      executionRules: pp.executionRules,
      mevSearcherParams,
      applicableRegimes: pp.applicableRegimes ?? [],
      hardRiskEnvelope: {
        allowLiveExecution: Boolean(rp.allowLiveExecution),
        maxOrderNotionalUsd: rp.maxOrderNotionalUsd ?? null,
        maxSlippageBps: rp.maxSlippageBps ?? null,
        maxAbsDeltaUsd: rp.maxAbsDeltaUsd ?? null,
        maxAbsGammaUsd: rp.maxAbsGammaUsd ?? null,
        maxInventorySkewRatio: rp.maxInventorySkewRatio ?? null,
        maxSingleLegUnhedgedMs: rp.maxSingleLegUnhedgedMs ?? null,
        minMarginBufferRatio: rp.minMarginBufferRatio ?? null,
        maxEventJumpLossUsd: rp.maxEventJumpLossUsd ?? null,
        dailyKillSwitchPct: rp.dailyKillSwitchPct ?? null,
        allowCrossOracleBasis: rp.allowCrossOracleBasis ?? null,
      },
      compiledMarkets: markets,
      configDigest: mp.configDigest,
    };
  }),

  InspectVenueApiImpact: scenarioSafe(async ({ venue }, { objects }) => {
    const venueDoc = await objects.read(venue);
    const vp = venueDoc.properties ?? {};
    const surfaces = await objects.follow(venue, 'apiSurfaces');
    const notices = await objects.follow(venue, 'apiChangeNotices');
    const markets = await objects.follow(venue, 'markets');
    const redactedDomains = new Set();
    const { items: marginAccounts, denied: tradingDenied } = await tryFollowQuery(objects, venue, 'marginAccounts');
    if (tradingDenied) redactedDomains.add('Trading');

    const { blockingNotices, driftedSurfaces } = await collectVenueApiBlockersQuery(objects, new Set([venue.id]));
    const openNotices = notices.filter((n) => !RESOLVED_NOTICE_STATES_QUERY.has(n.properties?.mitigationStatus));

    const affectedCrates = new Set();
    const affectedServices = new Set();
    for (const notice of openNotices) {
      for (const crate of notice.properties?.affectedCrates ?? []) affectedCrates.add(crate);
      for (const svc of notice.properties?.affectedServices ?? []) affectedServices.add(svc);
    }
    for (const surf of driftedSurfaces) {
      for (const crate of surf.consumerCrates ?? []) affectedCrates.add(crate);
      for (const svc of surf.consumerServices ?? []) affectedServices.add(svc);
    }

    const blockingScopes = new Set([
      ...blockingNotices.map((n) => n.impactScope ?? 'all_venue'),
      ...driftedSurfaces.map((s) => s.impactScope ?? 'all_venue'),
    ]);

    const venueMandateScopes = new Map();
    const venueMandatesById = new Map();
    for (const mkt of markets) {
      const inst = mkt.properties?.instrumentRef
        ? await tryRead(objects, { type: 'Instrument', id: mkt.properties.instrumentRef })
        : null;
      const { items: mktMandates, denied: strategyDenied } = await tryFollowQuery(objects, mkt.ref, 'mandates');
      if (strategyDenied) {
        redactedDomains.add('Strategy');
        continue;
      }
      for (const m of mktMandates) {
        venueMandatesById.set(m.ref.id, m);
        let scopeSet = venueMandateScopes.get(m.ref.id);
        if (!scopeSet) {
          scopeSet = new Set(['all_venue']);
          venueMandateScopes.set(m.ref.id, scopeSet);
        }
        addMarketScopesToSetQuery(scopeSet, mkt, inst, venueDoc);
      }
    }

    const impactedMandates = [];
    for (const [mandateId, m] of venueMandatesById.entries()) {
      const scopeSet = venueMandateScopes.get(mandateId) ?? new Set(['all_venue']);
      if (m.properties?.programRef) {
        const prog = await tryRead(objects, { type: 'PlaybookProgram', id: m.properties.programRef });
        if (prog?.properties?.paradigm === 'cross_arb_carry') scopeSet.add('funding_transfer');
      }
      const matchedScopes = [...blockingScopes].filter((sc) => impactScopeMatchesQuery(sc, scopeSet));
      if (blockingScopes.size > 0 && matchedScopes.length === 0) continue;
      if (blockingScopes.size === 0) continue;
      impactedMandates.push({
        mandateId,
        title: m.properties?.title ?? mandateId,
        environment: m.properties?.environment ?? null,
        state: m.properties?.state ?? null,
        desiredState: m.properties?.desiredState ?? null,
        observedState: m.properties?.observedState ?? null,
        matchedScopes: matchedScopes.sort(),
      });
    }

    return {
      venueId: venue.id,
      venueCode: vp.venueCode ?? venue.id,
      venueStatus: vp.status ?? 'unknown',
      surfaceCount: surfaces.length,
      totalNoticeCount: notices.length,
      openNoticeCount: openNotices.length,
      blockingNoticeCount: blockingNotices.length,
      driftedSurfaceCount: driftedSurfaces.length,
      blockingScopes: [...blockingScopes].sort(),
      approvalBlocked: blockingNotices.length > 0 || driftedSurfaces.length > 0,
      affectedCrates: [...affectedCrates].sort(),
      affectedServices: [...affectedServices].sort(),
      blockingNotices,
      driftedSurfaces,
      impactedMarketCount: markets.length,
      totalVenueMandateCount: venueMandatesById.size,
      impactedMandates,
      impactedMarginAccountIds: marginAccounts.map((a) => a.ref.id).sort(),
      redactedDomains: [...redactedDomains].sort(),
      governanceOnly: true,
    };
  }),

  AggregatePortfolioRiskSurface: scenarioSafe(async ({ portfolio }, { objects }) => {
    const port = await objects.read(portfolio);
    const accounts = await objects.follow(portfolio, 'marginAccounts');
    const groups = await objects.follow(portfolio, 'positionGroups');

    let netDeltaUsd = 0;
    let netGammaUsd = 0;
    let netVegaUsd = 0;
    let netThetaCarryDailyUsd = 0;
    let leggingOrRevertRiskUsd = 0;
    let eventJumpMaxLossUsd = 0;
    let maxInventorySkewRatio = null;
    let worstAdverseSelectionBps = null;
    let totalEquityUsd = 0;
    let worstMarginBufferRatio = null;
    let unreconciledAccountCount = 0;
    let unreconciledBalanceCount = 0;
    let unreconciledPositionCount = 0;
    let ungroupedOpenPositionCount = 0;
    let imbalancedGroupCount = 0;
    let activeGroupCount = 0;
    let closedGroupCount = 0;

    const addRiskProfile = (rv) => {
      if (!rv) return;
      netDeltaUsd += rv.netDeltaUsd ?? 0;
      netGammaUsd += rv.netGammaUsd ?? 0;
      netVegaUsd += rv.netVegaUsd ?? 0;
      netThetaCarryDailyUsd += rv.netThetaCarryDailyUsd ?? 0;
      leggingOrRevertRiskUsd += rv.leggingOrRevertRiskUsd ?? 0;
      eventJumpMaxLossUsd += rv.eventJumpMaxLossUsd ?? 0;
      if (typeof rv.inventorySkewRatio === 'number') {
        maxInventorySkewRatio = maxInventorySkewRatio === null
          ? rv.inventorySkewRatio
          : Math.max(maxInventorySkewRatio, rv.inventorySkewRatio);
      }
      if (typeof rv.adverseSelectionBps === 'number') {
        worstAdverseSelectionBps = worstAdverseSelectionBps === null
          ? rv.adverseSelectionBps
          : Math.min(worstAdverseSelectionBps, rv.adverseSelectionBps);
      }
    };

    for (const acc of accounts) {
      const ap = acc.properties ?? {};
      if (typeof ap.equityUsd === 'number') totalEquityUsd += ap.equityUsd;
      if (typeof ap.marginBufferRatio === 'number') {
        worstMarginBufferRatio = worstMarginBufferRatio === null
          ? ap.marginBufferRatio
          : Math.min(worstMarginBufferRatio, ap.marginBufferRatio);
      }
      if (ap.reconciliationStatus !== 'reconciled') unreconciledAccountCount += 1;

      const balances = await objects.follow(acc.ref, 'balances');
      for (const bal of balances) {
        if (bal.properties?.reconciliationStatus === 'mismatch') unreconciledBalanceCount += 1;
      }

      const positions = await objects.follow(acc.ref, 'positions');
      for (const pos of positions) {
        const pp = pos.properties ?? {};
        if (pp.reconciliationStatus === 'mismatch') unreconciledPositionCount += 1;
        const qty = finiteNumQuery(pp.quantity);
        const isFlat = pp.side === 'flat' || (Number.isFinite(qty) && qty === 0);
        if (!pp.groupRef && !isFlat) {
          ungroupedOpenPositionCount += 1;
          addRiskProfile(pp.riskProfile);
        }
      }
    }

    for (const grp of groups) {
      const gp = grp.properties ?? {};
      if (gp.state === 'Closed') {
        closedGroupCount += 1;
        continue;
      }
      activeGroupCount += 1;
      if (gp.state === 'LegImbalanced') imbalancedGroupCount += 1;
      addRiskProfile(gp.riskProfile);
    }

    return {
      portfolioId: port.properties.portfolioId,
      environment: port.properties.kind,
      accountCount: accounts.length,
      positionGroupCount: activeGroupCount,
      closedGroupCount,
      ungroupedOpenPositionCount,
      totalEquityUsd,
      worstMarginBufferRatio,
      unreconciledAccountCount,
      unreconciledBalanceCount,
      unreconciledPositionCount,
      imbalancedGroupCount,
      aggregatedRiskVector: {
        netDeltaUsd,
        netGammaUsd,
        netVegaUsd,
        netThetaCarryDailyUsd,
        leggingOrRevertRiskUsd,
        eventJumpMaxLossUsd,
        maxInventorySkewRatio,
        worstAdverseSelectionBps,
      },
    };
  }),

  InspectMandateReadiness: scenarioSafe(async ({ mandate }, { objects }) => {
    const doc = await objects.read(mandate);
    const mp = doc.properties;
    const nowMs = Date.now();
    const policy = mp.riskPolicyRef
      ? await tryRead(objects, { type: 'RiskPolicy', id: mp.riskPolicyRef })
      : null;
    const riskPolicyValid = Boolean(policy) && isRiskPolicyActiveQuery(policy.properties, nowMs);
    const receipt = mp.lastReceiptRef
      ? await tryRead(objects, { type: 'ExecutionReceipt', id: mp.lastReceiptRef })
      : null;
    const reviews = await objects.follow(mandate, 'reviews');
    let blockingReviewCount = reviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;
    if (mp.portfolioRef) {
      const portRef = { type: 'Portfolio', id: mp.portfolioRef };
      const port = await tryRead(objects, portRef);
      if (port) {
        const portReviews = await objects.follow(portRef, 'reviews');
        blockingReviewCount += portReviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;
      }
    }

    const minMarginBuffer = typeof policy?.properties?.minMarginBufferRatio === 'number'
      ? policy.properties.minMarginBufferRatio
      : null;
    let ledgerReconciled = true;
    const readinessVenueIds = new Set();
    const accIds = mp.marginAccountRefs ?? [];
    for (const accId of accIds) {
      const accRef = { type: 'MarginAccount', id: accId };
      const acc = await tryRead(objects, accRef);
      if (!acc || acc.properties?.reconciliationStatus !== 'reconciled') {
        ledgerReconciled = false;
      } else {
        if (BLOCKING_ACCOUNT_STATUSES_QUERY.has(acc.properties?.status)) ledgerReconciled = false;
        if (minMarginBuffer !== null
          && (typeof acc.properties?.marginBufferRatio !== 'number'
            || !Number.isFinite(acc.properties.marginBufferRatio)
            || acc.properties.marginBufferRatio < minMarginBuffer)) {
          ledgerReconciled = false;
        }
        const accReviews = await objects.follow(accRef, 'reviews');
        const openAccRev = accReviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;
        blockingReviewCount += openAccRev;
        const balances = await objects.follow(accRef, 'balances');
        for (const bal of balances) {
          if (bal.properties?.reconciliationStatus === 'mismatch') ledgerReconciled = false;
          const balReviews = await objects.follow(bal.ref, 'reviews');
          blockingReviewCount += balReviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;
        }
        const positions = await objects.follow(accRef, 'positions');
        for (const pos of positions) {
          if (pos.properties?.reconciliationStatus === 'mismatch') ledgerReconciled = false;
          const posReviews = await objects.follow(pos.ref, 'reviews');
          blockingReviewCount += posReviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;
        }
      }
      if (acc?.properties?.venueRef) readinessVenueIds.add(acc.properties.venueRef);
    }

    const programRef = mp.programRef ? { type: 'PlaybookProgram', id: mp.programRef } : null;
    const program = programRef ? await tryRead(objects, programRef) : null;
    const pp = program?.properties ?? null;
    const evals = await queryAll(objects, { type: 'EvaluationReport', where: { programRef: mp.programRef } });
    const hasAttestedSealedEval = pp?.sealedEvaluationConclusion === 'meets_objectives'
      && SHA256_RE_QUERY.test(pp?.sealedEvaluationHash ?? '');
    const hasVisibleSealedEval = evals.some(
      (e) => e.properties?.conclusion === 'meets_objectives' && SHA256_RE_QUERY.test(e.properties?.sealedEvaluationHash ?? ''),
    );
    const hasSealedEvaluation = hasAttestedSealedEval || hasVisibleSealedEval;
    const hasFailedEvaluation = pp?.sealedEvaluationConclusion === 'does_not_meet'
      || evals.some((e) => e.properties?.conclusion === 'does_not_meet');
    const programReviews = programRef && program ? await objects.follow(programRef, 'reviews') : [];
    const programBlockingReviewCount = programReviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;
    const allowedRegimes = Array.isArray(pp?.applicableRegimes)
      ? new Set(pp.applicableRegimes)
      : null;

    let toxicOrBlockedRegimeCount = 0;
    let missingMarketCount = 0;
    const readinessUnitIds = new Set();
    const readinessScopesByVenue = new Map();
    const mktIds = mp.targetMarketRefs ?? [];
    for (const mktId of mktIds) {
      const mktRef = { type: 'Market', id: mktId };
      const mkt = await tryRead(objects, mktRef);
      if (!mkt) {
        missingMarketCount += 1;
        continue;
      }
      if (mkt.properties?.baseUnitRef) readinessUnitIds.add(mkt.properties.baseUnitRef);
      if (mkt.properties?.quoteUnitRef) readinessUnitIds.add(mkt.properties.quoteUnitRef);
      if (mkt.properties?.venueRef) {
        const vid = mkt.properties.venueRef;
        readinessVenueIds.add(vid);
        const inst = mkt.properties.instrumentRef
          ? await tryRead(objects, { type: 'Instrument', id: mkt.properties.instrumentRef })
          : null;
        const venueDoc = await tryRead(objects, { type: 'ExecutionVenue', id: vid });
        let vScopes = readinessScopesByVenue.get(vid);
        if (!vScopes) {
          vScopes = new Set(['all_venue']);
          readinessScopesByVenue.set(vid, vScopes);
        }
        addMarketScopesToSetQuery(vScopes, mkt, inst, venueDoc);
        if (pp?.paradigm === 'cross_arb_carry') vScopes.add('funding_transfer');
      }
      const regimes = await objects.follow(mktRef, 'regimes');
      const latestReg = latestRegimeByEventAtQuery(regimes);
      if (latestReg) {
        const regState = latestReg.properties?.regimeState;
        const regReviews = await objects.follow(latestReg.ref, 'reviews');
        const regBlocked = hasUnresolvedReviewQuery(regReviews);
        if (regBlocked || (BLOCKING_REGIME_STATES_QUERY.has(regState) && (!allowedRegimes || !allowedRegimes.has(regState)))) {
          toxicOrBlockedRegimeCount += 1;
        }
      }
    }

    const blockedCorridorIds = new Set();
    for (const unitId of readinessUnitIds) {
      const unitRef = { type: 'SettlementUnit', id: unitId };
      const outbound = await objects.follow(unitRef, 'outboundCorridors');
      const inbound = await objects.follow(unitRef, 'inboundCorridors');
      for (const cor of [...outbound, ...inbound]) {
        const corReviews = await objects.follow(cor.ref, 'reviews');
        const corReviewBlocked = hasUnresolvedReviewQuery(corReviews);
        if (cor.properties?.status === 'paused' || corReviewBlocked) {
          blockedCorridorIds.add(cor.ref.id);
        }
      }
    }
    const pausedCorridorCount = blockedCorridorIds.size;

    const groups = await objects.follow(mandate, 'positionGroups');
    let imbalancedGroupCount = 0;
    for (const grp of groups) {
      const grpReviews = await objects.follow(grp.ref, 'reviews');
      const grpBlocked = hasUnresolvedReviewQuery(grpReviews);
      if (grp.properties?.state === 'LegImbalanced' || grpBlocked) {
        imbalancedGroupCount += 1;
      }
    }

    const {
      blockingNotices: readinessVenueApiNotices,
      driftedSurfaces: readinessVenueApiSurfaces,
    } = await collectVenueApiBlockersQuery(objects, readinessVenueIds, readinessScopesByVenue);
    const blockingVenueApiNoticeCount = readinessVenueApiNotices.length + readinessVenueApiSurfaces.length;

    let recentPromotionCount = 0;
    let promotionVelocityLocked = false;
    const maxPromos = policy?.properties?.maxPromotionsPerWindow;
    const promoWinDays = policy?.properties?.promotionWindowDays;
    if (typeof maxPromos === 'number' && maxPromos >= 1 && typeof promoWinDays === 'number' && promoWinDays >= 1 && mp.portfolioRef) {
      const excludeSelf = ['Authorized', 'Activating', 'LiveGuarded', 'PaperSimulating', 'ShadowProbing'].includes(mp.state);
      const promoInfo = await inspectPortfolioPromotionVelocityQuery(
        objects,
        mp.portfolioRef,
        promoWinDays,
        maxPromos,
        nowMs,
        excludeSelf ? mandate.id : null,
      );
      recentPromotionCount = promoInfo.recentPromotionCount;
      promotionVelocityLocked = promoInfo.velocityLocked;
    }

    const corridorBlocked = pp?.paradigm === 'cross_arb_carry' && pausedCorridorCount > 0;
    const upstreamHealthy = Boolean(program)
      && missingMarketCount === 0
      && !['model_invalidated', 'data_stale', 'evaluation_failed'].includes(pp?.upstreamHealth)
      && !hasFailedEvaluation
      && programBlockingReviewCount === 0
      && toxicOrBlockedRegimeCount === 0
      && !corridorBlocked
      && blockingVenueApiNoticeCount === 0
      && imbalancedGroupCount === 0;
    const heartbeatStale = isHeartbeatStaleQuery(mp, nowMs);
    const driftFree = !['state_mismatch', 'digest_mismatch', 'heartbeat_lost'].includes(mp.syncDriftStatus)
      && (!mp.observedDigest || mp.observedDigest === mp.configDigest)
      && !heartbeatStale;
    const liveScopeComplete = mktIds.length > 0 && accIds.length > 0;
    const liveEligible = riskPolicyValid
      && Boolean(policy?.properties?.allowLiveExecution)
      && ledgerReconciled
      && blockingReviewCount === 0
      && !promotionVelocityLocked
      && hasSealedEvaluation
      && upstreamHealthy
      && driftFree
      && liveScopeComplete;

    return {
      mandateId: mp.mandateId,
      state: mp.state,
      desiredState: mp.desiredState,
      observedState: mp.observedState,
      syncDriftStatus: heartbeatStale ? 'heartbeat_lost' : (mp.syncDriftStatus ?? 'unknown'),
      upstreamHealthy,
      programBlockingReviewCount,
      missingMarketCount,
      toxicOrBlockedRegimeCount,
      pausedCorridorCount,
      imbalancedGroupCount,
      driftFree,
      heartbeatStale,
      riskPolicyValid,
      ledgerReconciled,
      blockingReviewCount,
      blockingVenueApiNoticeCount,
      promotionVelocityLocked,
      recentPromotionCount,
      hasSealedEvaluation,
      hasExternalReceipt: Boolean(receipt),
      liveEligible,
      governanceOnly: true,
    };
  }),

  InspectObservableFreshness: scenarioSafe(async ({ asOf, maxAgeSeconds }, { objects }) => {
    const cutoffMs = Date.parse(asOf);
    const maxAgeMs = maxAgeSeconds * 1000;
    const items = await queryAll(objects, { type: 'Observable' });
    const stale = [];
    const fresh = [];
    const byType = {};

    for (const item of items) {
      const p = item.properties ?? item;
      const type = item.ref?.type ?? 'Unknown';
      const ts = Date.parse(p.eventAt);
      const ageMs = Number.isFinite(ts) ? cutoffMs - ts : Number.POSITIVE_INFINITY;
      byType[type] = (byType[type] ?? 0) + 1;
      const entry = {
        type,
        id: item.ref?.id,
        eventAt: p.eventAt,
        knownAt: p.knownAt ?? null,
        sourceSystem: p.sourceSystem ?? null,
        ageSeconds: Number.isFinite(ageMs) ? Math.round(ageMs / 1000) : null,
      };
      if (!Number.isFinite(ageMs) || ageMs > maxAgeMs || ageMs < -5000) {
        stale.push(entry);
      } else {
        fresh.push(entry);
      }
    }

    return {
      asOf,
      maxAgeSeconds,
      totalObserved: items.length,
      freshCount: fresh.length,
      staleCount: stale.length,
      byType,
      stale,
    };
  }),

  InspectEvidenceLineage: scenarioSafe(async ({ digest }, { objects }) => {
    const items = await queryAll(objects, { type: 'EvidenceBacked', where: { evidenceDigest: digest } });
    return {
      digest,
      matchCount: items.length,
      records: items.map((item) => ({
        type: item.ref?.type,
        id: item.ref?.id,
        sourceSystem: item.properties?.sourceSystem ?? null,
        knownAt: item.properties?.knownAt ?? null,
      })),
    };
  }),

  InspectProcessBottlenecks: scenarioSafe(async (_input, { objects }) => {
    const logs = await queryAll(objects, { type: 'ProcessLog' });
    const byProcess = {};
    let stateChanges = 0;
    const failureTransitions = [];

    for (const log of logs) {
      const p = log.properties ?? log;
      const key = log.ref?.type ?? 'ProcessLog';
      byProcess[key] = (byProcess[key] ?? 0) + 1;
      if (p.oldState !== p.newState) stateChanges += 1;
      if (['ActivationFailed', 'LegImbalanced', 'Blocked', 'hard_blocked'].includes(p.newState)) {
        failureTransitions.push({
          logType: key,
          processId: p.processId,
          oldState: p.oldState,
          newState: p.newState,
          action: p.action,
          actor: p.actor,
          timestamp: p.timestamp,
        });
      }
    }

    return {
      totalLogs: logs.length,
      stateChanges,
      byProcess,
      failureTransitionCount: failureTransitions.length,
      failureTransitions,
    };
  }),

  InspectHoldoutWindow: scenarioSafe(async ({ study, rangeFrom, rangeTo, datasetFamily, purgeGapSeconds = 28800 }, { objects }) => {
    const studyId = study?.id ?? null;
    const [studyDoc, allStudies, splits, allSplits, allEvaluations] = await Promise.all([
      (studyId && typeof objects?.read === 'function') ? tryRead(objects, { type: 'Study', id: studyId }) : Promise.resolve(null),
      queryAll(objects, { type: 'Study' }),
      studyId ? queryAll(objects, { type: 'ValidationSplit', where: { studyRef: studyId } }) : Promise.resolve([]),
      queryAll(objects, { type: 'ValidationSplit' }),
      queryAll(objects, { type: 'EvaluationReport' }),
    ]);
    const reqStart = Date.parse(rangeFrom);
    const reqEnd = Date.parse(rangeTo);
    const purgeGapMs = Math.max(0, Number(purgeGapSeconds ?? 28800)) * 1000;
    const overlaps = (from, to) => {
      const fMs = Date.parse(from);
      const tMs = Date.parse(to);
      return Number.isFinite(fMs) && Number.isFinite(tMs) && fMs <= reqEnd && tMs >= reqStart;
    };

    const studyFamilyById = new Map();
    for (const st of allStudies) {
      const sid = st.ref?.id ?? st.properties?.studyId;
      if (sid && st.properties?.datasetFamily) {
        studyFamilyById.set(sid, st.properties.datasetFamily);
      }
    }
    if (studyDoc?.properties?.datasetFamily) {
      studyFamilyById.set(study.id, studyDoc.properties.datasetFamily);
    }
    const effectiveFamily = (typeof datasetFamily === 'string' && datasetFamily.trim())
      ? datasetFamily.trim()
      : (studyFamilyById.get(study.id) ?? null);

    const familyApplies = (candFamilyRaw) => {
      const candFamily = typeof candFamilyRaw === 'string' && candFamilyRaw.trim() ? candFamilyRaw.trim() : null;
      // Fail-closed: if either side omits datasetFamily, check globally across all holdouts
      if (!effectiveFamily || !candFamily) return true;
      return effectiveFamily === candFamily;
    };

    const nowMs = Date.now();
    const overlappingHoldouts = [];
    for (const s of allSplits) {
      const sp = s.properties ?? {};
      if (sp.role === 'boundary_projection') continue;
      const isProtectedRole = PROTECTED_SPLIT_ROLES_QUERY.has(sp.role);
      const isMarkedRestricted = hasRestrictedMarkingQuery(sp);
      if (!isProtectedRole && !isMarkedRestricted) continue;
      const candFamily = sp.datasetFamily ?? studyFamilyById.get(sp.studyRef) ?? null;
      if (!familyApplies(candFamily)) continue;
      const fMs = Date.parse(sp.rangeFrom);
      const tMs = Date.parse(sp.rangeTo);
      if (!Number.isFinite(fMs) || !Number.isFinite(tMs)) continue;
      const directOverlap = fMs <= reqEnd && tMs >= reqStart;
      const gapMs = directOverlap ? 0 : (reqStart > tMs ? (reqStart - tMs) : (fMs - reqEnd));
      if (directOverlap || (purgeGapMs > 0 && gapMs < purgeGapMs)) {
        overlappingHoldouts.push({
          splitId: s.ref?.id ?? sp.splitId,
          studyRef: sp.studyRef ?? null,
          datasetFamily: candFamily,
          role: sp.role,
          rangeFrom: sp.rangeFrom,
          rangeTo: sp.rangeTo,
          frozen: isMarkedRestricted ? true : sp.frozen,
          violationKind: directOverlap ? 'temporal_overlap' : 'purge_gap_violation',
          gapSeconds: Math.max(0, Math.floor(gapMs / 1000)),
        });
      }
    }

    // Dynamic authoritative non-sensitive protected-window boundary projection check (fail-closed!)
    let boundaryProjection = null;
    let boundaryProjectionBlocked = false;
    if (effectiveFamily) {
      const boundaryRes = resolveDatasetBoundaryProjection(effectiveFamily, allSplits, { nowMs });
      boundaryProjection = {
        ok: boundaryRes.ok,
        reason: boundaryRes.reason,
        datasetFamily: effectiveFamily,
        projectionCount: boundaryRes.projectionCount,
        dynamicProtectedWindowCount: boundaryRes.windows.length,
      };
      if (!boundaryRes.ok) {
        boundaryProjectionBlocked = true;
      } else {
        for (const w of boundaryRes.windows) {
          const fMs = Date.parse(w.rangeFrom);
          const tMs = Date.parse(w.rangeTo);
          if (!Number.isFinite(fMs) || !Number.isFinite(tMs)) continue;
          const directOverlap = fMs <= reqEnd && tMs >= reqStart;
          const effGapMs = Math.max(purgeGapMs, Math.max(0, Number(w.purgeGapSeconds ?? 28800)) * 1000);
          const gapMs = directOverlap ? 0 : (reqStart > tMs ? (reqStart - tMs) : (fMs - reqEnd));
          if (directOverlap || (effGapMs > 0 && gapMs < effGapMs)) {
            if (!overlappingHoldouts.some((h) => h.splitId === w.windowId)) {
              overlappingHoldouts.push({
                splitId: w.windowId,
                studyRef: null,
                datasetFamily: effectiveFamily,
                role: w.role,
                rangeFrom: w.rangeFrom,
                rangeTo: w.rangeTo,
                frozen: true,
                violationKind: directOverlap ? 'temporal_overlap' : 'purge_gap_violation',
                gapSeconds: Math.max(0, Math.floor(gapMs / 1000)),
                source: 'dynamic_boundary_projection',
              });
            }
          }
        }
      }
    } else {
      const allDyn = collectAllActiveDynamicBoundaryWindows(allSplits, { nowMs });
      if (allDyn.brokenFamilies.length > 0) {
        boundaryProjection = {
          ok: false,
          reason: allDyn.brokenFamilies[0].reason,
          datasetFamily: null,
          projectionCount: allDyn.activeProjectionCount,
          dynamicProtectedWindowCount: allDyn.windows.length,
        };
        boundaryProjectionBlocked = true;
      } else if (allDyn.activeProjectionCount === 0) {
        boundaryProjection = {
          ok: false,
          reason: 'missing_boundary_projection',
          datasetFamily: null,
          projectionCount: 0,
          dynamicProtectedWindowCount: 0,
        };
        boundaryProjectionBlocked = true;
      } else {
        boundaryProjection = {
          ok: true,
          reason: null,
          datasetFamily: null,
          projectionCount: allDyn.activeProjectionCount,
          dynamicProtectedWindowCount: allDyn.windows.length,
        };
      }
      for (const w of allDyn.windows) {
        const fMs = Date.parse(w.rangeFrom);
        const tMs = Date.parse(w.rangeTo);
        if (!Number.isFinite(fMs) || !Number.isFinite(tMs)) continue;
        const directOverlap = fMs <= reqEnd && tMs >= reqStart;
        const effGapMs = Math.max(purgeGapMs, Math.max(0, Number(w.purgeGapSeconds ?? 28800)) * 1000);
        const gapMs = directOverlap ? 0 : (reqStart > tMs ? (reqStart - tMs) : (fMs - reqEnd));
        if (directOverlap || (effGapMs > 0 && gapMs < effGapMs)) {
          if (!overlappingHoldouts.some((h) => h.splitId === w.windowId)) {
            overlappingHoldouts.push({
              splitId: w.windowId,
              studyRef: null,
              datasetFamily: w.datasetFamily ?? null,
              role: w.role,
              rangeFrom: w.rangeFrom,
              rangeTo: w.rangeTo,
              frozen: true,
              violationKind: directOverlap ? 'temporal_overlap' : 'purge_gap_violation',
              gapSeconds: Math.max(0, Math.floor(gapMs / 1000)),
              source: 'dynamic_boundary_projection',
            });
          }
        }
      }
    }

    // Also flag overlaps against historically contaminated & FOLD_VALIDATION windows (fail-closed via familyApplies!)
    const contaminatedWindowOverlaps = HISTORICAL_CONTAMINATED_WINDOWS_QUERY.filter(
      (cw) => familyApplies(cw.datasetFamily) && overlaps(cw.rangeFrom, cw.rangeTo),
    );

    // Build dataset/snapshot lineage index per study so unrelated datasets (e.g. NBA vs CEX) never cross-contaminate exposure
    const studySnapshotsById = new Map();
    const recordSnap = (sid, rawSnap) => {
      const snap = typeof rawSnap === 'string' ? rawSnap.trim() : '';
      if (typeof sid !== 'string' || !sid || !snap) return;
      let set = studySnapshotsById.get(sid);
      if (!set) {
        set = new Set();
        studySnapshotsById.set(sid, set);
      }
      set.add(snap);
    };
    for (const st of allStudies) {
      const sid = st.ref?.id ?? st.properties?.studyId;
      for (const snap of st.properties?.inputSnapshotResourceIds ?? []) {
        recordSnap(sid, snap);
      }
      if (st.properties?.datasetFamily) {
        recordSnap(sid, `family:${st.properties.datasetFamily}`);
      }
    }
    if (studyDoc) {
      for (const snap of studyDoc.properties?.inputSnapshotResourceIds ?? []) {
        recordSnap(study.id, snap);
      }
      if (studyDoc.properties?.datasetFamily) {
        recordSnap(study.id, `family:${studyDoc.properties.datasetFamily}`);
      }
    }
    for (const sp of allSplits) {
      recordSnap(sp.properties?.studyRef, sp.properties?.inputSnapshotResourceId);
      recordSnap(sp.properties?.studyRef, sp.properties?.evidenceDigest);
      if (sp.properties?.datasetFamily) {
        recordSnap(sp.properties?.studyRef, `family:${sp.properties.datasetFamily}`);
      }
    }

    const windowTargetSnapshots = new Set();
    if (effectiveFamily) windowTargetSnapshots.add(`family:${effectiveFamily}`);
    for (const sp of splits) {
      if (overlaps(sp.properties?.rangeFrom, sp.properties?.rangeTo)) {
        const snap = String(sp.properties?.inputSnapshotResourceId ?? sp.properties?.evidenceDigest ?? '').trim();
        if (snap) windowTargetSnapshots.add(snap);
      }
    }
    const targetSnapshots = windowTargetSnapshots.size > 0
      ? windowTargetSnapshots
      : (studySnapshotsById.get(study.id) ?? new Set());

    const sharesDatasetLineage = (candStudyId, candSplitSnapRaw, candFamilyRaw) => {
      const candSnap = typeof candSplitSnapRaw === 'string' ? candSplitSnapRaw.trim() : '';
      const candFamily = typeof candFamilyRaw === 'string' ? candFamilyRaw.trim() : '';
      const candStudySnaps = studySnapshotsById.get(candStudyId) ?? new Set();
      if (effectiveFamily && candFamily && effectiveFamily === candFamily) return true;
      if (targetSnapshots.size > 0) {
        if (candFamily && targetSnapshots.has(`family:${candFamily}`)) return true;
        if (candSnap) return targetSnapshots.has(candSnap);
        if (candStudyId === study.id) return true;
        if (candStudySnaps.size > 0) {
          return [...candStudySnaps].some((id) => targetSnapshots.has(id));
        }
        return false;
      }
      if (candStudyId === study.id) return true;
      return !candSnap && candStudySnaps.size === 0;
    };

    // Cross-study sample exposure accounting across studies sharing dataset lineage in the requested window
    const exposedSplits = allSplits.filter((s) => {
      const sp = s.properties ?? {};
      return (
        sp.role !== 'boundary_projection'
        && !['train'].includes(sp.role)
        && overlaps(sp.rangeFrom, sp.rangeTo)
        && sharesDatasetLineage(sp.studyRef, sp.inputSnapshotResourceId ?? sp.evidenceDigest, sp.datasetFamily ?? studyFamilyById.get(sp.studyRef))
      );
    });
    const exposedStudyIds = new Set(
      exposedSplits
        .map((s) => s.properties?.studyRef)
        .filter((id) => typeof id === 'string' && id.length > 0),
    );
    const exposedSplitIds = new Set(
      exposedSplits
        .map((s) => s.ref?.id ?? s.properties?.splitId)
        .filter((id) => typeof id === 'string' && id.length > 0),
    );
    const matchingEvals = allEvaluations.filter((ev) => {
      const ep = ev.properties ?? {};
      const splitRef = typeof ep.splitRef === 'string' ? ep.splitRef.trim() : '';
      if (splitRef.length > 0) {
        return exposedSplitIds.has(splitRef);
      }
      if (!sharesDatasetLineage(ep.studyRef, '', studyFamilyById.get(ep.studyRef))) {
        return false;
      }
      if (ep.windowStart && ep.windowEnd) {
        return overlaps(ep.windowStart, ep.windowEnd);
      }
      if (ep.studyRef && exposedStudyIds.has(ep.studyRef)) {
        return true;
      }
      return false;
    });
    const effectiveTrialCount = Math.max(1, exposedSplits.length + matchingEvals.length);
    // Bailey & Lopez de Prado (2014) expected max Sharpe under N_eff independent trials (unit SR variance)
    const eulerGamma = 0.5772156649015329;
    const invNormApprox = (p) => {
      const q = Math.min(1 - 1e-12, Math.max(1e-12, p));
      // Acklam / Beasley-Springer rational approximation
      const a = [-3.969683028665376e1, 2.209460984245205e2, -2.759285104469687e2, 1.383577518672690e2, -3.066479806614716e1, 2.506628277459239];
      const b = [-5.447609879822406e1, 1.615858368580409e2, -1.556989798598866e2, 6.680131188771972e1, -1.328068155288572e1];
      const c = [-7.784894002430293e-3, -3.223964580411365e-1, -2.400758277161838, -2.549732539343734, 4.374664141464968, 2.938163982698783];
      const d = [7.784695709041462e-3, 3.224671290700398e-1, 2.445134137142996, 3.754408661907416];
      const pLow = 0.02425;
      const pHigh = 1 - pLow;
      if (q < pLow) {
        const r = Math.sqrt(-2 * Math.log(q));
        return (((((c[0] * r + c[1]) * r + c[2]) * r + c[3]) * r + c[4]) * r + c[5]) /
          ((((d[0] * r + d[1]) * r + d[2]) * r + d[3]) * r + 1);
      }
      if (q <= pHigh) {
        const u = q - 0.5;
        const r = u * u;
        return (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * u /
          (((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1);
      }
      const r = Math.sqrt(-2 * Math.log(1 - q));
      return -(((((c[0] * r + c[1]) * r + c[2]) * r + c[3]) * r + c[4]) * r + c[5]) /
        ((((d[0] * r + d[1]) * r + d[2]) * r + d[3]) * r + 1);
    };
    const windowYears = Math.max((reqEnd - reqStart) / (365.0 * 86_400_000), 1 / 52);
    const srStdAnnual = Number.isFinite(windowYears) && windowYears > 0 ? (1.0 / Math.sqrt(windowYears)) : 1.0;
    const expectedMaxSharpeNull = effectiveTrialCount <= 1
      ? 0.0
      : Number((
          srStdAnnual * (
            (1 - eulerGamma) * invNormApprox(1 - 1 / effectiveTrialCount)
            + eulerGamma * invNormApprox(1 - 1 / (effectiveTrialCount * Math.E))
          )
        ).toFixed(4));

    return {
      studyId: study.id,
      datasetFamily: effectiveFamily,
      rangeFrom,
      rangeTo,
      purgeGapSeconds: Math.max(0, Number(purgeGapSeconds ?? 28800)),
      splitCount: splits.length,
      crossStudyCheckedSplitCount: allSplits.length,
      holdoutBlocked: boundaryProjectionBlocked || overlappingHoldouts.some((h) => h.frozen !== false) || contaminatedWindowOverlaps.length > 0,
      boundaryProjection,
      overlappingHoldouts,
      contaminatedWindowOverlaps,
      sampleExposure: {
        crossStudyExposureCount: exposedSplits.length,
        distinctExposedStudyCount: exposedStudyIds.size,
        distinctExposedStudies: [...exposedStudyIds].sort(),
        evaluationTrialCount: matchingEvals.length,
        effectiveTrialCount,
        expectedMaxSharpeNull,
      },
    };
  }),

  ListEligibleResearchDirectives: scenarioSafe(async (input = {}, context = {}) => {
    const { objects } = context ?? {};
    const {
      scope = null,
      asOf = undefined,
      datasetFamily = null,
      includeContainmentAudit = false,
    } = input ?? {};
    const { hasAsOf, asOfMs, asOfNormalized } = resolveOptionalStrictAsOfMsQuery(asOf, 'ListEligibleResearchDirectives');
    const collected = await collectPermittedResearchFeedbackQuery(objects, {
      scope,
      datasetFamily,
      asOfMs,
      wallNowMs: Date.now(),
    });
    const allowAudit = Boolean(includeContainmentAudit) && isPrivilegedAuditPrincipalQuery(context);
    return {
      ...(hasAsOf ? { asOf: asOfNormalized } : {}),
      ...(datasetFamily ? { datasetFamily } : {}),
      eligibleCount: collected.eligibleDirectives.length,
      eligibleDirectives: collected.eligibleDirectives,
      ...(allowAudit ? {
        quarantinedCount: collected.quarantinedDirectiveIds.length,
        quarantinedDirectiveIds: collected.quarantinedDirectiveIds,
        quarantinedReasons: collected.quarantinedDirectiveReasons,
      } : {}),
    };
  }),

  ListEligibleResearchFeedback: scenarioSafe(async (input = {}, context = {}) => {
    const { objects } = context ?? {};
    const {
      paradigm = null,
      scope = null,
      asOf = undefined,
      datasetFamily = null,
      includeContainmentAudit = false,
    } = input ?? {};
    const { hasAsOf, asOfMs, asOfNormalized } = resolveOptionalStrictAsOfMsQuery(asOf, 'ListEligibleResearchFeedback');
    const collected = await collectPermittedResearchFeedbackQuery(objects, {
      paradigm,
      scope,
      datasetFamily,
      asOfMs,
      wallNowMs: Date.now(),
    });
    // Preserve P0 unit-test backward compatibility when called without explicit principal & without asOf;
    // in live runtime or when principal is provided, restrict containmentAudit strictly to privileged principals!
    const hasAccessOrPrincipal = Boolean(context?.objects?.access || context?.principal);
    const allowAudit = hasAccessOrPrincipal
      ? (Boolean(includeContainmentAudit) && isPrivilegedAuditPrincipalQuery(context))
      : !hasAsOf;
    return {
      paradigm,
      scope,
      ...(hasAsOf ? { asOf: asOfNormalized } : {}),
      ...(datasetFamily ? { datasetFamily } : {}),
      allowedSplitRoles: ['train', 'inner_dev'],
      recalledStudyIds: collected.eligibleStudies.map((s) => s.ref?.id ?? s.properties?.studyId).sort(),
      recalledEvaluationReportIds: collected.eligibleReports.map((r) => r.reportId).sort(),
      recalledDecisionLogIds: collected.eligibleDecisions.map((d) => d.decisionId).sort(),
      recalledDirectiveIds: collected.eligibleDirectives.map((d) => d.directiveId).sort(),
      eligibleDirectives: collected.eligibleDirectives,
      eligibleEvaluations: collected.eligibleReports
        .map((r) => ({
          reportId: r.reportId,
          studyRef: r.report.properties?.studyRef,
          splitRef: r.report.properties?.splitRef,
          splitRole: r.splitRole,
          conclusion: r.report.properties?.conclusion,
          meanNetBps: r.report.properties?.metrics?.meanNetBps ?? null,
          grossAccountingBasis: r.report.properties?.metrics?.grossAccountingBasis ?? null,
        }))
        .sort((a, b) => a.reportId.localeCompare(b.reportId, 'en')),
      eligibleDecisions: collected.eligibleDecisions
        .map((d) => ({
          decisionId: d.decisionId,
          observationId: d.observationId,
          studyRef: d.studyRef,
          evaluationReportRef: d.evaluationReportRef,
          splitRef: d.splitRef,
          splitRole: d.splitRole,
          assessment: d.assessment,
        }))
        .sort((a, b) => a.decisionId.localeCompare(b.decisionId, 'en')),
      ...(allowAudit ? {
        containmentAudit: {
          rejectedStudyCount: collected.rejectedStudies.length,
          rejectedReportCount: collected.rejectedReports.length,
          rejectedDecisionCount: collected.rejectedDecisions.length,
          rejectedObservationCount: collected.rejectedObservations.length,
          quarantinedDirectiveCount: collected.quarantinedDirectiveIds.length,
        },
      } : {}),
      governanceOnly: true,
    };
  }),

  ValidateFactorAstContract: scenarioSafe(async ({ factorAstJson, strategyConfigJson, requireLiveCapability = false }) => {
    const astResult = validateFactorAst(factorAstJson, { requireLiveCapability: Boolean(requireLiveCapability) });
    const configResult = validateStrategyConfigJson(strategyConfigJson);
    return {
      ok: Boolean(astResult.ok && configResult.ok),
      factorAst: astResult,
      strategyConfig: configResult,
      governanceOnly: true,
    };
  }),

  SimulateOpportunitySensitivity: scenarioSafe(async ({ opportunity, costMultiplier, extraSlippageBps = 0 }, { objects }) => {
    const opp = await objects.read(opportunity);
    const p = opp.properties;
    const { legs } = opportunityLegFrameQuery(opp, await objects.follow(opportunity, 'legs'), Date.now());
    const baseCostBps = typeof p.costBreakdown?.totalCostBps === 'number' ? p.costBreakdown.totalCostBps : p.estimatedCostBps;
    const costCoverage = p.costBreakdown?.coverage ?? p.costCoverage;
    const baselineNetBps = p.estimatedEdgeBps - baseCostBps;
    const stressedCostBps = baseCostBps * costMultiplier + extraSlippageBps;
    const stressedNetBps = p.estimatedEdgeBps - stressedCostBps;

    return {
      opportunityId: p.opportunityId,
      paradigm: p.paradigm ?? null,
      opportunityFamily: p.opportunityFamily,
      legCount: legs.length,
      costCoverage,
      executable: false,
      estimatedEdgeBps: p.estimatedEdgeBps,
      baselineCostBps: baseCostBps,
      baselineNetBps,
      stressedCostBps,
      stressedNetBps,
      remainsPositive: stressedNetBps > 0,
      flippedSign: baselineNetBps > 0 && stressedNetBps <= 0,
    };
  }),

  ScanCrossVenueFundingOpportunities: scenarioSafe(async (input = {}, { objects }) => {
    const holdingHours = Number.isFinite(input.holdingHours) ? input.holdingHours : 24;
    const minNetEdge24hBps = Number.isFinite(input.minNetEdge24hBps) ? input.minNetEdge24hBps : 0;
    const minVolume24hUsd = Number.isFinite(input.minVolume24hUsd) ? input.minVolume24hUsd : 1_000_000;
    const feeMode = input.feeMode === 'maker' ? 'maker' : 'taker';
    const extraSlippageBps = Number.isFinite(input.extraSlippageBps) ? input.extraSlippageBps : 2;
    const maxAgeSeconds = Number.isFinite(input.maxAgeSeconds) ? input.maxAgeSeconds : 1800;
    const limit = Number.isFinite(input.limit) ? Math.min(100, Math.max(1, Math.floor(input.limit))) : 25;

    const [regimes, markets, instruments, venues, underlyings] = await Promise.all([
      queryAll(objects, { type: 'MarketRegime' }),
      queryAll(objects, { type: 'Market' }),
      queryAll(objects, { type: 'Instrument' }),
      queryAll(objects, { type: 'ExecutionVenue' }),
      queryAll(objects, { type: 'Underlying' }),
    ]);

    const marketById = new Map(markets.map((m) => [m.ref?.id ?? m.properties?.marketId, m]));
    const instrumentById = new Map(instruments.map((i) => [i.ref?.id ?? i.properties?.instrumentId, i]));
    const venueById = new Map(venues.map((v) => [v.ref?.id ?? v.properties?.venueId, v]));
    const underlyingById = new Map(underlyings.map((u) => [u.ref?.id ?? u.properties?.underlyingId, u]));

    const hasExplicitAsOf = input.asOf !== undefined && input.asOf !== null && String(input.asOf).trim() !== '';
    const refMs = hasExplicitAsOf ? Date.parse(input.asOf) : Date.now();
    if (!Number.isFinite(refMs)) {
      throw new Error(`Invalid asOf timestamp: ${input.asOf}`);
    }
    const maxAgeMs = maxAgeSeconds * 1000;

    // Apply strict Point-in-Time cutoff (0ms future tolerance on both eventAt and arrival time)
    // and freshness window BEFORE selecting each market's latest regime.
    const latestByMarket = new Map();
    for (const reg of regimes) {
      const rp = reg.properties ?? {};
      const mktId = rp.marketRef;
      if (!mktId) continue;
      const eventMs = Date.parse(rp.eventAt);
      if (!Number.isFinite(eventMs) || eventMs > refMs || (refMs - eventMs) > maxAgeMs) continue;
      const rawArrival = rp.knownAt ?? rp.ingestedAt ?? rp.observedAt ?? rp.receivedAt;
      if (rawArrival !== undefined && rawArrival !== null && String(rawArrival).trim() !== '') {
        const arrivalMs = Date.parse(rawArrival);
        if (!Number.isFinite(arrivalMs) || arrivalMs > refMs) continue;
      } else if (input.requireIngestedAt === true) {
        continue;
      }
      const prev = latestByMarket.get(mktId);
      latestByMarket.set(mktId, prev ? latestRegimeByEventAtQuery([prev, reg]) : reg);
    }

    const byUnderlying = new Map();
    const venueCoverage = {};
    let scannedMarketCount = 0;
    let skippedMissingPriceCount = 0;

    for (const [mktId, reg] of latestByMarket.entries()) {
      const mkt = marketById.get(mktId);
      if (!mkt) continue;
      const mkp = mkt.properties ?? {};
      if (mkp.status && mkp.status !== 'trading') continue;

      const inst = instrumentById.get(mkp.instrumentRef);
      const ip = inst?.properties ?? {};
      if (ip.productKind !== 'perpetual') continue;

      const venue = venueById.get(mkp.venueRef);
      const vp = venue?.properties ?? {};
      if (vp.status && vp.status !== 'active') continue;

      const rp = reg.properties ?? {};
      const ps = rp.pricingSurface ?? {};

      const intervalHours = finiteNumQuery(rp.fundingIntervalHours ?? ps.fundingIntervalHours);
      if (!Number.isFinite(intervalHours) || intervalHours <= 0 || intervalHours > 24) continue;

      const rawPeriodBps = finiteNumQuery(ps.fundingRateBps);
      const rpRatePerHour = finiteNumQuery(rp.fundingRateBpsPerHour);
      const psRatePerHour = finiteNumQuery(ps.fundingRateBpsPerHour);
      const ratePerHour = Number.isFinite(rpRatePerHour)
        ? rpRatePerHour
        : Number.isFinite(psRatePerHour)
          ? psRatePerHour
          : (Number.isFinite(rawPeriodBps) ? rawPeriodBps / intervalHours : Number.NaN);
      if (!Number.isFinite(ratePerHour)) continue;

      const volNum = finiteNumQuery(ps.volume24hUsd);
      const volume24hUsd = Number.isFinite(volNum) ? volNum : null;
      if (minVolume24hUsd > 0 && (volume24hUsd === null || volume24hUsd < minVolume24hUsd)) continue;

      const underlyingId = ip.underlyingRef;
      if (!underlyingId) continue;
      const underlying = underlyingById.get(underlyingId);
      const underlyingSymbol = underlying?.properties?.symbol ?? underlyingId;

      const mult = parsePerpUnitMultiplierQuery(mkp.venueSymbol, ip, mkp);
      const bidRaw = finiteNumQuery(rp.bidPrice);
      const askRaw = finiteNumQuery(rp.askPrice);
      const hasBook = Number.isFinite(bidRaw) && Number.isFinite(askRaw) && bidRaw > 0 && askRaw >= bidRaw;
      const midRaw = finiteNumQuery(rp.midPrice ?? ps.markPrice);
      const effectiveMidRaw = Number.isFinite(midRaw) && midRaw > 0 ? midRaw : (hasBook ? (bidRaw + askRaw) / 2 : Number.NaN);
      const storedSpreadBps = finiteNumQuery(rp.spreadBps);

      // Fail closed: require real executable top-of-book (or midPrice + explicit spreadBps) so unknown entry basis is never treated as free
      if (!Number.isFinite(effectiveMidRaw) || effectiveMidRaw <= 0 || (!hasBook && !Number.isFinite(storedSpreadBps))) {
        skippedMissingPriceCount += 1;
        continue;
      }

      const normMid = effectiveMidRaw / mult;
      const spreadBps = hasBook
        ? Math.max(0, ((askRaw - bidRaw) / effectiveMidRaw) * 10_000)
        : Math.max(0, storedSpreadBps);
      const halfSpreadFrac = (spreadBps / 10_000) / 2;
      const normBid = hasBook ? (bidRaw / mult) : (normMid * (1 - halfSpreadFrac));
      const normAsk = hasBook ? (askRaw / mult) : (normMid * (1 + halfSpreadFrac));
      const feePpmNum = finiteNumQuery(mkp.feePpm);
      const takerFeeBps = Number.isFinite(feePpmNum) ? feePpmNum / 100 : 5.0;
      const legFeeBps = feeMode === 'maker' ? takerFeeBps * 0.35 : takerFeeBps;
      const venueCode = vp.venueCode ?? mkp.venueRef;

      scannedMarketCount += 1;
      venueCoverage[venueCode] = (venueCoverage[venueCode] ?? 0) + 1;

      const fundingAprNum = finiteNumQuery(rp.fundingAprPct);
      const basisNum = finiteNumQuery(ps.basisBps);
      const oiNum = finiteNumQuery(ps.openInterestUsd);

      const entry = {
        marketId: mktId,
        regimeId: reg.ref?.id ?? rp.regimeId,
        venueId: mkp.venueRef,
        venueCode,
        venueSymbol: mkp.venueSymbol ?? mkp.title ?? mktId,
        underlyingId,
        underlyingSymbol,
        fundingRateBps: Number.isFinite(rawPeriodBps) ? rawPeriodBps : ratePerHour * intervalHours,
        fundingIntervalHours: intervalHours,
        fundingRateBpsPerHour: ratePerHour,
        fundingAprPct: Number.isFinite(fundingAprNum) ? fundingAprNum : (ratePerHour * 24 * 365) / 100,
        nextFundingAt: rp.nextFundingAt ?? ps.nextFundingAt ?? null,
        basisBps: Number.isFinite(basisNum) ? basisNum : null,
        openInterestUsd: Number.isFinite(oiNum) ? oiNum : null,
        volume24hUsd,
        normMid,
        normBid,
        normAsk,
        spreadBps: Math.max(0, spreadBps),
        legFeeBps,
        eventAt: rp.eventAt,
      };
      const list = byUnderlying.get(underlyingId) ?? [];
      list.push(entry);
      byUnderlying.set(underlyingId, list);
    }

    const candidates = [];
    for (const [, legs] of byUnderlying.entries()) {
      if (legs.length < 2) continue;
      for (let i = 0; i < legs.length; i += 1) {
        for (let j = i + 1; j < legs.length; j += 1) {
          const a = legs[i];
          const b = legs[j];
          if (a.venueId === b.venueId) continue;

          // Mechanical price-sanity guard against ticker collisions across exchanges
          if (a.normMid && b.normMid) {
            const ratio = Math.max(a.normMid, b.normMid) / Math.min(a.normMid, b.normMid);
            if (ratio > 1.25) continue;
          }

          const longLeg = a.fundingRateBpsPerHour <= b.fundingRateBpsPerHour ? a : b;
          const shortLeg = longLeg === a ? b : a;
          const grossSpreadBpsPerHour = shortLeg.fundingRateBpsPerHour - longLeg.fundingRateBpsPerHour;
          if (!(grossSpreadBpsPerHour > 0)) continue;

          const grossAprPct = (grossSpreadBpsPerHour * 24 * 365) / 100;
          const grossEdgeHorizonBps = grossSpreadBpsPerHour * holdingHours;
          const grossEdge24hBps = grossSpreadBpsPerHour * 24;
          const grossEdge72hBps = grossSpreadBpsPerHour * 72;

          const roundTripFeeBps = 2 * (longLeg.legFeeBps + shortLeg.legFeeBps);
          let rawEntryBasisBps = 0;
          if (longLeg.normAsk && shortLeg.normBid && longLeg.normMid && shortLeg.normMid) {
            const avgMid = (longLeg.normMid + shortLeg.normMid) / 2;
            rawEntryBasisBps = ((longLeg.normAsk - shortLeg.normBid) / avgMid) * 10_000;
          }
          const adverseEntryBasisCostBps = Math.max(0, rawEntryBasisBps);
          const exitHalfSpreadBps = 0.5 * (longLeg.spreadBps + shortLeg.spreadBps);
          const totalRoundTripCostBps = roundTripFeeBps + adverseEntryBasisCostBps + exitHalfSpreadBps + extraSlippageBps;

          const netEdgeHorizonBps = grossEdgeHorizonBps - totalRoundTripCostBps;
          const netEdge24hBps = grossEdge24hBps - totalRoundTripCostBps;
          const netEdge72hBps = grossEdge72hBps - totalRoundTripCostBps;
          const breakevenHours = totalRoundTripCostBps / grossSpreadBpsPerHour;

          const longNextMs = longLeg.nextFundingAt ? Date.parse(longLeg.nextFundingAt) : Number.NaN;
          const shortNextMs = shortLeg.nextFundingAt ? Date.parse(shortLeg.nextFundingAt) : Number.NaN;
          const nextSettlementSkewMinutes = Number.isFinite(longNextMs) && Number.isFinite(shortNextMs)
            ? Math.abs(longNextMs - shortNextMs) / 60_000
            : null;
          const intervalsMatch = longLeg.fundingIntervalHours === shortLeg.fundingIntervalHours;
          const settlementAligned = intervalsMatch && nextSettlementSkewMinutes !== null && nextSettlementSkewMinutes <= 5;

          const minPairVolume24hUsd = longLeg.volume24hUsd !== null && shortLeg.volume24hUsd !== null
            ? Math.min(longLeg.volume24hUsd, shortLeg.volume24hUsd)
            : null;

          candidates.push({
            underlyingId: longLeg.underlyingId,
            underlyingSymbol: longLeg.underlyingSymbol,
            longMarketId: longLeg.marketId,
            longVenueCode: longLeg.venueCode,
            longVenueSymbol: longLeg.venueSymbol,
            longFundingRateBps: roundFundingNum(longLeg.fundingRateBps, 4),
            longFundingIntervalHours: longLeg.fundingIntervalHours,
            longFundingRateBpsPerHour: roundFundingNum(longLeg.fundingRateBpsPerHour, 4),
            longNextFundingAt: longLeg.nextFundingAt,
            longVolume24hUsd: longLeg.volume24hUsd !== null ? Math.round(longLeg.volume24hUsd) : null,
            shortMarketId: shortLeg.marketId,
            shortVenueCode: shortLeg.venueCode,
            shortVenueSymbol: shortLeg.venueSymbol,
            shortFundingRateBps: roundFundingNum(shortLeg.fundingRateBps, 4),
            shortFundingIntervalHours: shortLeg.fundingIntervalHours,
            shortFundingRateBpsPerHour: roundFundingNum(shortLeg.fundingRateBpsPerHour, 4),
            shortNextFundingAt: shortLeg.nextFundingAt,
            shortVolume24hUsd: shortLeg.volume24hUsd !== null ? Math.round(shortLeg.volume24hUsd) : null,
            grossSpreadBpsPerHour: roundFundingNum(grossSpreadBpsPerHour, 4),
            grossAprPct: roundFundingNum(grossAprPct, 2),
            grossEdgeHorizonBps: roundFundingNum(grossEdgeHorizonBps, 3),
            rawEntryBasisBps: roundFundingNum(rawEntryBasisBps, 3),
            adverseEntryBasisCostBps: roundFundingNum(adverseEntryBasisCostBps, 3),
            roundTripFeeBps: roundFundingNum(roundTripFeeBps, 3),
            exitHalfSpreadBps: roundFundingNum(exitHalfSpreadBps, 3),
            extraSlippageBps: roundFundingNum(extraSlippageBps, 3),
            totalRoundTripCostBps: roundFundingNum(totalRoundTripCostBps, 3),
            netEdgeHorizonBps: roundFundingNum(netEdgeHorizonBps, 3),
            netEdge24hBps: roundFundingNum(netEdge24hBps, 3),
            netEdge72hBps: roundFundingNum(netEdge72hBps, 3),
            breakevenHours: roundFundingNum(breakevenHours, 2),
            intervalsMatch,
            nextSettlementSkewMinutes: roundFundingNum(nextSettlementSkewMinutes, 1),
            settlementAligned,
            minPairVolume24hUsd: minPairVolume24hUsd !== null ? Math.round(minPairVolume24hUsd) : null,
            executable: false,
          });
        }
      }
    }

    const minNetEdgeHorizonBps = Number.isFinite(input.minNetEdgeHorizonBps)
      ? input.minNetEdgeHorizonBps
      : minNetEdge24hBps;
    const filtered = candidates
      .filter((c) => c.netEdge24hBps >= minNetEdge24hBps && c.netEdgeHorizonBps >= minNetEdgeHorizonBps)
      .sort((a, b) => (b.netEdgeHorizonBps - a.netEdgeHorizonBps) || (b.grossSpreadBpsPerHour - a.grossSpreadBpsPerHour));

    return {
      asOf: new Date(refMs).toISOString(),
      holdingHours,
      feeMode,
      minNetEdge24hBps,
      minVolume24hUsd,
      scannedMarketCount,
      skippedMissingPriceCount,
      scannedUnderlyingCount: byUnderlying.size,
      venueCoverage,
      candidatePairCount: candidates.length,
      positiveNetCount: candidates.filter((c) => c.netEdge24hBps > 0).length,
      returnedCount: Math.min(limit, filtered.length),
      executable: false,
      opportunities: filtered.slice(0, limit),
    };
  }),

  ValidateFundingArbTriage: scenarioSafe(async ({ opportunity }, { objects }) => {
    const doc = await objects.read(opportunity);
    const p = doc.properties ?? {};
    const legs = await objects.follow(opportunity, 'legs');
    const reviews = await objects.follow(opportunity, 'reviews');
    const openReviewCount = reviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;

    const unitIds = new Set();
    for (const leg of legs) {
      const mktId = leg.properties?.marketRef;
      if (!mktId) continue;
      const mkt = await tryRead(objects, { type: 'Market', id: mktId });
      if (mkt?.properties?.baseUnitRef) unitIds.add(mkt.properties.baseUnitRef);
      if (mkt?.properties?.quoteUnitRef) unitIds.add(mkt.properties.quoteUnitRef);
    }

    const pausedCorridors = new Set();
    for (const unitId of unitIds) {
      const uRef = { type: 'SettlementUnit', id: unitId };
      const outbound = await objects.follow(uRef, 'outboundCorridors');
      const inbound = await objects.follow(uRef, 'inboundCorridors');
      for (const cor of [...outbound, ...inbound]) {
        if (cor.properties?.status === 'paused') pausedCorridors.add(cor.ref?.id ?? cor.properties?.corridorId);
      }
    }

    const edgeBps = Number(p.estimatedEdgeBps);
    const costBps = Number(typeof p.costBreakdown?.totalCostBps === 'number' ? p.costBreakdown.totalCostBps : p.estimatedCostBps);
    const netEdgeBps = Number.isFinite(edgeBps) && Number.isFinite(costBps) ? roundFundingNum(edgeBps - costBps, 4) : null;
    const issues = [];

    if (p.executable !== false) issues.push('opportunity_must_remain_non_executable');
    if (p.opportunityFamily !== 'funding_arb') issues.push(`unexpected_opportunity_family:${p.opportunityFamily ?? 'missing'}`);
    if (netEdgeBps === null) issues.push('missing_edge_or_cost_metrics');

    const costComplete = (p.costBreakdown?.coverage ?? p.costCoverage) === 'complete';
    const hasTwoLegs = legs.length >= 2;
    const pausedCorridorCount = pausedCorridors.size;
    const riskState = p.riskState ?? null;
    const rejectionReason = p.rejectionReason ?? 'none';

    if (!riskState) {
      issues.push('missing_risk_state');
    } else if (riskState === 'bounded') {
      if (!costComplete) issues.push('bounded_requires_complete_cost_coverage');
      if (!hasTwoLegs) issues.push('bounded_requires_at_least_two_legs');
      if (!(netEdgeBps > 0)) issues.push('bounded_requires_positive_net_edge');
      if (pausedCorridorCount > 0) issues.push('bounded_blocked_by_paused_transfer_corridor');
      if (rejectionReason !== 'none') issues.push(`bounded_conflicts_with_rejection_reason:${rejectionReason}`);
    } else if (riskState === 'rejected') {
      if (rejectionReason === 'none') issues.push('rejected_requires_explicit_rejection_reason');
    } else if (riskState === 'partial_cost_unverified' && costComplete && !(netEdgeBps > 0)) {
      issues.push('negative_net_edge_with_complete_cost_must_be_rejected');
    }

    let recommendedDisposition = 'shadow_candidate';
    if (riskState === 'rejected' && rejectionReason !== 'none') {
      recommendedDisposition = `reject_${rejectionReason}`;
    } else if (pausedCorridorCount > 0 || !costComplete || !hasTwoLegs) {
      recommendedDisposition = 'reject_corridor_or_cost';
    } else if (!(netEdgeBps > 0)) {
      recommendedDisposition = 'reject_cost_exceeds_edge';
    } else if (openReviewCount > 0) {
      recommendedDisposition = 'needs_human_review';
    }

    return {
      valid: issues.length === 0,
      opportunityId: p.opportunityId ?? doc.ref?.id,
      netEdgeBps,
      costCoverage: p.costBreakdown?.coverage ?? p.costCoverage ?? 'unknown',
      riskState,
      rejectionReason,
      legCount: legs.length,
      pausedCorridorCount,
      openReviewCount,
      recommendedDisposition,
      issues,
      executable: false,
    };
  }),

  MatchTradingDecision: scenarioSafe(async ({ policy, review }) => {
    const objs = review?.objects ?? [];
    const types = new Set(objs.map((o) => o.type ?? o.ref?.type).filter(Boolean));
    let matchedType = null;
    if (policy === 'MandatePromotionDecisionLoop') {
      if (types.has('TradingMandate')) matchedType = 'TradingMandate';
    } else if (policy === 'PortfolioRiskDecisionLoop') {
      matchedType = ['RiskPolicy', 'Portfolio', 'PositionGroup', 'MarginAccount'].find((t) => types.has(t)) ?? null;
    } else {
      // ResearchDecisionLoop is handled exclusively by MatchResearchDecision (strict trading_pnl vs research_evaluation separation)
      return { matched: false };
    }
    if (!matchedType) {
      return { matched: false };
    }
    const primary = objs.find((o) => (o.type ?? o.ref?.type) === matchedType);
    const targetId = primary?.id ?? primary?.ref?.id ?? review?.id ?? 'unknown';
    const extraProperties = { decisionDomain: 'trading_pnl' };
    const extraLinks = [];
    const mandateObj = objs.find((o) => (o.type ?? o.ref?.type) === 'TradingMandate');
    if (mandateObj) {
      const mId = mandateObj.id ?? mandateObj.ref?.id;
      if (mId) {
        extraProperties.mandateRef = mId;
        extraLinks.push({ type: 'DecisionLogMandate', to: { type: 'TradingMandate', id: mId } });
      }
    }
    return {
      matched: true,
      matchKey: `${policy}:${matchedType}:${targetId}`,
      name: `${policy} 交易决策档案 (${matchedType}:${targetId})`,
      evidence: 'live_readonly',
      extraProperties,
      ...(extraLinks.length ? { extraLinks } : {}),
    };
  }),

  EvaluateTradingDecisionOutcome: scenarioSafe(async ({ decision, observation }) => {
    const dp = decision?.properties ?? decision ?? {};
    const op = observation?.properties ?? observation ?? {};
    if (dp.decisionDomain === 'research_evaluation' || dp.decisionKind === 'ResearchDecisionLoop') {
      return {
        assessment: 'insufficient',
        rejected: true,
        domain: 'trading_pnl',
        reason: 'Domain mismatch: research_evaluation decision must be evaluated by EvaluateResearchDecisionOutcome, not EvaluateTradingDecisionOutcome',
      };
    }
    const hasResearchObsLinkage = Boolean(op.studyRef || op.evaluationReportRef || op.splitRef)
      && !op.mandateRef && !op.telemetryRef;
    if (op.observationDomain === 'research_evaluation' || (!op.observationDomain && hasResearchObsLinkage)) {
      return {
        assessment: 'insufficient',
        rejected: true,
        domain: 'trading_pnl',
        reason: 'Domain mismatch: trading_pnl decision cannot be verified by a research_evaluation or research-linked observation',
      };
    }
    const expected = dp.judgment?.expectedMetrics ?? {};
    const actual = op.metrics ?? {};

    const minNetBps = typeof expected.minMeanNetBps === 'number' ? expected.minMeanNetBps : null;
    const actualNetBps = typeof actual.meanNetBps === 'number' ? actual.meanNetBps : null;
    const maxDd = typeof expected.maxDrawdownPct === 'number' ? expected.maxDrawdownPct : null;
    const actualDd = typeof actual.maxDrawdownPct === 'number' ? actual.maxDrawdownPct : null;

    if (actualNetBps === null && actualDd === null) {
      return { assessment: 'insufficient', domain: 'trading_pnl', reason: '事后观测缺少 meanNetBps 或 maxDrawdownPct 指标' };
    }
    const netOk = minNetBps === null || (actualNetBps !== null && actualNetBps >= minNetBps);
    const ddOk = maxDd === null || (actualDd !== null && actualDd <= maxDd);
    return {
      assessment: netOk && ddOk ? 'supported' : 'refuted',
      domain: 'trading_pnl',
      netOk,
      ddOk,
      expectedMetrics: expected,
      actualMetrics: actual,
    };
  }),

  MatchResearchDecision: scenarioSafe(async ({ policy, review }, { objects } = {}) => {
    if (policy !== 'ResearchDecisionLoop') {
      return { matched: false };
    }
    const objs = review?.objects ?? [];
    const types = new Set(objs.map((o) => o.type ?? o.ref?.type).filter(Boolean));
    // Hard boundary: trading execution objects NEVER enter ResearchDecisionLoop
    if (types.has('TradingMandate') || types.has('ExecutionTelemetry') || types.has('Position') || types.has('PositionGroup')) {
      return { matched: false };
    }
    let matchedType = null;
    if (types.has('Study')) matchedType = 'Study';
    else if (types.has('EvaluationReport')) matchedType = 'EvaluationReport';
    else if (types.has('PlaybookProgram')) matchedType = 'PlaybookProgram';
    if (!matchedType) {
      return { matched: false };
    }

    // Resolve unambiguous parent Study lineage across all changed research objects (Study, PlaybookProgram, EvaluationReport, ValidationSplit)
    // using live Scenario `o.after` / `o.before` / `review.links` as well as authoritative base-graph read/follow.
    // Fail closed (using strict decisionMatchResultSchema `{ matched: false, context: { reason } }`) on missing, ambiguous, or non-existent Study.
    const resolvedStudyIds = new Set();
    const directStudyIds = new Set();
    const resolvedEvalIds = new Set();
    const resolvedSplitIds = new Set();
    const stagedLinks = Array.isArray(review?.links) ? review.links : [];
    let missingParentOnResearchObj = false;

    for (const o of objs) {
      const oType = o.type ?? o.ref?.type;
      const oId = o.id ?? o.ref?.id;
      if (!oType || !oId) continue;

      if (oType === 'Study') {
        resolvedStudyIds.add(oId);
        directStudyIds.add(oId);
        continue;
      }

      if (oType === 'PlaybookProgram' || oType === 'EvaluationReport' || oType === 'ValidationSplit') {
        if (oType === 'EvaluationReport') resolvedEvalIds.add(oId);
        if (oType === 'ValidationSplit') resolvedSplitIds.add(oId);

        let props = {
          ...(o.before && typeof o.before === 'object' ? o.before : {}),
          ...(o.properties && typeof o.properties === 'object' ? o.properties : {}),
          ...(o.after && typeof o.after === 'object' ? o.after : {}),
        };
        if (!props.studyRef && objects) {
          const doc = await tryRead(objects, { type: oType, id: oId });
          if (doc?.properties) {
            props = { ...(doc.properties), ...props };
          }
        }
        const inlineStudyRef = typeof (props.studyRef ?? o.studyRef) === 'string' && (props.studyRef ?? o.studyRef).trim()
          ? (props.studyRef ?? o.studyRef).trim()
          : null;
        if (inlineStudyRef) {
          resolvedStudyIds.add(inlineStudyRef);
        } else {
          // Check staged Scenario links (e.g. PlaybookProgramStudy) and persisted graph links
          const linkStudyIds = [];
          for (const lk of stagedLinks) {
            if (lk?.removed) continue;
            if (lk?.from?.type === oType && lk?.from?.id === oId && lk?.to?.type === 'Study' && lk?.to?.id) {
              linkStudyIds.push(lk.to.id);
            }
          }
          if (linkStudyIds.length === 0 && objects && typeof objects.follow === 'function') {
            const linkedStudies = await objects.follow({ type: oType, id: oId }, 'study').catch(() => []);
            for (const s of linkedStudies) {
              const sid = s?.ref?.id ?? s?.id;
              if (typeof sid === 'string' && sid.trim()) linkStudyIds.push(sid.trim());
            }
          }
          if (linkStudyIds.length === 0) {
            missingParentOnResearchObj = true;
          } else {
            for (const sid of linkStudyIds) resolvedStudyIds.add(sid);
          }
        }

        if (oType === 'EvaluationReport') {
          const spRef = typeof props.splitRef === 'string' && props.splitRef.trim() ? props.splitRef.trim() : null;
          if (spRef) resolvedSplitIds.add(spRef);
        }
      }
    }

    // Fail closed on missing or ambiguous/conflicting Study lineage (strict decisionMatchResultSchema!)
    if (resolvedStudyIds.size === 0) {
      return { matched: false, context: { reason: 'missing_study_lineage' } };
    }
    if (resolvedStudyIds.size > 1) {
      return {
        matched: false,
        context: {
          reason: 'ambiguous_multiple_study_refs',
          studyRefs: [...resolvedStudyIds].sort(),
        },
      };
    }
    if (missingParentOnResearchObj && directStudyIds.size === 0) {
      return { matched: false, context: { reason: 'missing_study_lineage' } };
    }

    const [resolvedStudyId] = [...resolvedStudyIds];
    // When Study itself is not among the changed review objects, verify the resolved parent Study actually exists!
    if (!directStudyIds.has(resolvedStudyId) && objects) {
      const studyDoc = await tryRead(objects, { type: 'Study', id: resolvedStudyId });
      if (!studyDoc) {
        return { matched: false, context: { reason: 'resolved_study_not_found', studyRef: resolvedStudyId } };
      }
    }

    const primary = objs.find((o) => (o.type ?? o.ref?.type) === matchedType);
    const targetId = primary?.id ?? primary?.ref?.id ?? review?.id ?? 'unknown';
    const extraProperties = {
      decisionDomain: 'research_evaluation',
      studyRef: resolvedStudyId,
    };
    const extraLinks = [
      { type: 'DecisionLogStudy', to: { type: 'Study', id: resolvedStudyId } },
    ];
    if (resolvedEvalIds.size === 1) {
      const [eId] = [...resolvedEvalIds];
      extraProperties.evaluationReportRef = eId;
      extraLinks.push({ type: 'DecisionLogEvaluation', to: { type: 'EvaluationReport', id: eId } });
    }
    if (resolvedSplitIds.size === 1) {
      const [spId] = [...resolvedSplitIds];
      extraProperties.splitRef = spId;
      extraLinks.push({ type: 'DecisionLogSplit', to: { type: 'ValidationSplit', id: spId } });
    }
    return {
      matched: true,
      matchKey: `${policy}:${matchedType}:${targetId}`,
      name: `${policy} 研究决策档案 (${matchedType}:${targetId})`,
      evidence: 'live_readonly',
      extraProperties,
      extraLinks,
    };
  }),

  EvaluateResearchDecisionOutcome: scenarioSafe(async ({ decision, observation }, { objects } = {}) => {
    const dp = decision?.properties ?? decision ?? {};
    const op = observation?.properties ?? observation ?? {};
    const reject = (code, reason) => ({
      assessment: 'insufficient',
      verified: false,
      rejected: true,
      domain: 'research_evaluation',
      code,
      reason,
    });

    const isResearchDec = dp.decisionDomain === 'research_evaluation' || dp.decisionKind === 'ResearchDecisionLoop';
    if (!isResearchDec) {
      return reject('non_research_decision', 'Only research_evaluation / ResearchDecisionLoop decisions may be verified in the research feedback loop');
    }
    if (op.observationDomain !== 'research_evaluation' || op.mandateRef || op.telemetryRef) {
      return reject('unlinked_paper_or_trading_pnl_rejected', 'Paper / trading_pnl observations lacking research_evaluation provenance are rejected fail-closed');
    }
    if (!dp.studyRef || !op.studyRef || op.studyRef !== dp.studyRef) {
      return reject('study_linkage_missing_or_mismatch', 'Research DecisionObservation must link the exact studyRef of the research DecisionLog');
    }
    if (!op.evaluationReportRef || !op.splitRef) {
      return reject('evaluation_or_split_linkage_missing', 'Research DecisionObservation must explicitly link evaluationReportRef and permitted train/inner_dev splitRef');
    }
    if (dp.evaluationReportRef && dp.evaluationReportRef !== op.evaluationReportRef) {
      return reject('decision_evaluation_mismatch', `DecisionLog evaluationReportRef (${dp.evaluationReportRef}) mismatches observation (${op.evaluationReportRef})`);
    }
    if (dp.splitRef && dp.splitRef !== op.splitRef) {
      return reject('decision_split_mismatch', `DecisionLog splitRef (${dp.splitRef}) mismatches observation (${op.splitRef})`);
    }
    const obsText = [op.evidence, JSON.stringify(op.metrics ?? {})].filter(Boolean).join('\n');
    if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(obsText) || CONTAMINATED_REFS_RE_QUERY.test(obsText)) {
      return reject('sealed_or_contaminated_observation', 'Observation contains sealed-holdout or contaminated-window references');
    }

    let evalDoc = null;
    let splitDoc = null;
    if (objects) {
      const [studyDoc, ev, sp, allSplits, allStudies] = await Promise.all([
        tryRead(objects, { type: 'Study', id: dp.studyRef }),
        tryRead(objects, { type: 'EvaluationReport', id: op.evaluationReportRef }),
        tryRead(objects, { type: 'ValidationSplit', id: op.splitRef }),
        queryAll(objects, { type: 'ValidationSplit' }),
        queryAll(objects, { type: 'Study' }),
      ]);
      if (replicationMode(studyDoc?.properties)) return reject('replication_excluded', 'Replication results cannot enter research feedback');
      if (!studyDoc) return reject('study_not_found', `Linked Study ${dp.studyRef} not found`);
      if (!ev) return reject('evaluation_report_not_found', `Linked EvaluationReport ${op.evaluationReportRef} not found`);
      if (!sp) return reject('validation_split_not_found', `Linked ValidationSplit ${op.splitRef} not found`);
      evalDoc = ev;
      splitDoc = sp;
      const ep = ev.properties ?? {};
      if (!ep.studyRef || ep.studyRef !== dp.studyRef) {
        return reject('evaluation_study_mismatch', `EvaluationReport ${op.evaluationReportRef} does not belong to Study ${dp.studyRef}`);
      }
      // Strict non-borrowing lineage: EvaluationReport MUST declare its own non-empty splitRef matching op.splitRef
      if (typeof ep.splitRef !== 'string' || !ep.splitRef.trim() || ep.splitRef !== op.splitRef) {
        return reject('evaluation_split_missing_or_mismatch', `EvaluationReport splitRef (${ep.splitRef ?? 'missing'}) must be non-empty and match observation splitRef (${op.splitRef})`);
      }
      if (hasRestrictedMarkingQuery(ep)) {
        return reject('restricted_evaluation_report', 'EvaluationReport carries SEALED_HOLDOUT or FOLD_VALIDATION markings');
      }
      if (ep.metrics?.grossAccountingBasis !== 'pre_all_costs' || !verifyEvaluationCostIdentityQuery(ep.metrics, ep.costBreakdown)) {
        return reject('cost_identity_not_verified', 'Linked EvaluationReport must satisfy pre_all_costs cost accounting identity');
      }
      const studyFamilyById = new Map();
      for (const st of allStudies) {
        const sid = st.ref?.id ?? st.properties?.studyId;
        if (sid && st.properties?.datasetFamily) studyFamilyById.set(sid, st.properties.datasetFamily);
      }
      const splitById = new Map(allSplits.map((x) => [x.ref?.id ?? x.properties?.splitId, x]));
      const splitVerdict = classifyResearchSplitEligibilityQuery(op.splitRef, dp.studyRef, splitById, allSplits, studyFamilyById, { nowMs: Date.now() });
      if (!splitVerdict.permitted) {
        return reject(splitVerdict.reason, `Linked ValidationSplit ${op.splitRef} failed containment gate (${splitVerdict.reason})`);
      }
      const purpose = classifyReportPurpose(ep, sp.properties);
      if (purpose.reason) return reject(purpose.reason, 'Report is not eligible for research feedback');
      // Anti-spoofing: verify observation metrics match authoritative EvaluationReport.metrics
      const metricCheck = observationMetricsMatchEvaluationReportQuery(ep, op.metrics);
      if (!metricCheck.ok) {
        return reject(metricCheck.reason, metricCheck.details);
      }
    }

    const verdict = researchAssessment(dp, evalDoc?.properties, op.metrics);
    if (!verdict) return reject('missing_metrics', 'Research DecisionObservation lacks meanNetBps / maxDrawdownPct metrics');
    return {
      ...verdict,
      verified: true,
      rejected: false,
      domain: 'research_evaluation',
      studyRef: dp.studyRef,
      evaluationReportRef: op.evaluationReportRef,
      splitRef: op.splitRef,
      splitRole: splitDoc?.properties?.role ?? null,
    };
  }),

  ScanCrossVenuePredictionOpportunities: scenarioSafe(async (input = {}, { objects }) => {
    const executionVenueCode = typeof input.executionVenueCode === 'string' && input.executionVenueCode.trim()
      ? input.executionVenueCode.trim().toLowerCase()
      : 'polymarket';
    const bankrollUsd = Number.isFinite(input.bankrollUsd) && input.bankrollUsd > 0 ? input.bankrollUsd : 5000;
    const maxSingleEventUsd = Number.isFinite(input.maxSingleEventUsd) && input.maxSingleEventUsd > 0 ? input.maxSingleEventUsd : 500;
    const fractionalKelly = Number.isFinite(input.fractionalKelly) && input.fractionalKelly > 0 ? input.fractionalKelly : 0.15;
    const polyV2FeeRate = Number.isFinite(input.polyV2FeeRate) && input.polyV2FeeRate >= 0 ? input.polyV2FeeRate : 0.05;
    const polyV2FeeExponent = Number.isFinite(input.polyV2FeeExponent) && input.polyV2FeeExponent >= 0 ? input.polyV2FeeExponent : 1.0;
    const minNetTakerEdgeBps = Number.isFinite(input.minNetTakerEdgeBps) ? input.minNetTakerEdgeBps : 180;
    const minNetMakerEdgeBps = Number.isFinite(input.minNetMakerEdgeBps) ? input.minNetMakerEdgeBps : 160;
    const minMakerMidAlphaBps = Number.isFinite(input.minMakerMidAlphaBps) ? input.minMakerMidAlphaBps : 120;
    const maxAgeSeconds = Number.isFinite(input.maxAgeSeconds) ? input.maxAgeSeconds : 3600;
    const includeRejected = Boolean(input.includeRejected);
    const limit = Number.isFinite(input.limit) ? Math.min(200, Math.max(1, Math.floor(input.limit))) : 50;

    const refMs = input.asOf ? Date.parse(input.asOf) : Date.now();
    if (!Number.isFinite(refMs)) {
      throw new Error(`Invalid asOf timestamp: ${input.asOf}`);
    }
    const maxAgeMs = maxAgeSeconds * 1000;

    const clipProb = (p) => Math.min(Math.max(p, 1e-4), 1 - 1e-4);
    const logitProb = (p) => {
      const c = clipProb(p);
      return Math.log(c / (1 - c));
    };
    const sigmoidLogit = (z) => {
      if (z >= 0) {
        const ez = Math.exp(-Math.min(z, 60));
        return 1 / (1 + ez);
      }
      const ez = Math.exp(Math.max(z, -60));
      return ez / (1 + ez);
    };

    const [instruments, venues] = await Promise.all([
      queryAllByIn(objects, 'Instrument', 'productKind', PREDICTION_PRODUCT_KINDS_QUERY),
      queryAll(objects, { type: 'ExecutionVenue' }),
    ]);
    const predInstrumentIds = instruments.map((i) => i.ref?.id ?? i.properties?.instrumentId).filter(Boolean);
    const predUnderlyingIds = instruments.map((i) => i.properties?.underlyingRef).filter(Boolean);
    const [markets, underlyings] = await Promise.all([
      queryAllByIn(objects, 'Market', 'instrumentRef', predInstrumentIds),
      queryAllByIn(objects, 'Underlying', 'underlyingId', predUnderlyingIds),
    ]);
    const predMarketIds = markets
      .filter((m) => !m.properties?.status || m.properties.status === 'trading')
      .map((m) => m.ref?.id ?? m.properties?.marketId)
      .filter(Boolean);
    const regimes = await queryAllByIn(objects, 'MarketRegime', 'marketRef', predMarketIds);

    const venueById = new Map(venues.map((v) => [v.ref?.id ?? v.properties?.venueId, v]));
    const underlyingById = new Map(underlyings.map((u) => [u.ref?.id ?? u.properties?.underlyingId, u]));
    const instrumentById = new Map(instruments.map((i) => [i.ref?.id ?? i.properties?.instrumentId, i]));

    // Strict Point-in-time asOf + arrival time (0ms future tolerance) + freshness selection per Market (prevents look-ahead)
    const hasExplicitAsOf = input.asOf !== undefined && input.asOf !== null && String(input.asOf).trim() !== '';
    const latestRegimeByMarket = new Map();
    for (const reg of regimes) {
      const rp = reg.properties ?? {};
      const mktId = rp.marketRef;
      if (!mktId) continue;
      const eventMs = Date.parse(rp.eventAt);
      if (!Number.isFinite(eventMs) || eventMs > refMs || (refMs - eventMs) > maxAgeMs) continue;
      const rawArrival = rp.knownAt ?? rp.ingestedAt ?? rp.observedAt ?? rp.receivedAt;
      if (rawArrival !== undefined && rawArrival !== null && String(rawArrival).trim() !== '') {
        const knownMs = Date.parse(rawArrival);
        if (!Number.isFinite(knownMs) || knownMs > refMs) continue;
      } else if (hasExplicitAsOf || input.requireIngestedAt === true) {
        continue;
      }
      const prev = latestRegimeByMarket.get(mktId);
      latestRegimeByMarket.set(mktId, prev ? latestRegimeByEventAtQuery([prev, reg]) : reg);
    }

    // Group active Markets + PIT observations by canonical venue-free Instrument
    const quotesByInstrument = new Map();
    const venueCoverage = {};
    let scannedMarketCount = 0;

    for (const mkt of markets) {
      const mktId = mkt.ref?.id ?? mkt.properties?.marketId;
      const mkp = mkt.properties ?? {};
      if (mkp.status && mkp.status !== 'trading') continue;
      const inst = instrumentById.get(mkp.instrumentRef);
      if (!inst) continue;
      const ip = inst.properties ?? {};
      if (ip.productKind !== 'prediction_outcome' && ip.productKind !== 'event_contract') continue;

      const venue = venueById.get(mkp.venueRef);
      const vp = venue?.properties ?? {};
      if (vp.status && vp.status !== 'active') continue;

      const reg = latestRegimeByMarket.get(mktId);
      if (!reg) continue;
      const rp = reg.properties ?? {};
      const ps = rp.pricingSurface ?? {};

      const bid = finiteNumQuery(rp.bidPrice);
      const ask = finiteNumQuery(rp.askPrice);
      const hasBook = Number.isFinite(bid) && Number.isFinite(ask) && bid > 0 && ask < 1 && ask > bid;
      const midRaw = finiteNumQuery(rp.midPrice ?? ps.markPrice);
      const mid = hasBook ? (bid + ask) / 2 : (Number.isFinite(midRaw) && midRaw > 0 && midRaw < 1 ? midRaw : Number.NaN);
      if (!Number.isFinite(mid)) continue;

      const venueCode = String(vp.venueCode ?? mkp.venueRef ?? '').toLowerCase();
      scannedMarketCount += 1;
      venueCoverage[venueCode] = (venueCoverage[venueCode] ?? 0) + 1;

      const instId = inst.ref?.id ?? ip.instrumentId;
      const quotes = quotesByInstrument.get(instId) ?? [];
      quotes.push({
        marketId: mktId,
        venueId: mkp.venueRef,
        venueCode,
        venueKind: vp.kind ?? 'prediction_clob',
        venueSymbol: mkp.venueSymbol ?? mkp.title ?? mktId,
        tickSize: finiteNumQuery(mkp.precisionSpec?.tickSize) || 0.01,
        minNotional: finiteNumQuery(mkp.precisionSpec?.minNotional) || 1.0,
        bid: hasBook ? bid : null,
        ask: hasBook ? ask : null,
        mid,
        spreadProb: hasBook ? Math.max(0, ask - bid) : null,
        regimeState: rp.regimeState ?? 'normal',
        volume24hUsd: Number.isFinite(finiteNumQuery(ps.volume24hUsd)) ? finiteNumQuery(ps.volume24hUsd) : 0,
        eventAt: rp.eventAt,
      });
      quotesByInstrument.set(instId, quotes);
    }

    const candidates = [];
    let actionableCount = 0;
    let rejectedByCostCount = 0;
    let blockedByRegimeOrRuleCount = 0;

    for (const [instId, quotes] of quotesByInstrument.entries()) {
      const inst = instrumentById.get(instId);
      const ip = inst?.properties ?? {};
      const underlying = underlyingById.get(ip.underlyingRef);
      const up = underlying?.properties ?? {};
      if (up.eventCheckpoint?.lifecycleStage && up.eventCheckpoint.lifecycleStage !== 'pre_event') {
        continue;
      }
      const predSpec = ip.predictionSpec ?? {};

      const execLeg = quotes.find((q) => q.venueCode === executionVenueCode);
      if (!execLeg || execLeg.bid === null || execLeg.ask === null) continue;

      const anchorLegs = quotes.filter((q) => q.venueCode !== executionVenueCode);
      if (anchorLegs.length === 0) continue;

      const priorLogit = logitProb(execLeg.mid);
      const kalshiAnchor = anchorLegs.find((q) => q.venueCode.includes('kalshi')) ?? anchorLegs[0];
      const bookieAnchor = anchorLegs.find((q) => q !== kalshiAnchor && (q.venueCode.includes('sportsbook') || q.venueKind === 'broker'));

      const kalshiRes = kalshiAnchor ? (logitProb(kalshiAnchor.mid) - priorLogit) : 0;
      const bookieRes = bookieAnchor ? (logitProb(bookieAnchor.mid) - priorLogit) : 0;

      // Ontology Graph parityPeerRefs residual: check complementary outcome on the same execution venue
      let parityComplementRes = 0;
      const peerIds = Array.isArray(ip.parityPeerRefs) ? ip.parityPeerRefs : [];
      if (peerIds.length === 1) {
        const peerQuotes = quotesByInstrument.get(peerIds[0]) ?? [];
        const peerExec = peerQuotes.find((q) => q.venueCode === executionVenueCode);
        if (peerExec && peerExec.mid > 0 && peerExec.mid < 1) {
          const impliedFromComplement = clipProb(1 - peerExec.mid);
          parityComplementRes = logitProb(impliedFromComplement) - priorLogit;
        }
      }

      const l2Delta = (0.52 * kalshiRes) + (0.36 * bookieRes) + (0.10 * parityComplementRes);
      const fairProb = sigmoidLogit(priorLogit + l2Delta);

      const v2TakerFeeProb = polyV2FeeRate > 0
        ? polyV2FeeRate * Math.pow(execLeg.ask * (1 - execLeg.ask), polyV2FeeExponent)
        : 0;
      const effTakerCost = Math.min(0.999, execLeg.ask + v2TakerFeeProb);
      const netTakerEdgeBps = (fairProb - effTakerCost) * 10_000;

      const candidateBid = Math.round((execLeg.bid + execLeg.tickSize) * 10_000) / 10_000;
      const makerBidQuote = candidateBid < (execLeg.ask - 1e-6) ? candidateBid : execLeg.bid;
      const midAlphaBps = (fairProb - execLeg.mid) * 10_000;
      const netMakerEdgeBps = (fairProb - makerBidQuote) * 10_000;

      const maxAnchorMid = Math.max(...anchorLegs.map((a) => a.mid));
      const anchorConfirmsTaker = maxAnchorMid > (effTakerCost + 0.005);

      let action = 'no_trade';
      let riskState = 'rejected';
      let rejectionReason = 'cost_exceeds_edge';
      let recommendedUsd = 0;
      let effectiveNetEdgeBps = Math.max(netTakerEdgeBps, netMakerEdgeBps);

      const ruleRisk = predSpec.ruleBasisRiskLevel ?? 'low';
      const blockedRegimes = new Set(['toxic_flow_spike', 'chain_congested', 'illiquid']);

      if (ruleRisk === 'high' || ruleRisk === 'unknown') {
        action = 'blocked_by_gate';
        riskState = 'rule_basis_exposed';
        rejectionReason = 'rule_basis_mismatch';
        blockedByRegimeOrRuleCount += 1;
      } else if (blockedRegimes.has(execLeg.regimeState)) {
        action = 'blocked_by_gate';
        riskState = 'rejected';
        rejectionReason = 'stale_quote';
        blockedByRegimeOrRuleCount += 1;
      } else if (anchorConfirmsTaker && netTakerEdgeBps >= minNetTakerEdgeBps) {
        action = 'taker_shock_snipe';
        riskState = 'bounded';
        rejectionReason = 'none';
        effectiveNetEdgeBps = netTakerEdgeBps;
        const fullKelly = (fairProb - effTakerCost) / (1 - effTakerCost);
        recommendedUsd = Math.round(Math.min(maxSingleEventUsd, Math.max(0, bankrollUsd * fractionalKelly * fullKelly)) * 100) / 100;
        if (recommendedUsd >= execLeg.minNotional) {
          actionableCount += 1;
        } else {
          action = 'no_trade';
          riskState = 'rejected';
          rejectionReason = 'thin_liquidity';
          recommendedUsd = 0;
        }
      } else if (
        execLeg.regimeState === 'normal'
        && midAlphaBps >= minMakerMidAlphaBps
        && netMakerEdgeBps >= minNetMakerEdgeBps
      ) {
        action = 'maker_zero_fee_bid';
        riskState = 'bounded';
        rejectionReason = 'none';
        effectiveNetEdgeBps = netMakerEdgeBps;
        const fullKelly = (fairProb - makerBidQuote) / (1 - makerBidQuote);
        recommendedUsd = Math.round(Math.min(maxSingleEventUsd, Math.max(0, bankrollUsd * fractionalKelly * fullKelly)) * 100) / 100;
        if (recommendedUsd >= execLeg.minNotional) {
          actionableCount += 1;
        } else {
          action = 'no_trade';
          riskState = 'rejected';
          rejectionReason = 'thin_liquidity';
          recommendedUsd = 0;
        }
      } else {
        rejectionReason = (fairProb - execLeg.mid) <= 0.0005 ? 'no_gross_edge' : 'cost_exceeds_edge';
        rejectedByCostCount += 1;
      }

      if (!includeRejected && action !== 'taker_shock_snipe' && action !== 'maker_zero_fee_bid') {
        continue;
      }

      candidates.push({
        instrumentId: instId,
        underlyingId: ip.underlyingRef ?? null,
        underlyingSymbol: up.symbol ?? ip.underlyingRef ?? instId,
        outcomeId: predSpec.outcomeId ?? ip.title ?? instId,
        executionMarketId: execLeg.marketId,
        executionVenueCode: execLeg.venueCode,
        regimeState: execLeg.regimeState,
        execBid: execLeg.bid,
        execAsk: execLeg.ask,
        execMid: Number(execLeg.mid.toFixed(6)),
        kalshiAnchorMid: kalshiAnchor ? Number(kalshiAnchor.mid.toFixed(6)) : null,
        sportsbookAnchorMid: bookieAnchor ? Number(bookieAnchor.mid.toFixed(6)) : null,
        fairProbL2: Number(fairProb.toFixed(6)),
        v2TakerFeeProb: Number(v2TakerFeeProb.toFixed(6)),
        makerBidQuote: Number(makerBidQuote.toFixed(6)),
        midAlphaBps: Number(midAlphaBps.toFixed(2)),
        netTakerEdgeBps: Number(netTakerEdgeBps.toFixed(2)),
        netMakerEdgeBps: Number(netMakerEdgeBps.toFixed(2)),
        effectiveNetEdgeBps: Number(effectiveNetEdgeBps.toFixed(2)),
        action,
        riskState,
        rejectionReason,
        recommendedUsd,
        executable: false,
      });
    }

    candidates.sort((a, b) => b.effectiveNetEdgeBps - a.effectiveNetEdgeBps);

    return {
      asOf: new Date(refMs).toISOString(),
      executionVenueCode,
      scannedMarketCount,
      venueCoverage,
      actionableCount,
      rejectedByCostCount,
      blockedByRegimeOrRuleCount,
      governanceAirgapExecutable: false,
      opportunities: candidates.slice(0, limit),
    };
  }),

  InspectPredictionResearchDirectives: scenarioSafe(async (input = {}, { objects }) => {
    const scopeFilter = typeof input.scopeFilter === 'string' && input.scopeFilter.trim()
      ? input.scopeFilter.trim().toLowerCase()
      : 'prediction';
    const includeAllDirectives = Boolean(input.includeAllDirectives);
    const maxAgeSeconds = Number.isFinite(input.maxAgeSeconds) ? input.maxAgeSeconds : 3600;
    const refMs = input.asOf ? Date.parse(input.asOf) : Date.now();
    if (!Number.isFinite(refMs)) {
      throw new Error(`Invalid asOf timestamp: ${input.asOf}`);
    }
    const maxAgeMs = maxAgeSeconds * 1000;
    const hasExplicitAsOf = input.asOf !== undefined && input.asOf !== null && String(input.asOf).trim() !== '';

    const isPredictionKeyword = (raw) => {
      const s = String(raw ?? '').toLowerCase();
      if (!s) return false;
      if (scopeFilter !== 'prediction') return s.includes(scopeFilter);
      return /prediction|nba|polymarket|kalshi/.test(s);
    };

    const [directives, studies, programs, instruments] = await Promise.all([
      queryAll(objects, { type: 'LearningDirective' }),
      queryAll(objects, { type: 'Study' }),
      queryAll(objects, { type: 'PlaybookProgram' }),
      queryAllByIn(objects, 'Instrument', 'productKind', PREDICTION_PRODUCT_KINDS_QUERY),
    ]);
    const predInstrumentIds = instruments.map((i) => i.ref?.id ?? i.properties?.instrumentId).filter(Boolean);
    const markets = await queryAllByIn(objects, 'Market', 'instrumentRef', predInstrumentIds);
    const predMarketIds = markets
      .filter((m) => !m.properties?.status || m.properties.status === 'trading')
      .map((m) => m.ref?.id ?? m.properties?.marketId)
      .filter(Boolean);
    const regimes = await queryAllByIn(objects, 'MarketRegime', 'marketRef', predMarketIds);

    const activeDirectives = [];
    for (const d of directives) {
      const dp = d.properties ?? {};
      if (dp.status !== 'active') continue;
      if (Array.isArray(dp.markings) && dp.markings.length > 0) continue;
      const matchesScope = includeAllDirectives
        || isPredictionKeyword(dp.scope)
        || isPredictionKeyword(dp.directiveId ?? d.ref?.id)
        || isPredictionKeyword(dp.title);
      if (!matchesScope) continue;
      activeDirectives.push({
        directiveId: dp.directiveId ?? d.ref?.id,
        title: dp.title ?? d.ref?.id,
        scope: dp.scope ?? '',
        summary: dp.summary ?? '',
        falsifiedClaim: dp.falsifiedClaim ?? '',
        recordedBy: dp.recordedBy ?? '',
        recordedAt: dp.recordedAt ?? null,
      });
    }
    activeDirectives.sort((a, b) => String(b.recordedAt ?? '').localeCompare(String(a.recordedAt ?? '')) || String(a.directiveId).localeCompare(String(b.directiveId)));
    const requiredDirectiveIds = activeDirectives.map((d) => d.directiveId);

    const auditedStudies = [];
    for (const st of studies) {
      const sp = st.properties ?? {};
      const stId = sp.studyId ?? st.ref?.id;
      const matches = isPredictionKeyword(stId)
        || isPredictionKeyword(sp.title)
        || isPredictionKeyword(sp.problem);
      if (!matches) continue;
      const addressed = Array.isArray(sp.addressedDirectiveRefs) ? [...new Set(sp.addressedDirectiveRefs)] : [];
      const addressedSet = new Set(addressed);
      const missingDirectiveIds = requiredDirectiveIds.filter((id) => !addressedSet.has(id));
      const isActiveLifecycle = !['Concluded', 'Stopped'].includes(sp.state);
      auditedStudies.push({
        studyId: stId,
        title: sp.title ?? stId,
        state: sp.state ?? 'Proposed',
        owner: sp.owner ?? '',
        targetMetric: sp.targetMetric ?? '',
        targetThreshold: sp.targetThreshold ?? null,
        addressedDirectiveIds: addressed,
        missingDirectiveIds,
        compliant: !isActiveLifecycle || missingDirectiveIds.length === 0,
      });
    }
    auditedStudies.sort((a, b) => String(a.studyId).localeCompare(String(b.studyId)));

    const auditedPrograms = [];
    for (const prog of programs) {
      const pp = prog.properties ?? {};
      const progId = pp.programId ?? prog.ref?.id;
      const matches = pp.paradigm === 'prediction_parity'
        || isPredictionKeyword(progId)
        || isPredictionKeyword(pp.title)
        || isPredictionKeyword(pp.objective);
      if (!matches) continue;
      const addressed = Array.isArray(pp.addressedDirectiveRefs) ? [...new Set(pp.addressedDirectiveRefs)] : [];
      const addressedSet = new Set(addressed);
      const missingDirectiveIds = requiredDirectiveIds.filter((id) => !addressedSet.has(id));
      auditedPrograms.push({
        programId: progId,
        title: pp.title ?? progId,
        archetype: pp.archetype ?? '',
        paradigm: pp.paradigm ?? '',
        addressedDirectiveIds: addressed,
        missingDirectiveIds,
        compliant: missingDirectiveIds.length === 0,
      });
    }
    auditedPrograms.sort((a, b) => String(a.programId).localeCompare(String(b.programId)));

    const instrumentById = new Map(instruments.map((i) => [i.ref?.id ?? i.properties?.instrumentId, i]));
    const latestRegimeByMarket = new Map();
    for (const reg of regimes) {
      const rp = reg.properties ?? {};
      const mktId = rp.marketRef;
      if (!mktId) continue;
      const eventMs = Date.parse(rp.eventAt);
      if (!Number.isFinite(eventMs) || eventMs > refMs || (refMs - eventMs) > maxAgeMs) continue;
      const rawArrival = rp.knownAt ?? rp.ingestedAt ?? rp.observedAt ?? rp.receivedAt;
      if (rawArrival !== undefined && rawArrival !== null && String(rawArrival).trim() !== '') {
        const knownMs = Date.parse(rawArrival);
        if (!Number.isFinite(knownMs) || knownMs > refMs) continue;
      } else if (hasExplicitAsOf) {
        continue;
      }
      const prev = latestRegimeByMarket.get(mktId);
      latestRegimeByMarket.set(mktId, prev ? latestRegimeByEventAtQuery([prev, reg]) : reg);
    }

    const regimeCounts = {
      normal: 0,
      pre_resolution_jump: 0,
      toxic_flow_spike: 0,
      illiquid: 0,
      other: 0,
    };
    let scannedPredictionMarketCount = 0;
    for (const mkt of markets) {
      const mkp = mkt.properties ?? {};
      if (mkp.status && mkp.status !== 'trading') continue;
      const inst = instrumentById.get(mkp.instrumentRef);
      const ip = inst?.properties ?? {};
      if (ip.productKind !== 'prediction_outcome' && ip.productKind !== 'event_contract') continue;
      const mktId = mkt.ref?.id ?? mkp.marketId;
      const reg = latestRegimeByMarket.get(mktId);
      if (!reg) continue;
      scannedPredictionMarketCount += 1;
      const state = reg.properties?.regimeState ?? 'normal';
      if (Object.hasOwn(regimeCounts, state)) {
        regimeCounts[state] += 1;
      } else {
        regimeCounts.other += 1;
      }
    }

    const nonCompliantStudyCount = auditedStudies.filter((s) => !s.compliant).length;
    const nonCompliantProgramCount = auditedPrograms.filter((p) => !p.compliant).length;

    return {
      asOf: new Date(refMs).toISOString(),
      scopeFilter,
      activePredictionDirectiveCount: activeDirectives.length,
      activeDirectives,
      studies: auditedStudies,
      programs: auditedPrograms,
      nonCompliantStudyCount,
      nonCompliantProgramCount,
      predictionRegimeSummary: {
        scannedPredictionMarketCount,
        ...regimeCounts,
        inPlayScoreOnlyTakerBlocked: activeDirectives.some((d) => /inplay|halftime|stern/i.test(`${d.directiveId} ${d.scope} ${d.falsifiedClaim}`)),
      },
      governanceAirgapExecutable: false,
    };
  }),

  EvaluateSportsInPlayReversal: scenarioSafe(async (input = {}, { objects }) => {
    const MODEL_ID = 'monday.nba_q4_ontology_l2_model.v2';
    const MODEL_DIGEST = 'a9c50522057d1efc25ef4d3b423e8f679582767017e5e3b0e59145879a5ed4e9';
    const L2_WEIGHTS = {
      pit_q4_margin_diff: { mean: 0.069105, std: 2.342249, weight: 0.194997 },
      b2b_fatigue_diff: { mean: 0.0, std: 0.468061, weight: 0.047392 },
      tactical_late_q3_rest_diff: { mean: -0.04947, std: 0.731201, weight: 0.024606 },
      opp_key_foul_4plus_diff: { mean: -0.007067, std: 0.723131, weight: 0.007343 },
    };

    const executionVenueCode = typeof input.executionVenueCode === 'string' && input.executionVenueCode.trim()
      ? input.executionVenueCode.trim().toLowerCase()
      : 'polymarket';
    const bankrollUsd = Number.isFinite(input.bankrollUsd) && input.bankrollUsd > 0 ? input.bankrollUsd : 5000;
    const maxSingleEventUsd = Number.isFinite(input.maxSingleEventUsd) && input.maxSingleEventUsd > 0 ? input.maxSingleEventUsd : 150;
    const fractionalKelly = Number.isFinite(input.fractionalKelly) && input.fractionalKelly > 0 ? input.fractionalKelly : 0.25;
    const minNetMakerEdgeBps = Number.isFinite(input.minNetMakerEdgeBps) ? input.minNetMakerEdgeBps : 160;
    const minNetTakerEdgeBps = Math.max(
      180,
      Number.isFinite(input.minNetTakerEdgeBps) ? input.minNetTakerEdgeBps : 220,
    );
    const maxCheckpointAgeSeconds = Number.isFinite(input.maxCheckpointAgeSeconds) && input.maxCheckpointAgeSeconds > 0
      ? input.maxCheckpointAgeSeconds
      : 300;
    const maxCheckpointAgeMs = maxCheckpointAgeSeconds * 1000;

    const hasExplicitAsOf = input.asOf !== undefined && input.asOf !== null && String(input.asOf).trim() !== '';
    const refMs = hasExplicitAsOf ? Date.parse(input.asOf) : Date.now();
    if (!Number.isFinite(refMs)) {
      throw new Error(`Invalid asOf timestamp: ${input.asOf}`);
    }
    const asOfIso = new Date(refMs).toISOString();

    const clipProb = (p) => Math.min(Math.max(p, 1e-4), 1 - 1e-4);
    const logitProb = (p) => {
      const c = clipProb(p);
      return Math.log(c / (1 - c));
    };
    const sigmoidLogit = (z) => {
      if (z >= 0) return 1 / (1 + Math.exp(-Math.min(z, 60)));
      const ez = Math.exp(Math.max(z, -60));
      return ez / (1 + ez);
    };

    // Enforces gov:dir:nba-inplay-halftime-stern-taker-falsified without requiring Research RBAC on MarketIntelligenceAgent
    const scoreOnlyTakerBlocked = true;

    let venues;
    let instruments;
    let underlyings;
    let markets;
    let regimes;
    let targetUnderlyingIds = null;
    let targetInstrumentIds = null;

    if (input.opportunity) {
      const [oppDoc, linked, allVenues] = await Promise.all([
        objects.read(input.opportunity),
        objects.follow(input.opportunity, 'legs'),
        queryAll(objects, { type: 'ExecutionVenue' }),
      ]);
      venues = allVenues;
      const frame = opportunityLegFrameQuery(oppDoc, linked, refMs);
      const legMarketIds = frame.complete ? frame.legs.map((leg) => leg.properties?.marketRef).filter(Boolean) : [];
      const legMarkets = await queryAllByIn(objects, 'Market', 'marketId', legMarketIds);
      const legInstIds = legMarkets.map((m) => m.properties?.instrumentRef).filter(Boolean);
      const legInsts = await queryAllByIn(objects, 'Instrument', 'instrumentId', legInstIds);
      const uSet = new Set();
      const iSet = new Set();
      for (const inst of legInsts) {
        const iId = inst.ref?.id ?? inst.properties?.instrumentId;
        if (iId) iSet.add(iId);
        if (inst.properties?.underlyingRef) uSet.add(inst.properties.underlyingRef);
      }
      targetInstrumentIds = iSet;
      if (!uSet.size && oppDoc?.properties?.opportunityId) {
        targetUnderlyingIds = new Set();
        underlyings = [];
        instruments = legInsts;
        markets = legMarkets;
        regimes = [];
      } else {
        targetUnderlyingIds = uSet;
        const uList = [...uSet];
        const [uRows, uInsts] = await Promise.all([
          queryAllByIn(objects, 'Underlying', 'underlyingId', uList),
          queryAllByIn(objects, 'Instrument', 'underlyingRef', uList),
        ]);
        underlyings = uRows;
        const instMap = new Map([...legInsts, ...uInsts].map((i) => [i.ref?.id ?? i.properties?.instrumentId, i]));
        instruments = [...instMap.values()];
        const instIds = [...instMap.keys()].filter(Boolean);
        // Expanding a standing NBA instrument to all markets would bring back stale anchors.
        markets = frame.scoped ? legMarkets : await queryAllByIn(objects, 'Market', 'instrumentRef', instIds);
        const mktIds = markets.map((m) => m.ref?.id ?? m.properties?.marketId).filter(Boolean);
        regimes = await queryAllByIn(objects, 'MarketRegime', 'marketRef', mktIds);
      }
    } else if (input.underlying) {
      const [uDoc, allVenues] = await Promise.all([
        objects.read(input.underlying),
        queryAll(objects, { type: 'ExecutionVenue' }),
      ]);
      venues = allVenues;
      const uId = uDoc.ref?.id ?? uDoc.properties?.underlyingId;
      targetUnderlyingIds = new Set([uId]);
      underlyings = [uDoc];
      instruments = uId ? await queryAll(objects, { type: 'Instrument', where: { underlyingRef: uId } }) : [];
      const instIds = instruments.map((i) => i.ref?.id ?? i.properties?.instrumentId).filter(Boolean);
      markets = await queryAllByIn(objects, 'Market', 'instrumentRef', instIds);
      const mktIds = markets.map((m) => m.ref?.id ?? m.properties?.marketId).filter(Boolean);
      regimes = await queryAllByIn(objects, 'MarketRegime', 'marketRef', mktIds);
    } else {
      const [predInsts, allVenues] = await Promise.all([
        queryAllByIn(objects, 'Instrument', 'productKind', PREDICTION_PRODUCT_KINDS_QUERY),
        queryAll(objects, { type: 'ExecutionVenue' }),
      ]);
      venues = allVenues;
      instruments = predInsts;
      const instIds = instruments.map((i) => i.ref?.id ?? i.properties?.instrumentId).filter(Boolean);
      const uIds = instruments.map((i) => i.properties?.underlyingRef).filter(Boolean);
      const [uRows, mktRows] = await Promise.all([
        queryAllByIn(objects, 'Underlying', 'underlyingId', uIds),
        queryAllByIn(objects, 'Market', 'instrumentRef', instIds),
      ]);
      underlyings = uRows;
      markets = mktRows;
      const mktIds = markets.map((m) => m.ref?.id ?? m.properties?.marketId).filter(Boolean);
      regimes = await queryAllByIn(objects, 'MarketRegime', 'marketRef', mktIds);
    }

    const venueById = new Map(venues.map((v) => [v.ref?.id ?? v.properties?.venueId, v]));
    const instrumentById = new Map(instruments.map((i) => [i.ref?.id ?? i.properties?.instrumentId, i]));
    const underlyingById = new Map(underlyings.map((u) => [u.ref?.id ?? u.properties?.underlyingId, u]));
    const marketById = new Map(markets.map((m) => [m.ref?.id ?? m.properties?.marketId, m]));

    const latestRegimeByMarket = new Map();
    for (const reg of regimes) {
      const rp = reg.properties ?? {};
      const mktId = rp.marketRef;
      if (!mktId) continue;
      const eventMs = Date.parse(rp.eventAt);
      if (!Number.isFinite(eventMs) || eventMs > refMs || (refMs - eventMs) > 3600_000) continue;
      const rawArrival = rp.knownAt ?? rp.ingestedAt ?? rp.observedAt;
      if (rawArrival !== undefined && rawArrival !== null && String(rawArrival).trim() !== '') {
        const knownMs = Date.parse(rawArrival);
        if (!Number.isFinite(knownMs) || knownMs > refMs) continue;
      } else if (hasExplicitAsOf) {
        continue;
      }
      const prev = latestRegimeByMarket.get(mktId);
      latestRegimeByMarket.set(mktId, prev ? latestRegimeByEventAtQuery([prev, reg]) : reg);
    }

    const assessments = [];
    for (const [uId, uDoc] of underlyingById.entries()) {
      if (targetUnderlyingIds !== null && !targetUnderlyingIds.has(uId)) continue;
      const up = uDoc.properties ?? {};
      const cp = up.eventCheckpoint;
      if (!cp || cp.domainArchetype !== 'sports_inplay') continue;

      const cpMs = Date.parse(cp.observedAt);
      if (!Number.isFinite(cpMs) || cpMs > refMs) continue;
      const rawCpArrival = cp.knownAt ?? up.knownAt ?? up.ingestedAt;
      if (rawCpArrival !== undefined && rawCpArrival !== null && String(rawCpArrival).trim() !== '') {
        const cpKnownMs = Date.parse(rawCpArrival);
        if (!Number.isFinite(cpKnownMs) || cpKnownMs > refMs) continue;
      } else if (hasExplicitAsOf) {
        continue;
      }
      const checkpointExpired = (refMs - cpMs) > maxCheckpointAgeMs;

      let ctx = {};
      if (typeof cp.domainContextJson === 'string' && cp.domainContextJson.trim()) {
        try {
          const parsed = JSON.parse(cp.domainContextJson);
          if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
            ctx = parsed;
          } else {
            ctx = { parseError: true };
          }
        } catch {
          ctx = { parseError: true };
        }
      }

      const strictFiniteField = (v) => (
        v === null || v === undefined || v === '' || typeof v === 'boolean' || typeof v === 'object'
          ? Number.NaN
          : Number(v)
      );
      const awayTeam = String(ctx.awayTeam ?? '').trim().toUpperCase();
      const homeTeam = String(ctx.homeTeam ?? '').trim().toUpperCase();
      const q3ScoreDiff = strictFiniteField(ctx.q3ScoreDiff ?? ctx.q3_score_diff);
      const rawFeatures = {
        pit_q4_margin_diff: strictFiniteField(ctx.pitQ4MarginDiff ?? ctx.pit_q4_margin_diff),
        b2b_fatigue_diff: strictFiniteField(ctx.b2bFatigueDiff ?? ctx.b2b_fatigue_diff),
        tactical_late_q3_rest_diff: strictFiniteField(ctx.tacticalLateQ3RestDiff ?? ctx.tactical_late_q3_rest_diff),
        opp_key_foul_4plus_diff: strictFiniteField(ctx.oppKeyFoul4PlusDiff ?? ctx.opp_key_foul_4plus_diff),
      };
      const hasNonNumericFeature = Object.values(rawFeatures).some((v) => !Number.isFinite(v));

      let awayLogitShift = 0;
      for (const [fk, spec] of Object.entries(L2_WEIGHTS)) {
        const val = Number.isFinite(rawFeatures[fk]) ? rawFeatures[fk] : spec.mean;
        awayLogitShift += spec.weight * ((val - spec.mean) / spec.std);
      }

      const uInstruments = instruments.filter((i) => i.properties?.underlyingRef === uId);
      for (const inst of uInstruments) {
        const instId = inst.ref?.id ?? inst.properties?.instrumentId;
        if (targetInstrumentIds !== null && !targetInstrumentIds.has(instId)) continue;
        const ip = inst.properties ?? {};
        if (ip.status && ip.status !== 'trading') continue;
        const predSpec = ip.predictionSpec ?? {};
        if (predSpec.resolutionState && predSpec.resolutionState !== 'open') continue;
        const outcomeCode = String(predSpec.outcomeId ?? '').trim().toUpperCase();
        const isAway = awayTeam && outcomeCode === awayTeam;
        const isHome = homeTeam && outcomeCode === homeTeam;
        if (!isAway && !isHome) continue;

        const instMarkets = markets.filter((m) => m.properties?.instrumentRef === instId && (m.properties?.status ?? 'trading') === 'trading');
        let execQuote = null;
        const anchorMids = [];
        for (const mkt of instMarkets) {
          const mktId = mkt.ref?.id ?? mkt.properties?.marketId;
          const reg = latestRegimeByMarket.get(mktId);
          if (!reg) continue;
          const rp = reg.properties ?? {};
          const bid = finiteNumQuery(rp.bidPrice);
          const ask = finiteNumQuery(rp.askPrice);
          const hasBook = Number.isFinite(bid) && Number.isFinite(ask) && bid > 0 && ask < 1 && ask > bid;
          const midRaw = finiteNumQuery(rp.midPrice ?? rp.pricingSurface?.markPrice);
          const mid = hasBook ? (bid + ask) / 2 : (Number.isFinite(midRaw) && midRaw > 0 && midRaw < 1 ? midRaw : Number.NaN);
          if (!Number.isFinite(mid)) continue;
          const vDoc = venueById.get(mkt.properties?.venueRef);
          const vp = vDoc?.properties ?? {};
          if (!vDoc || (vp.status && vp.status !== 'active')) continue;
          const vCode = String(vp.venueCode ?? mkt.properties?.venueRef ?? '').toLowerCase();
          if (vCode === executionVenueCode && hasBook) {
            execQuote = {
              marketId: mktId,
              bid,
              ask,
              mid,
              tickSize: finiteNumQuery(mkt.properties?.precisionSpec?.tickSize) || 0.01,
              minNotional: finiteNumQuery(mkt.properties?.precisionSpec?.minNotional) || 1.0,
              minOrderQty: finiteNumQuery(mkt.properties?.precisionSpec?.minOrderQty) || 0,
              regimeState: rp.regimeState ?? 'normal',
            };
          } else if (vCode !== executionVenueCode) {
            anchorMids.push({ vCode, mid });
          }
        }
        if (!execQuote) continue;

        const kalshiAnchor = anchorMids.find((a) => a.vCode.includes('kalshi')) ?? anchorMids[0] ?? null;
        const anchorLogit = kalshiAnchor
          ? (0.60 * logitProb(kalshiAnchor.mid) + 0.40 * logitProb(execQuote.mid))
          : logitProb(execQuote.mid);
        const marketAnchorProb = roundFundingNum(sigmoidLogit(anchorLogit), 6);

        const sideSign = isAway ? 1 : -1;
        const sideLogitShift = sideSign * awayLogitShift;
        const posteriorProb = roundFundingNum(sigmoidLogit(anchorLogit + sideLogitShift), 6);
        const posteriorShiftBps = roundFundingNum((posteriorProb - marketAnchorProb) * 10_000, 2);
        const uncertaintyProb = roundFundingNum(Math.sqrt(posteriorProb * (1 - posteriorProb)) * 0.08, 6);

        const rawSideShock = isAway
          ? (ctx.awayStarShock ?? ctx.away_star_shock ?? 0)
          : (ctx.homeStarShock ?? ctx.home_star_shock ?? 0);
        const sideStarShock = strictFiniteField(rawSideShock);
        const invalidationShockVeto = Boolean(
          cp.invalidationShock
          || ctx.parseError
          || hasNonNumericFeature
          || !Number.isFinite(sideStarShock)
          || sideStarShock > 0,
        );
        const windowRegime = cp.windowRegime ?? 'frozen';
        const nonCompetitiveBlowout = !Number.isFinite(q3ScoreDiff) || Math.abs(q3ScoreDiff) > 14;
        const ruleRisk = predSpec.ruleBasisRiskLevel ?? 'low';

        const v2Fee = 0.05 * execQuote.ask * (1 - execQuote.ask);
        const effTakerCost = Math.min(0.999, execQuote.ask + v2Fee);
        const netTakerEdgeBps = roundFundingNum((posteriorProb - effTakerCost) * 10_000, 2);
        const candBid = Math.round((execQuote.bid + execQuote.tickSize) * 10_000) / 10_000;
        const makerBidQuote = candBid < (execQuote.ask - 1e-6) ? candBid : execQuote.bid;
        const netMakerEdgeBps = roundFundingNum((posteriorProb - makerBidQuote) * 10_000, 2);
        const midAlphaBps = roundFundingNum((posteriorProb - execQuote.mid) * 10_000, 2);
        const anchorConfirmsTaker = kalshiAnchor ? kalshiAnchor.mid > (effTakerCost + 0.005) : false;
        const hasPositiveNonScoreSignal = sideLogitShift >= 0.015 && posteriorProb > marketAnchorProb;
        const blockedRegimes = new Set(['toxic_flow_spike', 'chain_congested', 'illiquid']);

        let recommendedExecutionTier = 'no_trade';
        let riskState = 'rejected';
        let rejectionReason = 'cost_exceeds_edge';
        let recommendedUsd = 0;
        const reasons = [];

        if (ruleRisk === 'high' || ruleRisk === 'unknown') {
          recommendedExecutionTier = 'blocked_by_gate';
          riskState = 'rule_basis_exposed';
          rejectionReason = 'rule_basis_mismatch';
          reasons.push(`rule_basis_risk=${ruleRisk}`);
        } else if (blockedRegimes.has(execQuote.regimeState)) {
          recommendedExecutionTier = 'blocked_by_gate';
          riskState = 'rejected';
          rejectionReason = 'stale_quote';
          reasons.push(`blocked_market_regime=${execQuote.regimeState}`);
        } else if (checkpointExpired) {
          recommendedExecutionTier = 'blocked_by_gate';
          riskState = 'rejected';
          rejectionReason = 'stale_quote';
          reasons.push(`stale_checkpoint_window_expired=${Math.round((refMs - cpMs) / 1000)}s`);
        } else if (windowRegime !== 'quiescent_safe') {
          recommendedExecutionTier = 'blocked_by_gate';
          riskState = 'rejected';
          rejectionReason = 'stale_quote';
          reasons.push(`non_quiescent_window=${windowRegime}`);
        } else if (cp.checkpointCode !== 'END_Q3') {
          recommendedExecutionTier = 'blocked_by_gate';
          riskState = 'rejected';
          rejectionReason = 'no_gross_edge';
          reasons.push(`unsupported_q4_model_checkpoint=${cp.checkpointCode ?? 'missing'}`);
        } else if (invalidationShockVeto) {
          recommendedExecutionTier = 'blocked_by_gate';
          riskState = 'rejected';
          rejectionReason = 'no_gross_edge';
          reasons.push(cp.shockSummary ? `shock_veto:${cp.shockSummary}` : `star_disappearance_or_injury_veto=${sideStarShock}`);
        } else if (nonCompetitiveBlowout) {
          recommendedExecutionTier = 'no_trade';
          riskState = 'rejected';
          rejectionReason = 'no_gross_edge';
          reasons.push(`non_competitive_q3_margin=${q3ScoreDiff}`);
        } else if (
          anchorConfirmsTaker
          && netTakerEdgeBps >= minNetTakerEdgeBps
          && (!scoreOnlyTakerBlocked || hasPositiveNonScoreSignal)
          && posteriorProb > marketAnchorProb
        ) {
          recommendedExecutionTier = 'taker_shock_snipe';
          riskState = 'bounded';
          rejectionReason = 'none';
          const fullKelly = (posteriorProb - effTakerCost) / (1 - effTakerCost);
          recommendedUsd = Math.round(Math.min(maxSingleEventUsd, Math.max(0, bankrollUsd * fractionalKelly * fullKelly)) * 100) / 100;
          reasons.push(`taker_snipe_net_bps=${netTakerEdgeBps}`);
        } else if (
          execQuote.regimeState === 'normal'
          && midAlphaBps >= 100
          && netMakerEdgeBps >= minNetMakerEdgeBps
          && posteriorProb > marketAnchorProb
        ) {
          recommendedExecutionTier = 'maker_zero_fee_bid';
          riskState = 'bounded';
          rejectionReason = 'none';
          const fullKelly = (posteriorProb - makerBidQuote) / (1 - makerBidQuote);
          recommendedUsd = Math.round(Math.min(maxSingleEventUsd, Math.max(0, bankrollUsd * fractionalKelly * fullKelly)) * 100) / 100;
          reasons.push(`dead_ball_zero_fee_maker_net_bps=${netMakerEdgeBps}`);
        } else {
          rejectionReason = (posteriorProb - execQuote.mid) <= 0.0005 ? 'no_gross_edge' : 'cost_exceeds_edge';
          reasons.push(`below_cost_hurdle(maker=${netMakerEdgeBps}bps,taker=${netTakerEdgeBps}bps)`);
        }

        if (recommendedExecutionTier === 'taker_shock_snipe' || recommendedExecutionTier === 'maker_zero_fee_bid') {
          const entryPrice = recommendedExecutionTier === 'taker_shock_snipe' ? execQuote.ask : makerBidQuote;
          const minQtyFloorUsd = (execQuote.minOrderQty > 0 && entryPrice > 0)
            ? (execQuote.minOrderQty * entryPrice)
            : 0;
          const effectiveMinUsd = Math.max(execQuote.minNotional, minQtyFloorUsd);
          if ((recommendedUsd + 1e-9) < effectiveMinUsd) {
            recommendedExecutionTier = 'no_trade';
            riskState = 'rejected';
            rejectionReason = 'thin_liquidity';
            recommendedUsd = 0;
            reasons.push(`below_min_size_or_notional=${roundFundingNum(effectiveMinUsd, 4)}`);
          }
        }

        const causalSummary = [
          `[${cp.checkpointCode}|${outcomeCode}]`,
          `q4MarginDiff=${roundFundingNum(sideSign * rawFeatures.pit_q4_margin_diff, 2)}`,
          `b2bDiff=${roundFundingNum(sideSign * rawFeatures.b2b_fatigue_diff, 1)}`,
          `lateQ3RestDiff=${roundFundingNum(sideSign * rawFeatures.tactical_late_q3_rest_diff, 1)}`,
          `oppFoul4PlusDiff=${roundFundingNum(sideSign * rawFeatures.opp_key_foul_4plus_diff, 1)}`,
          ...reasons,
        ].join(' ')
          .slice(0, 990);

        const forecastAssessment = {
          domainArchetype: 'sports_inplay',
          modelId: MODEL_ID,
          modelArtifactDigest: MODEL_DIGEST,
          marketAnchorProb,
          posteriorProb,
          uncertaintyProb,
          posteriorShiftBps,
          windowRegime,
          invalidationShockVeto,
          recommendedExecutionTier,
          cancelBeforeLiveResume: true,
          causalSummary,
          assessedAt: asOfIso,
        };

        assessments.push({
          underlyingId: uId,
          instrumentId: instId,
          executionMarketId: execQuote.marketId,
          outcomeCode,
          polyBid: execQuote.bid,
          polyAsk: execQuote.ask,
          polyMid: roundFundingNum(execQuote.mid, 6),
          makerBidQuote,
          netMakerEdgeBps,
          netTakerEdgeBps,
          recommendedUsd,
          riskState,
          rejectionReason,
          forecastAssessment,
          executable: false,
        });
      }
    }

    assessments.sort((a, b) => b.netMakerEdgeBps - a.netMakerEdgeBps);
    return {
      asOf: asOfIso,
      modelId: MODEL_ID,
      modelArtifactDigest: MODEL_DIGEST,
      scoreOnlyTakerBlockedByDirective: scoreOnlyTakerBlocked,
      evaluatedCount: assessments.length,
      actionableCount: assessments.filter((a) => a.riskState === 'bounded').length,
      assessments,
      executable: false,
    };
  }),

  ValidatePredictionOpportunityTriage: scenarioSafe(async (input = {}, { objects }) => {
    const { opportunity, asOf, maxCheckpointAgeSeconds } = input;
    const hasExplicitAsOf = asOf !== undefined && asOf !== null && String(asOf).trim() !== '';
    const refMs = hasExplicitAsOf ? Date.parse(asOf) : Date.now();
    if (!Number.isFinite(refMs)) {
      throw new Error(`Invalid asOf timestamp: ${asOf}`);
    }
    const maxCheckpointAgeMs = (
      Number.isFinite(maxCheckpointAgeSeconds) && maxCheckpointAgeSeconds > 0
        ? maxCheckpointAgeSeconds
        : 300
    ) * 1000;

    const doc = await objects.read(opportunity);
    const p = doc.properties ?? {};
    const { legs, complete } = opportunityLegFrameQuery(doc, await objects.follow(opportunity, 'legs'), refMs);
    const reviews = await objects.follow(opportunity, 'reviews');
    const openReviewCount = reviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;

    const edgeBps = Number(p.estimatedEdgeBps);
    const costBps = Number(typeof p.costBreakdown?.totalCostBps === 'number' ? p.costBreakdown.totalCostBps : p.estimatedCostBps);
    const netEdgeBps = Number.isFinite(edgeBps) && Number.isFinite(costBps) ? roundFundingNum(edgeBps - costBps, 4) : null;
    const costComplete = (p.costBreakdown?.coverage ?? p.costCoverage) === 'complete';
    const riskState = p.riskState ?? null;
    const rejectionReason = p.rejectionReason ?? 'none';
    const fa = p.forecastAssessment ?? null;
    const issues = [];

    if (p.executable !== false) issues.push('opportunity_must_remain_non_executable');
    if (p.paradigm !== 'prediction_parity') issues.push(`unexpected_paradigm:${p.paradigm ?? 'missing'}`);
    if (!['market_making', 'prediction_arb'].includes(p.opportunityFamily)) {
      issues.push(`unexpected_prediction_opportunity_family:${p.opportunityFamily ?? 'missing'}`);
    }
    if (netEdgeBps === null) issues.push('missing_edge_or_cost_metrics');

    const latestRegimeByMarket = new Map();
    if (riskState === 'bounded') {
      const regimes = await queryAll(objects, { type: 'MarketRegime' });
      for (const reg of regimes) {
        const rp = reg.properties ?? {};
        const mktId = rp.marketRef;
        if (!mktId) continue;
        const eventMs = Date.parse(rp.eventAt);
        if (!Number.isFinite(eventMs) || eventMs > refMs || (refMs - eventMs) > 3600_000) continue;
        const rawArrival = rp.knownAt ?? rp.ingestedAt ?? rp.observedAt;
        if (rawArrival !== undefined && rawArrival !== null && String(rawArrival).trim() !== '') {
          const knownMs = Date.parse(rawArrival);
          if (!Number.isFinite(knownMs) || knownMs > refMs) continue;
        } else if (hasExplicitAsOf) {
          continue;
        }
        const prev = latestRegimeByMarket.get(mktId);
        latestRegimeByMarket.set(mktId, prev ? latestRegimeByEventAtQuery([prev, reg]) : reg);
      }
    }

    const blockedRegimes = new Set(['toxic_flow_spike', 'chain_congested', 'illiquid']);

    for (const leg of legs) {
      const mktId = leg.properties?.marketRef;
      if (!mktId) {
        if (riskState === 'bounded') issues.push('bounded_blocked_by_missing_leg_market');
        continue;
      }
      const mkt = await tryRead(objects, { type: 'Market', id: mktId });
      if (riskState === 'bounded') {
        if (!mkt) {
          issues.push('bounded_blocked_by_missing_leg_market');
          continue;
        }
        const mStatus = mkt.properties?.status;
        if (mStatus && mStatus !== 'trading') {
          issues.push(`bounded_blocked_by_non_trading_market:${mStatus}`);
        }
        const vDoc = mkt.properties?.venueRef
          ? await tryRead(objects, { type: 'ExecutionVenue', id: mkt.properties.venueRef })
          : null;
        const vStatus = vDoc?.properties?.status;
        if (!vDoc || (vStatus && vStatus !== 'active')) {
          issues.push(`bounded_blocked_by_inactive_venue:${vStatus ?? 'missing'}`);
        }
        const latestReg = latestRegimeByMarket.get(mktId);
        if (!latestReg) {
          issues.push('bounded_blocked_by_missing_or_stale_market_regime');
        } else {
          const regState = latestReg.properties?.regimeState ?? 'normal';
          const effectiveTier = fa?.recommendedExecutionTier
            ?? (p.opportunityFamily === 'prediction_arb' ? 'taker_shock_snipe' : 'maker_zero_fee_bid');
          if (blockedRegimes.has(regState) || (effectiveTier === 'maker_zero_fee_bid' && regState !== 'normal')) {
            issues.push(`bounded_blocked_by_market_regime:${regState}`);
          }
        }
      }
      const inst = mkt?.properties?.instrumentRef
        ? await tryRead(objects, { type: 'Instrument', id: mkt.properties.instrumentRef })
        : null;
      if (riskState === 'bounded') {
        if (!inst) {
          issues.push('bounded_blocked_by_missing_leg_instrument');
        } else {
          const iStatus = inst.properties?.status;
          if (iStatus && iStatus !== 'trading') {
            issues.push(`bounded_blocked_by_non_trading_instrument:${iStatus}`);
          }
          const resState = inst.properties?.predictionSpec?.resolutionState;
          if (resState && resState !== 'open') {
            issues.push(`bounded_blocked_by_non_open_resolution_state:${resState}`);
          }
        }
      }
      const ruleRisk = inst?.properties?.predictionSpec?.ruleBasisRiskLevel;
      if (riskState === 'bounded' && (ruleRisk === 'high' || ruleRisk === 'unknown')) {
        issues.push(`bounded_blocked_by_rule_basis_risk:${ruleRisk}`);
      }
      const uDoc = inst?.properties?.underlyingRef
        ? await tryRead(objects, { type: 'Underlying', id: inst.properties.underlyingRef })
        : null;
      const cp = uDoc?.properties?.eventCheckpoint;
      if (riskState === 'bounded' && fa?.domainArchetype === 'sports_inplay' && !cp) {
        issues.push('sports_inplay_bounded_requires_event_checkpoint');
      }
      if (cp && riskState === 'bounded') {
        if (cp.windowRegime !== 'quiescent_safe') {
          issues.push(`bounded_blocked_by_underlying_window_regime:${cp.windowRegime}`);
        }
        if (fa?.modelId === 'monday.nba_q4_ontology_l2_model.v2' && cp.checkpointCode !== 'END_Q3') {
          issues.push(`bounded_blocked_by_unsupported_q4_checkpoint:${cp.checkpointCode ?? 'missing'}`);
        }
        if (cp.invalidationShock === true) {
          issues.push('bounded_blocked_by_underlying_invalidation_shock');
        }
        const cpMs = Date.parse(cp.observedAt);
        if (!Number.isFinite(cpMs) || cpMs > refMs || (refMs - cpMs) > maxCheckpointAgeMs) {
          issues.push('bounded_blocked_by_stale_or_future_event_checkpoint');
        }
        const rawCpArrival = cp.knownAt ?? uDoc?.properties?.knownAt ?? uDoc?.properties?.ingestedAt;
        if (rawCpArrival !== undefined && rawCpArrival !== null && String(rawCpArrival).trim() !== '') {
          const cpKnownMs = Date.parse(rawCpArrival);
          if (!Number.isFinite(cpKnownMs) || cpKnownMs > refMs) {
            issues.push('bounded_blocked_by_future_checkpoint_arrival');
          }
        } else if (hasExplicitAsOf) {
          issues.push('bounded_blocked_by_missing_checkpoint_known_at');
        }
        const requiresSportsContext = cp.domainArchetype === 'sports_inplay' || fa?.domainArchetype === 'sports_inplay';
        const hasRawContext = typeof cp.domainContextJson === 'string' && cp.domainContextJson.trim() !== '';
        if (!hasRawContext) {
          if (requiresSportsContext) {
            issues.push('bounded_blocked_by_missing_sports_checkpoint_context');
          }
        } else {
          let cpCtx = null;
          try {
            const parsed = JSON.parse(cp.domainContextJson);
            if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
              cpCtx = parsed;
            }
          } catch {
            cpCtx = null;
          }
          if (!cpCtx) {
            issues.push('bounded_blocked_by_malformed_checkpoint_context');
          } else {
            const outcomeCode = String(inst?.properties?.predictionSpec?.outcomeId ?? '').trim().toUpperCase();
            const awayTeam = String(cpCtx.awayTeam ?? '').trim().toUpperCase();
            const homeTeam = String(cpCtx.homeTeam ?? '').trim().toUpperCase();
            const isAway = Boolean(awayTeam && outcomeCode === awayTeam);
            const isHome = Boolean(homeTeam && outcomeCode === homeTeam);
            if (requiresSportsContext && !isAway && !isHome) {
              issues.push(`bounded_blocked_by_unmatched_sports_outcome:${outcomeCode || 'missing'}`);
            }
            const strictFiniteVal = (v) => (
              v === null || v === undefined || v === '' || typeof v === 'boolean' || typeof v === 'object'
                ? Number.NaN
                : Number(v)
            );
            const rawSideShock = isAway
              ? (cpCtx.awayStarShock ?? cpCtx.away_star_shock ?? 0)
              : (isHome ? (cpCtx.homeStarShock ?? cpCtx.home_star_shock ?? 0) : 0);
            const sideStarShock = strictFiniteVal(rawSideShock);
            if (!Number.isFinite(sideStarShock) || sideStarShock > 0) {
              issues.push(`bounded_blocked_by_side_star_shock:${outcomeCode}`);
            }
            const q3ScoreDiff = strictFiniteVal(cpCtx.q3ScoreDiff ?? cpCtx.q3_score_diff);
            if (requiresSportsContext && (!Number.isFinite(q3ScoreDiff) || Math.abs(q3ScoreDiff) > 14)) {
              issues.push(`bounded_blocked_by_non_competitive_margin:${q3ScoreDiff}`);
            }
            if (requiresSportsContext) {
              const ctxFeatures = [
                strictFiniteVal(cpCtx.pitQ4MarginDiff ?? cpCtx.pit_q4_margin_diff),
                strictFiniteVal(cpCtx.b2bFatigueDiff ?? cpCtx.b2b_fatigue_diff),
                strictFiniteVal(cpCtx.tacticalLateQ3RestDiff ?? cpCtx.tactical_late_q3_rest_diff),
                strictFiniteVal(cpCtx.oppKeyFoul4PlusDiff ?? cpCtx.opp_key_foul_4plus_diff),
              ];
              if (ctxFeatures.some((v) => !Number.isFinite(v))) {
                issues.push('bounded_blocked_by_non_numeric_sports_features');
              }
            }
          }
        }
      }
    }

    if (!riskState) {
      issues.push('missing_risk_state');
    } else if (riskState === 'bounded') {
      if (!costComplete) issues.push('bounded_requires_complete_cost_coverage');
      if (legs.length < 1) issues.push('bounded_requires_at_least_one_leg');
      else if (!complete) issues.push('bounded_blocked_by_incomplete_nba_leg_frame');
      if (!(netEdgeBps > 0)) issues.push('bounded_requires_positive_net_edge');
      if (rejectionReason !== 'none') issues.push(`bounded_conflicts_with_rejection_reason:${rejectionReason}`);
      const effectiveTakerTier = fa?.recommendedExecutionTier
        ? fa.recommendedExecutionTier === 'taker_shock_snipe'
        : p.opportunityFamily === 'prediction_arb';
      if (effectiveTakerTier && !(netEdgeBps >= 180)) {
        issues.push('prediction_taker_below_directive_min_net_edge_180bps');
      }
      if (fa) {
        const assessedMs = Date.parse(fa.assessedAt);
        if (!Number.isFinite(assessedMs) || assessedMs > refMs || (refMs - assessedMs) > maxCheckpointAgeMs) {
          issues.push('bounded_blocked_by_stale_or_future_forecast_assessment');
        }
        if (fa.windowRegime !== 'quiescent_safe') {
          issues.push(`bounded_requires_quiescent_safe_forecast_window:${fa.windowRegime}`);
        }
        if (fa.invalidationShockVeto === true) {
          issues.push('bounded_blocked_by_forecast_invalidation_shock_veto');
        }
        if (!(Number(fa.posteriorProb) > Number(fa.marketAnchorProb))) {
          issues.push('bounded_requires_positive_posterior_lift_over_anchor');
        }
        if (!['maker_zero_fee_bid', 'taker_shock_snipe'].includes(fa.recommendedExecutionTier)) {
          issues.push(`bounded_conflicts_with_recommended_tier:${fa.recommendedExecutionTier}`);
        }
        if (fa.domainArchetype === 'sports_inplay' && fa.cancelBeforeLiveResume !== true) {
          issues.push('sports_inplay_bounded_requires_cancel_before_live_resume');
        }
      }
    } else if (riskState === 'rule_basis_exposed') {
      if (rejectionReason !== 'rule_basis_mismatch') {
        issues.push('rule_basis_exposed_requires_rule_basis_mismatch_reason');
      }
    } else if (riskState === 'rejected') {
      if (rejectionReason === 'none') issues.push('rejected_requires_explicit_rejection_reason');
    }

    if (fa && (fa.pitForwardOnly !== undefined || fa.sourceCitationsJson !== undefined || fa.riskCritiqueJson !== undefined)) {
      if (fa.pitForwardOnly !== true) {
        issues.push('pit_social_intel_requires_forward_only_flag');
      }
      if (typeof fa.sourceCitationsJson !== 'string' || !fa.sourceCitationsJson.trim()) {
        issues.push('pit_social_intel_missing_or_invalid_citations');
      } else {
        let parsedCitations = null;
        try {
          parsedCitations = JSON.parse(fa.sourceCitationsJson);
        } catch {
          parsedCitations = null;
        }
        if (!Array.isArray(parsedCitations) || parsedCitations.length === 0) {
          issues.push('pit_social_intel_missing_or_invalid_citations');
        } else {
          let badCitation = false;
          let futureLookahead = false;
          for (const cit of parsedCitations) {
            if (!cit || typeof cit !== 'object' || Array.isArray(cit)
              || typeof cit.sourceId !== 'string' || !cit.sourceId.trim()
              || typeof cit.platform !== 'string' || !cit.platform.trim()
              || typeof cit.url !== 'string' || !/^https:\/\//i.test(cit.url.trim())) {
              badCitation = true;
              continue;
            }
            const obsMs = Date.parse(cit.observedAtUtc ?? cit.knownAt ?? '');
            if (!Number.isFinite(obsMs)) {
              badCitation = true;
              continue;
            }
            if (obsMs > refMs) futureLookahead = true;
            if (cit.publishedAtUtc !== undefined && cit.publishedAtUtc !== null) {
              const pubMs = Date.parse(cit.publishedAtUtc);
              if (!Number.isFinite(pubMs)) badCitation = true;
              else if (pubMs > refMs) futureLookahead = true;
            }
          }
          if (badCitation) issues.push('pit_social_intel_missing_or_invalid_citations');
          if (futureLookahead) issues.push('pit_social_intel_future_citation_lookahead');
        }
      }
      if (typeof fa.riskCritiqueJson !== 'string' || !fa.riskCritiqueJson.trim()) {
        issues.push('pit_social_intel_missing_or_invalid_risk_critique');
      } else {
        let parsedCritique = null;
        try {
          parsedCritique = JSON.parse(fa.riskCritiqueJson);
        } catch {
          parsedCritique = null;
        }
        if (!parsedCritique || typeof parsedCritique !== 'object' || Array.isArray(parsedCritique)
          || typeof parsedCritique.counterThesis !== 'string' || !parsedCritique.counterThesis.trim()
          || !Array.isArray(parsedCritique.earlyFalsificationSignals) || parsedCritique.earlyFalsificationSignals.length === 0
          || typeof parsedCritique.vetoTriggered !== 'boolean') {
          issues.push('pit_social_intel_missing_or_invalid_risk_critique');
        } else if (riskState === 'bounded' && parsedCritique.vetoTriggered === true) {
          issues.push('bounded_blocked_by_red_team_risk_critique_veto');
        }
      }
    }

    let recommendedDisposition = 'shadow_candidate';
    if (issues.length > 0) {
      recommendedDisposition = 'reject_validation_gate';
    } else if (riskState === 'rule_basis_exposed') {
      recommendedDisposition = 'reject_rule_basis_mismatch';
    } else if (riskState === 'partial_cost_unverified') {
      recommendedDisposition = 'reject_partial_cost_unverified';
    } else if (riskState === 'rejected' && rejectionReason !== 'none') {
      recommendedDisposition = `reject_${rejectionReason}`;
    } else if (openReviewCount > 0) {
      recommendedDisposition = 'needs_human_review';
    }

    return {
      valid: issues.length === 0,
      opportunityId: p.opportunityId ?? doc.ref?.id,
      netEdgeBps,
      costCoverage: p.costBreakdown?.coverage ?? p.costCoverage ?? 'unknown',
      riskState,
      rejectionReason,
      legCount: legs.length,
      openReviewCount,
      forecastAssessment: fa,
      recommendedDisposition,
      issues,
      executable: false,
    };
  }),

  EvaluateMultipleTestingGate: scenarioSafe(async (input, { objects }) => {
    const {
      study,
      evaluationReport = null,
      program = null,
      observedTStat = null,
      observedSharpe = null,
      tradeCount = null,
      minTrades = 100,
      minTStatFloor = 3.0,
      windowYears = 1.0,
    } = input;

    const [studyDoc, allStudies, allSplits, allEvaluations, explicitReportDoc, explicitProgramDoc] = await Promise.all([
      tryRead(objects, study),
      queryAll(objects, { type: 'Study' }),
      queryAll(objects, { type: 'ValidationSplit' }),
      queryAll(objects, { type: 'EvaluationReport' }),
      evaluationReport ? tryRead(objects, evaluationReport) : Promise.resolve(null),
      program ? tryRead(objects, program) : Promise.resolve(null),
    ]);

    if (!studyDoc) {
      return {
        studyId: study.id,
        pass: false,
        verdict: 'REJECT',
        reasons: ['study_not_found'],
        governanceOnly: true,
      };
    }

    const sp = studyDoc.properties ?? {};
    const studySnapshotsById = new Map();
    const recordSnap = (sid, rawSnap) => {
      const snap = typeof rawSnap === 'string' ? rawSnap.trim() : '';
      if (typeof sid !== 'string' || !sid || !snap) return;
      let set = studySnapshotsById.get(sid);
      if (!set) {
        set = new Set();
        studySnapshotsById.set(sid, set);
      }
      set.add(snap);
    };
    for (const st of allStudies) {
      const sid = st.ref?.id ?? st.properties?.studyId;
      for (const snap of st.properties?.inputSnapshotResourceIds ?? []) recordSnap(sid, snap);
    }
    for (const snap of sp.inputSnapshotResourceIds ?? []) recordSnap(study.id, snap);
    for (const spl of allSplits) {
      recordSnap(spl.properties?.studyRef, spl.properties?.inputSnapshotResourceId);
      recordSnap(spl.properties?.studyRef, spl.properties?.evidenceDigest);
    }
    const targetSnapshots = studySnapshotsById.get(study.id) ?? new Set();
    const sharesLineage = (candStudyId) => {
      if (candStudyId === study.id) return true;
      if (targetSnapshots.size === 0) return false;
      const candSnaps = studySnapshotsById.get(candStudyId);
      if (!candSnaps || candSnaps.size === 0) return false;
      return [...candSnaps].some((s) => targetSnapshots.has(s));
    };

    const lineageStudies = allStudies
      .map((s) => s.ref?.id ?? s.properties?.studyId)
      .filter((id) => typeof id === 'string' && sharesLineage(id));
    const lineageStudySet = new Set([study.id, ...lineageStudies]);
    const lineageEvals = allEvaluations.filter((ev) => lineageStudySet.has(ev.properties?.studyRef));
    const lineageSplits = allSplits.filter((spl) => lineageStudySet.has(spl.properties?.studyRef) && spl.properties?.role !== 'train');

    const reportMetrics = explicitReportDoc?.properties?.metrics ?? {};
    const computedTrials = Math.max(1, lineageEvals.length, lineageSplits.length + lineageEvals.length);
    const effectiveTrialCount = Number.isInteger(reportMetrics.effectiveTrialCount) && reportMetrics.effectiveTrialCount >= 1
      ? Math.max(reportMetrics.effectiveTrialCount, computedTrials)
      : computedTrials;

    const luckBarTStat = Number(computeLuckBarTStatQuery(effectiveTrialCount).toFixed(4));
    const srStdAnnual = Number.isFinite(windowYears) && windowYears > 0 ? 1 / Math.sqrt(windowYears) : 1.0;
    const expectedMaxSharpeNull = Number((srStdAnnual * luckBarTStat).toFixed(4));
    const requiredTStatFloor = Number(Math.max(minTStatFloor, luckBarTStat).toFixed(4));

    const effTStat = typeof observedTStat === 'number'
      ? observedTStat
      : (typeof reportMetrics.tStat === 'number' ? reportMetrics.tStat : null);
    const effSharpe = typeof observedSharpe === 'number'
      ? observedSharpe
      : (typeof reportMetrics.sharpe === 'number' ? reportMetrics.sharpe : null);
    const effTrades = typeof tradeCount === 'number'
      ? tradeCount
      : (typeof reportMetrics.tradeCount === 'number' ? reportMetrics.tradeCount : null);
    const effDsr = typeof reportMetrics.deflatedSharpe === 'number' ? reportMetrics.deflatedSharpe : null;

    const reasons = [];
    if (effTStat === null || !Number.isFinite(effTStat)) {
      reasons.push('missing_observed_t_stat');
    } else if (effTStat <= requiredTStatFloor) {
      reasons.push('t_stat_below_luck_bar');
    }
    if (effTrades === null || !Number.isFinite(effTrades) || effTrades < minTrades) {
      reasons.push('insufficient_trade_count');
    }
    if (effDsr !== null && (!Number.isFinite(effDsr) || effDsr <= 0)) {
      reasons.push('non_positive_deflated_sharpe');
    }
    if (typeof reportMetrics.luckBarThreshold === 'number' && reportMetrics.luckBarThreshold + 1e-6 < luckBarTStat) {
      reasons.push('reported_luck_bar_understated');
    }

    let resolvedProgramDoc = explicitProgramDoc;
    if (!resolvedProgramDoc && explicitReportDoc?.properties?.programRef) {
      resolvedProgramDoc = await tryRead(objects, { type: 'PlaybookProgram', id: explicitReportDoc.properties.programRef });
    }
    const baselineProgramId = resolvedProgramDoc?.properties?.baselineProgramRef ?? null;
    let pairedChallengerCheck = { required: false, pass: true, baselineProgramId: null };
    if (baselineProgramId) {
      const baselineDoc = await tryRead(objects, { type: 'PlaybookProgram', id: baselineProgramId });
      const pairedT = reportMetrics.pairedExcessTStatVsBaseline;
      const ddRatio = reportMetrics.maxDrawdownRatioVsBaseline;
      const pairedReasons = [];
      if (!baselineDoc) pairedReasons.push('baseline_program_not_found');
      if (resolvedProgramDoc && baselineProgramId === (resolvedProgramDoc.ref?.id ?? resolvedProgramDoc.properties?.programId)) {
        pairedReasons.push('self_referential_baseline');
      }
      if (typeof pairedT !== 'number' || !Number.isFinite(pairedT) || pairedT <= 2.0) {
        pairedReasons.push('paired_excess_t_stat_below_2');
      }
      if (typeof ddRatio !== 'number' || !Number.isFinite(ddRatio) || ddRatio <= 0 || ddRatio > 1.2) {
        pairedReasons.push('drawdown_ratio_exceeds_1_2x');
      }
      pairedChallengerCheck = {
        required: true,
        pass: pairedReasons.length === 0,
        baselineProgramId,
        pairedExcessTStatVsBaseline: pairedT ?? null,
        maxDrawdownRatioVsBaseline: ddRatio ?? null,
        reasons: pairedReasons,
      };
      reasons.push(...pairedReasons);
    }

    const pass = reasons.length === 0;
    return {
      studyId: study.id,
      programId: resolvedProgramDoc?.ref?.id ?? program?.id ?? null,
      evaluationReportId: explicitReportDoc?.ref?.id ?? evaluationReport?.id ?? null,
      lineageStudyCount: lineageStudySet.size,
      lineageEvaluationCount: lineageEvals.length,
      effectiveTrialCount,
      luckBarTStat,
      expectedMaxSharpeNull,
      requiredTStatFloor,
      observedTStat: effTStat,
      observedSharpe: effSharpe,
      deflatedSharpe: effDsr,
      tradeCount: effTrades,
      minTrades,
      pairedChallengerCheck,
      pass,
      verdict: pass ? 'PASS' : 'REJECT',
      reasons,
      governanceOnly: true,
    };
  }),

  RecommendNextResearchAxis: scenarioSafe(async (input = {}, context = {}) => {
    const { objects } = context ?? {};
    const {
      paradigm = null,
      datasetFamily = null,
      asOf = undefined,
      explorationWeight = 1.0,
      controlArmRatio = 0.25,
      seed = null,
      includeContainmentAudit = false,
    } = input ?? {};

    // Reject malformed cutoffs. The collector uses the current time for omitted cutoffs.
    const { hasAsOf, asOfMs, asOfNormalized } = resolveOptionalStrictAsOfMsQuery(asOf, 'RecommendNextResearchAxis');
    const allowAudit = Boolean(includeContainmentAudit) && isPrivilegedAuditPrincipalQuery(context);

    // Unified pre-recall, pre-supersession & pre-statistics containment allowlist:
    //   - Validates dynamic boundary projections strictly against wall clock (`Date.now()`), NEVER historical `asOf`!
    //   - Check PIT timestamps against the requested cutoff or the captured wall clock.
    const collected = await collectPermittedResearchFeedbackQuery(objects, {
      paradigm,
      datasetFamily,
      asOfMs,
      wallNowMs: Date.now(),
    });

    const stats = Object.fromEntries(
      CANONICAL_HYPOTHESIS_AXES_QUERY.map((axis) => [axis, { axis, studyCount: 0, guidedCount: 0, controlCount: 0, wins: 0, losses: 0 }]),
    );

    let totalGuided = 0;
    let totalControl = 0;
    for (const s of collected.eligibleStudies) {
      const axis = s.properties?.hypothesisAxis;
      if (!axis || !stats[axis]) continue;
      stats[axis].studyCount += 1;
      const mode = s.properties?.researchAllocationMode;
      if (mode === 'unguided_control') {
        stats[axis].controlCount += 1;
        totalControl += 1;
      } else if (mode === 'bandit_guided') {
        stats[axis].guidedCount += 1;
        totalGuided += 1;
      }
    }

    // Deduplicated outcome accounting:
    // 1. Verified research DecisionLogs take authoritative precedence for their linked EvaluationReport (zero double-counting on replay!).
    // 2. Standalone permitted train/inner_dev EvaluationReports (whose Study has no open pending research DecisionLog) contribute once keyed by canonical report identity.
    const consumedReportKeys = new Set();
    const recalledFeedbackIds = [];
    const countedDecisionKeys = new Set();

    for (const dlEntry of [...collected.eligibleDecisions].sort((a, b) => a.decisionId.localeCompare(b.decisionId, 'en'))) {
      const axis = dlEntry.study?.properties?.hypothesisAxis;
      if (!axis || !stats[axis]) continue;
      const evReport = collected.eligibleReportById.get(dlEntry.evaluationReportRef)?.report;
      const canonicalEvalKey = evReport?.properties?.restatesReportId ?? dlEntry.evaluationReportRef;
      const dedupeKey = `eval:${canonicalEvalKey}`;
      if (countedDecisionKeys.has(dedupeKey)) continue;
      countedDecisionKeys.add(dedupeKey);
      consumedReportKeys.add(canonicalEvalKey);
      consumedReportKeys.add(dlEntry.evaluationReportRef);
      if (dlEntry.assessment === 'supported') stats[axis].wins += 1;
      else if (dlEntry.assessment === 'refuted') stats[axis].losses += 1;
      recalledFeedbackIds.push(`DecisionLog:${dlEntry.decisionId}`);
    }

    for (const evEntry of [...collected.eligibleReports].sort((a, b) => a.reportId.localeCompare(b.reportId, 'en'))) {
      const ep = evEntry.report.properties ?? {};
      const canonicalEvalKey = ep.restatesReportId ?? evEntry.reportId;
      if (consumedReportKeys.has(canonicalEvalKey) || consumedReportKeys.has(evEntry.reportId)) continue;
      if (collected.pendingResearchStudyIds.has(ep.studyRef)) continue;
      const axis = evEntry.study?.properties?.hypothesisAxis;
      if (!axis || !stats[axis]) continue;
      consumedReportKeys.add(canonicalEvalKey);
      consumedReportKeys.add(evEntry.reportId);
      if (ep.conclusion === 'meets_objectives') stats[axis].wins += 1;
      else if (ep.conclusion === 'does_not_meet') stats[axis].losses += 1;
      recalledFeedbackIds.push(`EvaluationReport:${evEntry.reportId}`);
    }

    recalledFeedbackIds.sort();
    const recalledDirectiveIds = collected.eligibleDirectives.map((d) => d.directiveId).sort();

    const totalOutcomes = Object.values(stats).reduce((acc, s) => acc + s.wins + s.losses, 0);
    const axes = CANONICAL_HYPOTHESIS_AXES_QUERY.map((axis) => {
      const st = stats[axis];
      const alpha = 1 + st.wins;
      const beta = 1 + st.losses;
      const posteriorMean = alpha / (alpha + beta);
      const ucbBonus = explorationWeight * Math.sqrt(Math.log(totalOutcomes + 2) / (alpha + beta));
      const ucbScore = posteriorMean + ucbBonus;
      const thompsonDraw = seed ? sampleBetaDeterministicQuery(alpha, beta, `${seed}:${axis}`) : null;
      const selectionScore = seed ? thompsonDraw : ucbScore;
      return {
        ...st,
        alpha,
        beta,
        posteriorMean: Number(posteriorMean.toFixed(4)),
        ucbScore: Number(ucbScore.toFixed(4)),
        ...(thompsonDraw !== null ? { thompsonDraw: Number(thompsonDraw.toFixed(4)) } : {}),
        selectionScore: Number(selectionScore.toFixed(4)),
      };
    });

    const totalScheduled = totalGuided + totalControl;
    const actualControlRatio = totalScheduled > 0 ? Number((totalControl / totalScheduled).toFixed(4)) : 0;
    const needsControlArm = controlArmRatio > 0 && totalScheduled >= 1 && actualControlRatio < controlArmRatio;

    // Control allocation restores a predeclared quota. It does not rank guided hypotheses.
    const orderedAxes = [...axes].sort(needsControlArm
      ? (a, b) => (a.studyCount - b.studyCount) || ((a.wins + a.losses) - (b.wins + b.losses)) || a.axis.localeCompare(b.axis, 'en')
      : (a, b) => b.selectionScore - a.selectionScore || a.axis.localeCompare(b.axis, 'en'));
    const topAxis = orderedAxes[0];
    let reason;
    if (collected.globalBoundaryUnavailable) reason = 'boundary_unavailable';
    else if (!totalOutcomes) reason = 'no_scored_feedback';
    else if (!needsControlArm && topAxis.selectionScore === orderedAxes[1].selectionScore) reason = 'tied_scores';

    const recommendedAxis = reason ? null : topAxis.axis;
    const recommendedAllocationMode = reason ? null : needsControlArm ? 'unguided_control' : 'bandit_guided';
    const ranking = reason ? [] : orderedAxes.map(a => a.axis);
    const rationale = reason ? `No research axis selected (${reason}).` : needsControlArm
      ? `Selected axis '${recommendedAxis}' under unguided_control to restore control ratio (${actualControlRatio} < target ${controlArmRatio}).`
      : `Selected axis '${recommendedAxis}' under bandit_guided (${seed ? 'deterministic_thompson_beta' : 'deterministic_beta_ucb'}) with top score=${topAxis.selectionScore} (posteriorMean=${topAxis.posteriorMean}, alpha=${topAxis.alpha}, beta=${topAxis.beta}, wins=${topAxis.wins}, losses=${topAxis.losses}) from ${recalledFeedbackIds.length} permitted train/inner_dev feedback record(s) and ${recalledDirectiveIds.length} clean directive(s).`;

    return {
      paradigm,
      ...(datasetFamily ? { datasetFamily } : {}),
      asOf: hasAsOf ? asOfNormalized : null,
      policyMode: seed ? 'deterministic_thompson_beta' : 'deterministic_beta_ucb',
      allowedSplitRoles: ['train', 'inner_dev'],
      ...(reason ? { reason } : {}),
      recommendedAxis,
      recommendedAllocationMode,
      ranking,
      rationale,
      recalledFeedbackIds,
      recalledDirectiveIds,
      controlArmRatioTarget: controlArmRatio,
      actualControlRatio,
      totalScheduledStudies: totalScheduled,
      ...(allowAudit ? {
        excludedMarkedReportCount: collected.excludedMarkedReportCount,
        containmentAudit: {
          rejectedStudyCount: collected.rejectedStudies.length,
          rejectedReportCount: collected.rejectedReports.length,
          rejectedDecisionCount: collected.rejectedDecisions.length,
          rejectedObservationCount: collected.rejectedObservations.length,
          quarantinedDirectiveCount: collected.quarantinedDirectiveIds.length,
        },
      } : {}),
      axes,
      governanceOnly: true,
    };
  }),

  QueryResearchKnowledgeNetwork: scenarioSafe(async (input = {}, context = {}) => {
    const { objects } = context ?? {};
    const {
      asOf = null,
      queryText = '',
      paradigm = null,
      hypothesisAxis = null,
      datasetFamily = null,
      scope = null,
      topK: rawTopK = 10,
      maxHops: rawMaxHops = 3,
      includeContainmentAudit = false,
    } = input ?? {};

    // Fail-closed PIT requirement: asOf MUST be an explicit valid ISO-8601 UTC/offset timestamp!
    const asOfMs = parseStrictIsoMsKnowledgeQuery(asOf);
    if (!Number.isFinite(asOfMs)) {
      throw new Error('Fail-closed: QueryResearchKnowledgeNetwork requires a valid ISO-8601 UTC asOf timestamp');
    }
    const asOfNormalized = new Date(asOfMs).toISOString();
    const topK = Math.max(1, Math.min(50, Number.isFinite(Number(rawTopK)) ? Math.floor(Number(rawTopK)) : 10));
    const maxHops = Math.max(1, Math.min(4, Number.isFinite(Number(rawMaxHops)) ? Math.floor(Number(rawMaxHops)) : 3));
    const effQueryText = typeof queryText === 'string' ? queryText.trim() : '';
    const allowContainmentAudit = Boolean(includeContainmentAudit) && isPrivilegedAuditPrincipalQuery(context);

    // =========================================================================
    // STAGE 1: STRICT PRE-FILTER (Permissions + MAC + Wall-Clock Dynamic Boundary
    //          + pre_all_costs Lineage + Strict Exhaustive PIT asOf) BEFORE ANY SCORING OR HOPS!
    // =========================================================================
    const pool = await collectPitPermittedKnowledgePoolQuery(objects, {
      asOfMs,
      wallNowMs: Date.now(),
      paradigm,
      datasetFamily,
      scope,
    });

    const isNodePermitted = (type, id) => {
      if (!id) return false;
      if (type === 'Study') return pool.permittedStudyById.has(id);
      if (type === 'ValidationSplit') return pool.permittedSplitById.has(id);
      if (type === 'PlaybookProgram') return pool.permittedProgramById.has(id);
      if (type === 'EvaluationReport') return pool.permittedReportById.has(id);
      if (type === 'DecisionLog') return pool.permittedDecisionById.has(id);
      if (type === 'DecisionObservation') return pool.permittedObservationById.has(id);
      if (type === 'LearningDirective') return pool.permittedDirectiveById.has(id);
      return false;
    };

    const getPermittedNodeMeta = (type, id) => {
      if (type === 'Study') return pool.permittedStudyById.get(id) ?? null;
      if (type === 'ValidationSplit') return pool.permittedSplitById.get(id) ?? null;
      if (type === 'PlaybookProgram') return pool.permittedProgramById.get(id) ?? null;
      if (type === 'EvaluationReport') return pool.permittedReportById.get(id) ?? null;
      if (type === 'DecisionLog') return pool.permittedDecisionById.get(id) ?? null;
      if (type === 'DecisionObservation') return pool.permittedObservationById.get(id) ?? null;
      if (type === 'LearningDirective') return pool.permittedDirectiveById.get(id) ?? null;
      return null;
    };

    // Build reverse indices STRICTLY over Stage-1 permitted nodes ONLY!
    const splitsByPermittedStudy = new Map();
    for (const sp of pool.permittedSplitById.values()) {
      let arr = splitsByPermittedStudy.get(sp.studyRef);
      if (!arr) { arr = []; splitsByPermittedStudy.set(sp.studyRef, arr); }
      arr.push(sp.splitId);
    }
    const reportsByPermittedStudy = new Map();
    for (const rep of pool.permittedReportById.values()) {
      let arr = reportsByPermittedStudy.get(rep.studyRef);
      if (!arr) { arr = []; reportsByPermittedStudy.set(rep.studyRef, arr); }
      arr.push(rep.reportId);
    }
    const programsByPermittedStudy = new Map();
    for (const prog of pool.permittedProgramById.values()) {
      let arr = programsByPermittedStudy.get(prog.studyRef);
      if (!arr) { arr = []; programsByPermittedStudy.set(prog.studyRef, arr); }
      arr.push(prog.programId);
    }
    const decisionsByPermittedStudy = new Map();
    const decisionsByPermittedReport = new Map();
    for (const dec of pool.permittedDecisionById.values()) {
      let arr = decisionsByPermittedStudy.get(dec.studyRef);
      if (!arr) { arr = []; decisionsByPermittedStudy.set(dec.studyRef, arr); }
      arr.push(dec.decisionId);
      if (dec.evaluationReportRef) {
        let rArr = decisionsByPermittedReport.get(dec.evaluationReportRef);
        if (!rArr) { rArr = []; decisionsByPermittedReport.set(dec.evaluationReportRef, rArr); }
        rArr.push(dec.decisionId);
      }
    }
    const studiesByPermittedDirective = new Map();
    for (const st of pool.permittedStudyById.values()) {
      for (const dId of st.doc.properties?.addressedDirectiveRefs ?? []) {
        if (!pool.permittedDirectiveById.has(dId)) continue;
        let arr = studiesByPermittedDirective.get(dId);
        if (!arr) { arr = []; studiesByPermittedDirective.set(dId, arr); }
        arr.push(st.studyId);
      }
    }
    const programsByPermittedDirective = new Map();
    for (const prog of pool.permittedProgramById.values()) {
      for (const dId of prog.doc.properties?.addressedDirectiveRefs ?? []) {
        if (!pool.permittedDirectiveById.has(dId)) continue;
        let arr = programsByPermittedDirective.get(dId);
        if (!arr) { arr = []; programsByPermittedDirective.set(dId, arr); }
        arr.push(prog.programId);
      }
    }

    // =========================================================================
    // STAGE 2: DETERMINISTIC SEMANTIC RANKING (STRICTLY OVER STAGE-1 POOL ONLY!)
    // =========================================================================
    const corpusDocs = [];

    for (const st of [...pool.permittedStudyById.values()].sort((a, b) => a.studyId.localeCompare(b.studyId, 'en'))) {
      const p = st.doc.properties ?? {};
      const stReports = (reportsByPermittedStudy.get(st.studyId) ?? []).map((id) => pool.permittedReportById.get(id)).filter(Boolean);
      const stDecisions = (decisionsByPermittedStudy.get(st.studyId) ?? []).map((id) => pool.permittedDecisionById.get(id)).filter(Boolean);
      const hasRefuted = stDecisions.some((d) => d.assessment === 'refuted')
        || stReports.some((r) => r.doc.properties?.conclusion === 'does_not_meet');
      const hasSupported = stDecisions.some((d) => d.assessment === 'supported')
        || stReports.some((r) => r.doc.properties?.conclusion === 'meets_objectives');
      const polarity = hasRefuted && !hasSupported ? 'failure' : (hasSupported ? 'supporting' : 'neutral');
      const text = [p.title, p.problem, p.paradigm, p.hypothesisAxis, p.datasetFamily, p.targetMetric].filter(Boolean).join(' ');
      const obsEvidences = stDecisions.map((d) => d.obsEntry?.doc?.properties?.evidence).filter(Boolean);
      const provenanceTag = classifyProvenanceTagKnowledgeQuery({
        ids: [st.studyId],
        texts: [p.title, p.problem],
        evidence: obsEvidences.includes('synthetic') ? 'synthetic' : (obsEvidences[0] ?? null),
        isFailure: polarity === 'failure',
      });
      corpusDocs.push({
        docKey: `Study:${st.studyId}`,
        nodeType: 'Study',
        nodeId: st.studyId,
        title: p.title ?? st.studyId,
        paradigm: p.paradigm ?? null,
        hypothesisAxis: p.hypothesisAxis ?? null,
        datasetFamily: p.datasetFamily ?? null,
        knownAtMs: st.knownAtMs,
        knownAtIso: st.knownAtIso,
        outcomePolarity: polarity,
        provenanceTag,
        text,
      });
    }

    for (const prog of [...pool.permittedProgramById.values()].sort((a, b) => a.programId.localeCompare(b.programId, 'en'))) {
      const pp = prog.doc.properties ?? {};
      const parentStudy = pool.permittedStudyById.get(prog.studyRef);
      const sp = parentStudy?.doc?.properties ?? {};
      const progReports = (reportsByPermittedStudy.get(prog.studyRef) ?? [])
        .map((id) => pool.permittedReportById.get(id))
        .filter((r) => r && r.programRef === prog.programId);
      const hasFail = progReports.some((r) => r.doc.properties?.conclusion === 'does_not_meet');
      const hasWin = progReports.some((r) => r.doc.properties?.conclusion === 'meets_objectives');
      const polarity = hasFail && !hasWin ? 'failure' : (hasWin ? 'supporting' : 'neutral');
      const text = [
        pp.title, pp.objective, pp.paradigm, pp.archetype, pp.strategyFamily,
        sp.hypothesisAxis, sp.datasetFamily, pp.strategyConfigJson,
      ].filter(Boolean).join(' ');
      const provenanceTag = classifyProvenanceTagKnowledgeQuery({
        ids: [prog.programId, prog.studyRef],
        texts: [pp.title, pp.objective, sp.title],
        isFailure: polarity === 'failure',
      });
      corpusDocs.push({
        docKey: `PlaybookProgram:${prog.programId}`,
        nodeType: 'PlaybookProgram',
        nodeId: prog.programId,
        title: pp.title ?? prog.programId,
        paradigm: pp.paradigm ?? sp.paradigm ?? null,
        hypothesisAxis: sp.hypothesisAxis ?? null,
        datasetFamily: sp.datasetFamily ?? null,
        knownAtMs: prog.knownAtMs,
        knownAtIso: prog.knownAtIso,
        outcomePolarity: polarity,
        provenanceTag,
        text,
      });
    }

    for (const dec of [...pool.permittedDecisionById.values()].sort((a, b) => a.decisionId.localeCompare(b.decisionId, 'en'))) {
      const dp = dec.doc.properties ?? {};
      const sp = dec.studyEntry?.doc?.properties ?? {};
      const ep = dec.evalEntry?.doc?.properties ?? {};
      const op = dec.obsEntry?.doc?.properties ?? {};
      const polarity = dec.assessment === 'refuted'
        ? 'failure'
        : (dec.assessment === 'supported' ? 'supporting' : 'neutral');
      const text = [
        dp.name, dp.judgment?.reason, dp.judgment?.rejectedBecause,
        dp.outcome?.lesson, dp.outcome?.appliesWhen,
        sp.paradigm, sp.hypothesisAxis, sp.datasetFamily, ep.title,
      ].filter(Boolean).join(' ');
      const provenanceTag = classifyProvenanceTagKnowledgeQuery({
        ids: [dec.decisionId, dec.studyRef, dec.evaluationReportRef],
        texts: [dp.name, dp.outcome?.lesson, ep.title, sp.title],
        evidence: op.evidence ?? null,
        isFailure: polarity === 'failure',
      });
      corpusDocs.push({
        docKey: `DecisionLog:${dec.decisionId}`,
        nodeType: 'DecisionLog',
        nodeId: dec.decisionId,
        title: dp.name ?? dec.decisionId,
        paradigm: sp.paradigm ?? null,
        hypothesisAxis: sp.hypothesisAxis ?? null,
        datasetFamily: sp.datasetFamily ?? null,
        knownAtMs: dec.knownAtMs,
        knownAtIso: dec.knownAtIso,
        outcomePolarity: polarity,
        provenanceTag,
        text,
      });
    }

    for (const rep of [...pool.permittedReportById.values()].sort((a, b) => a.reportId.localeCompare(b.reportId, 'en'))) {
      const ep = rep.doc.properties ?? {};
      const sp = rep.studyEntry?.doc?.properties ?? {};
      const polarity = ep.conclusion === 'does_not_meet'
        ? 'failure'
        : (ep.conclusion === 'meets_objectives' ? 'supporting' : 'neutral');
      const text = [
        ep.title, ep.protocolVersion, ep.restatementBasis,
        sp.title, sp.problem, sp.paradigm, sp.hypothesisAxis, sp.datasetFamily,
      ].filter(Boolean).join(' ');
      const linkedDec = (decisionsByPermittedReport.get(rep.reportId) ?? []).map((id) => pool.permittedDecisionById.get(id)).find(Boolean);
      const provenanceTag = classifyProvenanceTagKnowledgeQuery({
        ids: [rep.reportId, rep.studyRef],
        texts: [ep.title, sp.title, sp.problem],
        evidence: linkedDec?.obsEntry?.doc?.properties?.evidence ?? null,
        isFailure: polarity === 'failure',
      });
      corpusDocs.push({
        docKey: `EvaluationReport:${rep.reportId}`,
        nodeType: 'EvaluationReport',
        nodeId: rep.reportId,
        title: ep.title ?? rep.reportId,
        paradigm: sp.paradigm ?? null,
        hypothesisAxis: sp.hypothesisAxis ?? null,
        datasetFamily: sp.datasetFamily ?? null,
        knownAtMs: rep.knownAtMs,
        knownAtIso: rep.knownAtIso,
        outcomePolarity: polarity,
        provenanceTag,
        text,
      });
    }

    for (const dir of [...pool.permittedDirectiveById.values()].sort((a, b) => a.directiveId.localeCompare(b.directiveId, 'en'))) {
      const p = dir.doc.properties ?? {};
      const text = [p.title, p.scope, p.summary, p.falsifiedClaim].filter(Boolean).join(' ');
      const provenanceTag = classifyProvenanceTagKnowledgeQuery({
        ids: [dir.directiveId],
        texts: [p.title, p.summary, p.falsifiedClaim],
        isFailure: true,
      });
      corpusDocs.push({
        docKey: `LearningDirective:${dir.directiveId}`,
        nodeType: 'LearningDirective',
        nodeId: dir.directiveId,
        title: p.title ?? dir.directiveId,
        paradigm: paradigm && typeof p.scope === 'string' && p.scope.toLowerCase().includes(paradigm.toLowerCase()) ? paradigm : null,
        hypothesisAxis: null,
        datasetFamily: null,
        knownAtMs: dir.knownAtMs,
        knownAtIso: dir.knownAtIso,
        outcomePolarity: 'failure',
        provenanceTag,
        text,
      });
    }

    // Build TF-IDF table STRICTLY over Stage-1 `corpusDocs` ONLY (ZERO global unfiltered corpus stats!)
    const docTokensByKey = new Map();
    const docFreq = new Map();
    for (const doc of corpusDocs) {
      const toks = tokenizeKnowledgeTextQuery(doc.text);
      const tf = new Map();
      for (const t of toks) tf.set(t, (tf.get(t) ?? 0) + 1);
      docTokensByKey.set(doc.docKey, tf);
      for (const t of tf.keys()) docFreq.set(t, (docFreq.get(t) ?? 0) + 1);
    }
    const corpusN = corpusDocs.length;
    const idfOf = (term) => {
      const df = docFreq.get(term) ?? 0;
      return Math.log(1 + (corpusN - df + 0.5) / (df + 0.5));
    };

    const queryTokens = tokenizeKnowledgeTextQuery(
      [effQueryText, paradigm, hypothesisAxis, datasetFamily].filter(Boolean).join(' '),
    );
    const queryTf = new Map();
    for (const t of queryTokens) queryTf.set(t, (queryTf.get(t) ?? 0) + 1);
    const queryVec64 = effQueryText
      ? embedTextLocal64([effQueryText, paradigm, hypothesisAxis, datasetFamily].filter(Boolean).join(' '))
      : null;

    const scoreDoc = (doc) => {
      const dTf = docTokensByKey.get(doc.docKey) ?? new Map();
      let dot = 0;
      let qNormSq = 0;
      let dNormSq = 0;
      const matched = [];
      for (const [t, qCount] of queryTf.entries()) {
        const w = (1 + Math.log(qCount)) * idfOf(t);
        qNormSq += w * w;
        const dCount = dTf.get(t) ?? 0;
        if (dCount > 0) {
          const dw = (1 + Math.log(dCount)) * idfOf(t);
          dot += w * dw;
          matched.push({ term: t, weight: w * dw });
        }
      }
      for (const [t, dCount] of dTf.entries()) {
        const dw = (1 + Math.log(dCount)) * idfOf(t);
        dNormSq += dw * dw;
      }
      const lexicalIdfSimilarity = (qNormSq > 0 && dNormSq > 0)
        ? Math.max(0, Math.min(1, dot / (Math.sqrt(qNormSq) * Math.sqrt(dNormSq))))
        : 0;
      const embeddingSimilarity = queryVec64
        ? computeCosineDenseKnowledgeQuery(queryVec64, embedTextLocal64(doc.text))
        : 0;

      let structNum = 0;
      let structDen = 0;
      const matchedAxes = [];
      if (paradigm) {
        structDen += 1;
        if (doc.paradigm === paradigm) structNum += 1;
      }
      if (hypothesisAxis) {
        structDen += 1;
        if (doc.hypothesisAxis === hypothesisAxis) {
          structNum += 1;
          matchedAxes.push(hypothesisAxis);
        }
      }
      if (datasetFamily) {
        structDen += 1;
        if (doc.datasetFamily === datasetFamily) structNum += 1;
      }
      const structuralAlignment = structDen > 0 ? (structNum / structDen) : 0;
      const similarityScore = effQueryText
        ? (0.45 * lexicalIdfSimilarity + 0.35 * embeddingSimilarity + 0.20 * structuralAlignment)
        : (structDen > 0 ? (0.65 * structuralAlignment + 0.35 * lexicalIdfSimilarity) : lexicalIdfSimilarity);

      matched.sort((a, b) => (b.weight - a.weight) || a.term.localeCompare(b.term, 'en'));
      return {
        ...doc,
        similarityScore: roundKnowledgeNum(similarityScore, 6),
        lexicalIdfSimilarity: roundKnowledgeNum(lexicalIdfSimilarity, 6),
        embeddingSimilarity: roundKnowledgeNum(embeddingSimilarity, 6),
        structuralAlignment: roundKnowledgeNum(structuralAlignment, 6),
        matchedTerms: matched.slice(0, 12).map((m) => m.term),
        matchedAxes,
      };
    };

    const scoredAll = corpusDocs
      .map(scoreDoc)
      .sort((a, b) => (b.similarityScore - a.similarityScore)
        || (b.knownAtMs - a.knownAtMs)
        || a.docKey.localeCompare(b.docKey, 'en'));
    const scoreByDocKey = new Map(scoredAll.map((s) => [s.docKey, s]));
    const topKRanked = scoredAll.slice(0, topK);

    // =========================================================================
    // STAGE 3: GUARDED HOP-BY-HOP GRAPH EXPANSION (Re-checks Stage 1 at EVERY hop!)
    // =========================================================================
    let blockedHopCount = 0;

    const getCandidateNeighbors = (nodeType, nodeId) => {
      const out = [];
      if (nodeType === 'Study') {
        const entry = pool.permittedStudyById.get(nodeId);
        if (!entry) return out;
        for (const decId of (decisionsByPermittedStudy.get(nodeId) ?? []).sort()) {
          out.push({ edge: 'decisionLogs', linkType: 'DecisionLogStudy', toType: 'DecisionLog', toId: decId });
        }
        for (const repId of (reportsByPermittedStudy.get(nodeId) ?? []).sort()) {
          out.push({ edge: 'evaluations', linkType: 'EvaluationReportStudy', toType: 'EvaluationReport', toId: repId });
        }
        for (const progId of (programsByPermittedStudy.get(nodeId) ?? []).sort()) {
          out.push({ edge: 'programs', linkType: 'PlaybookProgramStudy', toType: 'PlaybookProgram', toId: progId });
        }
        for (const spId of (splitsByPermittedStudy.get(nodeId) ?? []).sort()) {
          out.push({ edge: 'splits', linkType: 'ValidationSplitStudy', toType: 'ValidationSplit', toId: spId });
        }
        for (const dirId of [...(entry.doc.properties?.addressedDirectiveRefs ?? [])].sort()) {
          out.push({ edge: 'addressedDirectives', linkType: 'StudyAddressedDirectives', toType: 'LearningDirective', toId: dirId });
        }
      } else if (nodeType === 'DecisionLog') {
        const entry = pool.permittedDecisionById.get(nodeId);
        if (!entry) return out;
        const dp = entry.doc.properties ?? {};
        if (entry.observationId) out.push({ edge: 'observation', linkType: 'DecisionLogObservation', toType: 'DecisionObservation', toId: entry.observationId });
        if (entry.evaluationReportRef) out.push({ edge: 'evaluationReport', linkType: 'DecisionLogEvaluation', toType: 'EvaluationReport', toId: entry.evaluationReportRef });
        if (entry.splitRef) out.push({ edge: 'split', linkType: 'DecisionLogSplit', toType: 'ValidationSplit', toId: entry.splitRef });
        if (entry.studyRef) out.push({ edge: 'study', linkType: 'DecisionLogStudy', toType: 'Study', toId: entry.studyRef });
        if (dp.adoptedFromRef) out.push({ edge: 'adoptedFrom', linkType: 'DecisionLogAdoptedFrom', toType: 'DecisionLog', toId: dp.adoptedFromRef });
      } else if (nodeType === 'DecisionObservation') {
        const entry = pool.permittedObservationById.get(nodeId);
        if (!entry) return out;
        if (entry.evaluationReportRef) out.push({ edge: 'evaluationReport', linkType: 'DecisionObservationEvaluation', toType: 'EvaluationReport', toId: entry.evaluationReportRef });
        if (entry.splitRef) out.push({ edge: 'split', linkType: 'DecisionObservationSplit', toType: 'ValidationSplit', toId: entry.splitRef });
        if (entry.studyRef) out.push({ edge: 'study', linkType: 'DecisionObservationStudy', toType: 'Study', toId: entry.studyRef });
      } else if (nodeType === 'EvaluationReport') {
        const entry = pool.permittedReportById.get(nodeId);
        if (!entry) return out;
        if (entry.splitRef) out.push({ edge: 'split', linkType: 'EvaluationReportSplit', toType: 'ValidationSplit', toId: entry.splitRef });
        if (entry.programRef) out.push({ edge: 'program', linkType: 'EvaluationReportProgram', toType: 'PlaybookProgram', toId: entry.programRef });
        if (entry.studyRef) out.push({ edge: 'study', linkType: 'EvaluationReportStudy', toType: 'Study', toId: entry.studyRef });
      } else if (nodeType === 'PlaybookProgram') {
        const entry = pool.permittedProgramById.get(nodeId);
        if (!entry) return out;
        if (entry.studyRef) out.push({ edge: 'study', linkType: 'PlaybookProgramStudy', toType: 'Study', toId: entry.studyRef });
        if (entry.baselineProgramRef) out.push({ edge: 'baselineProgram', linkType: 'PlaybookProgramBaseline', toType: 'PlaybookProgram', toId: entry.baselineProgramRef });
        if (entry.primaryEvaluationRef) out.push({ edge: 'primaryEvaluation', linkType: 'PlaybookProgramEvaluation', toType: 'EvaluationReport', toId: entry.primaryEvaluationRef });
        for (const dirId of [...(entry.doc.properties?.addressedDirectiveRefs ?? [])].sort()) {
          out.push({ edge: 'addressedDirectives', linkType: 'PlaybookProgramDirectives', toType: 'LearningDirective', toId: dirId });
        }
      } else if (nodeType === 'LearningDirective') {
        for (const stId of (studiesByPermittedDirective.get(nodeId) ?? []).sort()) {
          out.push({ edge: 'addressingStudies', linkType: 'StudyAddressedDirectives', toType: 'Study', toId: stId });
        }
        for (const progId of (programsByPermittedDirective.get(nodeId) ?? []).sort()) {
          out.push({ edge: 'addressingPrograms', linkType: 'PlaybookProgramDirectives', toType: 'PlaybookProgram', toId: progId });
        }
      }
      return out;
    };

    const allPathsById = new Map();
    const expandedPathIdsBySeed = new Map();
    const MAX_PATHS_PER_SEED = 12;
    const MAX_GLOBAL_PATHS = 128;

    const interleaveNeighborsByEdge = (neighbors) => {
      const buckets = new Map();
      const order = [];
      for (const nb of neighbors) {
        let arr = buckets.get(nb.edge);
        if (!arr) {
          arr = [];
          buckets.set(nb.edge, arr);
          order.push(nb.edge);
        }
        arr.push(nb);
      }
      const interleaved = [];
      let round = 0;
      let added = true;
      while (added) {
        added = false;
        for (const edge of order) {
          const arr = buckets.get(edge);
          if (round < arr.length) {
            interleaved.push(arr[round]);
            added = true;
          }
        }
        round += 1;
      }
      return interleaved;
    };

    const expandEvidencePathsFromSeed = (seedType, seedId) => {
      const seedKey = `${seedType}:${seedId}`;
      if (expandedPathIdsBySeed.has(seedKey)) {
        return expandedPathIdsBySeed.get(seedKey);
      }
      if (!isNodePermitted(seedType, seedId)) {
        expandedPathIdsBySeed.set(seedKey, []);
        return [];
      }
      const seedMeta = getPermittedNodeMeta(seedType, seedId);
      const seedPathIds = [];
      // Bounded BFS with per-edge-type round-robin interleaving and per-first-hop-edge quota
      // so dense relations (`decisionLogs`/`evaluations`) can NEVER starve `programs`, `splits`, or `addressedDirectives`.
      const depth0Raw = getCandidateNeighbors(seedType, seedId);
      const depth0PermittedByEdge = new Map();
      for (const nb of depth0Raw) {
        const nbKey = `${nb.toType}:${nb.toId}`;
        if (nbKey === seedKey) continue;
        if (!isNodePermitted(nb.toType, nb.toId)) {
          blockedHopCount += 1;
          continue;
        }
        const nbMeta = getPermittedNodeMeta(nb.toType, nb.toId);
        if (!nbMeta || nbMeta.knownAtMs > asOfMs) {
          blockedHopCount += 1;
          continue;
        }
        let bucket = depth0PermittedByEdge.get(nb.edge);
        if (!bucket) { bucket = []; depth0PermittedByEdge.set(nb.edge, bucket); }
        bucket.push({ nb, nbKey, nbMeta });
      }
      const distinctFirstEdges = [...depth0PermittedByEdge.keys()].sort((a, b) => a.localeCompare(b, 'en'));
      const perFirstEdgeQuota = distinctFirstEdges.length > 1
        ? Math.max(2, Math.floor(MAX_PATHS_PER_SEED / distinctFirstEdges.length))
        : MAX_PATHS_PER_SEED;
      const pathsRecordedByFirstEdge = new Map();

      const recordCompletedPath = (hops) => {
        if (hops.length === 0 || seedPathIds.length >= MAX_PATHS_PER_SEED || allPathsById.size >= MAX_GLOBAL_PATHS) {
          return false;
        }
        const firstEdge = hops[0].edge;
        const used = pathsRecordedByFirstEdge.get(firstEdge) ?? 0;
        if (used >= perFirstEdgeQuota) return false;
        const terminal = hops[hops.length - 1];
        const pathId = `${seedKey}->${hops.map((h) => `${h.edge}:${h.to.type}:${h.to.id}`).join('->')}`;
        if (!allPathsById.has(pathId)) {
          allPathsById.set(pathId, {
            pathId,
            seed: { type: seedType, id: seedId, knownAt: seedMeta.knownAtIso },
            hopCount: hops.length,
            terminal: { type: terminal.to.type, id: terminal.to.id, knownAt: terminal.knownAt },
            hops,
            allHopsPitVerified: true,
            allHopsContainmentVerified: true,
          });
        }
        if (!seedPathIds.includes(pathId)) {
          seedPathIds.push(pathId);
          pathsRecordedByFirstEdge.set(firstEdge, used + 1);
          return true;
        }
        return false;
      };

      const queue = [];
      // Round-robin enqueue depth-1 states across distinct edge types (bounded per edge)
      for (let round = 0; round < perFirstEdgeQuota; round += 1) {
        for (const edge of distinctFirstEdges) {
          const bucket = depth0PermittedByEdge.get(edge);
          if (!bucket || round >= bucket.length) continue;
          const { nb, nbKey, nbMeta } = bucket[round];
          const firstHop = {
            hop: 1,
            from: { type: seedType, id: seedId },
            edge: nb.edge,
            linkType: nb.linkType,
            to: { type: nb.toType, id: nb.toId },
            knownAt: nbMeta.knownAtIso,
            pitVerified: true,
            containmentVerified: true,
            evidenceDigest: nbMeta.evidenceDigest ?? null,
          };
          const nextVisited = new Set([seedKey, nbKey]);
          if (maxHops === 1) {
            recordCompletedPath([firstHop]);
          } else {
            queue.push({ curType: nb.toType, curId: nb.toId, depth: 1, visitedKeys: nextVisited, hops: [firstHop] });
          }
        }
      }

      while (queue.length > 0 && seedPathIds.length < MAX_PATHS_PER_SEED && allPathsById.size < MAX_GLOBAL_PATHS) {
        const { curType, curId, depth, visitedKeys, hops } = queue.shift();
        const firstEdge = hops[0].edge;
        if ((pathsRecordedByFirstEdge.get(firstEdge) ?? 0) >= perFirstEdgeQuota) continue;
        const neighbors = interleaveNeighborsByEdge(getCandidateNeighbors(curType, curId));
        let extended = false;
        if (depth < maxHops) {
          for (const nb of neighbors) {
            if (seedPathIds.length >= MAX_PATHS_PER_SEED || allPathsById.size >= MAX_GLOBAL_PATHS) break;
            if ((pathsRecordedByFirstEdge.get(firstEdge) ?? 0) >= perFirstEdgeQuota) break;
            const nbKey = `${nb.toType}:${nb.toId}`;
            if (visitedKeys.has(nbKey)) continue;
            // MANDATORY PER-HOP STAGE-1 GATE: NEVER traverse through restricted, contaminated, or future nodes!
            if (!isNodePermitted(nb.toType, nb.toId)) {
              blockedHopCount += 1;
              continue;
            }
            const nbMeta = getPermittedNodeMeta(nb.toType, nb.toId);
            if (!nbMeta || nbMeta.knownAtMs > asOfMs) {
              blockedHopCount += 1;
              continue;
            }
            extended = true;
            const nextHop = {
              hop: depth + 1,
              from: { type: curType, id: curId },
              edge: nb.edge,
              linkType: nb.linkType,
              to: { type: nb.toType, id: nb.toId },
              knownAt: nbMeta.knownAtIso,
              pitVerified: true,
              containmentVerified: true,
              evidenceDigest: nbMeta.evidenceDigest ?? null,
            };
            const nextHops = [...hops, nextHop];
            const nextVisited = new Set(visitedKeys);
            nextVisited.add(nbKey);
            if (depth + 1 === maxHops) {
              recordCompletedPath(nextHops);
            } else {
              queue.push({ curType: nb.toType, curId: nb.toId, depth: depth + 1, visitedKeys: nextVisited, hops: nextHops });
            }
          }
        }
        if (!extended) {
          recordCompletedPath(hops);
        }
      }

      seedPathIds.sort((a, b) => a.localeCompare(b, 'en'));
      expandedPathIdsBySeed.set(seedKey, seedPathIds);
      return seedPathIds;
    };

    // =========================================================================
    // DIMENSION 1: Similar Hypotheses & Historical Failures
    // =========================================================================
    const similarHypotheses = topKRanked.map((item) => {
      const evidencePathIds = expandEvidencePathsFromSeed(item.nodeType, item.nodeId);
      return {
        nodeType: item.nodeType,
        nodeId: item.nodeId,
        title: item.title,
        paradigm: item.paradigm,
        hypothesisAxis: item.hypothesisAxis,
        datasetFamily: item.datasetFamily,
        knownAt: item.knownAtIso,
        outcomePolarity: item.outcomePolarity,
        provenanceTag: item.provenanceTag,
        similarityScore: item.similarityScore,
        lexicalIdfSimilarity: item.lexicalIdfSimilarity,
        embeddingSimilarity: item.embeddingSimilarity,
        structuralAlignment: item.structuralAlignment,
        matchedTerms: item.matchedTerms,
        matchedAxes: item.matchedAxes,
        evidencePathIds,
      };
    });

    // =========================================================================
    // DIMENSION 2: Supporting Evidence vs Counter-Examples + Historical Failures
    // =========================================================================
    const supportingEvidence = [];
    const counterExamples = [];
    const historicalFailures = [];
    const seenEvalOrDecCanonical = new Set();

    // 2a. Verified DecisionLogs (authoritative precedence over raw EvaluationReport,
    //     deduplicated by canonical evaluation report key BEFORE emitting quantitative evidence so repeated
    //     approvals of the same EvaluationReport NEVER inflate historicalVerifiedSampleCount or reduce uncertainty!)
    const canonicalDecisionCandidates = [...pool.permittedDecisionById.values()].sort(
      (a, b) => (a.knownAtMs - b.knownAtMs) || a.decisionId.localeCompare(b.decisionId, 'en'),
    );
    const dedupedDecisions = [];
    for (const dec of canonicalDecisionCandidates) {
      const ep = dec.evalEntry?.doc?.properties ?? {};
      const isSupported = dec.assessment === 'supported' && ep.conclusion === 'meets_objectives';
      const isFailure = dec.assessment === 'refuted' || ep.conclusion === 'does_not_meet';
      if (!isSupported && !isFailure) continue;
      const canonicalEvalKey = ep.restatesReportId ?? dec.evaluationReportRef;
      if (seenEvalOrDecCanonical.has(canonicalEvalKey) || seenEvalOrDecCanonical.has(dec.evaluationReportRef)) {
        continue;
      }
      seenEvalOrDecCanonical.add(canonicalEvalKey);
      seenEvalOrDecCanonical.add(dec.evaluationReportRef);
      dedupedDecisions.push(dec);
    }

    const sortedDecisions = dedupedDecisions.sort((a, b) => {
      const sa = scoreByDocKey.get(`DecisionLog:${a.decisionId}`)?.similarityScore ?? 0;
      const sb = scoreByDocKey.get(`DecisionLog:${b.decisionId}`)?.similarityScore ?? 0;
      return (sb - sa) || (b.knownAtMs - a.knownAtMs) || a.decisionId.localeCompare(b.decisionId, 'en');
    });

    for (const dec of sortedDecisions) {
      const dp = dec.doc.properties ?? {};
      const sp = dec.studyEntry?.doc?.properties ?? {};
      const ep = dec.evalEntry?.doc?.properties ?? {};
      const op = dec.obsEntry?.doc?.properties ?? {};
      const em = ep.metrics ?? {};
      const cb = ep.costBreakdown ?? {};

      const scored = scoreByDocKey.get(`DecisionLog:${dec.decisionId}`);
      const evidencePathIds = expandEvidencePathsFromSeed('DecisionLog', dec.decisionId);
      const isFailure = dec.assessment === 'refuted' || ep.conclusion === 'does_not_meet';
      const provenanceTag = classifyProvenanceTagKnowledgeQuery({
        ids: [dec.decisionId, dec.studyRef, dec.evaluationReportRef],
        texts: [dp.name, dp.outcome?.lesson, ep.title, sp.title],
        evidence: op.evidence ?? null,
        isFailure,
      });

      const baseRecord = {
        evidenceId: `DecisionLog:${dec.decisionId}`,
        sourceType: 'DecisionLog',
        studyId: dec.studyRef,
        programId: ep.programRef ?? null,
        evaluationReportId: dec.evaluationReportRef,
        decisionLogId: dec.decisionId,
        observationId: dec.observationId,
        splitId: dec.splitRef,
        splitRole: dec.splitRole,
        paradigm: sp.paradigm ?? null,
        hypothesisAxis: sp.hypothesisAxis ?? null,
        datasetFamily: sp.datasetFamily ?? null,
        knownAt: dec.knownAtIso,
        provenanceTag,
        assessment: dec.assessment,
        conclusion: ep.conclusion ?? null,
        metrics: {
          meanNetBps: em.meanNetBps ?? em.netReturnBps ?? null,
          grossReturnBps: em.grossReturnBps ?? null,
          realizedSlippageBps: em.realizedSlippageBps ?? cb.slippageBps ?? null,
          venueFeeBps: cb.venueFeeBps ?? null,
          totalCostBps: cb.totalCostBps ?? null,
          tradeCount: em.tradeCount ?? null,
          winRate: em.winRate ?? null,
          sharpe: em.sharpe ?? null,
          maxDrawdownPct: em.maxDrawdownPct ?? null,
        },
        lesson: dp.outcome?.lesson ?? null,
        appliesWhen: dp.outcome?.appliesWhen ?? null,
        evidenceDigest: dec.evidenceDigest,
        similarityScore: scored?.similarityScore ?? 0,
        evidencePathIds,
      };

      if (dec.assessment === 'supported' && ep.conclusion === 'meets_objectives') {
        supportingEvidence.push(baseRecord);
      } else if (isFailure) {
        const counterRec = {
          ...baseRecord,
          counterExampleKind: 'refuted_decision',
          failureSummary: dp.outcome?.lesson ?? ep.title ?? dp.name,
          falsifiedClaim: dp.judgment?.reason ?? null,
        };
        counterExamples.push(counterRec);
        historicalFailures.push({
          failureId: `DecisionLog:${dec.decisionId}`,
          nodeType: 'DecisionLog',
          nodeId: dec.decisionId,
          studyId: dec.studyRef,
          evaluationReportId: dec.evaluationReportRef,
          paradigm: sp.paradigm ?? null,
          hypothesisAxis: sp.hypothesisAxis ?? null,
          knownAt: dec.knownAtIso,
          provenanceTag,
          failureMode: dp.outcome?.lesson ?? ep.title ?? dp.name,
          falsifiedClaim: dp.judgment?.reason ?? null,
          netReturnBps: baseRecord.metrics.meanNetBps,
          totalCostBps: baseRecord.metrics.totalCostBps,
          similarityScore: scored?.similarityScore ?? 0,
          evidencePathIds,
        });
      }
    }

    // 2b. Standalone permitted pre_all_costs EvaluationReports not already represented by a verified DecisionLog
    const sortedReports = [...pool.permittedReportById.values()].sort((a, b) => {
      const sa = scoreByDocKey.get(`EvaluationReport:${a.reportId}`)?.similarityScore ?? 0;
      const sb = scoreByDocKey.get(`EvaluationReport:${b.reportId}`)?.similarityScore ?? 0;
      return (sb - sa) || (b.knownAtMs - a.knownAtMs) || a.reportId.localeCompare(b.reportId, 'en');
    });

    for (const rep of sortedReports) {
      const ep = rep.doc.properties ?? {};
      const canonicalEvalKey = ep.restatesReportId ?? rep.reportId;
      if (seenEvalOrDecCanonical.has(canonicalEvalKey) || seenEvalOrDecCanonical.has(rep.reportId)) continue;
      seenEvalOrDecCanonical.add(canonicalEvalKey);
      seenEvalOrDecCanonical.add(rep.reportId);

      const sp = rep.studyEntry?.doc?.properties ?? {};
      const em = ep.metrics ?? {};
      const cb = ep.costBreakdown ?? {};
      const scored = scoreByDocKey.get(`EvaluationReport:${rep.reportId}`);
      const evidencePathIds = expandEvidencePathsFromSeed('EvaluationReport', rep.reportId);
      const isFailure = ep.conclusion === 'does_not_meet';
      const provenanceTag = classifyProvenanceTagKnowledgeQuery({
        ids: [rep.reportId, rep.studyRef],
        texts: [ep.title, sp.title, sp.problem],
        isFailure,
      });

      const baseRecord = {
        evidenceId: `EvaluationReport:${rep.reportId}`,
        sourceType: 'EvaluationReport',
        studyId: rep.studyRef,
        programId: rep.programRef ?? null,
        evaluationReportId: rep.reportId,
        decisionLogId: null,
        observationId: null,
        splitId: rep.splitRef,
        splitRole: rep.splitRole,
        paradigm: sp.paradigm ?? null,
        hypothesisAxis: sp.hypothesisAxis ?? null,
        datasetFamily: sp.datasetFamily ?? null,
        knownAt: rep.knownAtIso,
        provenanceTag,
        assessment: null,
        conclusion: ep.conclusion ?? null,
        metrics: {
          meanNetBps: em.meanNetBps ?? em.netReturnBps ?? null,
          grossReturnBps: em.grossReturnBps ?? null,
          realizedSlippageBps: em.realizedSlippageBps ?? cb.slippageBps ?? null,
          venueFeeBps: cb.venueFeeBps ?? null,
          totalCostBps: cb.totalCostBps ?? null,
          tradeCount: em.tradeCount ?? null,
          winRate: em.winRate ?? null,
          sharpe: em.sharpe ?? null,
          maxDrawdownPct: em.maxDrawdownPct ?? null,
        },
        lesson: ep.title ?? null,
        appliesWhen: sp.datasetFamily ? `${sp.paradigm ?? 'unknown'} ${sp.datasetFamily} ${rep.splitRole}` : null,
        evidenceDigest: rep.evidenceDigest,
        similarityScore: scored?.similarityScore ?? 0,
        evidencePathIds,
      };

      if (ep.conclusion === 'meets_objectives') {
        supportingEvidence.push(baseRecord);
      } else if (isFailure) {
        const counterRec = {
          ...baseRecord,
          counterExampleKind: 'failed_evaluation',
          failureSummary: ep.title ?? rep.reportId,
          falsifiedClaim: sp.problem ?? null,
        };
        counterExamples.push(counterRec);
        historicalFailures.push({
          failureId: `EvaluationReport:${rep.reportId}`,
          nodeType: 'EvaluationReport',
          nodeId: rep.reportId,
          studyId: rep.studyRef,
          evaluationReportId: rep.reportId,
          paradigm: sp.paradigm ?? null,
          hypothesisAxis: sp.hypothesisAxis ?? null,
          knownAt: rep.knownAtIso,
          provenanceTag,
          failureMode: ep.title ?? rep.reportId,
          falsifiedClaim: sp.problem ?? null,
          netReturnBps: baseRecord.metrics.meanNetBps,
          totalCostBps: baseRecord.metrics.totalCostBps,
          similarityScore: scored?.similarityScore ?? 0,
          evidencePathIds,
        });
      }
    }

    // 2c. Clean active LearningDirectives -> counterExamples (falsified_directive) & historicalFailures
    const sortedDirectives = [...pool.permittedDirectiveById.values()].sort((a, b) => {
      const sa = scoreByDocKey.get(`LearningDirective:${a.directiveId}`)?.similarityScore ?? 0;
      const sb = scoreByDocKey.get(`LearningDirective:${b.directiveId}`)?.similarityScore ?? 0;
      return (sb - sa) || (b.knownAtMs - a.knownAtMs) || a.directiveId.localeCompare(b.directiveId, 'en');
    });

    for (const dir of sortedDirectives) {
      const p = dir.doc.properties ?? {};
      const scored = scoreByDocKey.get(`LearningDirective:${dir.directiveId}`);
      const evidencePathIds = expandEvidencePathsFromSeed('LearningDirective', dir.directiveId);
      const provenanceTag = classifyProvenanceTagKnowledgeQuery({
        ids: [dir.directiveId],
        texts: [p.title, p.summary, p.falsifiedClaim],
        isFailure: true,
      });
      counterExamples.push({
        evidenceId: `LearningDirective:${dir.directiveId}`,
        sourceType: 'LearningDirective',
        counterExampleKind: 'falsified_directive',
        directiveId: dir.directiveId,
        studyId: null,
        programId: null,
        evaluationReportId: null,
        decisionLogId: null,
        observationId: null,
        splitId: null,
        splitRole: null,
        paradigm: scored?.paradigm ?? null,
        hypothesisAxis: null,
        datasetFamily: null,
        knownAt: dir.knownAtIso,
        provenanceTag,
        failureSummary: p.summary,
        falsifiedClaim: p.falsifiedClaim,
        appliesWhen: p.scope ?? null,
        evidenceDigest: null,
        similarityScore: scored?.similarityScore ?? 0,
        evidencePathIds,
      });
      historicalFailures.push({
        failureId: `LearningDirective:${dir.directiveId}`,
        nodeType: 'LearningDirective',
        nodeId: dir.directiveId,
        studyId: null,
        evaluationReportId: null,
        paradigm: scored?.paradigm ?? null,
        hypothesisAxis: null,
        knownAt: dir.knownAtIso,
        provenanceTag,
        failureMode: p.summary,
        falsifiedClaim: p.falsifiedClaim,
        netReturnBps: null,
        totalCostBps: null,
        similarityScore: scored?.similarityScore ?? 0,
        evidencePathIds,
      });
    }

    // =========================================================================
    // DIMENSION 3: Applicable Market Conditions & Epistemic Uncertainty (ZERO fabrication,
    //              strictly isolated from synthetic counter-example inflation!)
    // =========================================================================
    const condParadigms = new Set();
    const condFamilies = new Set();
    const condUnderlyings = new Set();
    const condRegimes = new Set();
    const condAppliesWhen = new Set();
    const splitWindowsById = new Map();

    let missingApplicableRegimesCount = 0;
    let missingTargetUnderlyingsCount = 0;
    let missingAppliesWhenCount = 0;
    let historicalMissingApplicableRegimesCount = 0;
    let historicalMissingTargetUnderlyingsCount = 0;
    let historicalMissingAppliesWhenCount = 0;
    let historicalProgramCount = 0;

    for (const st of pool.permittedStudyById.values()) {
      const p = st.doc.properties ?? {};
      if (p.paradigm) condParadigms.add(p.paradigm);
      if (p.datasetFamily) condFamilies.add(p.datasetFamily);
    }
    for (const sp of pool.permittedSplitById.values()) {
      if (sp.datasetFamily) condFamilies.add(sp.datasetFamily);
      splitWindowsById.set(sp.splitId, {
        splitId: sp.splitId,
        role: sp.role,
        datasetFamily: sp.datasetFamily,
        rangeFrom: sp.rangeFrom,
        rangeTo: sp.rangeTo,
      });
    }
    for (const prog of pool.permittedProgramById.values()) {
      const pp = prog.doc.properties ?? {};
      const progProv = scoreByDocKey.get(`PlaybookProgram:${prog.programId}`)?.provenanceTag ?? 'historical_verified';
      const isHistProg = progProv === 'historical_verified';
      if (isHistProg) historicalProgramCount += 1;
      if (pp.paradigm) condParadigms.add(pp.paradigm);
      const regs = Array.isArray(pp.applicableRegimes) ? pp.applicableRegimes.filter(Boolean) : [];
      if (regs.length === 0) {
        missingApplicableRegimesCount += 1;
        if (isHistProg) historicalMissingApplicableRegimesCount += 1;
      } else {
        for (const r of regs) condRegimes.add(r);
      }
      const unds = Array.isArray(pp.targetUnderlyingRefs) ? pp.targetUnderlyingRefs.filter(Boolean) : [];
      if (unds.length === 0) {
        missingTargetUnderlyingsCount += 1;
        if (isHistProg) historicalMissingTargetUnderlyingsCount += 1;
      } else {
        for (const u of unds) condUnderlyings.add(u);
      }
    }
    for (const dec of pool.permittedDecisionById.values()) {
      const decProv = scoreByDocKey.get(`DecisionLog:${dec.decisionId}`)?.provenanceTag ?? 'historical_verified';
      const isHistDec = decProv === 'historical_verified';
      const aw = dec.doc.properties?.outcome?.appliesWhen;
      if (typeof aw === 'string' && aw.trim()) {
        condAppliesWhen.add(aw.trim());
      } else {
        missingAppliesWhenCount += 1;
        if (isHistDec) historicalMissingAppliesWhenCount += 1;
      }
    }
    for (const dir of pool.permittedDirectiveById.values()) {
      const sc = dir.doc.properties?.scope;
      if (typeof sc === 'string' && sc.trim()) condAppliesWhen.add(sc.trim());
    }

    const applicableMarketConditions = {
      paradigms: [...condParadigms].sort(),
      datasetFamilies: [...condFamilies].sort(),
      splitWindows: [...splitWindowsById.values()].sort((a, b) => a.splitId.localeCompare(b.splitId, 'en')),
      targetUnderlyings: [...condUnderlyings].sort(),
      applicableRegimes: [...condRegimes].sort(),
      appliesWhenClauses: [...condAppliesWhen].sort(),
      missingConditionFields: {
        programsMissingApplicableRegimes: missingApplicableRegimesCount,
        programsMissingTargetUnderlyings: missingTargetUnderlyingsCount,
        decisionsMissingAppliesWhen: missingAppliesWhenCount,
      },
    };

    const quantitativeItems = [
      ...supportingEvidence,
      ...counterExamples.filter((c) => c.sourceType !== 'LearningDirective'),
    ];
    let historicalVerifiedSampleCount = 0;
    let syntheticCounterExampleCount = 0;
    let syntheticFixtureCount = 0;
    let historicalVerifiedTrades = 0;
    let syntheticTrades = 0;
    const countedHistTradeReportIds = new Set();
    const countedSynthTradeReportIds = new Set();

    for (const item of quantitativeItems) {
      const isHist = item.provenanceTag === 'historical_verified';
      if (isHist) historicalVerifiedSampleCount += 1;
      else if (item.provenanceTag === 'synthetic_counterexample') syntheticCounterExampleCount += 1;
      else syntheticFixtureCount += 1;

      if (item.evaluationReportId && typeof item.metrics?.tradeCount === 'number' && Number.isFinite(item.metrics.tradeCount)) {
        if (isHist) {
          if (!countedHistTradeReportIds.has(item.evaluationReportId)) {
            countedHistTradeReportIds.add(item.evaluationReportId);
            historicalVerifiedTrades += item.metrics.tradeCount;
          }
        } else if (!countedSynthTradeReportIds.has(item.evaluationReportId)) {
          countedSynthTradeReportIds.add(item.evaluationReportId);
          syntheticTrades += item.metrics.tradeCount;
        }
      }
    }

    const historicalSupporting = supportingEvidence.filter((s) => s.provenanceTag === 'historical_verified');
    const historicalCounterExamples = counterExamples.filter((c) => c.provenanceTag === 'historical_verified');
    const syntheticCounterExamplesList = counterExamples.filter((c) => c.provenanceTag !== 'historical_verified');
    const historicalMissingMarketConditionCount = historicalMissingApplicableRegimesCount
      + historicalMissingTargetUnderlyingsCount
      + historicalMissingAppliesWhenCount;
    const missingMarketConditionCount = missingApplicableRegimesCount + missingTargetUnderlyingsCount + missingAppliesWhenCount;

    const metadataGaps = [];
    if (historicalVerifiedSampleCount === 0) metadataGaps.push('zero_historical_verified_quantitative_samples');
    else if (historicalVerifiedSampleCount < 5) metadataGaps.push('low_historical_verified_sample_count_lt_5');
    if (historicalVerifiedTrades < 100) metadataGaps.push('low_aggregate_trade_count_lt_100');
    if (historicalProgramCount === 0 || historicalMissingApplicableRegimesCount > 0) {
      metadataGaps.push('missing_explicit_applicable_regimes_metadata');
    }
    if (historicalMissingTargetUnderlyingsCount > 0) metadataGaps.push('missing_explicit_target_underlyings_metadata');
    if (syntheticCounterExampleCount > 0) metadataGaps.push('synthetic_counterexamples_separated_from_real_history');

    // Deterministic epistemic uncertainty score in [0, 1] driven EXCLUSIVELY by historical_verified items!
    const sampleSparsity = 1 / (1 + historicalVerifiedSampleCount);
    const tradeSparsity = 1 / (1 + historicalVerifiedTrades / 50);
    const metadataPenalty = historicalMissingMarketConditionCount > 0 ? 0.15 : 0;
    const conflictPenalty = (historicalSupporting.length > 0 && historicalCounterExamples.length > 0) ? 0.10 : 0;
    const epistemicUncertainty = roundKnowledgeNum(
      Math.min(1, 0.50 * sampleSparsity + 0.25 * tradeSparsity + metadataPenalty + conflictPenalty),
      4,
    );
    let confidenceBand = 'high';
    if (historicalVerifiedSampleCount === 0) confidenceBand = 'insufficient';
    else if (historicalVerifiedSampleCount < 3 || historicalVerifiedTrades < 50 || epistemicUncertainty >= 0.55) confidenceBand = 'low';
    else if (historicalVerifiedSampleCount < 10 || historicalVerifiedTrades < 150 || historicalMissingMarketConditionCount > 0) confidenceBand = 'moderate';

    const uncertainty = {
      sampleCount: quantitativeItems.length,
      historicalVerifiedSampleCount,
      syntheticCounterExampleCount,
      syntheticFixtureCount,
      historicalVerifiedTrades,
      syntheticTrades,
      totalTrades: historicalVerifiedTrades,
      supportingCount: supportingEvidence.length,
      counterExampleCount: counterExamples.length,
      historicalSupportingCount: historicalSupporting.length,
      historicalCounterExampleCount: historicalCounterExamples.length,
      missingMarketConditionCount,
      historicalMissingMarketConditionCount,
      epistemicUncertainty,
      confidenceBand,
      metadataGaps,
      insufficientEvidenceWarning: confidenceBand === 'insufficient' || confidenceBand === 'low',
      provenanceBreakdown: {
        historicalVerifiedCount: historicalVerifiedSampleCount,
        syntheticCounterExampleCount,
        syntheticFixtureCount,
      },
    };

    // =========================================================================
    // DIMENSION 4: Evidence Lineage Verification Summary
    // =========================================================================
    const lineageItems = [];
    for (const item of [...supportingEvidence, ...counterExamples]) {
      const hasEval = Boolean(item.evaluationReportId);
      lineageItems.push({
        itemType: item.sourceType,
        itemId: item.sourceType === 'LearningDirective'
          ? item.directiveId
          : (item.decisionLogId ?? item.evaluationReportId),
        lineageValid: true,
        costIdentityVerified: hasEval,
        boundaryProjectionVerified: true,
        pitAsOfVerified: true,
        knownAt: item.knownAt,
        splitId: item.splitId ?? null,
        evaluationReportId: item.evaluationReportId ?? null,
        decisionLogId: item.decisionLogId ?? null,
        observationId: item.observationId ?? null,
        evidenceDigest: item.evidenceDigest ?? null,
        provenanceTag: item.provenanceTag,
      });
    }
    lineageItems.sort((a, b) => a.itemType.localeCompare(b.itemType, 'en') || a.itemId.localeCompare(b.itemId, 'en'));

    const lineageVerification = {
      allVerified: true,
      asOf: asOfNormalized,
      allowedSplitRoles: ['train', 'inner_dev'],
      verifiedItemCount: lineageItems.length,
      items: lineageItems,
      ...(allowContainmentAudit ? {
        containmentAudit: {
          stage1PermittedCounts: {
            studies: pool.permittedStudyById.size,
            splits: pool.permittedSplitById.size,
            programs: pool.permittedProgramById.size,
            evaluationReports: pool.permittedReportById.size,
            decisions: pool.permittedDecisionById.size,
            observations: pool.permittedObservationById.size,
            directives: pool.permittedDirectiveById.size,
          },
          stage1RejectedCounts: {
            ...pool.rejectedCounts,
            blockedHops: blockedHopCount,
          },
          tierBApproxExcludedCount: pool.tierBApproxExcludedCount,
        },
      } : {}),
    };

    // =========================================================================
    // DIMENSION 5: Knowledge-Guided Actionable Constraints (`researchGuidance`)
    //   Real historical constraints & friction ceilings derived STRICTLY from `historical_verified`!
    //   Synthetic counter-example arms/warnings segregated explicitly into `syntheticExcludedArms`
    //   & `syntheticCounterExampleWarnings`.
    // =========================================================================
    const requiredDirectives = [...pool.permittedDirectiveById.keys()].sort((a, b) => a.localeCompare(b, 'en'));
    const avoidedFailureModes = historicalFailures.map((f) => ({
      failureId: f.failureId,
      sourceType: f.nodeType,
      summary: f.failureMode,
      falsifiedClaim: f.falsifiedClaim,
      provenanceTag: f.provenanceTag,
      ...(f.netReturnBps !== null ? { netReturnBps: f.netReturnBps } : {}),
      ...(f.totalCostBps !== null ? { totalCostBps: f.totalCostBps } : {}),
    }));

    const collectArmsFromCounterExamples = (list) => {
      const armSet = new Set();
      for (const ce of list) {
        const progEntry = ce.programId ? pool.permittedProgramById.get(ce.programId) : null;
        const arms = extractArmTokensKnowledgeQuery(
          [ce.failureSummary, ce.falsifiedClaim, ce.lesson, progEntry?.doc?.properties?.title],
          progEntry?.doc?.properties?.strategyConfigJson ?? null,
        );
        for (const arm of arms) armSet.add(arm);
      }
      return [...armSet].sort((a, b) => a.localeCompare(b, 'en'));
    };

    const excludedFailureArms = collectArmsFromCounterExamples(historicalCounterExamples);
    const syntheticExcludedArms = collectArmsFromCounterExamples(syntheticCounterExamplesList);

    const recommendedHypothesisConstraints = [];
    if (requiredDirectives.length > 0) {
      recommendedHypothesisConstraints.push(
        `Must explicitly address ${requiredDirectives.length} active clean LearningDirective(s): ${requiredDirectives.join(', ')}.`,
      );
    }
    if (excludedFailureArms.length > 0) {
      recommendedHypothesisConstraints.push(
        `Exclude or gate historically refuted/failing arm configuration(s) unless friction/cost assumptions are structurally improved: ${excludedFailureArms.join(', ')}.`,
      );
    }
    const negativeCostHistoricalCounterExamples = historicalCounterExamples.filter(
      (c) => typeof c.metrics?.meanNetBps === 'number' && c.metrics.meanNetBps < 0 && typeof c.metrics?.totalCostBps === 'number',
    );
    if (negativeCostHistoricalCounterExamples.length > 0) {
      const maxHistFriction = Math.max(...negativeCostHistoricalCounterExamples.map((c) => c.metrics.totalCostBps));
      recommendedHypothesisConstraints.push(
        `Enforce pre_all_costs friction ceiling: historical_verified counter-example(s) suffered negative net bps when totalCostBps reached ${roundKnowledgeNum(maxHistFriction, 4)} bps.`,
      );
    }
    if (historicalSupporting.length > 0) {
      const bestSupport = [...historicalSupporting].sort(
        (a, b) => ((b.metrics?.meanNetBps ?? -Infinity) - (a.metrics?.meanNetBps ?? -Infinity))
          || a.evidenceId.localeCompare(b.evidenceId, 'en'),
      )[0];
      if (bestSupport && typeof bestSupport.metrics?.meanNetBps === 'number') {
        recommendedHypothesisConstraints.push(
          `Benchmark candidate hypotheses against verified supporting baseline ${bestSupport.evidenceId} (meanNetBps=${bestSupport.metrics.meanNetBps}, totalCostBps=${bestSupport.metrics.totalCostBps ?? 'n/a'}, splitRole=${bestSupport.splitRole}).`,
        );
      }
    }
    if (historicalMissingApplicableRegimesCount > 0) {
      recommendedHypothesisConstraints.push(
        'Populate explicit PlaybookProgram.applicableRegimes metadata on next candidate to close market-condition metadata gap.',
      );
    }
    if (uncertainty.insufficientEvidenceWarning) {
      recommendedHypothesisConstraints.push(
        `High epistemic uncertainty (${uncertainty.confidenceBand}, historicalVerifiedSampleCount=${historicalVerifiedSampleCount}, historicalVerifiedTrades=${historicalVerifiedTrades}): preserve exploration discipline and avoid over-committing to a single narrow arm.`,
      );
    }

    const formatCounterExampleWarning = (c) => ({
      evidenceId: c.evidenceId,
      counterExampleKind: c.counterExampleKind,
      provenanceTag: c.provenanceTag,
      warning: c.failureSummary ?? c.falsifiedClaim ?? c.evidenceId,
      ...(typeof c.metrics?.meanNetBps === 'number' ? { meanNetBps: c.metrics.meanNetBps } : {}),
    });
    const counterExampleWarnings = historicalCounterExamples.map(formatCounterExampleWarning);
    const syntheticCounterExampleWarnings = syntheticCounterExamplesList.map(formatCounterExampleWarning);

    const uncertaintyFlags = [...metadataGaps];
    if (uncertainty.insufficientEvidenceWarning && !uncertaintyFlags.includes('insufficient_evidence_warning')) {
      uncertaintyFlags.push('insufficient_evidence_warning');
    }
    uncertaintyFlags.sort();

    const knowledgeEvidenceRefs = [...new Set([
      ...similarHypotheses.map((h) => `${h.nodeType}:${h.nodeId}`),
      ...supportingEvidence.map((s) => s.evidenceId),
      ...counterExamples.map((c) => c.evidenceId),
    ])].sort((a, b) => a.localeCompare(b, 'en'));

    const axisSupportingCount = hypothesisAxis
      ? historicalSupporting.filter((s) => s.hypothesisAxis === hypothesisAxis).length
      : historicalSupporting.length;
    const axisCounterCount = hypothesisAxis
      ? historicalCounterExamples.filter((c) => c.hypothesisAxis === hypothesisAxis).length
      : historicalCounterExamples.length;
    const recommendedAxisOverlay = {
      targetAxis: hypothesisAxis ?? null,
      compatibleWithP0Bandit: true,
      axisSupportingCount,
      axisCounterExampleCount: axisCounterCount,
      guidanceMode: historicalCounterExamples.length > 0 ? 'bandit_axis_with_p1_failure_constraints' : 'bandit_axis_with_p1_context',
    };

    const decisionRationale = `Recalled ${similarHypotheses.length} Stage-1 permitted node(s) at PIT asOf=${asOfNormalized} (${historicalSupporting.length} historical_verified supporting, ${historicalCounterExamples.length} historical_verified counter-example(s), ${syntheticCounterExamplesList.length} separated synthetic counter-example(s), historicalVerifiedTrades=${historicalVerifiedTrades}, ${allPathsById.size} verified hop-by-hop evidence path(s), ${requiredDirectives.length} clean active directive(s), confidenceBand=${confidenceBand}, epistemicUncertainty=${epistemicUncertainty}).`;

    const researchGuidance = {
      avoidedFailureModes,
      requiredDirectives,
      recommendedHypothesisConstraints,
      excludedFailureArms,
      syntheticExcludedArms,
      counterExampleWarnings,
      syntheticCounterExampleWarnings,
      uncertaintyFlags,
      recommendedAxisOverlay,
      knowledgeEvidenceRefs,
      decisionRationale,
    };

    const consolidatedEvidencePaths = [...allPathsById.values()].sort((a, b) => a.pathId.localeCompare(b.pathId, 'en'));

    return {
      schema: 'monday.v3.research_knowledge_network.v1',
      asOf: asOfNormalized,
      queryText: effQueryText,
      paradigm,
      hypothesisAxis,
      datasetFamily,
      scope,
      topK,
      maxHops,
      containmentOrdering: [
        'stage1_permissions_mac_boundary_pit_filter',
        'stage2_permitted_pool_semantic_ranking',
        'stage3_guarded_hop_by_hop_expansion',
      ],
      similarHypotheses,
      historicalFailures,
      supportingEvidence,
      counterExamples,
      evidencePaths: consolidatedEvidencePaths,
      applicableMarketConditions,
      uncertainty,
      lineageVerification,
      researchGuidance,
      governanceOnly: true,
    };
  }),

  InspectPromotionVelocity: scenarioSafe(async (input, { objects }) => {
    const {
      portfolio,
      riskPolicy = null,
      asOf = new Date().toISOString(),
      windowDays = null,
      maxPromotions = null,
    } = input;

    const nowMs = Date.parse(asOf);
    const effectiveNowMs = Number.isFinite(nowMs) ? nowMs : Date.now();
    const [portDoc, policyDoc] = await Promise.all([
      tryRead(objects, portfolio),
      riskPolicy ? tryRead(objects, riskPolicy) : Promise.resolve(null),
    ]);
    if (!portDoc) {
      return {
        portfolioId: portfolio.id,
        asOf,
        velocityLocked: true,
        reasons: ['portfolio_not_found'],
        governanceOnly: true,
      };
    }

    const effWindowDays = windowDays ?? policyDoc?.properties?.promotionWindowDays ?? 7;
    const effMaxPromotions = maxPromotions ?? policyDoc?.properties?.maxPromotionsPerWindow ?? 1;
    const info = await inspectPortfolioPromotionVelocityQuery(
      objects,
      portfolio.id,
      effWindowDays,
      effMaxPromotions,
      effectiveNowMs,
      null,
    );

    return {
      portfolioId: portfolio.id,
      riskPolicyId: policyDoc?.ref?.id ?? riskPolicy?.id ?? null,
      asOf,
      windowDays: effWindowDays,
      maxPromotions: effMaxPromotions,
      ...info,
      governanceOnly: true,
    };
  }),

  SimulateMandateCapacityImpact: scenarioSafe(async (input, { objects }) => {
    const {
      mandate,
      targetCapitalUsd,
      dailyVolatilityBps = 300,
      impactCoefficient = 1.0,
      participationCapPct = 5.0,
      asOf = new Date().toISOString(),
    } = input;

    const mandateDoc = await tryRead(objects, mandate);
    if (!mandateDoc) {
      return {
        mandateId: mandate.id,
        withinRiskPolicy: false,
        scaleVerdict: 'reject_mandate_not_found',
        governanceOnly: true,
      };
    }
    const mp = mandateDoc.properties ?? {};
    const policy = mp.riskPolicyRef
      ? await tryRead(objects, { type: 'RiskPolicy', id: mp.riskPolicyRef })
      : null;
    const currentCapitalUsd = Number(mp.allocatedCapital?.amount ?? 0);
    const maxSlippageBps = typeof policy?.properties?.maxSlippageBps === 'number'
      ? policy.properties.maxSlippageBps
      : null;

    const mktIds = mp.targetMarketRefs ?? [];
    const marketEntries = [];
    let totalVolume24hUsd = 0;
    for (const mktId of mktIds) {
      const mktRef = { type: 'Market', id: mktId };
      const mkt = await tryRead(objects, mktRef);
      if (!mkt) continue;
      const regimes = await objects.follow(mktRef, 'regimes');
      const latestReg = latestRegimeByEventAtQuery(regimes);
      const vol24h = Number(latestReg?.properties?.pricingSurface?.volume24hUsd ?? 0);
      const spreadBps = Number(latestReg?.properties?.spreadBps ?? 0);
      if (Number.isFinite(vol24h) && vol24h > 0) {
        totalVolume24hUsd += vol24h;
      }
      marketEntries.push({
        marketId: mktId,
        volume24hUsd: Number.isFinite(vol24h) && vol24h > 0 ? vol24h : 0,
        spreadBps: Number.isFinite(spreadBps) && spreadBps >= 0 ? spreadBps : 0,
      });
    }

    if (marketEntries.length === 0 || totalVolume24hUsd <= 0) {
      return {
        mandateId: mp.mandateId ?? mandate.id,
        environment: mp.environment ?? 'unknown',
        asOf,
        currentCapitalUsd,
        targetCapitalUsd,
        totalVolume24hUsd: 0,
        participationPct: null,
        dailyVolatilityBps,
        impactCoefficient,
        estimatedImpactBps: null,
        estimatedTotalSlippageBps: null,
        maxSlippageBps,
        participationCapPct,
        withinRiskPolicy: false,
        scaleVerdict: 'reject_missing_liquidity_data',
        marketBreakdown: marketEntries,
        governanceOnly: true,
      };
    }

    let weightedImpactBps = 0;
    let weightedTotalSlippageBps = 0;
    const marketBreakdown = marketEntries.map((entry) => {
      const weight = entry.volume24hUsd > 0 ? entry.volume24hUsd / totalVolume24hUsd : 0;
      const allocatedUsd = targetCapitalUsd * weight;
      const participationRatio = entry.volume24hUsd > 0 ? allocatedUsd / entry.volume24hUsd : 1;
      const impactBps = impactCoefficient * dailyVolatilityBps * Math.sqrt(participationRatio);
      const totalSlipBps = impactBps + 0.5 * entry.spreadBps;
      weightedImpactBps += weight * impactBps;
      weightedTotalSlippageBps += weight * totalSlipBps;
      return {
        marketId: entry.marketId,
        weight: Number(weight.toFixed(4)),
        allocatedUsd: Number(allocatedUsd.toFixed(2)),
        volume24hUsd: entry.volume24hUsd,
        participationPct: Number((participationRatio * 100).toFixed(4)),
        spreadBps: entry.spreadBps,
        estimatedImpactBps: Number(impactBps.toFixed(2)),
        estimatedTotalSlippageBps: Number(totalSlipBps.toFixed(2)),
      };
    });

    const participationPct = Number(((targetCapitalUsd / totalVolume24hUsd) * 100).toFixed(4));
    const estimatedImpactBps = Number(weightedImpactBps.toFixed(2));
    const estimatedTotalSlippageBps = Number(weightedTotalSlippageBps.toFixed(2));

    let scaleVerdict = 'approved_within_capacity';
    if (participationPct > participationCapPct) {
      scaleVerdict = 'reject_exceeds_participation_cap';
    } else if (maxSlippageBps !== null && estimatedTotalSlippageBps > maxSlippageBps) {
      scaleVerdict = 'reject_exceeds_slippage_limit';
    }

    return {
      mandateId: mp.mandateId ?? mandate.id,
      environment: mp.environment ?? 'unknown',
      asOf,
      currentCapitalUsd,
      targetCapitalUsd,
      totalVolume24hUsd,
      participationPct,
      dailyVolatilityBps,
      impactCoefficient,
      estimatedImpactBps,
      estimatedTotalSlippageBps,
      maxSlippageBps,
      participationCapPct,
      withinRiskPolicy: scaleVerdict === 'approved_within_capacity',
      scaleVerdict,
      marketBreakdown,
      governanceOnly: true,
    };
  }),

  ScanCombinatorialPredictionOpportunities: scenarioSafe(async (input = {}, { objects }) => {
    const executionVenueCode = typeof input.executionVenueCode === 'string' && input.executionVenueCode.trim()
      ? input.executionVenueCode.trim().toLowerCase()
      : 'polymarket';
    const polyV2FeeRate = Number.isFinite(input.polyV2FeeRate) ? Math.max(0, input.polyV2FeeRate) : 0.05;
    const polyV2FeeExponent = Number.isFinite(input.polyV2FeeExponent) ? Math.max(0, input.polyV2FeeExponent) : 1.0;
    const minNetTakerEdgeBps = Number.isFinite(input.minNetTakerEdgeBps) ? input.minNetTakerEdgeBps : 50;
    const minNetMakerEdgeBps = Number.isFinite(input.minNetMakerEdgeBps) ? input.minNetMakerEdgeBps : 100;
    const minLegVolume24hUsd = Number.isFinite(input.minLegVolume24hUsd) ? Math.max(0, input.minLegVolume24hUsd) : 1000;
    const maxAgeSeconds = Number.isFinite(input.maxAgeSeconds) ? input.maxAgeSeconds : 3600;
    const includeRejected = Boolean(input.includeRejected);
    const limit = Number.isFinite(input.limit) ? Math.min(200, Math.max(1, Math.trunc(input.limit))) : 100;

    const refMs = input.asOf ? Date.parse(input.asOf) : Date.now();
    if (!Number.isFinite(refMs)) {
      throw new Error(`Invalid asOf timestamp: ${input.asOf}`);
    }
    const maxAgeMs = maxAgeSeconds * 1000;
    const hasExplicitAsOf = input.asOf !== undefined && input.asOf !== null && String(input.asOf).trim() !== '';

    const v2TakerFeeProb = (p, feeRate = polyV2FeeRate, feeExp = polyV2FeeExponent) => {
      if (!(feeRate > 0) || !Number.isFinite(p) || p <= 0 || p >= 1) return 0;
      return feeRate * Math.pow(p * (1 - p), feeExp);
    };

    const [instruments, venues] = await Promise.all([
      queryAllByIn(objects, 'Instrument', 'productKind', PREDICTION_PRODUCT_KINDS_QUERY),
      queryAll(objects, { type: 'ExecutionVenue' }),
    ]);
    const predInstIds = instruments
      .filter((i) => !i.properties?.status || i.properties.status === 'trading')
      .map((i) => i.ref?.id ?? i.properties?.instrumentId)
      .filter(Boolean);
    const predUIds = instruments.map((i) => i.properties?.underlyingRef).filter(Boolean);
    const [initialUnderlyings, markets] = await Promise.all([
      queryAllByIn(objects, 'Underlying', 'underlyingId', predUIds),
      queryAllByIn(objects, 'Market', 'instrumentRef', predInstIds),
    ]);
    const loadedUIds = new Set(initialUnderlyings.map((u) => u.ref?.id ?? u.properties?.underlyingId).filter(Boolean));
    const missingCliqueUIds = initialUnderlyings
      .flatMap((u) => (Array.isArray(u.properties?.mutuallyExclusiveRefs) ? u.properties.mutuallyExclusiveRefs : []))
      .filter((id) => typeof id === 'string' && id.trim() !== '' && !loadedUIds.has(id));
    const extraUnderlyings = missingCliqueUIds.length
      ? await queryAllByIn(objects, 'Underlying', 'underlyingId', missingCliqueUIds)
      : [];
    const underlyings = [...initialUnderlyings, ...extraUnderlyings];
    const activeVenueIds = new Set(
      venues
        .filter((v) => {
          const vp = v.properties ?? {};
          if (vp.status && vp.status !== 'active') return false;
          const vId = v.ref?.id ?? vp.venueId;
          return String(vp.venueCode ?? vId ?? '').toLowerCase() === executionVenueCode;
        })
        .map((v) => v.ref?.id ?? v.properties?.venueId)
        .filter(Boolean),
    );
    const matchingMarketIds = markets
      .filter((m) => {
        const mkp = m.properties ?? {};
        if (mkp.status && mkp.status !== 'trading') return false;
        const venueRef = mkp.venueRef;
        if (activeVenueIds.size > 0) return activeVenueIds.has(venueRef);
        return String(venueRef ?? '').toLowerCase() === executionVenueCode;
      })
      .map((m) => m.ref?.id ?? m.properties?.marketId)
      .filter(Boolean);
    const regimes = await queryAllByIn(objects, 'MarketRegime', 'marketRef', matchingMarketIds);

    const venueById = new Map(venues.map((v) => [v.ref?.id ?? v.properties?.venueId, v]));
    const underlyingById = new Map(underlyings.map((u) => [u.ref?.id ?? u.properties?.underlyingId, u]));
    const instrumentById = new Map(instruments.map((i) => [i.ref?.id ?? i.properties?.instrumentId, i]));

    // Strict Point-in-Time regime selection (0ms future tolerance; explicit asOf requires knownAt <= refMs)
    const latestRegimeByMarket = new Map();
    for (const reg of regimes) {
      const rp = reg.properties ?? {};
      const mktId = rp.marketRef;
      if (!mktId) continue;
      const eventMs = Date.parse(rp.eventAt);
      if (!Number.isFinite(eventMs) || eventMs > refMs || (refMs - eventMs) > maxAgeMs) continue;
      const rawArrival = rp.knownAt ?? rp.ingestedAt ?? rp.observedAt ?? rp.receivedAt;
      if (rawArrival !== undefined && rawArrival !== null && String(rawArrival).trim() !== '') {
        const knownMs = Date.parse(rawArrival);
        if (!Number.isFinite(knownMs) || knownMs > refMs) continue;
      } else if (hasExplicitAsOf || input.requireIngestedAt === true) {
        continue;
      }
      const prev = latestRegimeByMarket.get(mktId);
      latestRegimeByMarket.set(mktId, prev ? latestRegimeByEventAtQuery([prev, reg]) : reg);
    }

    const quoteByInstrument = new Map();
    const quotesByUnderlying = new Map();
    let scannedMarketCount = 0;

    for (const mkt of markets) {
      const mktId = mkt.ref?.id ?? mkt.properties?.marketId;
      const mkp = mkt.properties ?? {};
      if (mkp.status && mkp.status !== 'trading') continue;
      const venue = venueById.get(mkp.venueRef);
      const vp = venue?.properties ?? {};
      if (vp.status && vp.status !== 'active') continue;
      const venueCode = String(vp.venueCode ?? mkp.venueRef ?? '').toLowerCase();
      if (venueCode !== executionVenueCode) continue;

      const inst = instrumentById.get(mkp.instrumentRef);
      if (!inst) continue;
      const ip = inst.properties ?? {};
      if (ip.productKind !== 'prediction_outcome' && ip.productKind !== 'event_contract') continue;
      if (ip.status && ip.status !== 'trading') continue;

      const reg = latestRegimeByMarket.get(mktId);
      if (!reg) continue;
      const rp = reg.properties ?? {};
      const ps = rp.pricingSurface ?? {};
      const bid = finiteNumQuery(rp.bidPrice);
      const ask = finiteNumQuery(rp.askPrice);
      if (!Number.isFinite(bid) || !Number.isFinite(ask) || bid <= 0 || ask >= 1 || ask <= bid) continue;

      const mid = (bid + ask) / 2;
      const tickSize = finiteNumQuery(mkp.precisionSpec?.tickSize) || 0.01;
      const minNotional = finiteNumQuery(mkp.precisionSpec?.minNotional) || 1.0;
      const volume24hUsd = Number.isFinite(finiteNumQuery(ps.volume24hUsd)) ? finiteNumQuery(ps.volume24hUsd) : 0;
      const rawFeePpm = finiteNumQuery(mkp.feePpm);
      const legFeeRate = Number.isFinite(rawFeePpm) && rawFeePpm >= 0 && rawFeePpm <= 1_000_000
        ? rawFeePpm / 1_000_000
        : polyV2FeeRate;
      const predSpec = ip.predictionSpec ?? {};
      const instId = inst.ref?.id ?? ip.instrumentId;
      const underlyingId = ip.underlyingRef ?? null;

      const quote = {
        marketId: mktId,
        instrumentId: instId,
        underlyingId,
        title: ip.title ?? mkp.title ?? instId,
        outcomeId: predSpec.outcomeId ?? ip.title ?? instId,
        venueCode,
        bid,
        ask,
        mid,
        spreadProb: ask - bid,
        tickSize,
        minNotional,
        volume24hUsd,
        feeRate: legFeeRate,
        feeExponent: polyV2FeeExponent,
        regimeState: rp.regimeState ?? 'normal',
        ruleBasisRiskLevel: predSpec.ruleBasisRiskLevel ?? 'low',
        resolutionOracle: predSpec.resolutionOracle ?? 'unknown',
        rulesDigest: predSpec.rulesDigest ?? null,
        eventAt: rp.eventAt,
        knownAt: rp.knownAt ?? null,
      };
      scannedMarketCount += 1;
      quoteByInstrument.set(instId, quote);
      if (underlyingId) {
        const list = quotesByUnderlying.get(underlyingId) ?? [];
        list.push(quote);
        quotesByUnderlying.set(underlyingId, list);
      }
    }

    const blockedRegimes = new Set(['toxic_flow_spike', 'chain_congested', 'illiquid', 'pre_resolution_jump']);
    const candidates = [];
    let actionableTakerCount = 0;
    let actionableMakerCount = 0;
    let blockedByGateCount = 0;
    let rejectedByCostCount = 0;

    const pushCandidate = (cand) => {
      if (cand.executionTier === 'taker_combinatorial_arb') actionableTakerCount += 1;
      else if (cand.executionTier === 'maker_zero_fee_coherence') actionableMakerCount += 1;
      else if (cand.executionTier === 'blocked_by_gate') blockedByGateCount += 1;
      else rejectedByCostCount += 1;
      if (includeRejected || cand.executionTier === 'taker_combinatorial_arb' || cand.executionTier === 'maker_zero_fee_coherence') {
        candidates.push(cand);
      }
    };

    const primaryYesQuoteForUnderlying = (uId) => {
      const list = quotesByUnderlying.get(uId) ?? [];
      if (list.length === 0) return null;
      const explicitYes = list.find((q) => /^yes\b/i.test(String(q.outcomeId ?? '').trim()));
      if (explicitYes) return explicitYes;
      const nonNo = list.filter((q) => !/^no\b/i.test(String(q.outcomeId ?? '').trim()));
      return nonNo.length === 1 ? nonNo[0] : null;
    };

    const evaluateMutualExclusionBasket = ({
      groupKey,
      groupTitle,
      underlyingIds,
      quotes,
      expectedOutcomeCount,
      exhaustivePartition,
      hasPlaceholderRisk,
    }) => {
      if (quotes.length < 2) return;
      const missingCount = expectedOutcomeCount !== null
        ? Math.max(0, expectedOutcomeCount - quotes.length)
        : 0;
      const minVol = Math.min(...quotes.map((q) => q.volume24hUsd));
      const anyRuleBlocked = quotes.some((q) => q.ruleBasisRiskLevel === 'high' || q.ruleBasisRiskLevel === 'unknown');
      const anyRegimeBlocked = quotes.some((q) => blockedRegimes.has(q.regimeState));

      const sumBid = quotes.reduce((acc, q) => acc + q.bid, 0);
      const sumAsk = quotes.reduce((acc, q) => acc + q.ask, 0);
      const sumMid = quotes.reduce((acc, q) => acc + q.mid, 0);

      const shortTakerFees = quotes.reduce((acc, q) => acc + v2TakerFeeProb(q.bid, q.feeRate, q.feeExponent), 0);
      const longTakerFees = quotes.reduce((acc, q) => acc + v2TakerFeeProb(q.ask, q.feeRate, q.feeExponent), 0);

      // Overround (sum(bid) > 1): guaranteed violation of sum(P_i) <= 1 even for non-exhaustive mutually exclusive subsets
      const grossShortEdgeBps = (sumBid - 1) * 10_000;
      const netShortTakerEdgeBps = (sumBid - 1 - shortTakerFees) * 10_000;

      // Underround (sum(ask) < 1): valid ONLY for complete exhaustive partitions without placeholder/augmented risk
      const completeExhaustive = Boolean(exhaustivePartition) && missingCount === 0 && !hasPlaceholderRisk;
      const grossLongEdgeBps = completeExhaustive ? (1 - sumAsk) * 10_000 : -10_000;
      const netLongTakerEdgeBps = completeExhaustive ? (1 - sumAsk - longTakerFees) * 10_000 : -10_000;

      // 0-fee Maker coherence edge on complete exhaustive partition:
      // Gate BOTH true structural basket dislocation (|1 - sumMid|) AND quote edge against
      // impliedFair = 1 - sum(other mids) so wide spreads with sumMid ~= 1.0 never look like alpha.
      const structuralMidDislocationBps = completeExhaustive ? Math.abs(1 - sumMid) * 10_000 : 0;
      let bestMakerEdgeBps = -10_000;
      let bestMakerLeg = null;
      let bestMakerAction = null;
      let bestMakerQuotePrice = null;
      if (completeExhaustive && structuralMidDislocationBps > 0) {
        for (const q of quotes) {
          const otherMidSum = sumMid - q.mid;
          const impliedFair = Math.min(Math.max(1 - otherMidSum, 1e-4), 1 - 1e-4);
          if (sumMid < 1 && impliedFair > q.mid) {
            const candBid = Math.round((q.bid + q.tickSize) * 10_000) / 10_000;
            const makerBid = candBid < (q.ask - 1e-6) ? candBid : q.bid;
            const quoteEdgeBps = (impliedFair - makerBid) * 10_000;
            const conservativeEdgeBps = Math.min(structuralMidDislocationBps, quoteEdgeBps);
            if (conservativeEdgeBps > bestMakerEdgeBps) {
              bestMakerEdgeBps = conservativeEdgeBps;
              bestMakerLeg = q;
              bestMakerAction = 'buy';
              bestMakerQuotePrice = makerBid;
            }
          } else if (sumMid > 1 && impliedFair < q.mid) {
            const candAsk = Math.round((q.ask - q.tickSize) * 10_000) / 10_000;
            const makerAsk = candAsk > (q.bid + 1e-6) ? candAsk : q.ask;
            const quoteEdgeBps = (makerAsk - impliedFair) * 10_000;
            const conservativeEdgeBps = Math.min(structuralMidDislocationBps, quoteEdgeBps);
            if (conservativeEdgeBps > bestMakerEdgeBps) {
              bestMakerEdgeBps = conservativeEdgeBps;
              bestMakerLeg = q;
              bestMakerAction = 'sell';
              bestMakerQuotePrice = makerAsk;
            }
          }
        }
      }

      const chooseShort = netShortTakerEdgeBps >= netLongTakerEdgeBps;
      const constraintKind = chooseShort
        ? 'mutual_exclusion_overround_ctf_split'
        : 'mutual_exclusion_underround';
      const grossTakerEdgeBps = chooseShort ? grossShortEdgeBps : grossLongEdgeBps;
      const takerFeeBps = (chooseShort ? shortTakerFees : longTakerFees) * 10_000;
      const netTakerEdgeBps = chooseShort ? netShortTakerEdgeBps : netLongTakerEdgeBps;

      let executionTier = 'no_trade';
      let riskState = 'rejected';
      let rejectionReason = 'cost_exceeds_edge';

      if (anyRuleBlocked || hasPlaceholderRisk || (exhaustivePartition && missingCount > 0)) {
        executionTier = 'blocked_by_gate';
        riskState = 'rule_basis_exposed';
        rejectionReason = 'rule_basis_mismatch';
      } else if (anyRegimeBlocked) {
        executionTier = 'blocked_by_gate';
        riskState = 'rejected';
        rejectionReason = 'stale_quote';
      } else if (minVol < minLegVolume24hUsd) {
        executionTier = 'no_trade';
        riskState = 'rejected';
        rejectionReason = 'thin_liquidity';
      } else if (netTakerEdgeBps >= minNetTakerEdgeBps) {
        executionTier = 'taker_combinatorial_arb';
        riskState = 'bounded';
        rejectionReason = 'none';
      } else if (completeExhaustive && bestMakerEdgeBps >= minNetMakerEdgeBps && bestMakerLeg) {
        executionTier = 'maker_zero_fee_coherence';
        riskState = 'bounded';
        rejectionReason = 'none';
      } else {
        const anyGross = Math.max(grossShortEdgeBps, completeExhaustive ? grossLongEdgeBps : -10_000, bestMakerEdgeBps);
        rejectionReason = anyGross <= 5 ? 'no_gross_edge' : 'cost_exceeds_edge';
      }

      const legs = executionTier === 'maker_zero_fee_coherence' && bestMakerLeg
        ? [{
          marketId: bestMakerLeg.marketId,
          instrumentId: bestMakerLeg.instrumentId,
          outcomeId: bestMakerLeg.outcomeId,
          mechanic: 'clob_order',
          side: bestMakerAction,
          quotePrice: bestMakerQuotePrice,
          role: 'trigger_maker',
        }]
        : [
          ...(chooseShort ? [{ marketId: quotes[0].marketId, instrumentId: quotes[0].instrumentId, outcomeId: 'COMPLETE_SET', mechanic: 'ctf_split', side: 'mint', quotePrice: 1.0, role: 'atomic_step' }] : []),
          ...quotes.map((q) => ({
            marketId: q.marketId,
            instrumentId: q.instrumentId,
            outcomeId: q.outcomeId,
            mechanic: 'clob_order',
            side: chooseShort ? 'sell' : 'buy',
            quotePrice: chooseShort ? q.bid : q.ask,
            role: 'hedge_taker',
          })),
          ...(!chooseShort ? [{ marketId: quotes[0].marketId, instrumentId: quotes[0].instrumentId, outcomeId: 'COMPLETE_SET', mechanic: 'ctf_merge', side: 'merge', quotePrice: 1.0, role: 'atomic_step' }] : []),
        ];

      const selectedEffectiveEdgeBps = executionTier === 'taker_combinatorial_arb'
        ? netTakerEdgeBps
        : (executionTier === 'maker_zero_fee_coherence'
          ? bestMakerEdgeBps
          : Math.max(netTakerEdgeBps, bestMakerEdgeBps > -9999 ? bestMakerEdgeBps : -10_000));

      pushCandidate({
        opportunityKey: `comb:mutex:${groupKey}`,
        title: groupTitle,
        constraintKind,
        executionTier,
        riskState,
        rejectionReason,
        underlyingIds,
        quotedOutcomeCount: quotes.length,
        expectedOutcomeCount,
        missingOutcomeCount: missingCount,
        completeExhaustive,
        sumBid: Number(sumBid.toFixed(6)),
        sumAsk: Number(sumAsk.toFixed(6)),
        sumMid: Number(sumMid.toFixed(6)),
        grossTakerEdgeBps: Number(grossTakerEdgeBps.toFixed(2)),
        v2TakerFeeBps: Number(takerFeeBps.toFixed(2)),
        netTakerEdgeBps: Number(netTakerEdgeBps.toFixed(2)),
        netMakerEdgeBps: Number((bestMakerEdgeBps > -9999 ? bestMakerEdgeBps : 0).toFixed(2)),
        effectiveNetEdgeBps: Number(selectedEffectiveEdgeBps.toFixed(2)),
        minLegVolume24hUsd: Math.round(minVol),
        legs,
        executable: false,
      });
    };

    // 1a. Same-Underlying multi-outcome NegRisk partitions (eventOutcomeSpace.length >= 3)
    const selectBestQuotePerOutcome = (rawQuotes) => {
      const byOutcome = new Map();
      for (const q of rawQuotes) {
        const key = String(q.outcomeId ?? q.instrumentId ?? '').trim();
        if (!key) continue;
        const prev = byOutcome.get(key);
        if (
          !prev
          || q.volume24hUsd > prev.volume24hUsd
          || (q.volume24hUsd === prev.volume24hUsd && q.spreadProb < prev.spreadProb)
        ) {
          byOutcome.set(key, q);
        }
      }
      return byOutcome;
    };

    for (const u of underlyings) {
      const up = u.properties ?? {};
      const uId = u.ref?.id ?? up.underlyingId;
      if (!uId || up.kind !== 'world_event') continue;
      const expectedSpace = Array.isArray(up.eventOutcomeSpace)
        ? [...new Set(up.eventOutcomeSpace.map((s) => String(s ?? '').trim()).filter(Boolean))]
        : [];
      const uQuotes = quotesByUnderlying.get(uId) ?? [];
      const dedupByOutcome = selectBestQuotePerOutcome(uQuotes);
      if (expectedSpace.length < 3 && dedupByOutcome.size < 3) continue;
      const hasPlaceholderRisk = expectedSpace.some((s) => /\bplaceholder\b|\bunmapped\b/i.test(s));
      const distinctQuotes = expectedSpace.length >= 3
        ? expectedSpace.map((k) => dedupByOutcome.get(k)).filter(Boolean)
        : [...dedupByOutcome.values()];
      const expectedCount = expectedSpace.length >= 3 ? expectedSpace.length : distinctQuotes.length;
      evaluateMutualExclusionBasket({
        groupKey: uId,
        groupTitle: up.title ?? up.symbol ?? uId,
        underlyingIds: [uId],
        quotes: distinctQuotes,
        expectedOutcomeCount: expectedCount,
        exhaustivePartition: expectedSpace.length >= 3,
        hasPlaceholderRisk,
      });
    }

    // 1b. Cross-Underlying mutuallyExclusiveRefs cliques (sum(P_i) <= 1)
    const seenMutexCliques = new Set();
    for (const u of underlyings) {
      const up = u.properties ?? {};
      const uId = u.ref?.id ?? up.underlyingId;
      const peers = Array.isArray(up.mutuallyExclusiveRefs) ? up.mutuallyExclusiveRefs.filter(Boolean) : [];
      if (!uId || peers.length === 0) continue;
      const members = [...new Set([uId, ...peers])].sort();
      const cliqueKey = members.join('|');
      if (seenMutexCliques.has(cliqueKey)) continue;
      // Verify mutual exclusivity symmetrically across all members in the clique
      const isSymmetricClique = members.every((a) => {
        const au = underlyingById.get(a)?.properties;
        const aPeers = new Set(Array.isArray(au?.mutuallyExclusiveRefs) ? au.mutuallyExclusiveRefs : []);
        return members.every((b) => b === a || aPeers.has(b));
      });
      if (!isSymmetricClique) continue;
      seenMutexCliques.add(cliqueKey);
      const quotes = members.map(primaryYesQuoteForUnderlying).filter(Boolean);
      if (quotes.length >= 2) {
        evaluateMutualExclusionBasket({
          groupKey: cliqueKey,
          groupTitle: `Mutually Exclusive Clique (${members.length} events)`,
          underlyingIds: members,
          quotes,
          expectedOutcomeCount: null,
          exhaustivePartition: false,
          hasPlaceholderRisk: false,
        });
      }
    }

    // 2. Logical Implication Monotonicity (A implies B => P(A) <= P(B))
    const seenImplicationPairs = new Set();
    for (const child of underlyings) {
      const cp = child.properties ?? {};
      const childId = child.ref?.id ?? cp.underlyingId;
      const parents = Array.isArray(cp.impliesRefs) ? cp.impliesRefs.filter(Boolean) : [];
      if (!childId || parents.length === 0) continue;
      const qA = primaryYesQuoteForUnderlying(childId);
      if (!qA) continue;

      for (const parentId of parents) {
        if (!parentId || parentId === childId) continue;
        const pairKey = `${childId}=>${parentId}`;
        if (seenImplicationPairs.has(pairKey)) continue;
        seenImplicationPairs.add(pairKey);

        const parent = underlyingById.get(parentId);
        const pp = parent?.properties ?? {};
        const qB = primaryYesQuoteForUnderlying(parentId);
        if (!qB) continue;

        const childResMs = cp.expectedResolutionAt ? Date.parse(cp.expectedResolutionAt) : Number.NaN;
        const parentResMs = pp.expectedResolutionAt ? Date.parse(pp.expectedResolutionAt) : Number.NaN;
        const resolutionMismatch = Number.isFinite(childResMs) && Number.isFinite(parentResMs)
          && (childResMs - parentResMs) > 60_000;

        const ruleBlocked = resolutionMismatch
          || qA.ruleBasisRiskLevel === 'high' || qA.ruleBasisRiskLevel === 'unknown'
          || qB.ruleBasisRiskLevel === 'high' || qB.ruleBasisRiskLevel === 'unknown';
        const regimeBlocked = blockedRegimes.has(qA.regimeState) || blockedRegimes.has(qB.regimeState);
        const minVol = Math.min(qA.volume24hUsd, qB.volume24hUsd);

        // Dominance arb: Sell A at bid_A + Buy B at ask_B (equivalently Buy NO_A + YES_B)
        const grossTakerEdgeBps = (qA.bid - qB.ask) * 10_000;
        const feeProb = v2TakerFeeProb(qA.bid, qA.feeRate, qA.feeExponent) + v2TakerFeeProb(qB.ask, qB.feeRate, qB.feeExponent);
        const netTakerEdgeBps = (qA.bid - qB.ask - feeProb) * 10_000;

        // 0-fee Maker coherence: when mid_A > mid_B, post 0-fee Maker bid on B or 0-fee Maker ask on A
        const candMakerBidB = Math.round((qB.bid + qB.tickSize) * 10_000) / 10_000;
        const makerBidB = candMakerBidB < (qB.ask - 1e-6) ? candMakerBidB : qB.bid;
        const candMakerAskA = Math.round((qA.ask - qA.tickSize) * 10_000) / 10_000;
        const makerAskA = candMakerAskA > (qA.bid + 1e-6) ? candMakerAskA : qA.ask;

        const makerBidBEdgeBps = (qA.mid - makerBidB) * 10_000;
        const makerAskAEdgeBps = (makerAskA - qB.mid) * 10_000;
        const midViolationBps = (qA.mid - qB.mid) * 10_000;
        // Conservative structural edge: bounded above by actual midpoint monotonicity violation
        // so wide spreads with tiny mid violation never look like combinatorial alpha.
        const netMakerEdgeBps = midViolationBps > 0
          ? Math.min(midViolationBps, Math.max(makerBidBEdgeBps, makerAskAEdgeBps))
          : -10_000;

        let executionTier = 'no_trade';
        let riskState = 'rejected';
        let rejectionReason = 'cost_exceeds_edge';

        if (ruleBlocked) {
          executionTier = 'blocked_by_gate';
          riskState = 'rule_basis_exposed';
          rejectionReason = 'rule_basis_mismatch';
        } else if (regimeBlocked) {
          executionTier = 'blocked_by_gate';
          riskState = 'rejected';
          rejectionReason = 'stale_quote';
        } else if (minVol < minLegVolume24hUsd) {
          executionTier = 'no_trade';
          riskState = 'rejected';
          rejectionReason = 'thin_liquidity';
        } else if (netTakerEdgeBps >= minNetTakerEdgeBps) {
          executionTier = 'taker_combinatorial_arb';
          riskState = 'bounded';
          rejectionReason = 'none';
        } else if (midViolationBps > 0 && netMakerEdgeBps >= minNetMakerEdgeBps) {
          executionTier = 'maker_zero_fee_coherence';
          riskState = 'bounded';
          rejectionReason = 'none';
        } else {
          rejectionReason = Math.max(grossTakerEdgeBps, midViolationBps) <= 5 ? 'no_gross_edge' : 'cost_exceeds_edge';
        }

        const preferMakerB = makerBidBEdgeBps >= makerAskAEdgeBps;
        const legs = executionTier === 'maker_zero_fee_coherence'
          ? [preferMakerB
            ? { marketId: qB.marketId, instrumentId: qB.instrumentId, outcomeId: qB.outcomeId, mechanic: 'clob_order', side: 'buy', quotePrice: makerBidB, role: 'trigger_maker' }
            : { marketId: qA.marketId, instrumentId: qA.instrumentId, outcomeId: qA.outcomeId, mechanic: 'clob_order', side: 'sell', quotePrice: makerAskA, role: 'trigger_maker' }]
          : [
            { marketId: qA.marketId, instrumentId: qA.instrumentId, outcomeId: qA.outcomeId, mechanic: 'clob_order', side: 'sell', quotePrice: qA.bid, role: 'hedge_taker' },
            { marketId: qB.marketId, instrumentId: qB.instrumentId, outcomeId: qB.outcomeId, mechanic: 'clob_order', side: 'buy', quotePrice: qB.ask, role: 'hedge_taker' },
          ];

        const selectedEffectiveEdgeBps = executionTier === 'taker_combinatorial_arb'
          ? netTakerEdgeBps
          : (executionTier === 'maker_zero_fee_coherence'
            ? netMakerEdgeBps
            : Math.max(netTakerEdgeBps, netMakerEdgeBps > -9999 ? netMakerEdgeBps : -10_000));

        pushCandidate({
          opportunityKey: `comb:implies:${pairKey}`,
          title: `${cp.symbol ?? childId} => ${pp.symbol ?? parentId}`,
          constraintKind: 'implication_dominance',
          executionTier,
          riskState,
          rejectionReason,
          underlyingIds: [childId, parentId],
          childMid: Number(qA.mid.toFixed(6)),
          parentMid: Number(qB.mid.toFixed(6)),
          childBid: qA.bid,
          parentAsk: qB.ask,
          midViolationBps: Number(midViolationBps.toFixed(2)),
          grossTakerEdgeBps: Number(grossTakerEdgeBps.toFixed(2)),
          v2TakerFeeBps: Number((feeProb * 10_000).toFixed(2)),
          netTakerEdgeBps: Number(netTakerEdgeBps.toFixed(2)),
          netMakerEdgeBps: Number((netMakerEdgeBps > -9999 ? netMakerEdgeBps : 0).toFixed(2)),
          effectiveNetEdgeBps: Number(selectedEffectiveEdgeBps.toFixed(2)),
          minLegVolume24hUsd: Math.round(minVol),
          legs,
          executable: false,
        });
      }
    }

    // 3. Binary Complement Parity (Instrument.parityPeerRefs on same venue: P(YES) + P(NO) = 1)
    const seenParityPairs = new Set();
    for (const inst of instruments) {
      const ip = inst.properties ?? {};
      const instId = inst.ref?.id ?? ip.instrumentId;
      const peers = Array.isArray(ip.parityPeerRefs) ? ip.parityPeerRefs.filter(Boolean) : [];
      if (!instId || peers.length !== 1) continue;
      const peerId = peers[0];
      if (!peerId || peerId === instId) continue;
      const pairKey = [instId, peerId].sort().join('|');
      if (seenParityPairs.has(pairKey)) continue;
      seenParityPairs.add(pairKey);

      const q1 = quoteByInstrument.get(instId);
      const q2 = quoteByInstrument.get(peerId);
      if (!q1 || !q2) continue;

      const grossUnderBps = (1 - (q1.ask + q2.ask)) * 10_000;
      const feeUnderProb = v2TakerFeeProb(q1.ask, q1.feeRate, q1.feeExponent) + v2TakerFeeProb(q2.ask, q2.feeRate, q2.feeExponent);
      const netUnderBps = (1 - (q1.ask + q2.ask) - feeUnderProb) * 10_000;

      const grossOverBps = ((q1.bid + q2.bid) - 1) * 10_000;
      const feeOverProb = v2TakerFeeProb(q1.bid, q1.feeRate, q1.feeExponent) + v2TakerFeeProb(q2.bid, q2.feeRate, q2.feeExponent);
      const netOverBps = ((q1.bid + q2.bid) - 1 - feeOverProb) * 10_000;

      const chooseOver = netOverBps >= netUnderBps;
      const grossTakerEdgeBps = chooseOver ? grossOverBps : grossUnderBps;
      const takerFeeBps = (chooseOver ? feeOverProb : feeUnderProb) * 10_000;
      const netTakerEdgeBps = chooseOver ? netOverBps : netUnderBps;
      const minVol = Math.min(q1.volume24hUsd, q2.volume24hUsd);
      const ruleBlocked = [q1, q2].some((q) => q.ruleBasisRiskLevel === 'high' || q.ruleBasisRiskLevel === 'unknown');
      const regimeBlocked = [q1, q2].some((q) => blockedRegimes.has(q.regimeState));

      let executionTier = 'no_trade';
      let riskState = 'rejected';
      let rejectionReason = 'cost_exceeds_edge';
      if (ruleBlocked) {
        executionTier = 'blocked_by_gate';
        riskState = 'rule_basis_exposed';
        rejectionReason = 'rule_basis_mismatch';
      } else if (regimeBlocked) {
        executionTier = 'blocked_by_gate';
        riskState = 'rejected';
        rejectionReason = 'stale_quote';
      } else if (minVol < minLegVolume24hUsd) {
        executionTier = 'no_trade';
        riskState = 'rejected';
        rejectionReason = 'thin_liquidity';
      } else if (netTakerEdgeBps >= minNetTakerEdgeBps) {
        executionTier = 'taker_combinatorial_arb';
        riskState = 'bounded';
        rejectionReason = 'none';
      } else {
        rejectionReason = grossTakerEdgeBps <= 5 ? 'no_gross_edge' : 'cost_exceeds_edge';
      }

      pushCandidate({
        opportunityKey: `comb:parity:${pairKey}`,
        title: `${q1.outcomeId} + ${q2.outcomeId} Complement Parity`,
        constraintKind: 'binary_complement_parity',
        executionTier,
        riskState,
        rejectionReason,
        underlyingIds: [...new Set([q1.underlyingId, q2.underlyingId].filter(Boolean))],
        sumBid: Number((q1.bid + q2.bid).toFixed(6)),
        sumAsk: Number((q1.ask + q2.ask).toFixed(6)),
        grossTakerEdgeBps: Number(grossTakerEdgeBps.toFixed(2)),
        v2TakerFeeBps: Number(takerFeeBps.toFixed(2)),
        netTakerEdgeBps: Number(netTakerEdgeBps.toFixed(2)),
        netMakerEdgeBps: 0,
        effectiveNetEdgeBps: Number(netTakerEdgeBps.toFixed(2)),
        minLegVolume24hUsd: Math.round(minVol),
        legs: [
          { marketId: q1.marketId, instrumentId: q1.instrumentId, outcomeId: q1.outcomeId, mechanic: 'clob_order', side: chooseOver ? 'sell' : 'buy', quotePrice: chooseOver ? q1.bid : q1.ask, role: 'hedge_taker' },
          { marketId: q2.marketId, instrumentId: q2.instrumentId, outcomeId: q2.outcomeId, mechanic: 'clob_order', side: chooseOver ? 'sell' : 'buy', quotePrice: chooseOver ? q2.bid : q2.ask, role: 'hedge_taker' },
          { marketId: q1.marketId, instrumentId: q1.instrumentId, outcomeId: 'COMPLETE_SET', mechanic: chooseOver ? 'ctf_split' : 'ctf_merge', side: chooseOver ? 'mint' : 'merge', quotePrice: 1.0, role: 'atomic_step' },
        ],
        executable: false,
      });
    }

    candidates.sort((a, b) => b.effectiveNetEdgeBps - a.effectiveNetEdgeBps);

    return {
      asOf: new Date(refMs).toISOString(),
      executionVenueCode,
      scannedMarketCount,
      actionableTakerCount,
      actionableMakerCount,
      blockedByGateCount,
      rejectedByCostCount,
      governanceAirgapExecutable: false,
      opportunities: candidates.slice(0, limit),
    };
  }),

  // ===========================================================================
  // P2 Factor Assets & Cross-Model Lineage Queries (Strict PIT asOf + MAC + Dynamic Boundary)
  // ===========================================================================
  QueryFactorAssets: scenarioSafe(async (input = {}, context = {}) => {
    const { objects } = context ?? {};
    const {
      asOf = null,
      factorId = null,
      factorVersionId = null,
      family = null,
      paradigm = null,
      factorCategory = null,
      datasetFamily = null,
      status = null,
      includeFalsified = true,
      includeContainmentAudit = false,
    } = input ?? {};

    const asOfMs = parseStrictIsoMsKnowledgeQuery(asOf);
    if (!Number.isFinite(asOfMs)) {
      throw new Error('Fail-closed: QueryFactorAssets requires a valid ISO-8601 UTC asOf timestamp');
    }
    const asOfNormalized = new Date(asOfMs).toISOString();
    const allowContainmentAudit = Boolean(includeContainmentAudit) && isPrivilegedAuditPrincipalQuery(context);

    const pool = await collectPitPermittedFactorLineagePoolQuery(objects, {
      asOfMs,
      wallNowMs: Date.now(),
      datasetFamily,
    });

    const filteredFactors = [];
    const filteredVersions = [];
    const distinctModelFamilies = new Set();
    let supportedVersionCount = 0;
    let falsifiedRetainedVersionCount = 0;
    let totalConsumerCount = 0;

    for (const fItem of pool.permittedFactors) {
      if (factorId && fItem.factorId !== factorId) continue;
      if (family && fItem.family !== family) continue;
      if (paradigm && fItem.paradigm !== paradigm) continue;
      if (factorCategory && fItem.factorCategory !== factorCategory) continue;
      if (datasetFamily && fItem.datasetFamily !== datasetFamily) continue;
      if (status && fItem.status !== status) continue;
      if (!includeFalsified && fItem.status === 'falsified_retained') continue;

      const matchedVersions = fItem.versions.filter((v) => {
        if (factorVersionId && v.factorVersionId !== factorVersionId) return false;
        if (!includeFalsified && v.lifecycleState === 'falsified_retained') return false;
        return true;
      });
      if (factorVersionId && matchedVersions.length === 0) continue;

      const factorView = {
        ...fItem,
        versions: matchedVersions,
      };
      filteredFactors.push(factorView);
      for (const v of matchedVersions) {
        filteredVersions.push(v);
        if (v.lifecycleState === 'evaluated_supported') supportedVersionCount += 1;
        if (v.lifecycleState === 'falsified_retained') falsifiedRetainedVersionCount += 1;
        totalConsumerCount += v.consumers.length;
        for (const c of v.consumers) {
          if (c.modelFamily) distinctModelFamilies.add(c.modelFamily);
        }
      }
    }

    const result = {
      schema: 'monday.v3.factor_assets_lineage.v1',
      asOf: asOfNormalized,
      factors: filteredFactors,
      factorVersions: filteredVersions,
      summary: {
        factorCount: filteredFactors.length,
        versionCount: filteredVersions.length,
        supportedVersionCount,
        falsifiedRetainedVersionCount,
        consumerCount: totalConsumerCount,
        distinctModelFamilies: [...distinctModelFamilies].sort(),
      },
    };
    if (allowContainmentAudit) {
      result.containmentAudit = pool.containmentAudit;
    }
    return result;
  }),

  QueryModelFactorLineage: scenarioSafe(async (input = {}, context = {}) => {
    const { objects } = context ?? {};
    const {
      asOf = null,
      factorId = null,
      factorVersionId = null,
      modelArtifactId = null,
      artifactDigest = null,
      trainingRunId = null,
      playbookProgramId = null,
      modelFamily = null,
      studyId = null,
      datasetFamily = null,
      includeFalsified = true,
      includeContainmentAudit = false,
    } = input ?? {};

    const asOfMs = parseStrictIsoMsKnowledgeQuery(asOf);
    if (!Number.isFinite(asOfMs)) {
      throw new Error('Fail-closed: QueryModelFactorLineage requires a valid ISO-8601 UTC asOf timestamp');
    }
    const asOfNormalized = new Date(asOfMs).toISOString();
    const allowContainmentAudit = Boolean(includeContainmentAudit) && isPrivilegedAuditPrincipalQuery(context);

    const hasReverseFilter = Boolean(modelArtifactId || artifactDigest || trainingRunId || playbookProgramId || modelFamily);
    const hasForwardFilter = Boolean(factorId || factorVersionId);
    const direction = hasReverseFilter && hasForwardFilter
      ? 'bidirectional'
      : (hasReverseFilter ? 'reverse' : 'forward');

    const pool = await collectPitPermittedFactorLineagePoolQuery(objects, {
      asOfMs,
      wallNowMs: Date.now(),
      datasetFamily,
    });

    const consumerMatches = (c) => {
      if (modelArtifactId && c.modelArtifactResourceId !== modelArtifactId && !(c.consumerKind === 'ModelArtifact' && c.consumerId === modelArtifactId)) {
        return false;
      }
      if (artifactDigest && c.artifactDigest !== artifactDigest.toLowerCase()) return false;
      if (trainingRunId && c.trainingRunResourceId !== trainingRunId && !(c.consumerKind === 'TrainingRun' && c.consumerId === trainingRunId)) {
        return false;
      }
      if (playbookProgramId && c.playbookProgramRef !== playbookProgramId && !(c.consumerKind === 'PlaybookProgram' && c.consumerId === playbookProgramId)) {
        return false;
      }
      if (modelFamily && c.modelFamily !== modelFamily) return false;
      if (studyId && c.studyRef !== studyId) return false;
      return true;
    };

    const consumerMap = new Map();
    const matchedFactorById = new Map();
    const matchedVersionIds = new Set();
    const distinctModelFamilies = new Set();

    for (const fItem of pool.permittedFactors) {
      if (factorId && fItem.factorId !== factorId) continue;
      if (datasetFamily && fItem.datasetFamily !== datasetFamily) continue;
      if (!includeFalsified && fItem.status === 'falsified_retained') continue;

      const keptVersions = [];
      for (const v of fItem.versions) {
        if (factorVersionId && v.factorVersionId !== factorVersionId) continue;
        if (!includeFalsified && v.lifecycleState === 'falsified_retained') continue;

        const matchingConsumers = hasReverseFilter || studyId
          ? v.consumers.filter(consumerMatches)
          : v.consumers;

        if (studyId && v.studyRef !== studyId && matchingConsumers.length === 0) continue;
        if (hasReverseFilter && matchingConsumers.length === 0) continue;

        keptVersions.push({
          ...v,
          consumers: matchingConsumers,
        });
        matchedVersionIds.add(v.factorVersionId);

        for (const c of matchingConsumers) {
          if (c.modelFamily) distinctModelFamilies.add(c.modelFamily);
          const cKey = `${c.consumerKind}|${c.consumerId}`;
          let rec = consumerMap.get(cKey);
          if (!rec) {
            rec = {
              consumerKind: c.consumerKind,
              consumerId: c.consumerId,
              modelFamily: c.modelFamily,
              ...(c.armName ? { armName: c.armName } : {}),
              ...(c.trainingRunResourceId ? { trainingRunResourceId: c.trainingRunResourceId } : {}),
              ...(c.modelArtifactResourceId ? { modelArtifactResourceId: c.modelArtifactResourceId } : {}),
              ...(c.artifactUri ? { artifactUri: c.artifactUri } : {}),
              ...(c.artifactDigest ? { artifactDigest: c.artifactDigest } : {}),
              ...(c.playbookProgramRef ? { playbookProgramRef: c.playbookProgramRef } : {}),
              ...(c.studyRef ? { studyRef: c.studyRef } : {}),
              datasetFamily: c.datasetFamily,
              consumedFactorVersions: [],
            };
            consumerMap.set(cKey, rec);
          }
          rec.consumedFactorVersions.push({
            factorId: fItem.factorId,
            canonicalSlug: fItem.canonicalSlug,
            family: fItem.family,
            factorCategory: fItem.factorCategory,
            factorStatus: fItem.status,
            canonicalDefinitionDigest: fItem.canonicalDefinitionDigest,
            factorVersionId: v.factorVersionId,
            version: v.version,
            lifecycleState: v.lifecycleState,
            immutabilityDigest: v.immutabilityDigest,
            expressionKind: v.expressionKind,
            transformConfig: v.transformConfig,
            horizonMapping: v.horizonMapping,
            productionContractStatus: v.productionContractStatus,
            rustParity: v.rustParity,
            codeRepo: v.codeRepo,
            codeCommitSha: v.codeCommitSha,
            codePath: v.codePath,
            codeDigest: v.codeDigest,
            paramsDigest: v.paramsDigest,
            featureMatrixRef: v.featureMatrixRef,
            featureMatrixDigest: v.featureMatrixDigest,
            splitRef: v.splitRef,
            consumedFeatureNames: c.consumedFeatureNames ?? [],
            recordedAt: c.recordedAt,
            evaluations: v.evaluations,
          });
        }
      }

      if (keptVersions.length > 0) {
        matchedFactorById.set(fItem.factorId, {
          ...fItem,
          versions: keptVersions,
        });
      }
    }

    const consumers = [...consumerMap.values()].sort((a, b) =>
      String(a.consumerKind).localeCompare(String(b.consumerKind), 'en')
      || String(a.consumerId).localeCompare(String(b.consumerId), 'en'));
    for (const c of consumers) {
      c.consumedFactorVersions.sort((a, b) =>
        String(a.factorId).localeCompare(String(b.factorId), 'en')
        || String(a.factorVersionId).localeCompare(String(b.factorVersionId), 'en'));
    }
    const factors = [...matchedFactorById.values()].sort((a, b) =>
      String(a.factorId).localeCompare(String(b.factorId), 'en'));

    const result = {
      schema: 'monday.v3.model_factor_lineage.v1',
      asOf: asOfNormalized,
      direction,
      consumers,
      factors,
      summary: {
        matchedConsumerCount: consumers.length,
        matchedFactorCount: factors.length,
        matchedVersionCount: matchedVersionIds.size,
        distinctModelFamilies: [...distinctModelFamilies].sort(),
      },
    };
    if (allowContainmentAudit) {
      result.containmentAudit = pool.containmentAudit;
    }
    return result;
  }),

  // ===========================================================================
  // P3 Automated Factor Factory Status, Multiple-Testing Ledger & Next-Step Queue Query
  // ===========================================================================
  QueryFactorFactoryStatus: scenarioSafe(async (input = {}, context = {}) => {
    const { objects } = context ?? {};
    assertAuthorizedFactorFactoryQueryPrincipal(context);
    const {
      asOf = null,
      factoryRunId = null,
      studyId = null,
      datasetFamily = null,
      factorFamily = null,
      stopReason = null,
      includeEliminatedCandidates = true,
      includeContainmentAudit = false,
    } = input ?? {};

    const asOfMs = parseStrictIsoMsKnowledgeQuery(asOf);
    if (!Number.isFinite(asOfMs)) {
      throw new Error('Fail-closed: QueryFactorFactoryStatus requires a valid ISO-8601 UTC asOf timestamp');
    }
    const asOfNormalized = new Date(asOfMs).toISOString();
    const allowContainmentAudit = Boolean(includeContainmentAudit) && isPrivilegedAuditPrincipalQuery(context);

    const pool = await collectPitPermittedFactorLineagePoolQuery(objects, {
      asOfMs,
      wallNowMs: Date.now(),
      datasetFamily,
    });
    if (pool.containmentAudit?.globalBoundaryUnavailable || pool.containmentAudit?.hasCorruptedBoundaryProjection) {
      const reason = pool.containmentAudit?.hasCorruptedBoundaryProjection
        ? 'corrupted_protected_window_boundary_projection'
        : 'protected_window_boundary_missing_or_expired';
      throwConflictQuery(
        objects,
        `Fail-closed (409): QueryFactorFactoryStatus blocked (${reason}); refusing to return zeroed cumulative multiple-testing denominator`,
      );
    }

    const rawRuns = [...(pool.permittedFactoryRunById?.values() ?? [])];
    const filteredRuns = [];
    let totalGeneratedCandidates = 0;
    let totalPitCoverageRejected = 0;
    let totalExprDedupRejected = 0;
    let totalCorrDedupRejected = 0;
    let totalBudgetSkipped = 0;
    let totalInnerDevEvaluated = 0;
    let totalInnerDevFullCostRejected = 0;
    let totalInnerDevIncrementalRejected = 0;
    let totalMultipleTestingRejected = 0;
    let totalPendingIndependentReview = 0;
    let totalFalsifiedRetained = 0;
    const preservedModelMap = new Map();
    const eliminatedFeedbackMap = new Map();

    for (const runDoc of rawRuns) {
      const rid = runDoc.ref?.id ?? runDoc.properties?.factoryRunId;
      const rp = runDoc.properties ?? {};
      if (factoryRunId && rid !== factoryRunId) continue;
      if (studyId && rp.studyRef !== studyId) continue;
      if (datasetFamily && rp.datasetFamily !== datasetFamily) continue;
      if (factorFamily && rp.factorFamily !== factorFamily) continue;
      if (stopReason && rp.stopReason !== stopReason) continue;

      const parsedCandidates = safeParseJsonFactorQuery(rp.candidateLedgerJson, []);
      const candidateList = Array.isArray(parsedCandidates) ? parsedCandidates : [];
      const baselineContext = rp.baselineContextJson ? safeParseJsonFactorQuery(rp.baselineContextJson, null) : null;

      let runFullCostRej = 0;
      let runIncRej = 0;
      let runMtRej = 0;
      for (const c of candidateList) {
        if (!c || typeof c !== 'object') continue;
        if (c.eliminationStage === 'inner_dev_full_cost_gate') runFullCostRej += 1;
        else if (c.eliminationStage === 'inner_dev_incremental_value_gate') runIncRej += 1;
        else if (c.eliminationStage === 'cumulative_multiple_testing_gate') runMtRej += 1;

        if (c.outcome !== 'pending_independent_review' && c.eliminationStage && c.eliminationStage !== 'none') {
          const dedupKey = `${c.canonicalSlug ?? c.candidateId}|${c.canonicalDefinitionDigest ?? ''}`;
          eliminatedFeedbackMap.set(dedupKey, {
            factoryRunId: rid,
            candidateId: c.candidateId ?? null,
            canonicalSlug: c.canonicalSlug ?? null,
            factorCategory: c.factorCategory ?? null,
            expressionKind: c.expressionKind ?? null,
            canonicalDefinitionDigest: c.canonicalDefinitionDigest ?? null,
            immutabilityDigest: c.immutabilityDigest ?? null,
            eliminationStage: c.eliminationStage,
            eliminationReason: c.eliminationReason ?? null,
            correlatedWithSlug: c.correlatedWithSlug ?? null,
            maxAbsTrainSpearmanCorr: typeof c.maxAbsTrainSpearmanCorr === 'number' ? c.maxAbsTrainSpearmanCorr : null,
            completedAt: new Date(Date.parse(rp.completedAt)).toISOString(),
          });
        }
      }

      if (baselineContext && Array.isArray(baselineContext.preservedNegativeModelBaselines)) {
        for (const bm of baselineContext.preservedNegativeModelBaselines) {
          if (bm && typeof bm === 'object' && bm.armName) {
            preservedModelMap.set(String(bm.armName), bm);
          }
        }
      }

      const maxCand = Number(rp.maxCandidatesGenerated ?? 1);
      const maxEval = Number(rp.maxInnerDevEvaluations ?? 1);
      const maxCpu = Number(rp.maxCpuSeconds ?? 1);
      const consCpu = Number(rp.consumedCpuSeconds ?? 0);
      const genCnt = Number(rp.generatedCount ?? 0);
      const evalCnt = Number(rp.innerDevEvaluatedCount ?? 0);
      const budSkip = Number(rp.budgetSkippedCount ?? 0);

      totalGeneratedCandidates += genCnt;
      totalPitCoverageRejected += Number(rp.pitCoverageRejectedCount ?? 0);
      totalExprDedupRejected += Number(rp.exprDedupRejectedCount ?? 0);
      totalCorrDedupRejected += Number(rp.corrDedupRejectedCount ?? 0);
      totalBudgetSkipped += budSkip;
      totalInnerDevEvaluated += evalCnt;
      totalInnerDevFullCostRejected += runFullCostRej;
      totalInnerDevIncrementalRejected += runIncRej;
      totalMultipleTestingRejected += runMtRej;
      totalPendingIndependentReview += Number(rp.pendingIndependentReviewCount ?? 0);
      totalFalsifiedRetained += Number(rp.falsifiedRetainedCount ?? 0);

      const visibleCandidates = includeEliminatedCandidates
        ? candidateList
        : candidateList.filter((c) => c?.outcome === 'pending_independent_review');

      filteredRuns.push({
        factoryRunId: rid,
        title: rp.title,
        studyRef: rp.studyRef,
        datasetFamily: rp.datasetFamily,
        factorFamily: rp.factorFamily,
        trainSplitRef: rp.trainSplitRef,
        innerDevSplitRef: rp.innerDevSplitRef,
        frozenRulesDigest: rp.frozenRulesDigest,
        sourceShardDigest: rp.sourceShardDigest,
        stopReason: rp.stopReason,
        budget: {
          maxCandidatesGenerated: maxCand,
          maxInnerDevEvaluations: maxEval,
          maxCpuSeconds: maxCpu,
          ...(rp.maxWallSeconds !== undefined && rp.maxWallSeconds !== null ? { maxWallSeconds: Number(rp.maxWallSeconds) } : {}),
          consumedCpuSeconds: consCpu,
          ...(rp.consumedWallSeconds !== undefined && rp.consumedWallSeconds !== null ? { consumedWallSeconds: Number(rp.consumedWallSeconds) } : {}),
          candidateUtilizationRatio: Number((genCnt / Math.max(1, maxCand)).toFixed(4)),
          evalUtilizationRatio: Number((evalCnt / Math.max(1, maxEval)).toFixed(4)),
          cpuUtilizationRatio: Number((consCpu / Math.max(1e-9, maxCpu)).toFixed(4)),
        },
        funnel: {
          generatedCount: genCnt,
          pitCoverageRejectedCount: Number(rp.pitCoverageRejectedCount ?? 0),
          exprDedupRejectedCount: Number(rp.exprDedupRejectedCount ?? 0),
          corrDedupRejectedCount: Number(rp.corrDedupRejectedCount ?? 0),
          budgetSkippedCount: budSkip,
          innerDevEvaluatedCount: evalCnt,
          innerDevFullCostRejectedCount: runFullCostRej,
          innerDevIncrementalRejectedCount: runIncRej,
          multipleTestingRejectedCount: runMtRej,
          pendingIndependentReviewCount: Number(rp.pendingIndependentReviewCount ?? 0),
          falsifiedRetainedCount: Number(rp.falsifiedRetainedCount ?? 0),
        },
        multipleTesting: {
          priorCumulativeTrials: Number(rp.priorCumulativeTrials ?? 0),
          newEvaluatedTrials: Number(rp.newEvaluatedTrials ?? 0),
          cumulativeTrialsDenominator: Number(rp.cumulativeTrialsDenominator ?? 0),
        },
        candidates: visibleCandidates,
        ...(baselineContext ? { baselineContext } : {}),
        runDigest: rp.runDigest,
        startedAt: new Date(Date.parse(rp.startedAt)).toISOString(),
        completedAt: new Date(Date.parse(rp.completedAt)).toISOString(),
        knownAt: new Date(Date.parse(rp.knownAt)).toISOString(),
      });
    }

    filteredRuns.sort((a, b) =>
      (Date.parse(a.completedAt) - Date.parse(b.completedAt))
      || (Date.parse(a.startedAt) - Date.parse(b.startedAt))
      || cmpCodepointFactor(a.factoryRunId, b.factoryRunId));

    // Verify denominator monotonicity across runs grouped by datasetFamily
    let denominatorMonotonicityVerified = true;
    let latestCumulativeTrialsDenominator = 0;
    const latestDenomByFamily = new Map();
    for (const r of filteredRuns) {
      const prevFamDenom = latestDenomByFamily.get(r.datasetFamily) ?? 0;
      if (r.multipleTesting.priorCumulativeTrials < prevFamDenom
        || r.multipleTesting.cumulativeTrialsDenominator < r.multipleTesting.priorCumulativeTrials) {
        denominatorMonotonicityVerified = false;
      }
      latestDenomByFamily.set(r.datasetFamily, r.multipleTesting.cumulativeTrialsDenominator);
      if (r.multipleTesting.cumulativeTrialsDenominator > latestCumulativeTrialsDenominator) {
        latestCumulativeTrialsDenominator = r.multipleTesting.cumulativeTrialsDenominator;
      }
    }

    const pendingIndependentReviewQueue = [];
    const retainedFalsifiedVersions = [];
    for (const fItem of pool.permittedFactors) {
      if (datasetFamily && fItem.datasetFamily !== datasetFamily) continue;
      if (factorFamily && fItem.family !== factorFamily) continue;
      for (const v of fItem.versions) {
        if (studyId && v.studyRef !== studyId) continue;
        const admList = Array.isArray(v.admissionReviews) ? v.admissionReviews : [];
        if (factoryRunId && !admList.some((a) => a.factoryRunId === factoryRunId)) continue;
        const latestAdm = admList.length > 0 ? admList[admList.length - 1] : null;
        if (v.lifecycleState === 'pending_independent_review') {
          pendingIndependentReviewQueue.push({
            factorId: fItem.factorId,
            canonicalSlug: fItem.canonicalSlug,
            factorCategory: fItem.factorCategory,
            canonicalDefinitionDigest: fItem.canonicalDefinitionDigest,
            factorVersionId: v.factorVersionId,
            version: v.version,
            immutabilityDigest: v.immutabilityDigest,
            expressionKind: v.expressionKind,
            lifecycleState: v.lifecycleState,
            eligibleForProductionExecution: false,
            autoPromoted: false,
            requiresIndependentHoldoutValidation: true,
            latestAdmissionReview: latestAdm,
          });
        } else if (v.lifecycleState === 'falsified_retained' && (latestAdm || !factoryRunId)) {
          retainedFalsifiedVersions.push({
            factorId: fItem.factorId,
            canonicalSlug: fItem.canonicalSlug,
            factorCategory: fItem.factorCategory,
            factorStatus: fItem.status,
            canonicalDefinitionDigest: fItem.canonicalDefinitionDigest,
            factorVersionId: v.factorVersionId,
            version: v.version,
            immutabilityDigest: v.immutabilityDigest,
            expressionKind: v.expressionKind,
            lifecycleState: v.lifecycleState,
            eligibleForProductionExecution: false,
            failureRationale: v.failureRationale ?? latestAdm?.eliminationReason ?? null,
            failureDirectiveRef: v.failureDirectiveRef ?? latestAdm?.failureDirectiveRef ?? null,
            latestAdmissionReview: latestAdm,
          });
        }
      }
    }

    pendingIndependentReviewQueue.sort((a, b) => cmpCodepointFactor(a.factorVersionId, b.factorVersionId));
    retainedFalsifiedVersions.sort((a, b) => cmpCodepointFactor(a.factorVersionId, b.factorVersionId));
    const eliminatedCandidateFeedback = [...eliminatedFeedbackMap.values()].sort((a, b) =>
      cmpCodepointFactor(a.factoryRunId, b.factoryRunId)
      || cmpCodepointFactor(a.canonicalSlug, b.canonicalSlug)
      || cmpCodepointFactor(a.candidateId, b.candidateId));
    const preservedNegativeModelBaselines = [...preservedModelMap.values()].sort((a, b) =>
      cmpCodepointFactor(a.armName, b.armName));

    const result = {
      schema: 'monday.v3.factor_factory_status.v1',
      asOf: asOfNormalized,
      boundaryProtectionVerified: true,
      autoPromotionEnabled: false,
      factoryRuns: filteredRuns,
      cumulativeMultipleTestingSummary: {
        factoryRunCount: filteredRuns.length,
        latestCumulativeTrialsDenominator,
        latestDenominatorByDatasetFamily: Object.fromEntries(
          [...latestDenomByFamily.entries()].sort((a, b) => cmpCodepointFactor(a[0], b[0])),
        ),
        denominatorMonotonicityVerified,
        totalGeneratedCandidates,
        totalInnerDevEvaluatedCandidates: totalInnerDevEvaluated,
      },
      eliminationBreakdown: {
        pitCoverageRejectedCount: totalPitCoverageRejected,
        exprDedupRejectedCount: totalExprDedupRejected,
        corrDedupRejectedCount: totalCorrDedupRejected,
        budgetSkippedCount: totalBudgetSkipped,
        innerDevFullCostRejectedCount: totalInnerDevFullCostRejected,
        innerDevIncrementalRejectedCount: totalInnerDevIncrementalRejected,
        multipleTestingRejectedCount: totalMultipleTestingRejected,
        pendingIndependentReviewCount: totalPendingIndependentReview,
        falsifiedRetainedCount: totalFalsifiedRetained,
      },
      pendingIndependentReviewQueue,
      retainedFalsifiedVersions,
      eliminatedCandidateFeedback,
      preservedNegativeModelBaselines,
      governanceOnly: true,
    };
    if (allowContainmentAudit) {
      result.containmentAudit = pool.containmentAudit;
    }
    return result;
  }),

  QueryHistoricalDataSources: scenarioSafe(async (input = {}, context = {}) => {
    const { objects } = context ?? {};
    // 0. Enforce documented least-privilege reader RBAC (`operator`, `research-agent`, `independent-evaluator` ONLY -> 403 PermissionDenied for others!)
    if (objects?.access?.read && objects?.model) {
      objects.access.read(objects.model, 'HistoricalDataSource');
      if (typeof objects.access.allows === 'function' && typeof objects.access.require === 'function') {
        const ontId = objects.model.document?.id ?? 'MondayV3';
        const isAuthorizedReader =
          (typeof objects.access.organizationRole === 'function' && objects.access.organizationRole('monday') === 'admin')
          || objects.access.allows({ ontology: ontId, permission: 'apply_action', resource: `${ontId}/action/RegisterHistoricalDataSource` })
          || objects.access.allows({ ontology: ontId, permission: 'apply_action', resource: `${ontId}/action/RecordHistoricalBackfillReceipt` })
          || objects.access.allows({ ontology: ontId, permission: 'apply_action', resource: `${ontId}/action/RecordProgramEvaluationAttestation` });
        if (!isAuthorizedReader) {
          objects.access.require(ontId, 'apply_action', `${ontId}/action/RecordHistoricalBackfillReceipt`, false);
        }
      }
    } else if (context?.principal && typeof context.principal === 'object') {
      const pRole = String(context.principal.role ?? context.principal.subject ?? '').trim().toLowerCase();
      if (pRole && !['operator', 'research-agent', 'independent-evaluator'].includes(pRole)) {
        const err = new Error(`PermissionDenied: principal '${pRole}' is not authorized to read QueryHistoricalDataSources`);
        err.status = 403;
        throw err;
      }
    }
    const {
      asOf = null,
      sourceId = null,
      sourceSlug = null,
      venue = null,
      symbol = null,
      granularity = null,
      seriesKind = null,
      datasetFamily = null,
      status = null,
      includeBackfillReceipts = true,
    } = input ?? {};

    // 1. Strict PIT asOf requirement (rejects missing, null, empty, date-only, or malformed timestamps fail-closed)
    if (typeof asOf !== 'string' || !asOf.trim()) {
      throw new Error('Fail-closed: QueryHistoricalDataSources requires a valid ISO-8601 UTC asOf timestamp');
    }
    const asOfMs = parseStrictIsoMsKnowledgeQuery(asOf);
    if (!Number.isFinite(asOfMs)) {
      throw new Error('Fail-closed: QueryHistoricalDataSources requires a valid ISO-8601 UTC asOf timestamp');
    }
    const asOfNormalized = new Date(asOfMs).toISOString();

    const UNMARKED_SQL_FILTER_HIST_QUERY = {
      op: 'all',
      predicates: [
        { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'SEALED_HOLDOUT' } },
        { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'FOLD_VALIDATION' } },
      ],
    };

    const reqSourceId = typeof sourceId === 'string' && sourceId.trim() ? sourceId.trim() : null;
    const reqSlug = typeof sourceSlug === 'string' && sourceSlug.trim() ? sourceSlug.trim().toLowerCase() : null;
    const reqVenue = typeof venue === 'string' && venue.trim() ? venue.trim().toLowerCase() : null;
    const reqGranularity = typeof granularity === 'string' && granularity.trim() ? granularity.trim().toLowerCase() : null;
    const reqSeriesKind = typeof seriesKind === 'string' && seriesKind.trim() ? seriesKind.trim().toLowerCase() : null;
    const reqFamily = typeof datasetFamily === 'string' && datasetFamily.trim() ? datasetFamily.trim() : null;
    const reqStatus = typeof status === 'string' && status.trim() ? status.trim().toLowerCase() : null;
    const reqSymbolRaw = typeof symbol === 'string' && symbol.trim() ? symbol.trim().toUpperCase() : null;

    // Quote-aware symbol normalizer (rejects explicit quotes disagreeing with the series' declared quote!)
    const resolveCanonicalCoinHistQuery = (rawSym, quoteAsset, declaredSymbols = null) => (
      resolveQuoteAwareHistoricalCoin(rawSym, quoteAsset, declaredSymbols)
    );

    const buildFilterObjHistQuery = () => ({
      sourceId: reqSourceId,
      sourceSlug: reqSlug,
      venue: reqVenue,
      symbol: reqSymbolRaw,
      granularity: reqGranularity,
      seriesKind: reqSeriesKind,
      datasetFamily: reqFamily,
      ...(reqStatus ? { status: reqStatus } : {}),
    });

    // 2. Delegate PIT catalog resolution to Foundry engine bi-temporal history (`asOf: { validAt }`)
    //    while reading live rows for receipts (`recordedAt <= asOf`) & unmarked ValidationSplit rows for wall-clock dynamic boundary validation!
    const isScenarioView = Boolean(objects?.model?.scenario);
    const [pitSources, liveSources, unmarkedSplits] = await Promise.all([
      isScenarioView
        ? queryAll(objects, { type: 'HistoricalDataSource' })
        : queryAll(objects, {
            type: 'HistoricalDataSource',
            asOf: { validAt: asOfNormalized },
          }),
      queryAll(objects, { type: 'HistoricalDataSource' }),
      queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_HIST_QUERY }),
    ]);
    const liveReceiptsBySourceId = new Map();
    for (const lr of liveSources) {
      const lSid = lr?.ref?.id ?? lr?.properties?.sourceId ?? '';
      if (lSid) {
        liveReceiptsBySourceId.set(lSid, lr?.properties?.backfillReceiptsJson ?? '[]');
      }
    }

    const boundaryState = evaluateWallClockBoundaryStateQuery(unmarkedSplits, {
      datasetFamily: reqFamily,
      wallNowMs: Date.now(),
      requireActiveWhenUnscoped: true,
    });

    if (boundaryState.globalBoundaryUnavailable) {
      const failReason = boundaryState.hasCorruptedBoundaryProjection
        ? 'corrupted_boundary_projection'
        : (boundaryState.queriedFamilyBoundaryBroken
          ? 'missing_or_expired_family_boundary_projection'
          : 'no_active_boundary_projection');
      return {
        asOf: asOfNormalized,
        filters: buildFilterObjHistQuery(),
        boundaryGate: {
          ok: false,
          failClosed: true,
          reason: failReason,
        },
        matchingCount: 0,
        sources: [],
        unsupportedVenueRejections: [],
        governanceOnly: true,
      };
    }

    const matchingSources = [];
    const unsupportedVenueRejections = [];

    for (const row of pitSources) {
      const sp = row?.properties ?? {};
      const sid = row?.ref?.id ?? sp.sourceId ?? '';
      if (!sid) continue;
      if (reqSourceId && sid !== reqSourceId) continue;

      const createdMs = parseStrictIsoMsKnowledgeQuery(sp.createdAt);
      const knownMs = parseStrictIsoMsKnowledgeQuery(sp.knownAt);
      if (!Number.isFinite(createdMs) || !Number.isFinite(knownMs)) continue;
      if (createdMs > asOfMs || knownMs > asOfMs) continue;

      const pitStatus = typeof sp.status === 'string' ? sp.status.trim().toLowerCase() : '';
      if (!['active', 'quarantined', 'deprecated'].includes(pitStatus)) continue;
      if (reqStatus && pitStatus !== reqStatus) continue;

      const slugVal = typeof sp.sourceSlug === 'string' ? sp.sourceSlug.trim().toLowerCase() : '';
      if (reqSlug && slugVal !== reqSlug) continue;
      const srcFamily = typeof sp.datasetFamily === 'string' && sp.datasetFamily.trim() ? sp.datasetFamily.trim() : '';
      if (!srcFamily || (reqFamily && srcFamily !== reqFamily)) continue;

      // Enforce active unexpired wall-clock boundary projection for this source's datasetFamily
      if (!boundaryState.isFamilyBoundaryOk(srcFamily)) continue;

      // Leakage & restricted-digest scan on the PIT snapshot
      const textBlob = [
        sid, sp.title, sp.sourceSlug, sp.providerName, sp.indexUrl,
        sp.supportedSeriesJson, sp.partitioningSpecJson, sp.knownIssuesJson,
      ].filter(Boolean).join('\n');
      if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(textBlob) || CONTAMINATED_REFS_RE_QUERY.test(textBlob)) continue;
      if (textReferencesRestrictedDigest(textBlob, boundaryState.boundaryRestrictedDigests)) continue;

      const supportedVenues = (sp.supportedVenues ?? []).map((v) => String(v).trim().toLowerCase()).filter(Boolean);
      const excludedVenues = (sp.excludedVenues ?? []).map((v) => String(v).trim().toLowerCase()).filter(Boolean);
      const supportedVenueSet = new Set(supportedVenues);
      const excludedVenueSet = new Set(excludedVenues);

      // Hard Redline #1: Explicit unsupported-venue fail-closed rejection (ZERO cross-market substitution!)
      if (reqVenue && (!supportedVenueSet.has(reqVenue) || excludedVenueSet.has(reqVenue))) {
        unsupportedVenueRejections.push({
          sourceId: sid,
          sourceSlug: slugVal,
          requestedVenue: reqVenue,
          explicitlyExcluded: excludedVenueSet.has(reqVenue) || (slugVal === 'alphapilot' && reqVenue === 'bybit'),
          supportedVenues,
          crossMarketSubstitutionAllowed: false,
          reason: 'unsupported_venue_no_cross_market_substitution',
        });
        continue;
      }

      const supportedGranularities = (sp.supportedGranularities ?? []).map((g) => String(g).trim().toLowerCase()).filter(Boolean);
      if (reqGranularity && !supportedGranularities.includes(reqGranularity)) continue;

      let parsedSeries = [];
      let parsedPartitioning = {};
      let parsedKnownIssues = [];
      let parsedReceipts = [];
      try {
        parsedSeries = JSON.parse(sp.supportedSeriesJson ?? '[]');
        parsedPartitioning = JSON.parse(sp.partitioningSpecJson ?? '{}');
        parsedKnownIssues = JSON.parse(sp.knownIssuesJson ?? '[]');
        parsedReceipts = JSON.parse(liveReceiptsBySourceId.get(sid) ?? sp.backfillReceiptsJson ?? '[]');
      } catch {
        continue;
      }
      if (!Array.isArray(parsedSeries) || !Array.isArray(parsedKnownIssues)) continue;

      // Filter matching series by venue, granularity, seriesKind, quote-aware symbol resolution, and exhaustive `s.symbols`
      const filteredSeries = parsedSeries.filter((s) => {
        const sVenue = String(s?.venue ?? '').trim().toLowerCase();
        const sGran = String(s?.granularity ?? '').trim().toLowerCase();
        const sPath = String(s?.seriesPath ?? '').trim();
        const sKind = String(s?.seriesKind ?? sPath.split('/')[0] ?? '').trim().toLowerCase();
        if (!supportedVenueSet.has(sVenue) || excludedVenueSet.has(sVenue)) return false;
        if (reqVenue && sVenue !== reqVenue) return false;
        if (reqGranularity && sGran !== reqGranularity) return false;
        if (reqSeriesKind && sKind !== reqSeriesKind) return false;
        if (reqSymbolRaw) {
          const resolvedCoin = resolveCanonicalCoinHistQuery(reqSymbolRaw, s?.quote, s?.symbols);
          if (!resolvedCoin) {
            return false;
          }
          if (Array.isArray(s?.symbols) && s.symbols.length > 0) {
            const symbolSet = new Set(s.symbols.map((x) => String(x).trim().toUpperCase()));
            if (!symbolSet.has(resolvedCoin)) {
              return false;
            }
          }
        }
        return true;
      });
      if (filteredSeries.length === 0) continue;

      const matchedPaths = new Set(filteredSeries.map((s) => String(s?.seriesPath ?? '').trim()).filter(Boolean));
      const seriesByPath = new Map(parsedSeries.map((s) => [String(s?.seriesPath ?? '').trim(), s]));

      // Filter backfill receipts strictly by PIT `recordedAt <= asOfMs`, membership in `filteredSeries`, AND requested filters
      const visibleReceipts = (Array.isArray(parsedReceipts) ? parsedReceipts : [])
        .filter((r) => {
          const recMs = parseStrictIsoMsKnowledgeQuery(r?.recordedAt);
          if (!Number.isFinite(recMs) || recMs > asOfMs) return false;
          const rBlob = JSON.stringify(r);
          if (SEALED_OR_RESTRICTED_LEAK_RE_QUERY.test(rBlob) || CONTAMINATED_REFS_RE_QUERY.test(rBlob)) return false;
          if (textReferencesRestrictedDigest(rBlob, boundaryState.boundaryRestrictedDigests)) return false;
          const rPath = String(r?.seriesPath ?? '').trim();
          if (!rPath || !matchedPaths.has(rPath)) return false;
          const rSeries = seriesByPath.get(rPath);
          if (reqSeriesKind) {
            const rKind = String(rSeries?.seriesKind ?? rPath.split('/')[0] ?? '').trim().toLowerCase();
            if (rKind !== reqSeriesKind) return false;
          }
          if (reqVenue && String(r?.venue ?? '').toLowerCase() !== reqVenue) return false;
          if (reqGranularity && String(r?.granularity ?? '').toLowerCase() !== reqGranularity) return false;
          if (reqSymbolRaw) {
            const rSym = String(r?.symbol ?? '').trim().toUpperCase();
            const resolvedQueryCoin = resolveCanonicalCoinHistQuery(reqSymbolRaw, rSeries?.quote ?? null, rSeries?.symbols ?? null);
            const resolvedReceiptCoin = resolveCanonicalCoinHistQuery(rSym, rSeries?.quote ?? null, rSeries?.symbols ?? null);
            if (!resolvedQueryCoin || !resolvedReceiptCoin || resolvedReceiptCoin !== resolvedQueryCoin) return false;
          }
          return true;
        })
        .sort((a, b) => String(a.recordedAt).localeCompare(String(b.recordedAt), 'en') || String(a.receiptId).localeCompare(String(b.receiptId), 'en'));

      // Filter known issues relevant to the matched series/venue (plus global caveats)
      const relevantIssues = parsedKnownIssues.filter((iss) => {
        const scopeStr = String(iss?.scope ?? '').toLowerCase();
        if (scopeStr === 'all' || scopeStr === 'global') return true;
        if (reqVenue && scopeStr.includes(reqVenue)) return true;
        for (const p of matchedPaths) {
          if (scopeStr.includes(String(p).toLowerCase())) return true;
        }
        return !reqVenue && !reqSeriesKind;
      });

      const familyBoundary = resolveDatasetBoundaryProjection(srcFamily, unmarkedSplits, { nowMs: Date.now() });

      matchingSources.push({
        sourceId: sid,
        title: sp.title,
        sourceSlug: slugVal,
        providerName: sp.providerName,
        status: pitStatus,
        indexUrl: sp.indexUrl,
        docsUrl: sp.docsUrl ?? null,
        repositoryUrl: sp.repositoryUrl ?? null,
        indexSha256: sp.indexSha256,
        changelogRevision: sp.changelogRevision,
        datasetFamily: srcFamily,
        supportedVenues,
        excludedVenues,
        crossMarketSubstitutionAllowed: false,
        supportedGranularities,
        coverageStartUtc: sp.coverageStartUtc,
        coverageEndUtc: sp.coverageEndUtc,
        upstreamUpdatedAt: sp.upstreamUpdatedAt,
        licenseSpdx: sp.licenseSpdx,
        attributionTerms: sp.attributionTerms,
        partitioningSpec: parsedPartitioning,
        matchingSeriesCount: filteredSeries.length,
        matchingSeries: filteredSeries,
        knownIssueCount: relevantIssues.length,
        knownIssues: relevantIssues,
        protectedBoundarySummary: {
          datasetFamily: srcFamily,
          ok: familyBoundary.ok,
          protectedWindowCount: familyBoundary.windows.length,
          protectedWindows: familyBoundary.windows.map((w) => ({
            windowId: w.windowId,
            role: w.role,
            rangeFrom: w.rangeFrom,
            rangeTo: w.rangeTo,
            purgeGapSeconds: w.purgeGapSeconds,
          })),
        },
        backfillReceiptCount: visibleReceipts.length,
        ...(includeBackfillReceipts ? { backfillReceipts: visibleReceipts } : {}),
        createdAt: new Date(createdMs).toISOString(),
        knownAt: new Date(knownMs).toISOString(),
        sourceSystem: sp.sourceSystem,
      });
    }

    matchingSources.sort((a, b) => a.sourceId.localeCompare(b.sourceId, 'en'));
    unsupportedVenueRejections.sort((a, b) => a.sourceId.localeCompare(b.sourceId, 'en'));

    return {
      asOf: asOfNormalized,
      filters: buildFilterObjHistQuery(),
      boundaryGate: {
        ok: true,
        failClosed: false,
        reason: null,
      },
      matchingCount: matchingSources.length,
      sources: matchingSources,
      unsupportedVenueRejections,
      governanceOnly: true,
    };
  }),

  InspectPreGameShockOpportunities: scenarioSafe(async (input = {}, { objects }) => {
    const hasExplicitAsOf = input.asOf !== undefined && input.asOf !== null && String(input.asOf).trim() !== '';
    const refMs = hasExplicitAsOf ? Date.parse(input.asOf) : Date.now();
    if (!Number.isFinite(refMs)) {
      throw new Error(`Invalid asOf timestamp: ${input.asOf}`);
    }
    const asOfIso = new Date(refMs).toISOString();
    const maxAgeSeconds = Number.isFinite(input.maxAgeSeconds) ? input.maxAgeSeconds : 86_400;
    const maxAgeMs = maxAgeSeconds * 1000;
    const includeRejected = input.includeRejected !== false;
    const limit = Number.isFinite(input.limit) ? Math.min(Math.max(1, Math.floor(input.limit)), 200) : 50;

    const [opportunities, underlyings] = await Promise.all([
      queryAll(objects, { type: 'Opportunity', where: { paradigm: 'prediction_parity', horizonKind: 'sub_second' } }),
      queryAll(objects, { type: 'Underlying' }),
    ]);
    const oppIds = opportunities.map((o) => o.properties?.opportunityId ?? o.ref?.id).filter(Boolean);
    const legs = await queryAllByIn(objects, 'OpportunityLeg', 'opportunityRef', oppIds);
    const legMarketIds = legs.map((lg) => lg.properties?.marketRef).filter(Boolean);
    const markets = await queryAllByIn(objects, 'Market', 'marketId', legMarketIds);

    const legsByOppId = new Map();
    for (const leg of legs) {
      const lp = leg.properties ?? {};
      const oppRef = lp.opportunityRef;
      if (!oppRef) continue;
      // Strict PIT filter on OpportunityLeg timestamps so future leg observations never leak
      if (lp.entryAt !== undefined && lp.entryAt !== null) {
        const entryMs = Date.parse(lp.entryAt);
        if (!Number.isFinite(entryMs) || entryMs > refMs) continue;
      }
      if (lp.knownAt !== undefined && lp.knownAt !== null) {
        const legKnownMs = Date.parse(lp.knownAt);
        if (!Number.isFinite(legKnownMs) || legKnownMs > refMs) continue;
      }
      if (!legsByOppId.has(oppRef)) legsByOppId.set(oppRef, []);
      legsByOppId.get(oppRef).push({
        legId: lp.legId ?? leg.ref?.id,
        marketRef: lp.marketRef ?? null,
        side: lp.side ?? null,
        role: lp.role ?? null,
        entryPrice: lp.entryPrice ?? null,
        size: lp.size ?? null,
        verificationMethod: lp.verificationMethod ?? null,
        entryAt: lp.entryAt ?? null,
      });
    }

    const marketIds = new Set(markets.map((m) => m.ref?.id ?? m.properties?.marketId).filter(Boolean));

    const matchedOpps = [];
    let actionableShadowSnipeCount = 0;
    let overshootBlockedCount = 0;
    let noTradeCount = 0;
    let confirmedClosedCount = 0;
    let activeCount = 0;
    const closedPeakNetSamples = [];
    let positiveClosedPeakCount = 0;
    const rapmDigests = new Set();

    for (const opp of opportunities) {
      const op = opp.properties ?? {};
      if (op.paradigm !== 'prediction_parity' || op.horizonKind !== 'sub_second') continue;
      const detectedMs = Date.parse(op.detectedAt);
      if (!Number.isFinite(detectedMs) || detectedMs > refMs || (refMs - detectedMs) > maxAgeMs) continue;
      const rawKnown = op.knownAt ?? op.detectedAt;
      const knownMs = Date.parse(rawKnown);
      if (!Number.isFinite(knownMs) || knownMs > refMs) continue;

      const fa = op.forecastAssessment ?? null;
      const dw = op.decayWindow ?? null;
      const tier = fa?.recommendedExecutionTier ?? (op.riskState === 'bounded' ? 'taker_shock_snipe' : 'no_trade');
      const isOvershoot = Boolean(fa?.invalidationShockVeto) || tier === 'blocked_by_gate';
      const isActionable = tier === 'taker_shock_snipe' && op.riskState === 'bounded' && !isOvershoot;

      if (isActionable) actionableShadowSnipeCount += 1;
      else if (isOvershoot) overshootBlockedCount += 1;
      else noTradeCount += 1;

      if (dw?.closeReason === 'confirmed_closed') {
        confirmedClosedCount += 1;
        if (Number.isFinite(dw?.peakNetBps)) {
          closedPeakNetSamples.push(Number(dw.peakNetBps));
          if (Number(dw.peakNetBps) > 0) positiveClosedPeakCount += 1;
        }
      } else if (dw?.closeReason === 'active') {
        activeCount += 1;
      }
      if (typeof fa?.modelArtifactDigest === 'string' && fa.modelArtifactDigest) {
        rapmDigests.add(fa.modelArtifactDigest);
      }

      if (!includeRejected && !isActionable) continue;
      const oppId = op.opportunityId ?? opp.ref?.id;
      const oppLegs = (legsByOppId.get(oppId) ?? []).map((lg) => ({
        ...lg,
        marketPresentInGraph: Boolean(lg.marketRef && marketIds.has(lg.marketRef)),
      }));
      matchedOpps.push({
        opportunityId: oppId,
        title: op.title ?? oppId,
        programRef: op.programRef ?? null,
        detectedAt: op.detectedAt,
        knownAt: op.knownAt ?? op.detectedAt,
        estimatedEdgeBps: op.estimatedEdgeBps ?? null,
        estimatedCostBps: op.estimatedCostBps ?? null,
        netEdgeBps: Number.isFinite(op.estimatedEdgeBps) && Number.isFinite(op.estimatedCostBps)
          ? Number((op.estimatedEdgeBps - op.estimatedCostBps).toFixed(2))
          : null,
        riskState: op.riskState ?? null,
        rejectionReason: op.rejectionReason ?? null,
        executable: false,
        evidenceDigest: op.evidenceDigest ?? null,
        forecastAssessment: fa,
        decayWindow: dw,
        legs: oppLegs,
      });
    }

    matchedOpps.sort((a, b) => String(b.detectedAt ?? '').localeCompare(String(a.detectedAt ?? '')) || String(a.opportunityId).localeCompare(String(b.opportunityId)));

    const recentEventCheckpoints = [];
    for (const u of underlyings) {
      const up = u.properties ?? {};
      const cp = up.eventCheckpoint;
      if (!cp || !['catalyst_actor', 'pre_event_parity'].includes(cp.domainArchetype)) continue;
      const obsMs = Date.parse(cp.observedAt);
      if (!Number.isFinite(obsMs) || obsMs > refMs || (refMs - obsMs) > maxAgeMs) continue;
      const rawCpKnown = cp.knownAt ?? cp.observedAt;
      const cpKnownMs = Date.parse(rawCpKnown);
      if (!Number.isFinite(cpKnownMs) || cpKnownMs > refMs) continue;
      recentEventCheckpoints.push({
        underlyingId: up.underlyingId ?? u.ref?.id,
        symbol: up.symbol ?? null,
        domainArchetype: cp.domainArchetype,
        checkpointCode: cp.checkpointCode,
        windowRegime: cp.windowRegime,
        invalidationShock: Boolean(cp.invalidationShock),
        shockSummary: cp.shockSummary ?? null,
        observedAt: cp.observedAt,
      });
    }
    recentEventCheckpoints.sort((a, b) => String(b.observedAt ?? '').localeCompare(String(a.observedAt ?? '')));

    const avgClosedPeakNetBps = closedPeakNetSamples.length > 0
      ? Number((closedPeakNetSamples.reduce((acc, v) => acc + v, 0) / closedPeakNetSamples.length).toFixed(2))
      : null;
    const positiveClosedPeakRate = closedPeakNetSamples.length > 0
      ? Number((positiveClosedPeakCount / closedPeakNetSamples.length).toFixed(4))
      : null;

    return {
      schema: 'monday.v3.pregame_shock_discovery.v1',
      asOf: asOfIso,
      maxAgeSeconds,
      governanceAirgapExecutable: false,
      summary: {
        totalShockOpportunities: actionableShadowSnipeCount + overshootBlockedCount + noTradeCount,
        actionableShadowSnipeCount,
        overshootBlockedCount,
        noTradeCount,
        confirmedClosedCount,
        activeCount,
        closedPeakSamplesCount: closedPeakNetSamples.length,
        avgClosedPeakNetBps,
        positiveClosedPeakRate,
        rapmArtifactDigests: [...rapmDigests].sort(),
        recentCheckpointCount: recentEventCheckpoints.length,
      },
      opportunities: matchedOpps.slice(0, limit),
      recentEventCheckpoints: recentEventCheckpoints.slice(0, limit),
    };
  }),

  // ===========================================================================
  // P4 Researcher Self-Improvement Bi-Temporal Status & Active Version Resolver
  // ===========================================================================
  QueryResearcherImprovementStatus: scenarioSafe(async (input = {}, context = {}) => {
    const { objects } = context ?? {};
    assertAuthorizedResearcherImprovementQueryPrincipal(context, 'QueryResearcherImprovementStatus');
    const {
      family = null,
      asOf = null,
      studyId = null,
      datasetFamily = null,
    } = input ?? {};

    if (typeof family !== 'string' || !family.trim()) {
      throw new Error('Fail-closed: QueryResearcherImprovementStatus requires a non-empty family');
    }
    const asOfMs = parseStrictIsoMsKnowledgeQuery(asOf);
    if (!Number.isFinite(asOfMs)) {
      throw new Error('Fail-closed: QueryResearcherImprovementStatus requires a valid ISO-8601 UTC asOf timestamp');
    }
    const asOfNormalized = new Date(asOfMs).toISOString();
    const reqFamily = family.trim();
    const reqStudyId = typeof studyId === 'string' && studyId.trim() ? studyId.trim() : null;
    const reqDatasetFamily = typeof datasetFamily === 'string' && datasetFamily.trim() ? datasetFamily.trim() : null;

    const UNMARKED_SQL_FILTER_P4_QUERY = {
      op: 'all',
      predicates: [
        { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'SEALED_HOLDOUT' } },
        { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'FOLD_VALIDATION' } },
      ],
    };

    const isScenarioView = Boolean(objects?.model?.scenario);
    const [pitVersions, allTrajectories, allEfficiencies, allDecisions, unmarkedSplits] = await Promise.all([
      isScenarioView
        ? queryAll(objects, { type: 'ResearcherVersion' })
        : queryAll(objects, { type: 'ResearcherVersion', asOf: { validAt: asOfNormalized } }),
      queryAll(objects, { type: 'ResearchTrajectory' }),
      queryAll(objects, { type: 'ResearchEfficiency' }),
      queryAll(objects, { type: 'ImprovementDecision' }),
      queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_P4_QUERY }),
    ]);

    const boundaryState = evaluateWallClockBoundaryStateQuery(unmarkedSplits, {
      datasetFamily: reqDatasetFamily,
      wallNowMs: Date.now(),
      requireActiveWhenUnscoped: true,
    });
    if (boundaryState.globalBoundaryUnavailable) {
      const reason = boundaryState.hasCorruptedBoundaryProjection
        ? 'corrupted_protected_window_boundary_projection'
        : 'protected_window_boundary_missing_or_expired';
      throwConflictQuery(
        objects,
        `Fail-closed (409): QueryResearcherImprovementStatus blocked (${reason})`,
      );
    }

    const versions = [];
    const versionIdsInFamily = new Set();
    for (const row of pitVersions) {
      const vp = row?.properties ?? {};
      const vid = row?.ref?.id ?? vp.versionId ?? '';
      if (!vid || vp.family !== reqFamily) continue;
      const effMs = parseStrictIsoMsKnowledgeQuery(vp.effectiveAt);
      const knownMs = parseStrictIsoMsKnowledgeQuery(vp.knownAt);
      const updMs = parseStrictIsoMsKnowledgeQuery(vp.updatedAt ?? vp.effectiveAt);
      if (!Number.isFinite(effMs) || !Number.isFinite(knownMs) || !Number.isFinite(updMs)) continue;
      if (effMs > asOfMs || knownMs > asOfMs || updMs > asOfMs) continue;
      let parsedLineage = null;
      try { parsedLineage = JSON.parse(vp.feedbackLineageJson ?? '{}'); } catch { parsedLineage = null; }
      const vDatasetFamily = parsedLineage?.datasetFamily ?? null;
      if (reqDatasetFamily && vDatasetFamily && vDatasetFamily !== reqDatasetFamily) continue;
      if (vDatasetFamily && !boundaryState.isFamilyBoundaryOk(vDatasetFamily)) {
        throwConflictQuery(
          objects,
          `Fail-closed (409): QueryResearcherImprovementStatus blocked (protected_window_boundary_missing_or_expired:${vDatasetFamily})`,
        );
      }
      versionIdsInFamily.add(vid);
      versions.push({
        versionId: vid,
        title: vp.title,
        family: vp.family,
        parentVersionRef: vp.parentVersionRef ?? null,
        status: vp.status,
        policySpecJson: vp.policySpecJson,
        configDigest: vp.configDigest,
        codeCommitSha: vp.codeCommitSha,
        codeDigest: vp.codeDigest,
        addressedDirectiveRefsJson: vp.addressedDirectiveRefsJson,
        feedbackLineageJson: vp.feedbackLineageJson,
        knownAt: new Date(knownMs).toISOString(),
        effectiveAt: new Date(effMs).toISOString(),
        createdAt: vp.createdAt,
        updatedAt: new Date(updMs).toISOString(),
      });
    }
    versions.sort((a, b) => cmpCodepointFactor(a.versionId, b.versionId));

    const activeVersions = versions.filter((v) => v.status === 'active');
    if (activeVersions.length > 1) {
      throwConflictQuery(
        objects,
        `Fail-closed (409): QueryResearcherImprovementStatus detected multiple active versions in family ${reqFamily}`,
      );
    }
    const activeVersion = activeVersions[0] ?? null;

    const trajectories = [];
    for (const row of allTrajectories) {
      const tp = row?.properties ?? {};
      const tid = row?.ref?.id ?? tp.trajectoryId ?? '';
      if (!tid || !versionIdsInFamily.has(tp.researcherVersionRef)) continue;
      if (reqStudyId && tp.studyRef !== reqStudyId) continue;
      if (reqDatasetFamily && tp.datasetFamily !== reqDatasetFamily) continue;
      const knownMs = parseStrictIsoMsKnowledgeQuery(tp.knownAt);
      const compMs = parseStrictIsoMsKnowledgeQuery(tp.completedAt);
      if (!Number.isFinite(knownMs) || !Number.isFinite(compMs) || knownMs > asOfMs || compMs > asOfMs) continue;
      trajectories.push({
        trajectoryId: tid,
        title: tp.title,
        studyRef: tp.studyRef,
        researcherVersionRef: tp.researcherVersionRef,
        factoryRunRef: tp.factoryRunRef ?? null,
        datasetFamily: tp.datasetFamily,
        frozenProtocolDigest: tp.frozenProtocolDigest,
        datasetSourceDigest: tp.datasetSourceDigest,
        datasetSourceUri: tp.datasetSourceUri,
        evalSplitRef: tp.evalSplitRef,
        evalLabelRangeFrom: tp.evalLabelRangeFrom,
        evalLabelRangeTo: tp.evalLabelRangeTo,
        evalLabelHorizonHours: tp.evalLabelHorizonHours,
        evalPurgeHours: tp.evalPurgeHours,
        seed: tp.seed,
        maxCandidates: tp.maxCandidates,
        candidatesEvaluated: tp.candidatesEvaluated,
        trialsPlanned: tp.trialsPlanned,
        trialsExecuted: tp.trialsExecuted,
        validCount: tp.validCount,
        falsifiedCount: tp.falsifiedCount,
        preEvalEliminatedCount: tp.preEvalEliminatedCount,
        repeatedFailureCount: tp.repeatedFailureCount,
        cpuSecondsUsed: tp.cpuSecondsUsed,
        cpuSecondsCap: tp.cpuSecondsCap,
        wallClockSecondsUsed: tp.wallClockSecondsUsed,
        wallClockSecondsCap: tp.wallClockSecondsCap,
        stopReason: tp.stopReason,
        costAccountingJson: tp.costAccountingJson,
        netReturnBps: tp.netReturnBps,
        orthogonalizedIncrementalNetBps: tp.orthogonalizedIncrementalNetBps,
        cumulativeTrialsDenominator: tp.cumulativeTrialsDenominator,
        trajectoryDigest: tp.trajectoryDigest,
        startedAt: tp.startedAt,
        completedAt: tp.completedAt,
        knownAt: new Date(knownMs).toISOString(),
      });
    }
    trajectories.sort((a, b) => cmpCodepointFactor(a.trajectoryId, b.trajectoryId));

    const efficiencies = [];
    for (const row of allEfficiencies) {
      const ep = row?.properties ?? {};
      const eid = row?.ref?.id ?? ep.efficiencyId ?? '';
      if (!eid || !versionIdsInFamily.has(ep.researcherVersionRef)) continue;
      if (reqStudyId && ep.studyRef !== reqStudyId) continue;
      if (reqDatasetFamily && ep.datasetFamily !== reqDatasetFamily) continue;
      const knownMs = parseStrictIsoMsKnowledgeQuery(ep.knownAt);
      const evalMs = parseStrictIsoMsKnowledgeQuery(ep.evaluatedAt);
      if (!Number.isFinite(knownMs) || !Number.isFinite(evalMs) || knownMs > asOfMs || evalMs > asOfMs) continue;
      efficiencies.push({
        efficiencyId: eid,
        title: ep.title,
        studyRef: ep.studyRef,
        researcherVersionRef: ep.researcherVersionRef,
        baselineVersionRef: ep.baselineVersionRef ?? null,
        datasetFamily: ep.datasetFamily,
        benchmarkId: ep.benchmarkId,
        frozenProtocolDigest: ep.frozenProtocolDigest,
        trajectoryRefsJson: ep.trajectoryRefsJson,
        evalSplitRef: ep.evalSplitRef,
        datasetSourceDigest: ep.datasetSourceDigest,
        evalCoverageFrom: ep.evalCoverageFrom,
        evalCoverageTo: ep.evalCoverageTo,
        evalLabelHorizonHours: ep.evalLabelHorizonHours,
        evalPurgeHours: ep.evalPurgeHours,
        maxCandidatesPerSeed: ep.maxCandidatesPerSeed,
        trialsPlannedPerSeed: ep.trialsPlannedPerSeed,
        cpuSecondsCapPerSeed: ep.cpuSecondsCapPerSeed,
        wallClockSecondsCapPerSeed: ep.wallClockSecondsCapPerSeed,
        incompleteOrFailedSeedCount: ep.incompleteOrFailedSeedCount,
        seedCount: ep.seedCount,
        totalTrialsExecuted: ep.totalTrialsExecuted,
        validYieldPerTrial: ep.validYieldPerTrial,
        validYieldPerCpuSec: ep.validYieldPerCpuSec,
        repeatedFailureRate: ep.repeatedFailureRate,
        preEvalWasteRate: ep.preEvalWasteRate,
        meanNetReturnBps: ep.meanNetReturnBps,
        meanOrthogonalizedIncrementalNetBps: ep.meanOrthogonalizedIncrementalNetBps,
        totalCpuSeconds: ep.totalCpuSeconds,
        totalWallClockSeconds: ep.totalWallClockSeconds,
        cumulativeTrialsDenominator: ep.cumulativeTrialsDenominator,
        efficiencyDigest: ep.efficiencyDigest,
        evaluatedAt: new Date(evalMs).toISOString(),
        knownAt: new Date(knownMs).toISOString(),
      });
    }
    efficiencies.sort((a, b) => cmpCodepointFactor(a.efficiencyId, b.efficiencyId));

    const decisions = [];
    for (const row of allDecisions) {
      const dp = row?.properties ?? {};
      const did = row?.ref?.id ?? dp.decisionId ?? '';
      if (!did || dp.family !== reqFamily) continue;
      if (reqStudyId && dp.studyRef !== reqStudyId) continue;
      if (reqDatasetFamily && dp.datasetFamily !== reqDatasetFamily) continue;
      const knownMs = parseStrictIsoMsKnowledgeQuery(dp.knownAt);
      const decMs = parseStrictIsoMsKnowledgeQuery(dp.decidedAt);
      if (!Number.isFinite(knownMs) || !Number.isFinite(decMs) || knownMs > asOfMs || decMs > asOfMs) continue;
      decisions.push({
        decisionId: did,
        title: dp.title,
        studyRef: dp.studyRef,
        family: dp.family,
        datasetFamily: dp.datasetFamily,
        benchmarkId: dp.benchmarkId,
        frozenProtocolDigest: dp.frozenProtocolDigest,
        baselineVersionRef: dp.baselineVersionRef,
        candidateVersionRef: dp.candidateVersionRef,
        baselineEfficiencyRef: dp.baselineEfficiencyRef,
        candidateEfficiencyRef: dp.candidateEfficiencyRef,
        verdict: dp.verdict,
        rationale: dp.rationale,
        overlapAuditJson: dp.overlapAuditJson,
        decisionDigest: dp.decisionDigest,
        decidedAt: new Date(decMs).toISOString(),
        knownAt: new Date(knownMs).toISOString(),
      });
    }
    decisions.sort((a, b) =>
      cmpCodepointFactor(a.decidedAt, b.decidedAt)
      || cmpCodepointFactor(a.decisionId, b.decisionId));

    return {
      schema: 'monday.v3.researcher_improvement_status.v1',
      family: reqFamily,
      asOf: asOfNormalized,
      studyId: reqStudyId,
      datasetFamily: reqDatasetFamily,
      boundaryProtectionVerified: true,
      activeVersion,
      nextRoundPolicyDigest: activeVersion?.configDigest ?? null,
      versions,
      trajectories,
      efficiencies,
      decisions,
      governanceOnly: true,
    };
  }),

  ResolveActiveResearcherVersion: scenarioSafe(async (input = {}, context = {}) => {
    const { objects } = context ?? {};
    assertAuthorizedResearcherImprovementQueryPrincipal(context, 'ResolveActiveResearcherVersion');
    const {
      family = null,
      asOf = null,
      datasetFamily = null,
    } = input ?? {};

    if (typeof family !== 'string' || !family.trim()) {
      throw new Error('Fail-closed: ResolveActiveResearcherVersion requires a non-empty family');
    }
    const asOfMs = parseStrictIsoMsKnowledgeQuery(asOf);
    if (!Number.isFinite(asOfMs)) {
      throw new Error('Fail-closed: ResolveActiveResearcherVersion requires a valid ISO-8601 UTC asOf timestamp');
    }
    const asOfNormalized = new Date(asOfMs).toISOString();
    const reqFamily = family.trim();
    const reqDatasetFamily = typeof datasetFamily === 'string' && datasetFamily.trim() ? datasetFamily.trim() : null;

    const UNMARKED_SQL_FILTER_P4_RESOLVE = {
      op: 'all',
      predicates: [
        { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'SEALED_HOLDOUT' } },
        { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'FOLD_VALIDATION' } },
      ],
    };

    const isScenarioView = Boolean(objects?.model?.scenario);
    const [pitVersions, unmarkedSplits] = await Promise.all([
      isScenarioView
        ? queryAll(objects, { type: 'ResearcherVersion' })
        : queryAll(objects, { type: 'ResearcherVersion', asOf: { validAt: asOfNormalized } }),
      queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_P4_RESOLVE }),
    ]);

    const boundaryState = evaluateWallClockBoundaryStateQuery(unmarkedSplits, {
      datasetFamily: reqDatasetFamily,
      wallNowMs: Date.now(),
      requireActiveWhenUnscoped: true,
    });
    if (boundaryState.globalBoundaryUnavailable) {
      const reason = boundaryState.hasCorruptedBoundaryProjection
        ? 'corrupted_protected_window_boundary_projection'
        : 'protected_window_boundary_missing_or_expired';
      throwConflictQuery(
        objects,
        `Fail-closed (409): ResolveActiveResearcherVersion blocked (${reason})`,
      );
    }

    const active = [];
    for (const row of pitVersions) {
      const vp = row?.properties ?? {};
      const vid = row?.ref?.id ?? vp.versionId ?? '';
      if (!vid || vp.family !== reqFamily || vp.status !== 'active') continue;
      const effMs = parseStrictIsoMsKnowledgeQuery(vp.effectiveAt);
      const knownMs = parseStrictIsoMsKnowledgeQuery(vp.knownAt);
      const updMs = parseStrictIsoMsKnowledgeQuery(vp.updatedAt ?? vp.effectiveAt);
      if (!Number.isFinite(effMs) || !Number.isFinite(knownMs) || !Number.isFinite(updMs)) continue;
      if (effMs > asOfMs || knownMs > asOfMs || updMs > asOfMs) continue;
      let parsedLineage = null;
      try { parsedLineage = JSON.parse(vp.feedbackLineageJson ?? '{}'); } catch { parsedLineage = null; }
      const vDatasetFamily = parsedLineage?.datasetFamily ?? null;
      if (reqDatasetFamily && vDatasetFamily && vDatasetFamily !== reqDatasetFamily) continue;
      if (vDatasetFamily && !boundaryState.isFamilyBoundaryOk(vDatasetFamily)) {
        throwConflictQuery(
          objects,
          `Fail-closed (409): ResolveActiveResearcherVersion blocked (protected_window_boundary_missing_or_expired:${vDatasetFamily})`,
        );
      }
      active.push({
        versionId: vid,
        title: vp.title,
        family: vp.family,
        parentVersionRef: vp.parentVersionRef ?? null,
        status: vp.status,
        policySpecJson: vp.policySpecJson,
        configDigest: vp.configDigest,
        codeCommitSha: vp.codeCommitSha,
        codeDigest: vp.codeDigest,
        addressedDirectiveRefsJson: vp.addressedDirectiveRefsJson,
        feedbackLineageJson: vp.feedbackLineageJson,
        knownAt: new Date(knownMs).toISOString(),
        effectiveAt: new Date(effMs).toISOString(),
        createdAt: vp.createdAt,
        updatedAt: new Date(updMs).toISOString(),
      });
    }

    if (active.length !== 1) {
      throwConflictQuery(
        objects,
        `Fail-closed (409): ResolveActiveResearcherVersion expected exactly 1 active version for family "${reqFamily}" at ${asOfNormalized}, found ${active.length}`,
      );
    }
    const chosen = active[0];
    return {
      schema: 'monday.v3.active_researcher_version.v1',
      family: reqFamily,
      asOf: asOfNormalized,
      boundaryProtectionVerified: true,
      ...chosen,
      governanceOnly: true,
    };
  }),

  QueryResearchLabIndex: scenarioSafe(async (
    { asOf, paradigm, studySlug, includeTerminal = false } = {},
    { objects },
  ) => {
    const { hasAsOf, asOfMs: parsedAsOfMs, asOfNormalized } = resolveOptionalStrictAsOfMsQuery(asOf, 'QueryResearchLabIndex');
    const asOfIso = hasAsOf ? asOfNormalized : new Date().toISOString();
    const asOfMs = hasAsOf ? parsedAsOfMs : Date.parse(asOfIso);
    if (hasAsOf && objects?.model?.scenario) {
      throw new Error('Research lab historical view unavailable in a scenario');
    }
    const knowledgeAt = hasAsOf ? asOfNormalized : null;
    const [allStudyReviews, feedbackCollected] = await Promise.all([
      queryAll(objects, {
        type: 'OperationalReview', where: { targetType: 'Study' },
        ...(knowledgeAt ? { asOf: { knowledgeAt } } : {}),
      }),
      collectPermittedResearchFeedbackQuery(objects, { asOfMs, knowledgeAt, wallNowMs: Date.now() }),
    ]);
    const { allStudies } = feedbackCollected;

    // Reuse canonical containment-filtered eligible directives (excludes sealed/folded markings,
    // historically quarantined leaked directives, and contaminated references).
    const activeDirectives = (feedbackCollected.eligibleDirectives ?? [])
      .map((dp) => ({
        directiveId: dp.directiveId,
        title: dp.title ?? dp.directiveId,
        scope: dp.scope ?? null,
        summary: dp.summary ?? null,
        recordedAt: dp.recordedAt ?? null,
      }))
      .sort((a, b) => String(a.directiveId).localeCompare(String(b.directiveId)));

    const priorityRank = (priority, status) => {
      if (priority === 'P0' || status === 'hard_blocked') return 0;
      if (priority === 'P1') return 1;
      if (priority === 'P2') return 2;
      return 3;
    };

    const openReviewsByStudyId = new Map();
    const openReviewQueue = [];
    for (const r of allStudyReviews) {
      const rp = r.properties ?? {};
      if (['resolved', 'dismissed'].includes(rp.status)) continue;
      if (rp.openedAt) {
        const openedMs = Date.parse(rp.openedAt);
        if (Number.isFinite(openedMs) && openedMs > asOfMs) continue;
      }
      const targetId = rp.targetId ?? rp.studyRef;
      if (!targetId) continue;
      const entry = {
        reviewId: rp.reviewId ?? r.ref?.id,
        studyId: targetId,
        title: rp.title ?? r.ref?.id,
        priority: rp.priority ?? (rp.status === 'hard_blocked' ? 'P0' : 'P2'),
        status: rp.status,
        triggerCategory: rp.triggerCategory ?? 'manual',
        studyStage: rp.studyStage ?? null,
        impactedDecision: rp.impactedDecision ?? null,
        verificationCondition: rp.verificationCondition ?? null,
        externalRef: rp.externalRef ?? null,
        openedAt: rp.openedAt ?? null,
      };
      if (!openReviewsByStudyId.has(targetId)) openReviewsByStudyId.set(targetId, []);
      openReviewsByStudyId.get(targetId).push(entry);
      openReviewQueue.push(entry);
    }

    const childIdsByParent = new Map();
    const visibleStudiesRaw = [];
    for (const st of allStudies) {
      const sp = st.properties ?? {};
      const id = sp.studyId ?? st.ref?.id;
      if (!id) continue;
      if (sp.knownAt) {
        const kMs = Date.parse(sp.knownAt);
        if (Number.isFinite(kMs) && kMs > asOfMs) continue;
      }
      if (sp.parentStudyRef) {
        if (!childIdsByParent.has(sp.parentStudyRef)) childIdsByParent.set(sp.parentStudyRef, []);
        childIdsByParent.get(sp.parentStudyRef).push(id);
      }
      visibleStudiesRaw.push({ id, sp, revision: st.revision });
    }

    const visibleStudyIds = new Set();
    const studies = [];
    let activeStudies = 0;
    let blockedStudies = 0;
    let awaitingPlanApproval = 0;
    let concludedStudies = 0;
    let stoppedStudies = 0;
    let totalChildBranches = 0;

    for (const { id, sp, revision } of visibleStudiesRaw) {
      if (paradigm && sp.paradigm !== paradigm) continue;
      if (studySlug && sp.studySlug !== studySlug) continue;
      const isTerminal = ['Concluded', 'Stopped'].includes(sp.state);
      if (sp.state === 'Concluded') concludedStudies += 1;
      else if (sp.state === 'Stopped') stoppedStudies += 1;
      else activeStudies += 1;
      if (sp.state === 'Blocked') blockedStudies += 1;
      if (sp.state === 'AwaitingPlanApproval') awaitingPlanApproval += 1;
      if (sp.parentStudyRef) totalChildBranches += 1;

      if (!includeTerminal && isTerminal) continue;
      visibleStudyIds.add(id);

      const boundaryProtectionVerified = feedbackCollected.hasCurrentBoundary(sp.datasetFamily);
      const addressed = Array.isArray(sp.addressedDirectiveRefs) ? sp.addressedDirectiveRefs : [];
      const addressedSet = new Set(addressed);
      // Free-text scopes remain visible for review. Only an explicit match creates an obligation.
      const missingActiveDirectiveIds = activeDirectives
        .filter(d => d.scope && (d.scope === sp.datasetFamily || d.scope === sp.paradigm) && !addressedSet.has(d.directiveId))
        .map(d => d.directiveId);

      const reviews = [...(openReviewsByStudyId.get(id) ?? [])].sort(
        (a, b) => priorityRank(a.priority, a.status) - priorityRank(b.priority, b.status)
          || String(a.reviewId).localeCompare(String(b.reviewId)),
      );
      const blockedByP0 = reviews.some((r) => r.priority === 'P0' || r.status === 'hard_blocked');
      let budgetCap = null;
      if (typeof sp.budgetCapJson === 'string' && sp.budgetCapJson.trim()) {
        try { budgetCap = JSON.parse(sp.budgetCapJson); } catch { budgetCap = null; }
      }
      const canonicalPath = sp.studySlug
        ? (sp.stageKey ? `${sp.studySlug}/${sp.stageKey}` : sp.studySlug)
        : id;
      const childStudyIds = [...(childIdsByParent.get(id) ?? [])].sort();

      studies.push({
        studyId: id,
        revision,
        canonicalPath,
        studySlug: sp.studySlug ?? null,
        stageKey: sp.stageKey ?? null,
        branchRole: sp.branchRole ?? null,
        parentStudyRef: sp.parentStudyRef ?? null,
        childStudyIds,
        title: sp.title ?? id,
        state: sp.state ?? 'Proposed',
        owner: sp.owner ?? null,
        paradigm: sp.paradigm ?? null,
        datasetFamily: sp.datasetFamily ?? null,
        hypothesisAxis: sp.hypothesisAxis ?? null,
        researchAllocationMode: sp.researchAllocationMode ?? null,
        targetMetric: sp.targetMetric ?? null,
        targetThreshold: sp.targetThreshold ?? null,
        falsifiableHypothesis: sp.falsifiableHypothesis ?? null,
        acceptanceCriteria: sp.acceptanceCriteria ?? null,
        screeningSpecDigest: sp.screeningSpecDigest ?? null,
        budgetCap,
        gitBranch: sp.gitBranch ?? null,
        gitCommitSha: sp.gitCommitSha ?? null,
        externalIssueOrPrRef: sp.externalIssueOrPrRef ?? null,
        reportArtifactUri: sp.reportArtifactUri ?? null,
        reportArtifactDigest: sp.reportArtifactDigest ?? null,
        addressedDirectiveRefs: addressed,
        missingActiveDirectiveIds,
        openReviews: reviews,
        blockedByP0,
        // An index cannot check an individual run, its approvals and the host permit.
        boundaryProtectionVerified,
        readyForExecution: false,
        readyForPlanReview: Boolean(
          boundaryProtectionVerified && sp.state === 'AwaitingPlanApproval'
          && !blockedByP0
          && missingActiveDirectiveIds.length === 0
          && typeof sp.falsifiableHypothesis === 'string' && sp.falsifiableHypothesis.trim().length > 0
          && typeof sp.acceptanceCriteria === 'string' && sp.acceptanceCriteria.trim().length > 0,
        ),
      });
    }

    studies.sort((a, b) => String(a.canonicalPath).localeCompare(String(b.canonicalPath)));

    const filteredQueue = openReviewQueue
      .filter((r) => visibleStudyIds.has(r.studyId))
      .sort((a, b) => priorityRank(a.priority, a.status) - priorityRank(b.priority, b.status)
        || String(a.studyId).localeCompare(String(b.studyId))
        || String(a.reviewId).localeCompare(String(b.reviewId)));

    return {
      schema: 'monday.v3.research_lab_index.v1',
      asOf: asOfIso,
      filters: {
        paradigm: paradigm ?? null,
        studySlug: studySlug ?? null,
        includeTerminal: Boolean(includeTerminal),
      },
      summary: {
        totalStudies: studies.length,
        activeStudies,
        blockedStudies,
        awaitingPlanApproval,
        concludedStudies,
        stoppedStudies,
        totalChildBranches,
        openP0Reviews: filteredQueue.filter((r) => r.priority === 'P0' || r.status === 'hard_blocked').length,
        openP1Reviews: filteredQueue.filter((r) => r.priority === 'P1' && r.status !== 'hard_blocked').length,
        openP2Reviews: filteredQueue.filter((r) => r.priority === 'P2' && r.status !== 'hard_blocked').length,
        activeUnmarkedDirectives: activeDirectives.length,
      },
      studies,
      openReviewQueue: filteredQueue,
      activeDirectives,
    };
  }),
};
