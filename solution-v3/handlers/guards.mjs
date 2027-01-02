// MondayV3 (v3.1.0) pure submission-guard Functions (re-evaluated under write lock by @mdn-foundry/engine).
// Zero external I/O, zero hot-path side effects.
import { canAttestReplication, canFreezeReplication, replicationBudgetMode, replicationMode, replicationPrincipal } from './replication.mjs';
import {
  canPrecommitForward, canVerifyForward, forwardSplitAllowed, forwardSplitConflict, matchesForwardRecipe, readForwardDesign, reviewedForwardRun,
} from './forward-replication.mjs';
import { FORWARD_REQUEST_SCHEMA, CEX_REPLAY_FAMILIES, cexReplayActor, parseCexReplayRequest, parseCexReplayResult, replayHash } from './cex-replay.mjs';
import { validateFactorAst, validateStrategyConfigJson } from './factor-ast-validator.mjs';
import {
  FACTORY_ADMISSION_OUTCOMES,
  FACTORY_ELIMINATION_STAGES,
  FACTORY_RUN_STOP_REASONS,
  FACTOR_CATEGORIES,
  FACTOR_COMMIT_SHA_RE,
  FACTOR_CONSUMER_KINDS,
  FACTOR_SHA256_RE,
  FACTOR_STATUSES,
  FACTOR_VERSION_LIFECYCLE_STATES,
  FORBIDDEN_MONOLITHIC_SHARD_DIGESTS,
  R28_AUTHORIZED_SHARD_SHA256,
  R28_DATASET_FAMILY_CONTRACT,
  R28_FACTORY_PASSING_GATES,
  R28_FACTOR_FAMILY_CONTRACT,
  R28_FROZEN_FACTORY_RULES_SHA256,
  R28_PRIOR_CUMULATIVE_TRIALS_FLOOR,
  canonicalizeJsonStringFactor,
  compareFactorStatusLedgerEntries,
  computeCanonicalFactorDefinitionDigest,
  computeFactorFactoryRunDigest,
  computeFactorVersionImmutabilityDigest,
  normalizeAdmissionOutcomeToLifecycleState,
  validateFactorDefinitionSpecJson,
  validateFactorExpressionAstJson,
  validateFactorFactoryBaselineContextJson,
  validateFactorFactoryCandidateLedgerJson,
  validateFactorHorizonMappingJson,
  validateFactorProduction,
  validateFactorIncrementalValueJson,
  validateFactorTransformConfigJson,
  validateReferenceUriOnly,
} from './factor-assets-validator.mjs';
import {
  canonicalJsonBoundary,
  collectVerifiedBoundaryRestrictedDigests,
  resolveDatasetBoundaryProjection,
  resolveHistoricalCatalogSnapshotByDigest,
  resolveQuoteAwareHistoricalCoin,
  sha256HexBoundary,
  textReferencesRestrictedDigest,
  validateProtectedWindowBoundaryRecord,
  windowViolatesDynamicBoundaries,
} from './protected-window-boundary.mjs';
import {
  IMPROVEMENT_DECISION_VERDICTS,
  P4_ADOPTION_THRESHOLDS,
  P4_COMMIT_SHA_RE,
  P4_LOCAL_PATH_RE,
  P4_MAX_TRAJECTORIES_PER_EFFICIENCY,
  P4_MIN_PURGE_HOURS,
  P4_SHA256_RE,
  RESEARCHER_VERSION_STATUSES,
  RESEARCH_TRAJECTORY_STOP_REASONS,
  canonicalizeJsonStringP4,
  computeImprovementDecisionDigest,
  computeResearchEfficiencyDigest,
  computeResearchTrajectoryDigest,
  evaluateP4AdoptionThresholds,
  evaluateP4OverlapAndCausality,
  recomputeResearchEfficiencyFromTrajectories,
  resolveRegisteredP4Protocol,
  validateAddressedDirectiveRefsJson,
  validateFeedbackLineageJson,
  validateP4OverlapAuditJson,
  validateP4TrajectoryStopReasonAndBudget,
  validateResearchTrajectoryCostAccountingJson,
  validateResearcherPolicySpecJson,
} from './researcher-improvement-validator.mjs';

export const SOURCE_MIRROR_KEY_RE = /^(?:src|sync|ledger|rollup|mirror):/i;
const VALID_STUDY_PARADIGMS_GUARD = new Set([
  'trend_alpha', 'cross_arb_carry', 'hft_microstructure', 'onchain_mev', 'prediction_parity', 'risk_rebalance',
]);
const VALID_HYPOTHESIS_AXES_GUARD = new Set([
  'data_readiness', 'representation', 'horizon', 'calibration', 'model_family', 'cost_decision_rule',
]);
const VALID_RESEARCH_ALLOCATION_MODES_GUARD = new Set([
  'bandit_guided', 'unguided_control', 'manual',
]);
const PERMITTED_RESEARCH_SPLIT_ROLES_GUARD = new Set(['train', 'inner_dev']);
const RESTRICTED_MARKINGS_GUARD = new Set(['SEALED_HOLDOUT', 'FOLD_VALIDATION']);
const FORBIDDEN_RECEIPT_PREFIX_RE = /^(?:governance:|foundry:governance|colab:|gcp:|rcpt:gov:|rcpt:resume:|rcpt:request:)/i;
const ALLOWED_RECEIPT_PREFIX_RE = /^(?:monday-executor:|monday:|ActivateStrategy|SuspendStrategy|RetireStrategy|ActivateMandate|SuspendMandate|RetireMandate)/;
const SHA256_RE = /^[a-f0-9]{64}$/;
const STRICT_ISO_UTC_RE_GUARD = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/;

function isValidStrictIsoUtcGuard(raw) {
  if (typeof raw !== 'string') return false;
  const trimmed = raw.trim();
  if (!STRICT_ISO_UTC_RE_GUARD.test(trimmed)) return false;
  return Number.isFinite(Date.parse(trimmed));
}

function hasMarkingsPropertyGuard(objects, typeName) {
  if (!objects?.model?.object) return true;
  return Boolean(objects.model.object(typeName)?.properties?.markings);
}

export function isAuthorizedP3ActionGuardPrincipal(principal, objects, allowedRoles, requiredLiveAction) {
  if (!principal || typeof principal !== 'object' || Array.isArray(principal)) return false;
  const access = objects?.access;
  const modelId = objects?.model?.document?.id;
  const hasLiveAccess = typeof access?.allows === 'function' && typeof modelId === 'string' && modelId.length > 0;
  if (hasLiveAccess) {
    const actionResource = `${modelId}/action/${requiredLiveAction}`;
    if (!access.allows({ ontology: modelId, permission: 'apply_action', resource: actionResource })) {
      return false;
    }
  }
  if (typeof principal.role === 'string' && principal.role.trim()) {
    return allowedRoles.has(principal.role.trim().toLowerCase());
  }
  if (typeof principal.subject === 'string' && principal.subject.trim()) {
    return allowedRoles.has(principal.subject.trim().toLowerCase());
  }
  const ownerId = String(principal.actorOwner ?? principal.owner ?? '').trim();
  if (!ownerId || ownerId.startsWith('org:')) return false;
  if (hasLiveAccess) return true;
  return allowedRoles.has(ownerId.toLowerCase());
}

const REVIEWABLE_TYPES = new Set([
  'VenueApiSurface', 'VenueApiChangeNotice', 'HistoricalDataSource', 'ImprovementDecision',
  'MarketRegime', 'TransferCorridor', 'Opportunity', 'PlaybookProgram', 'TradingMandate', 'Portfolio', 'MarginAccount',
  'Balance', 'PositionGroup', 'Position', 'Study',
]);

const HTTPS_PUBLIC_URL_RE_GUARD = /^https:\/\/[a-z0-9.-]+(?::\d+)?(?:\/[^\s]*)?$/i;
const VENUE_SLUG_RE_GUARD = /^[a-z0-9][a-z0-9_-]{0,63}$/;
const GRANULARITY_RE_GUARD = /^(?:[1-9][0-9]*(?:s|m|h|d|w|mo|y)|tick|event|block|fill|trade|l2_delta|l2_snapshot|snapshot)$/i;
const FORBIDDEN_RAW_DATA_KEYS_GUARD = new Set([
  'rows', 'bars', 'candles', 'ohlcv', 'rawPayload', 'rawBytes', 'parquetBase64',
  'parquetBytes', 'blob', 'klines', 'ticks', 'quotes', 'trades', 'records', 'seriesData',
]);
const ALLOWED_SERIES_KEYS_GUARD = new Set([
  'seriesPath', 'seriesKind', 'venue', 'marketKind', 'quote', 'granularity',
  'partitionUnit', 'periods', 'urlTemplate', 'columns', 'physicalUnits',
  'symbolCount', 'delistedCount', 'symbols', 'delistedSymbols', 'sampleSymbols',
  'settlementIntervalHours', 'coverageStartUtc', 'coverageEndUtc', 'syncedUntilUtc',
]);
const ALLOWED_PARTITION_SPEC_KEYS_GUARD = new Set([
  'partitionedUrlTemplate', 'unpartitionedUrlTemplate', 'monthBoundsRule', 'yearBoundsRule',
  'forbidMixedProtectedBundle', 'crossMarketSubstitutionAllowed',
  'minPurgeGapSeconds', 'minimumProtectedPurgeGapSeconds',
]);
const ALLOWED_KNOWN_ISSUE_KEYS_GUARD = new Set([
  'issueId', 'scope', 'severity', 'summary', 'caveatRule',
]);
const ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS = 86400;
const MAX_BACKFILL_RECEIPTS_GUARD = 64;

function validateBoundedMetadataTreeGuard(node, depth = 0, maxDepth = 4) {
  if (depth > maxDepth) return false;
  if (node === null || typeof node === 'string' || typeof node === 'boolean') return true;
  if (typeof node === 'number') return Number.isFinite(node);
  if (Array.isArray(node)) {
    if (node.length > 10000) return false;
    return node.every((child) => validateBoundedMetadataTreeGuard(child, depth + 1, maxDepth));
  }
  if (typeof node === 'object') {
    const keys = Object.keys(node);
    if (keys.length > 128) return false;
    for (const k of keys) {
      if (FORBIDDEN_RAW_DATA_KEYS_GUARD.has(k)) return false;
      if (!validateBoundedMetadataTreeGuard(node[k], depth + 1, maxDepth)) return false;
    }
    return true;
  }
  return false;
}

function normalizeHistSymbolCoinGuard(rawSymbol, quoteAsset, declaredSymbols = null) {
  return resolveQuoteAwareHistoricalCoin(rawSymbol, quoteAsset, declaredSymbols);
}

function buildHistCatalogComparableGuard(sourceId, p, effCreatedAt) {
  return {
    sourceId,
    title: String(p.title ?? '').trim(),
    sourceSlug: String(p.sourceSlug ?? '').trim().toLowerCase(),
    providerName: String(p.providerName ?? '').trim(),
    status: p.status,
    indexUrl: String(p.indexUrl ?? '').trim(),
    docsUrl: p.docsUrl ? String(p.docsUrl).trim() : null,
    repositoryUrl: p.repositoryUrl ? String(p.repositoryUrl).trim() : null,
    indexSha256: p.indexSha256,
    changelogRevision: String(p.changelogRevision ?? '').trim(),
    datasetFamily: String(p.datasetFamily ?? '').trim(),
    supportedVenues: [...new Set((p.supportedVenues ?? []).map((v) => String(v).trim().toLowerCase()).filter(Boolean))].sort(),
    excludedVenues: [...new Set((p.excludedVenues ?? []).map((v) => String(v).trim().toLowerCase()).filter(Boolean))].sort(),
    supportedGranularities: [...new Set((p.supportedGranularities ?? []).map((g) => String(g).trim().toLowerCase()).filter(Boolean))],
    supportedSeriesJson: p.supportedSeriesJson,
    partitioningSpecJson: p.partitioningSpecJson,
    coverageStartUtc: new Date(Date.parse(p.coverageStartUtc)).toISOString(),
    coverageEndUtc: new Date(Date.parse(p.coverageEndUtc)).toISOString(),
    upstreamUpdatedAt: new Date(Date.parse(p.upstreamUpdatedAt)).toISOString(),
    licenseSpdx: String(p.licenseSpdx ?? '').trim(),
    attributionTerms: String(p.attributionTerms ?? '').trim(),
    knownIssuesJson: p.knownIssuesJson,
    createdAt: effCreatedAt,
    knownAt: new Date(Date.parse(p.knownAt)).toISOString(),
    sourceSystem: String(p.sourceSystem ?? '').trim(),
  };
}

function isValidPublicHttpsUrlGuard(raw) {
  if (typeof raw !== 'string') return false;
  const trimmed = raw.trim();
  if (!HTTPS_PUBLIC_URL_RE_GUARD.test(trimmed)) return false;
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol !== 'https:' || parsed.username || parsed.password) return false;
    const host = parsed.hostname.toLowerCase();
    if (!host || host === 'localhost' || host === '127.0.0.1' || host === '::1') return false;
    return true;
  } catch {
    return false;
  }
}

// Used both at submission and inside the edit callback on the write graph.
export const assertForwardTriage = async (objects, opportunity, riskState, assessment) => {
  if (assessment?.pitForwardOnly === undefined && assessment?.sourceCitationsJson === undefined
      && assessment?.riskCritiqueJson === undefined) return;
  if (assessment.pitForwardOnly !== true) {
    throw new Error('Fail-closed: PIT social intelligence requires pitForwardOnly=true (historical backfill is forbidden)');
  }
  if (!isValidStrictIsoUtcGuard(assessment.assessedAt)) throw new Error('Invalid PIT assessedAt');
  const citations = JSON.parse(assessment.sourceCitationsJson);
  if (!Array.isArray(citations) || !citations.length) throw new Error('Expected a non-empty sourceCitationsJson array');
  for (const citation of citations) {
    const observed = citation?.observedAtUtc ?? citation?.knownAt;
    if (typeof citation?.sourceId !== 'string' || !citation.sourceId.trim()
        || typeof citation.platform !== 'string' || !citation.platform.trim()
        || !isValidPublicHttpsUrlGuard(citation.url)
        || !isValidStrictIsoUtcGuard(observed) || Date.parse(observed) > Date.parse(assessment.assessedAt)) {
      throw new Error('Invalid PIT source citation or observation after assessment');
    }
  }
  const critique = JSON.parse(assessment.riskCritiqueJson);
  if (typeof critique?.counterThesis !== 'string' || !critique.counterThesis.trim()
      || !Array.isArray(critique.earlyFalsificationSignals) || !critique.earlyFalsificationSignals.length
      || !critique.earlyFalsificationSignals.every(signal => typeof signal === 'string' && signal.trim())
      || typeof critique.vetoTriggered !== 'boolean') {
    throw new Error('Invalid PIT riskCritiqueJson');
  }
  if (critique.vetoTriggered && riskState === 'bounded') {
    throw new Error('Fail-closed: red-team riskCritique vetoTriggered=true blocks riskState=bounded');
  }
  const legs = await objects.follow(opportunity, 'legs');
  if (!legs.length) throw new Error('PIT assessment requires linked opportunity legs');
  for (const leg of legs) {
    const market = await objects.read({ type: 'Market', id: leg.properties.marketRef });
    if (['delisted', 'halted'].includes(market.properties.status)) throw new Error('PIT market is delisted or halted');
    const instrument = await objects.read({ type: 'Instrument', id: market.properties.instrumentRef });
    if (['settled', 'delisted'].includes(instrument.properties.status)) throw new Error('PIT instrument is settled or delisted');
  }
};

function httpsOriginOfGuard(rawUrl) {
  try {
    const parsed = new URL(String(rawUrl).trim());
    return parsed.protocol === 'https:' ? parsed.origin.toLowerCase() : null;
  } catch {
    return null;
  }
}

const UNRESOLVED_REVIEW_STATES = new Set([
  'pending_review', 'acknowledged', 'investigating', 'mitigated', 'hard_blocked',
]);
const MITIGATED_NOTICE_STATES = new Set(['mitigated', 'not_applicable', 'verified']);
const BLOCKING_DRIFT_STATES = new Set(['state_mismatch', 'digest_mismatch', 'heartbeat_lost']);
const INVALID_UPSTREAM_HEALTH = new Set(['model_invalidated', 'data_stale', 'evaluation_failed']);
const BLOCKING_ACCOUNT_STATUSES = new Set(['restricted', 'closed', 'margin_warning', 'unknown']);
const BLOCKING_REGIME_STATES_GUARD = new Set(['toxic_flow_spike', 'chain_congested', 'pre_resolution_jump']);
const BLOCKING_SURFACE_DRIFT_GUARD = new Set(['schema_drifted', 'probe_failed']);
const MUTABLE_MANDATE_CONFIG_STATES = new Set(['Draft', 'Suspended', 'ActivationFailed', 'PausedByRegimeOrRisk']);

function isLiveEnvGuard(env) {
  return env === 'live' || env === 'live_small';
}

function isRiskPolicyActiveGuard(policyProps, nowMs = Date.now()) {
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

function sortedUniqueStringsGuard(values) {
  return [...new Set((values ?? []).filter((v) => typeof v === 'string'))].sort();
}

function receiptMatchesActionGuard(actionName, recProps, mandateId, mandateProps, lastReceiptProps) {
  if (!recProps) return false;
  if (recProps.mandateRef && recProps.mandateRef !== mandateId) return false;
  const status = typeof recProps.status === 'string' ? recProps.status.trim().toLowerCase() : '';
  const opId = typeof recProps.operationId === 'string' ? recProps.operationId.trim() : '';

  if (actionName === 'RecordMandateActivated') {
    if (status && !/^(?:activated|active|running|ok)$/.test(status)) return false;
    if (opId && !/(?:ActivateStrategy|ActivateMandate|heartbeat)/i.test(opId)) return false;
    if (mandateProps?.configDigest && recProps.payloadDigest && recProps.payloadDigest !== mandateProps.configDigest) {
      return false;
    }
  } else if (actionName === 'RecordMandateActivationFailed') {
    if (status && !/^(?:activation_failed|failed|error)$/.test(status)) return false;
    if (opId && !/(?:ActivateStrategy|ActivateMandate)/i.test(opId)) return false;
  } else if (actionName === 'RecordMandateSuspended') {
    if (status && !/^(?:suspended|paused|stopped)$/.test(status)) return false;
    if (opId && !/(?:SuspendStrategy|SuspendMandate)/i.test(opId)) return false;
  } else if (actionName === 'RecordMandateRetired') {
    if (status && !/^(?:retired|stopped|absent)$/.test(status)) return false;
    if (opId && !/(?:RetireStrategy|RetireMandate)/i.test(opId)) return false;
  }

  if (lastReceiptProps
    && typeof lastReceiptProps.sequence === 'number'
    && typeof recProps.sequence === 'number'
    && recProps.sequence < lastReceiptProps.sequence) {
    return false;
  }
  return true;
}

function isBlockingVenueApiNoticeGuard(props, nowMs = Date.now()) {
  if (!props) return false;
  if (MITIGATED_NOTICE_STATES.has(props.mitigationStatus)) return false;
  if (props.severity === 'breaking_live') return true;
  if (props.severity === 'breaking_upcoming' && props.effectiveAt) {
    const effMs = Date.parse(props.effectiveAt);
    if (Number.isFinite(effMs) && effMs <= nowMs) return true;
  }
  return false;
}

function addMarketScopesToSet(scopeSet, mkt, inst, venueDoc) {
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
    // Fail-closed wildcard when Instrument productKind is absent or synthetic/unknown.
    scopeSet.add('*');
  }
}

function impactScopeMatchesMandate(itemScope, venueScopes) {
  const scope = itemScope || 'all_venue';
  if (!venueScopes || scope === 'all_venue' || venueScopes.has('*')) return true;
  return venueScopes.has(scope);
}

const MAX_HEARTBEAT_AGE_SECONDS = 120;
// Shared with CompileMandateToRustBundle and InspectPromotionVelocity. Mandate
// capital is not a policy-wide default, so it cannot authorize a first live cap.
export const RISK_POLICY_DEFAULTS = Object.freeze({
  maxSlippageBps: 15,
  dailyKillSwitchPct: -3,
  maxPromotionsPerWindow: 1,
  promotionWindowDays: 7,
});
export const MEV_FALLBACK_FEE_BPS = 10;
export const isValidDailyKillSwitchPct = value => Number.isFinite(value) && value > -100 && value <= 0;
export const compiledMaxCexAgeMs = unhedgedMs => unhedgedMs ? Math.max(5_000, Number(unhedgedMs) * 20) : 15_000;
const EULER_GAMMA_GUARD = 0.5772156649015329;
const MIN_MULTIPLE_TESTING_TSTAT_GUARD = 3.0;
const MIN_PAIRED_CHALLENGER_TSTAT_GUARD = 2.0;
const MAX_CHALLENGER_DD_RATIO_GUARD = 1.2;
const COST_IDENTITY_EPSILON_BPS_GUARD = 0.01;
const DEFAULT_PURGE_GAP_SECONDS_GUARD = 28800;
// Push marking exclusion into SQL BEFORE rows enter an Action's read context so:
//   (1) No Action write guard reads SEALED_HOLDOUT or FOLD_VALIDATION rows (AGENTS.md Authority rule), and
//   (2) High-privilege principals holding SEALED_HOLDOUT/FOLD_VALIDATION clearance never MAC-taint unmarked writes.
export const UNMARKED_SQL_FILTER_GUARD = {
  op: 'all',
  predicates: [
    { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'SEALED_HOLDOUT' } },
    { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'FOLD_VALIDATION' } },
  ],
};
const HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD = new Set([
  'src:split:funding-outerloop-20261224t014550z:inner-dev',
  'src:split:funding-outerloop-20261225t014602z:inner-dev',
  'src:split:r31-oos-30d-nov',
  'src:split:r31-val-30d-oct',
  'src:split:r31-inner-dev-dec1-7',
]);
// Non-sensitive static registry of historical protected & contaminated temporal windows (parity with quarantine.mjs).
// Enforces overlap and purge-gap protection WITHOUT reading any SEALED_HOLDOUT or FOLD_VALIDATION rows in Action guards.
const HISTORICAL_CONTAMINATED_WINDOWS_GUARD = [
  // Historical FOLD_VALIDATION / contaminated windows
  { splitId: 'src:split:r31-val-30d-oct', datasetFamily: 'monday.bybit_1m_183d.v1', rangeFrom: '2026-09-30T00:00:00.000Z', rangeTo: '2026-10-31T00:00:00.000Z', enforcePurgeGap: false },
  { splitId: 'src:split:r31-oos-30d-nov', datasetFamily: 'monday.bybit_1m_183d.v1', rangeFrom: '2026-11-01T00:00:00.000Z', rangeTo: '2026-11-30T22:55:00.000Z', enforcePurgeGap: false },
  { splitId: 'src:split:r31-inner-dev-dec1-7', datasetFamily: 'monday.bybit_1m_dec1_7.v1', rangeFrom: '2026-12-01T00:00:00.000Z', rangeTo: '2026-12-07T14:00:00.000Z', enforcePurgeGap: false },
  { splitId: 'src:split:funding-outerloop-20261224t014550z:inner-dev', datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-20T21:43:56.103Z', rangeTo: '2026-12-22T07:43:56.103Z', enforcePurgeGap: false },
  { splitId: 'src:split:funding-outerloop-20261225t014602z:inner-dev', datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-21T09:43:49.109Z', rangeTo: '2026-12-23T01:43:49.109Z', enforcePurgeGap: false },
  // Historical holdout & sealed_holdout windows (with purge gap enforcement)
  { splitId: 'src:research:split:oi-vol:holdout', datasetFamily: 'monday.binance_5m_oi_vol.v1', rangeFrom: '2026-11-01T00:00:00.000Z', rangeTo: '2026-11-30T23:59:59.000Z', enforcePurgeGap: true },
  { splitId: 'gov:split:dec-2026-sealed-holdout', datasetFamily: null, rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-15T23:59:59.000Z', enforcePurgeGap: true },
  { splitId: 'src:research:split:r30-l2:holdout', datasetFamily: 'monday.bybit_l2_ofp.v1', rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-31T23:59:59.000Z', enforcePurgeGap: true },
  { splitId: 'src:research:split:r30-ofp:holdout', datasetFamily: 'monday.bybit_l2_ofp.v1', rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-31T23:59:59.000Z', enforcePurgeGap: true },
  { splitId: 'src:split:r31-sealed-holdout-dec08-15', datasetFamily: 'monday.bybit_1m_183d.v1', rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-15T04:00:00.000Z', enforcePurgeGap: true },
  { splitId: 'src:split:funding-outerloop-20261223t063011z:sealed-holdout', datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-22T02:28:47.439Z', rangeTo: '2026-12-23T06:28:47.439Z', enforcePurgeGap: true },
  { splitId: 'src:split:funding-outerloop-20261223t104617z:sealed-holdout', datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-22T04:44:48.708Z', rangeTo: '2026-12-23T10:44:48.708Z', enforcePurgeGap: true },
  { splitId: 'src:split:funding-outerloop-20261224t014550z:sealed-holdout', datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-22T15:43:56.103Z', rangeTo: '2026-12-24T01:43:56.103Z', enforcePurgeGap: true },
  { splitId: 'src:split:funding-outerloop-20261225t014602z:sealed-holdout', datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-23T09:43:49.109Z', rangeTo: '2026-12-25T01:43:49.109Z', enforcePurgeGap: true },
];
const QUARANTINED_DIRECTIVE_IDS_GUARD = new Set([
  'gov:dir:funding-outerloop-20261223t063011z',
  'gov:dir:funding-outerloop-20261225t014602z',
]);
const QUARANTINED_STUDY_IDS_GUARD = new Set([
  'gov:study:funding-carry-outerloop-20261224t014550z',
  'gov:study:funding-carry-outerloop-20261225t014602z',
]);
const CONTAMINATED_REFS_RE_GUARD = /(?:funding-outerloop-20261224t014550z|funding-outerloop-20261225t014602z|funding-carry-outerloop-20261224t014550z|funding-carry-outerloop-20261225t014602z|r31-oos-30d-nov|r31-val-30d-oct|r31-inner-dev-dec1-7)/i;
const SEALED_LEAKAGE_TEXT_RE_GUARD = /(?:independentHoldoutSummary|sealed-holdout|SEALED_HOLDOUT|FOLD_VALIDATION|deltaVsControlBps|independent_val|(?:src|gov):(?:eval|split):[^\s,;)'"]*(?:sealed|holdout|fold[-_]?val)|独立盲测[\s\S]{0,80}(?:差值=|bps)|较无引导对照组差值)/i;
const PROTECTED_SPLIT_ROLES_GUARD = new Set(['holdout', 'sealed_holdout', 'validation']);

function hasRestrictedMarkingGuard(props) {
  const marks = Array.isArray(props?.markings) ? props.markings : [];
  const comps = Array.isArray(props?.dataClassification?.compartments) ? props.dataClassification.compartments : [];
  return marks.some((m) => RESTRICTED_MARKINGS_GUARD.has(m)) || comps.some((c) => RESTRICTED_MARKINGS_GUARD.has(c));
}

// Recheck the version's source even when evaluation uses a different permitted split.
// New protected windows apply equally to reads and all subsequent claims.
export function factorWindowsAllowed(version, splits, studies, boundary, claimMs, reportSplitId) {
  if (!boundary?.ok || !version.splitRef || !version.datasetFamily) return false;
  if (!Number.isFinite(claimMs) || !isValidStrictIsoUtcGuard(version.knownAt)
      || !isValidStrictIsoUtcGuard(version.createdAt)) return false;
  const known = Date.parse(version.knownAt);
  const created = Date.parse(version.createdAt);
  if (claimMs < Math.max(known, created)) return false;
  let hours = version.purgeGapHours;
  if (version.horizonMappingJson) {
    const mapping = validateFactorHorizonMappingJson(version.horizonMappingJson);
    if (!mapping.ok || (version.productionSchema && hours !== mapping.value.purgeGapHours)) return false;
    hours = mapping.value.purgeGapHours ?? 0;
  }
  if (!Number.isFinite(hours) || hours < 0 || (version.productionSchema && !hours)) return false;
  for (const id of new Set([version.splitRef, reportSplitId ?? version.splitRef])) {
    const p = splits.find(row => (row.ref?.id ?? row.properties?.splitId) === id)?.properties;
    // A later evaluation may use a new split. It can never make the original
    // version valid retroactively, even when the read is performed months later.
    const cutoff = id === version.splitRef ? Math.min(known, created) : claimMs;
    if (!p || p.frozen !== true || !isValidStrictIsoUtcGuard(p.rangeFrom)
        || !isValidStrictIsoUtcGuard(p.rangeTo) || Date.parse(p.rangeTo) > cutoff
        || !isValidStrictIsoUtcGuard(p.knownAt) || Date.parse(p.knownAt) > cutoff
        || (p.createdAt !== undefined && (!isValidStrictIsoUtcGuard(p.createdAt) || Date.parse(p.createdAt) > cutoff))
        || p.datasetFamily !== version.datasetFamily || !PERMITTED_RESEARCH_SPLIT_ROLES_GUARD.has(p.role)
        || hasRestrictedMarkingGuard(p) || HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(id)
        || boundary.restrictedRefDigests.has(sha256HexBoundary(id))
        || (version.studyRef && p.studyRef && version.studyRef !== p.studyRef)
        || splitWindowViolatesHoldoutGuard(p.rangeFrom, p.rangeTo, version.datasetFamily, splits, studies, {
          purgeGapSeconds: Math.max(DEFAULT_PURGE_GAP_SECONDS_GUARD, hours * 3600),
          excludeSplitId: id,
          dynamicProtectedWindows: boundary.windows,
        })) return false;
  }
  return true;
}

export function splitWindowViolatesHoldoutGuard(
  reqFromIso,
  reqToIso,
  reqFamily,
  allSplits,
  studyFamilyById,
  {
    purgeGapSeconds = DEFAULT_PURGE_GAP_SECONDS_GUARD,
    excludeSplitId = null,
    checkContaminated = true,
    dynamicProtectedWindows = [],
  } = {},
) {
  const reqStart = Date.parse(reqFromIso ?? '');
  const reqEnd = Date.parse(reqToIso ?? '');
  if (!Number.isFinite(reqStart) || !Number.isFinite(reqEnd) || reqStart >= reqEnd) {
    return true;
  }
  const purgeGapMs = Math.max(0, Number(purgeGapSeconds ?? DEFAULT_PURGE_GAP_SECONDS_GUARD)) * 1000;
  const effReqFamily = typeof reqFamily === 'string' && reqFamily.trim() ? reqFamily.trim() : null;

  // Dynamic authoritative non-sensitive protected windows (enforces per-window & requested purgeGapSeconds)
  if (Array.isArray(dynamicProtectedWindows) && dynamicProtectedWindows.length > 0) {
    const dynCheck = windowViolatesDynamicBoundaries(reqStart, reqEnd, purgeGapSeconds, dynamicProtectedWindows);
    if (dynCheck.violated) return true;
  }

  const checkWindow = (candFromIso, candToIso, candFamilyRaw, enforcePurgeGap) => {
    const fMs = Date.parse(candFromIso ?? '');
    const tMs = Date.parse(candToIso ?? '');
    if (!Number.isFinite(fMs) || !Number.isFinite(tMs)) return false;
    const candFamily = typeof candFamilyRaw === 'string' && candFamilyRaw.trim() ? candFamilyRaw.trim() : null;
    // Fail-closed: if either side omits datasetFamily, treat as globally applicable!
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
    const isProtectedRole = PROTECTED_SPLIT_ROLES_GUARD.has(p.role) && p.frozen !== false;
    const isMarkedRestricted = hasRestrictedMarkingGuard(p);
    const isProtected = isProtectedRole || isMarkedRestricted;
    const isContaminated = checkContaminated && HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(sid);
    if (!isProtected && !isContaminated) continue;
    if (checkWindow(p.rangeFrom, p.rangeTo, candFamily, isProtected)) {
      return true;
    }
  }
  if (checkContaminated) {
    for (const cw of HISTORICAL_CONTAMINATED_WINDOWS_GUARD) {
      if (excludeSplitId && cw.splitId === excludeSplitId) continue;
      if (checkWindow(cw.rangeFrom, cw.rangeTo, cw.datasetFamily, Boolean(cw.enforcePurgeGap))) {
        return true;
      }
    }
  }
  return false;
}

function verifyEvaluationCostIdentityGuard(metrics, costBreakdown) {
  if (!metrics || typeof metrics !== 'object') return false;
  if (metrics.grossAccountingBasis !== 'pre_all_costs') return true;
  // Fail closed: pre_all_costs REQUIRES a complete costBreakdown!
  if (!costBreakdown || typeof costBreakdown !== 'object' || costBreakdown.coverage !== 'complete') {
    return false;
  }
  const gross = metrics.grossReturnBps;
  const net = metrics.netReturnBps;
  const total = costBreakdown.totalCostBps;
  if (typeof gross !== 'number' || typeof net !== 'number' || typeof total !== 'number'
    || !Number.isFinite(gross) || !Number.isFinite(net) || !Number.isFinite(total)) {
    return false;
  }
  if (Math.abs(gross - total - net) > COST_IDENTITY_EPSILON_BPS_GUARD) {
    return false;
  }
  // Enforce ExecutionCostBreakdown schema minimum: 0 on non-negative friction components
  const nonNegativeFields = ['venueFeeBps', 'slippageBps', 'networkFeeBps', 'rebalanceAmortizedBps'];
  let componentSum = 0;
  for (const key of nonNegativeFields) {
    const raw = costBreakdown[key];
    if (raw === undefined) continue;
    if (typeof raw !== 'number' || !Number.isFinite(raw) || raw < 0) return false;
    componentSum += raw;
  }
  if (costBreakdown.financingBps !== undefined) {
    if (typeof costBreakdown.financingBps !== 'number' || !Number.isFinite(costBreakdown.financingBps)) {
      return false;
    }
    componentSum += costBreakdown.financingBps;
  }
  if (Math.abs(componentSum - total) > COST_IDENTITY_EPSILON_BPS_GUARD) {
    return false;
  }
  if (metrics.realizedSlippageBps !== undefined && metrics.realizedSlippageBps !== null) {
    const realizedSlip = metrics.realizedSlippageBps;
    const cbSlip = costBreakdown.slippageBps ?? 0;
    if (typeof realizedSlip !== 'number' || !Number.isFinite(realizedSlip) || realizedSlip < 0
      || Math.abs(realizedSlip - cbSlip) > COST_IDENTITY_EPSILON_BPS_GUARD) {
      return false;
    }
  }
  return true;
}

function observationMetricsMatchEvaluationReportGuard(evalProps, obsMetrics) {
  const em = evalProps?.metrics ?? {};
  const cb = evalProps?.costBreakdown ?? {};
  const isFin = (v) => typeof v === 'number' && Number.isFinite(v);
  const authNetBps = isFin(em.meanNetBps) ? em.meanNetBps : (isFin(em.netReturnBps) ? em.netReturnBps : null);
  const authMaxDd = isFin(em.maxDrawdownPct) ? em.maxDrawdownPct : null;
  if (authNetBps === null && authMaxDd === null) {
    return { ok: false, reason: 'evaluation_report_missing_authoritative_metrics' };
  }
  if (obsMetrics === undefined || obsMetrics === null) {
    return { ok: true, reason: null };
  }
  if (typeof obsMetrics !== 'object' || Array.isArray(obsMetrics)) {
    return { ok: false, reason: 'observation_metrics_mismatch_evaluation_report' };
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
      return { ok: false, reason: 'observation_metrics_mismatch_evaluation_report', field: k };
    }
  }
  const authCount = isFin(em.tradeCount) ? em.tradeCount : (isFin(em.sampleSize) ? em.sampleSize : null);
  for (const ck of ['tradeCount', 'sampleSize']) {
    if (obsMetrics[ck] === undefined || obsMetrics[ck] === null) continue;
    if (!isFin(obsMetrics[ck]) || authCount === null || obsMetrics[ck] !== authCount) {
      return { ok: false, reason: 'observation_metrics_mismatch_evaluation_report', field: ck };
    }
  }
  if (obsMetrics.conclusion !== undefined && obsMetrics.conclusion !== null && obsMetrics.conclusion !== evalProps?.conclusion) {
    return { ok: false, reason: 'observation_metrics_mismatch_evaluation_report', field: 'conclusion' };
  }
  return { ok: true, reason: null };
}

function invNormApproxGuard(p) {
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

function computeLuckBarTStatGuard(trials) {
  if (!Number.isFinite(trials) || trials < 2) return 0.0;
  return (1 - EULER_GAMMA_GUARD) * invNormApproxGuard(1 - 1 / trials)
    + EULER_GAMMA_GUARD * invNormApproxGuard(1 - 1 / (trials * Math.E));
}

const evaluationReportId = report => report.ref?.id ?? report.properties?.reportId;

// The query and the write-lock guard score the same unmarked trial history. Only
// query callers may override the default floors. Attestation supplies the exact
// report and program already resolved under the action's read context.
export const evaluateMultipleTestingGate = async (input, { objects }, resolved = {}) => {
  const {
    study,
    evaluationReport = null,
    program = null,
    observedTStat = null,
    observedSharpe = null,
    tradeCount = null,
    minTrades = 100,
    minTStatFloor = MIN_MULTIPLE_TESTING_TSTAT_GUARD,
    windowYears = 1.0,
  } = input;

  const [studyDoc, allStudies, allSplits, allEvaluations, explicitReportDoc, explicitProgramDoc] = await Promise.all([
    tryRead(objects, study),
    queryAll(objects, { type: 'Study' }, 1000, true),
    queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }, 1000, true),
    queryAll(objects, { type: 'EvaluationReport', filter: UNMARKED_SQL_FILTER_GUARD }, 1000, true),
    resolved.report ?? (evaluationReport ? tryRead(objects, evaluationReport) : null),
    resolved.program ?? (program ? tryRead(objects, program) : null),
  ]);

  if (!studyDoc || !allStudies || !allSplits || !allEvaluations) {
    return {
      studyId: study.id,
      pass: false,
      verdict: 'REJECT',
      reasons: [studyDoc ? 'incomplete_trial_lineage' : 'study_not_found'],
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
  // An explicitly selected report can be absent from the unmarked bulk projection.
  if (explicitReportDoc && lineageStudySet.has(explicitReportDoc.properties?.studyRef)
      && !lineageEvals.some(ev => evaluationReportId(ev) === evaluationReportId(explicitReportDoc))) {
    lineageEvals.push(explicitReportDoc);
  }
  const lineageSplits = allSplits.filter((spl) => lineageStudySet.has(spl.properties?.studyRef) && spl.properties?.role !== 'train');

  const reportMetrics = explicitReportDoc?.properties?.metrics ?? {};
  const computedTrials = Math.max(1, lineageSplits.length + lineageEvals.length);
  const effectiveTrialCount = Number.isInteger(reportMetrics.effectiveTrialCount) && reportMetrics.effectiveTrialCount >= 1
    ? Math.max(reportMetrics.effectiveTrialCount, computedTrials)
    : computedTrials;

  const luckBarTStat = computeLuckBarTStatGuard(effectiveTrialCount);
  const srStdAnnual = Number.isFinite(windowYears) && windowYears > 0 ? 1 / Math.sqrt(windowYears) : 1.0;
  const expectedMaxSharpeNull = Number((srStdAnnual * luckBarTStat).toFixed(4));
  const declaredBar = reportMetrics.luckBarThreshold;
  const requiredTStatFloor = Math.max(minTStatFloor, luckBarTStat, Number.isFinite(declaredBar) ? declaredBar : 0);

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
  // The factor factory reports six decimals. Only the declaration gets rounding tolerance.
  if (declaredBar !== undefined && (!Number.isFinite(declaredBar) || declaredBar + 1e-6 < luckBarTStat)) {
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
    if (typeof pairedT !== 'number' || !Number.isFinite(pairedT) || pairedT <= MIN_PAIRED_CHALLENGER_TSTAT_GUARD) {
      pairedReasons.push('paired_excess_t_stat_below_2');
    }
    if (typeof ddRatio !== 'number' || !Number.isFinite(ddRatio) || ddRatio <= 0 || ddRatio > MAX_CHALLENGER_DD_RATIO_GUARD) {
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
};

async function countRecentPortfolioPromotionsGuard(objects, portfolioRef, windowDays, nowMs, excludeMandateId = null) {
  if (!portfolioRef || !Number.isFinite(windowDays) || windowDays <= 0) return 0;
  const [mandates, logs] = await Promise.all([
    queryAll(objects, { type: 'TradingMandate', where: { portfolioRef } }),
    queryAll(objects, { type: 'TradingMandateStateLog' }),
  ]);
  const portfolioMandateIds = new Set(mandates.map((m) => m.ref?.id ?? m.properties?.mandateId).filter(Boolean));
  const cutoffMs = nowMs - windowDays * 86_400_000;
  let count = 0;
  for (const log of logs) {
    const lp = log.properties ?? {};
    if (!portfolioMandateIds.has(lp.processId)) continue;
    if (excludeMandateId && lp.processId === excludeMandateId) continue;
    if (lp.newState !== 'Authorized' && lp.action !== 'ApproveMandate') continue;
    const tsMs = Date.parse(lp.timestamp ?? '');
    if (!Number.isFinite(tsMs)) continue;
    if (tsMs >= cutoffMs && tsMs <= nowMs + 60_000) {
      count += 1;
    }
  }
  return count;
}

function isHeartbeatStale(mp, nowMs = Date.now()) {
  if (typeof mp.heartbeatAgeSeconds === 'number' && mp.heartbeatAgeSeconds > MAX_HEARTBEAT_AGE_SECONDS) {
    return true;
  }
  if (mp.observedAt) {
    const obsMs = Date.parse(mp.observedAt);
    if (!Number.isFinite(obsMs) || (nowMs - obsMs) > MAX_HEARTBEAT_AGE_SECONDS * 1000) {
      return true;
    }
  }
  return false;
}

function hasUnresolvedReview(reviews) {
  return (reviews ?? []).some((r) => {
    const st = r.properties?.status;
    return st ? UNRESOLVED_REVIEW_STATES.has(st) || !['resolved', 'dismissed'].includes(st) : false;
  });
}

// Date.parse normalizes the offset but discards everything after milliseconds.
// Keep the remaining six digits as integer nanoseconds, never a floating epoch.
function regimeOrder(eventAt, state, id) {
  const ms = Date.parse(eventAt);
  const fraction = /\.\d{3}(\d{1,6})/.exec(eventAt)?.[1];
  const ns = Number.isFinite(ms)
    ? BigInt(ms) * 1_000_000n + (fraction ? BigInt(fraction.padEnd(6, '0')) : 0n)
    : null;
  const severity = BLOCKING_REGIME_STATES_GUARD.has(state) ? 2 : state === 'illiquid' ? 1 : 0;
  return { ns, severity, id: id ?? '' };
}

function observationOrder(row) {
  const p = row.properties;
  return regimeOrder(p.eventAt ?? p.observedAt, p.regimeState, row.ref?.id);
}

// At the same instant a normal observation cannot clear a blocking state.
// Compare IDs last so packet order cannot change the winner within a tier.
function regimeOutranks(a, b) {
  if (a.ns !== b.ns) return a.ns !== null && (b.ns === null || a.ns > b.ns);
  if (a.severity !== b.severity) return a.severity > b.severity;
  return a.id > b.id;
}

export function latestRegimeByEventAt(regimes) {
  let latest = null;
  let order;
  for (const row of regimes ?? []) {
    const candidate = observationOrder(row);
    if (!latest || regimeOutranks(candidate, order)) {
      latest = row;
      order = candidate;
    }
  }
  return latest;
}

// Stored comparisons are lexical. Include the entire boundary second (with
// or without fractions). Non-UTC spellings can differ by up to a day, so use
// a wider bound for those and retain the exact Date.parse check in each reader.
export function regimeWindowFilter(fromMs, throughMs) {
  const second = ms => new Date(ms).toISOString().slice(0, 19);
  const bounds = padding => [
    { op: 'gte', property: 'eventAt', value: second(fromMs - padding) },
    ...(throughMs === undefined ? [] : [
      { op: 'lt', property: 'eventAt', value: second(throughMs + padding + 1000) },
    ]),
  ];
  return { op: 'any', predicates: [
    { op: 'all', predicates: bounds(0) },
    { op: 'all', predicates: [
      { op: 'not', predicate: { op: 'contains', property: 'eventAt', value: 'Z' } },
      ...bounds(86_400_000),
    ] },
  ] };
}

// Plain stored queries use keyset cursors. Fold one page at a time so a full
// upgrade retains one winner per market, independently of the history length.
export const regimePages = async function* (objects, spec) {
  let cursor;
  do {
    const page = await objects.query({ type: 'MarketRegime', ...spec, limit: 100, ...(cursor ? { cursor } : {}) });
    if (!Array.isArray(page?.items) || (page.cursor && page.cursor === cursor)) {
      throw new Error('Incomplete MarketRegime query');
    }
    yield page.items;
    cursor = page.cursor;
  } while (cursor);
};

export const latestMarketRegimes = async (objects, marketRef, candidate) => {
  const latest = new Map();
  const spec = marketRef ? { where: { marketRef } } : {};
  if (candidate) {
    latest.set(marketRef, candidate);
    const floor = Date.parse(candidate.properties.eventAt ?? candidate.properties.observedAt);
    if (Number.isFinite(floor)) spec.filter = regimeWindowFilter(floor);
  }
  try {
    for await (const page of regimePages(objects, spec)) {
      for (const row of page) {
        const key = row.properties.marketRef;
        if (!key || (marketRef && marketRef !== key)) throw new Error('Invalid MarketRegime market key');
        const previous = latest.get(key);
        latest.set(key, previous ? latestRegimeByEventAt([previous, row]) : row);
      }
    }
  } catch (err) {
    // Even the narrowed interval can contain over 10,000 observations. A
    // simple indexed equality query does not use the extended candidate set.
    if (!spec.filter || err.code !== 'LIMIT_EXCEEDED') throw err;
    return latestMarketRegimes(objects, marketRef);
  }
  return latest;
};

export function regressedRegime(market, latest) {
  const { lastRegimeEventAt, lastRegimeState, lastRegimeRef } = market.properties;
  if (!lastRegimeEventAt) return false;
  const accepted = regimeOrder(lastRegimeEventAt, lastRegimeState, lastRegimeRef);
  return accepted.ns === null || !latest || regimeOutranks(accepted, observationOrder(latest));
}

// Approval and readiness must also see a newer fact awaiting relation repair.
// Capacity can read the standing pointer directly once it has been populated.
export const currentMarketRegime = async (objects, market, verifyHistory = true) => {
  const marketRef = market.ref.id;
  const id = market.properties?.lastRegimeRef;
  const current = id ? await tryRead(objects, { type: 'MarketRegime', id }) : null;
  if (id && current?.properties?.marketRef !== marketRef) return null;
  const latest = current && !verifyHistory
    ? current
    : (await latestMarketRegimes(objects, marketRef, current)).get(marketRef);
  return regressedRegime(market, latest) ? null : latest;
};

async function tryRead(objects, ref) {
  try {
    return await objects.read(ref);
  } catch {
    return null;
  }
}

async function queryAll(objects, spec, maxPages = 1000, requireComplete = false) {
  const items = [];
  let cursor;
  for (let page = 0; page < maxPages; page += 1) {
    const res = await objects.query({ ...spec, limit: spec.limit ?? 100, ...(cursor ? { cursor } : {}) });
    if (requireComplete && !Array.isArray(res?.items)) return null;
    if (Array.isArray(res?.items)) items.push(...res.items);
    cursor = res?.cursor;
    if (!cursor) break;
  }
  return requireComplete && cursor ? null : items;
}

async function hasBlockingStudyReview(objects, studyId, requireComplete = false) {
  const reviews = await queryAll(objects, {
    type: 'OperationalReview',
    where: { targetType: 'Study', targetId: studyId },
  }, 1000, requireComplete);
  if (!reviews) return true;
  return reviews.some(({ properties: review }) => {
    if (!review?.status && requireComplete) return true;
    if (['resolved', 'dismissed'].includes(review?.status)) return false;
    return review?.priority === 'P0' || review?.status === 'hard_blocked';
  });
}

// Only query unmarked splits. The authority for hidden windows is the signed-off
// family projection. Re-evaluate it on submission, worker pickup and completion.
const REPLAY_WRITERS = new Set(['operator', 'research-agent']);
const REPLAY_APPROVERS = new Set(['operator']);
const replayUser = ({ principal, objects, scenarioEvaluation }, action) =>
  !scenarioEvaluation && !objects?.model?.scenario && cexReplayActor(principal)
  && isAuthorizedP3ActionGuardPrincipal(principal, objects,
    action === 'ApproveResearchRun' ? REPLAY_APPROVERS : REPLAY_WRITERS, action);

export const replayTime = (iso, us) => {
  const normalized = new Date(us / 1000).toISOString();
  return iso === normalized || iso === normalized.replace('.000Z', 'Z');
};

export const replicationUnmarkedFilter = () => UNMARKED_SQL_FILTER_GUARD;
export const replaySplits = objects => queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }, 1000, true);

// Compare at the server's millisecond precision. Date.parse alone normalizes impossible dates
// and truncates sub-millisecond values, which can move future evidence onto the cutoff.
export function replayKnownMs(raw) {
  if (!isValidStrictIsoUtcGuard(raw) || raw !== raw.trim() || raw.slice(11, 13) === '24'
      || /\.\d{3}\d*[1-9]/.test(raw)) return NaN;
  const day = raw.slice(0, 10);
  if (new Date(day + 'T00:00:00Z').toISOString().slice(0, 10) !== day) return NaN;
  return Date.parse(raw);
}

export const forwardStudyRows = objects => queryAll(objects, { type: 'Study' }, 1000, true);
export const validReplayRefs = req => !QUARANTINED_STUDY_IDS_GUARD.has(req.studyId)
  && !HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(req.splitId)
  && ![req.studyId, req.splitId].some(id => CONTAMINATED_REFS_RE_GUARD.test(id) || SEALED_LEAKAGE_TEXT_RE_GUARD.test(id));

export const replaySplitForRequest = async (objects, p, req, prefetched, requestedAt) => {
  const cutoff = replayKnownMs(requestedAt);
  if (!(cutoff <= Date.now() && replayKnownMs(p.knownAt) <= cutoff)) return null;
  const family = CEX_REPLAY_FAMILIES.get(req.venue);
  if (p.studyId !== req.studyId || p.datasetFamily !== family || !replayTime(p.periodFrom, req.fromUs)
      || !replayTime(p.periodTo, req.toUs) || !validReplayRefs(req)
      || (replicationMode(p) === 'forward') !== (req.schema === FORWARD_REQUEST_SCHEMA)) return null;
  const rows = prefetched ?? await replaySplits(objects);
  if (!rows) return null;
  const row = rows.find(s => s.ref?.id === req.splitId);
  const split = row?.properties;
  if (!split || !(replayKnownMs(split.knownAt) <= cutoff)
      || !Number.isSafeInteger(row.revision) || row.revision < 1 || split.splitId !== req.splitId
      || split.studyRef !== req.studyId || split.datasetFamily !== family || split.frozen !== true
      || !PERMITTED_RESEARCH_SPLIT_ROLES_GUARD.has(split.role) || split.evidenceDigest !== req.tapeSha256
      || !Array.isArray(split.markings) || split.markings.length || !Array.isArray(split.dataClassification?.compartments)
      || split.dataClassification.compartments.length || !['PUBLIC', 'INTERNAL'].includes(split.dataClassification.sensitivity)
      || !replayTime(split.rangeFrom, req.fromUs) || !replayTime(split.rangeTo, req.toUs)) return null;
  const boundary = resolveDatasetBoundaryProjection(family, rows);
  if (!boundary.ok || boundary.restrictedRefDigests.has(sha256HexBoundary(req.splitId))
      || boundary.restrictedRefDigests.has(sha256HexBoundary(req.studyId))
      || splitWindowViolatesHoldoutGuard(split.rangeFrom, split.rangeTo, family, rows, new Map(), {
        dynamicProtectedWindows: boundary.windows,
      })) return null;
  return row;
};

// Exact transport bytes identify the trial. Canonical comparison also catches reordered requests.
export const researchRunRef = requestJson => ({ type: 'ResearchRun', id: 'gov:run:' + sha256HexBoundary(requestJson) });
export function trialBudget(study) {
  try {
    const budget = JSON.parse(study.budgetCapJson);
    if (replicationBudgetMode(budget) === 'invalid') return 0;
    const n = budget.maxTrials;
    return Number.isSafeInteger(n) && n > 0 && n <= 32 ? n : 0;
  } catch {
    return 0;
  }
}

export const studyTrials = (objects, studyId) => queryAll(objects, {
  type: 'ResearchRun', where: { studyRef: studyId }, limit: 33,
}, 2, true);

// State transitions and provenance edits do not alter an experiment's approved design.
// Include new Study fields by default so a future input cannot silently escape the binding.
export function trialDesign(study) {
  const {
    state, gitBranch, gitCommitSha, externalIssueOrPrRef, reportArtifactUri, reportArtifactDigest,
    ...plan
  } = study;
  return plan;
}

export function trialPlanDigest(study, split) {
  return sha256HexBoundary(canonicalJsonBoundary({ plan: trialDesign(study), splitKnownAt: split.properties.knownAt }));
}

export function trialParameters(req) {
  return {
    symbol: req.symbol, threshold: req.threshold, intervalMs: req.intervalMs, latencyMs: req.latencyMs,
    formulaDigest: sha256HexBoundary(canonicalJsonBoundary(req.formula)),
    tapeSha256: req.tapeSha256, splitId: req.splitId,
  };
}

export function trialMeasures(receipt) {
  if (receipt.state !== 'completed') return {};
  const { realizedPnlUsd, totalFeesUsd, positionQty, fillCount, orderCount, eventCount } = receipt;
  return { realizedPnlUsd, totalFeesUsd, positionQty, fillCount, orderCount, eventCount };
}

export function oneVariableChange(baseline, request, variable) {
  const base = parseCexReplayRequest(baseline.requestJson);
  if (!base || !['threshold', 'formula', 'intervalMs', 'latencyMs'].includes(variable)) return false;
  const keys = Object.keys(base).filter(k => canonicalJsonBoundary(base[k]) !== canonicalJsonBoundary(request[k]));
  return keys.length === 1 && keys[0] === variable;
}

const trialScope = async (p, objects, snapshot) => {
  const study = snapshot?.study ?? await tryRead(objects, { type: 'Study', id: p.studyRef });
  const sp = study?.properties;
  const req = parseCexReplayRequest(p.requestJson);
  if (!sp || !req || req.studyId !== p.studyRef || p.runId !== researchRunRef(p.requestJson).id
      || !p.requestedBy || sha256HexBoundary(p.requestJson) !== p.requestSha256 || !replayHash(p.engineSha256)
      || p.datasetFamily !== sp.datasetFamily || p.maxTrials !== trialBudget(sp)
      || Object.entries(trialParameters(req)).some(([key, value]) => p[key] !== value)) return null;
  const split = await replaySplitForRequest(objects, sp, req, snapshot?.splits, p.knownAt);
  if (!split || split.revision !== p.splitRevision
      || p.planDigest !== (snapshot?.planDigest ?? trialPlanDigest(sp, split))) return null;
  if (['requested', 'approved'].includes(p.state) && (
    sp.state !== 'Executing' || study.revision !== p.studyRevision || !trialBudget(sp)
    || (snapshot?.reviewBlocked ?? await hasBlockingStudyReview(objects, p.studyRef, true)))) return null;
  return { req, sp };
};

export const replicationReviewBlocked = (objects, studyId) => hasBlockingStudyReview(objects, studyId, true);
export const inspectTrial = async (runId, p, objects, snapshot) => {
  const blocked = { runId, status: 'blocked' };
  if (!p || p.runId !== runId) return blocked;
  const scope = await trialScope(p, objects, snapshot);
  if (!scope) return blocked;
  const { req, sp } = scope;
  const base = { runId, studyId: p.studyRef, state: sp.state, requestSha256: p.requestSha256, engineSha256: p.engineSha256 };
  if (['requested', 'approved'].includes(p.state) && (p.receiptJson || p.receiptSha256)) return blocked;
  if (p.state === 'requested' && !p.approvedBy) return { ...base, status: 'pending' };
  if (!p.approvedBy || p.approvedBy === p.requestedBy || p.approvedBy === sp.owner) return blocked;
  const forward = req.schema === FORWARD_REQUEST_SCHEMA;
  if (forward && !snapshot?.checkingPair && !await reviewedForwardRun(objects, p)) return blocked;
  const request = { ...base, requestJson: p.requestJson, ...(forward ? {
    replicationDigest: p.replicationDigest, forwardAuditDigest: p.forwardAuditDigest, forwardPermitSha256: p.forwardPermitSha256,
  } : {}) };
  if (p.state === 'approved') return { ...request, status: 'ready' };
  const receipt = parseCexReplayResult(p.receiptJson, req, p.requestSha256, p.engineSha256, p.forwardPermitSha256);
  if (!receipt || receipt.state !== p.state || sha256HexBoundary(p.receiptJson) !== p.receiptSha256
      || Object.entries(trialMeasures(receipt)).some(([key, value]) => p[key] !== value)) return blocked;
  return { ...request, status: receipt.state, receiptJson: p.receiptJson, receiptSha256: p.receiptSha256 };
}

export const inspectCexReplay = async ({ runId }, context) => {
  if (!replayUser(context, 'RequestCexReplay')) return { runId, status: 'blocked' };
  const row = await tryRead(context.objects, { type: 'ResearchRun', id: runId });
  const p = row?.properties;
  // The worker uses this same public gate for preview, recheck, result writes and terminal retries.
  if (p && p.requestedBy !== cexReplayActor(context.principal)) {
    const req = parseCexReplayRequest(p.requestJson);
    if (!req || req.schema === FORWARD_REQUEST_SCHEMA) return { runId, status: 'blocked' };
  }
  return inspectTrial(runId, p, context.objects);
};

export const compareTrials = async ({ studyId }, context) => {
  const blocked = { studyId, status: 'blocked', runs: [] };
  if (!replayUser(context, 'RequestCexReplay')) return blocked;
  const { objects } = context;
  const study = await tryRead(objects, { type: 'Study', id: studyId });
  if (!study) return blocked;
  const rows = await studyTrials(objects, studyId);
  if (!rows || rows.length > 32) return blocked;
  if (!rows.length) return { studyId, status: 'ok', runs: [] };
  // One consistent read set per comparison. Never share approvals across requests.
  const splits = await replaySplits(objects);
  if (!splits) return blocked;
  const snapshot = { study, splits, reviewBlocked: await hasBlockingStudyReview(objects, studyId, true) };
  const runs = [];
  for (const { ref, properties: p } of rows) {
    if (p.studyRef !== studyId) return blocked;
    const view = await inspectTrial(ref.id, p, objects, snapshot);
    if (view.status === 'blocked') return blocked;
    const { runId, arm, variable, latencyMs, intervalMs, threshold, formulaDigest, requestSha256 } = p;
    runs.push({
      runId, arm, variable, latencyMs, intervalMs, threshold, formulaDigest, requestSha256, status: view.status,
      ...(view.receiptJson ? { receiptSha256: view.receiptSha256, ...trialMeasures(JSON.parse(view.receiptJson)) } : {}),
    });
  }
  return { studyId, status: 'ok', runs };
};

export function createGuards({ machineryTransitions = {} } = {}) {
  function isAllowedTransition(objectType, actionName, fromState, toState) {
    if (!fromState || !toState) return false;
    const spec = machineryTransitions[objectType];
    if (!spec) return false;
    const allowedFromAction = spec.byAction?.[actionName]?.[fromState];
    if (Array.isArray(allowedFromAction)) return allowedFromAction.includes(toState);
    return false;
  }

  function resolveActivatedTargetState(environment) {
    if (environment === 'paper') return 'PaperSimulating';
    if (environment === 'live' || environment === 'live_small') return 'LiveGuarded';
    return 'ShadowProbing';
  }

  async function evaluateMandateGatesGuard(mandate, mp, objects, nowMs = Date.now(), { excludeSelfPromotion = false } = {}) {
    // 1. RiskPolicy must exist and be within its active [validFrom, validUntil) window
    const policy = mp.riskPolicyRef
      ? await tryRead(objects, { type: 'RiskPolicy', id: mp.riskPolicyRef })
      : null;
    if (!policy || !isRiskPolicyActiveGuard(policy.properties, nowMs)) return false;

    const liveEnv = isLiveEnvGuard(mp.environment);
    if (liveEnv && !policy.properties?.allowLiveExecution) return false;

    // 1b. Coach Lock (promotion velocity guard): enforce maxPromotionsPerWindow within promotionWindowDays via ProcessLog
    const maxPromotions = policy.properties?.maxPromotionsPerWindow;
    const promoWindowDays = policy.properties?.promotionWindowDays;
    if (typeof maxPromotions === 'number' && maxPromotions >= 1 && typeof promoWindowDays === 'number' && promoWindowDays >= 1 && mp.portfolioRef) {
      const recentPromotions = await countRecentPortfolioPromotionsGuard(
        objects,
        mp.portfolioRef,
        promoWindowDays,
        nowMs,
        excludeSelfPromotion ? mandate.id : null,
      );
      if (recentPromotions >= maxPromotions) return false;
    }

    // 2. No active state/digest drift or stale/lost heartbeat on this Mandate
    if (BLOCKING_DRIFT_STATES.has(mp.syncDriftStatus)) return false;
    if (mp.observedDigest && mp.configDigest && mp.observedDigest !== mp.configDigest) return false;
    if (isHeartbeatStale(mp, nowMs)) return false;

    // 3. Zero unresolved OperationalReviews attached to this Mandate (or its Portfolio if present)
    const reviews = await objects.follow(mandate, 'reviews');
    if (hasUnresolvedReview(reviews)) return false;
    if (mp.portfolioRef) {
      const portRef = { type: 'Portfolio', id: mp.portfolioRef };
      const port = await tryRead(objects, portRef);
      if (port) {
        const portReviews = await objects.follow(portRef, 'reviews');
        if (hasUnresolvedReview(portReviews)) return false;
      }
    }

    // 4. Every linked MarginAccount must be reconciled, healthy, above minMarginBufferRatio, and review-free
    //    (along with its linked Balances and Positions)
    const accIds = mp.marginAccountRefs ?? [];
    if (liveEnv && accIds.length === 0) return false;
    const minMarginBuffer = typeof policy.properties?.minMarginBufferRatio === 'number'
      ? policy.properties.minMarginBufferRatio
      : null;
    const inspectedVenueIds = new Set();
    for (const accId of accIds) {
      const accRef = { type: 'MarginAccount', id: accId };
      const acc = await tryRead(objects, accRef);
      if (!acc || acc.properties?.reconciliationStatus !== 'reconciled') return false;
      if (BLOCKING_ACCOUNT_STATUSES.has(acc.properties?.status)) return false;
      if (minMarginBuffer !== null
        && (typeof acc.properties?.marginBufferRatio !== 'number'
          || !Number.isFinite(acc.properties.marginBufferRatio)
          || acc.properties.marginBufferRatio < minMarginBuffer)) {
        return false;
      }
      const accReviews = await objects.follow(accRef, 'reviews');
      if (hasUnresolvedReview(accReviews)) return false;
      const balances = await objects.follow(accRef, 'balances');
      for (const bal of balances) {
        if (bal.properties?.reconciliationStatus === 'mismatch') return false;
        const balReviews = await objects.follow(bal.ref, 'reviews');
        if (hasUnresolvedReview(balReviews)) return false;
      }
      const positions = await objects.follow(accRef, 'positions');
      for (const pos of positions) {
        if (pos.properties?.reconciliationStatus === 'mismatch') return false;
        const posReviews = await objects.follow(pos.ref, 'reviews');
        if (hasUnresolvedReview(posReviews)) return false;
      }
      if (acc.properties?.venueRef) inspectedVenueIds.add(acc.properties.venueRef);
    }

    // 5. Upstream PlaybookProgram MUST exist (fail-closed!), be healthy, and pass sealed evaluation checks
    if (!mp.programRef) return false;
    const programRef = { type: 'PlaybookProgram', id: mp.programRef };
    const program = await tryRead(objects, programRef);
    if (!program) return false;
    const pp = program.properties ?? {};
    const programParadigm = pp.paradigm ?? null;
    if (INVALID_UPSTREAM_HEALTH.has(pp.upstreamHealth)) return false;
    const allowedRegimes = Array.isArray(pp.applicableRegimes) ? new Set(pp.applicableRegimes) : null;
    const progReviews = await objects.follow(programRef, 'reviews');
    if (hasUnresolvedReview(progReviews)) return false;

    const linkedEvals = await objects.follow(programRef, 'evaluations');
    const queriedEvals = await queryAll(objects, {
      type: 'EvaluationReport',
      where: { programRef: mp.programRef },
      filter: UNMARKED_SQL_FILTER_GUARD,
    });
    const allEvals = [...linkedEvals, ...queriedEvals];
    const hasFailedEval = pp.sealedEvaluationConclusion === 'does_not_meet'
      || allEvals.some((e) => e.properties?.conclusion === 'does_not_meet');
    if (hasFailedEval) return false;

    const hasAttestedSealedEval = pp.sealedEvaluationConclusion === 'meets_objectives'
      && SHA256_RE.test(pp.sealedEvaluationHash ?? '');
    const hasVisibleSealedEval = allEvals.some(
      (e) => e.properties?.conclusion === 'meets_objectives' && SHA256_RE.test(e.properties?.sealedEvaluationHash ?? ''),
    );
    if (liveEnv && !hasAttestedSealedEval && !hasVisibleSealedEval) return false;

    // 6. Upstream Market & MarketRegime toxicity/congestion cascade guard across target markets (fail-closed on missing market)
    const mktIds = mp.targetMarketRefs ?? [];
    if (liveEnv && mktIds.length === 0) return false;
    const inspectedUnitIds = new Set();
    const mandateScopesByVenue = new Map();
    const ensureVenueScopes = (venueId) => {
      let s = mandateScopesByVenue.get(venueId);
      if (!s) {
        s = new Set(['all_venue']);
        mandateScopesByVenue.set(venueId, s);
      }
      return s;
    };
    for (const mktId of mktIds) {
      const mktRef = { type: 'Market', id: mktId };
      const mkt = await tryRead(objects, mktRef);
      if (!mkt) return false;
      if (mkt.properties?.baseUnitRef) inspectedUnitIds.add(mkt.properties.baseUnitRef);
      if (mkt.properties?.quoteUnitRef) inspectedUnitIds.add(mkt.properties.quoteUnitRef);
      if (mkt.properties?.venueRef) {
        const vid = mkt.properties.venueRef;
        inspectedVenueIds.add(vid);
        const inst = mkt.properties.instrumentRef
          ? await tryRead(objects, { type: 'Instrument', id: mkt.properties.instrumentRef })
          : null;
        const venueDoc = await tryRead(objects, { type: 'ExecutionVenue', id: vid });
        const scopeSet = ensureVenueScopes(vid);
        addMarketScopesToSet(scopeSet, mkt, inst, venueDoc);
        if (programParadigm === 'cross_arb_carry') scopeSet.add('funding_transfer');
      }

      const latestReg = await currentMarketRegime(objects, mkt);
      if ((mkt.properties?.lastRegimeRef || mkt.properties?.lastRegimeEventAt) && !latestReg) return false;
      if (latestReg) {
        const regState = latestReg.properties?.regimeState;
        if (BLOCKING_REGIME_STATES_GUARD.has(regState)) {
          if (!allowedRegimes || !allowedRegimes.has(regState)) return false;
        }
        const regReviews = await objects.follow(latestReg.ref, 'reviews');
        if (hasUnresolvedReview(regReviews)) return false;
      }
    }

    // 6a. Upstream ExecutionVenue breaking API change & schema/probe drift cascade guard (scope-aware)
    for (const venueId of inspectedVenueIds) {
      const venueRef = { type: 'ExecutionVenue', id: venueId };
      const venueScopes = mandateScopesByVenue.get(venueId);
      if (venueScopes && programParadigm === 'cross_arb_carry') {
        venueScopes.add('funding_transfer');
      }
      const notices = await objects.follow(venueRef, 'apiChangeNotices');
      for (const notice of notices) {
        if (!impactScopeMatchesMandate(notice.properties?.impactScope, venueScopes)) continue;
        if (isBlockingVenueApiNoticeGuard(notice.properties, nowMs)) return false;
        const noticeReviews = await objects.follow(notice.ref, 'reviews');
        if (hasUnresolvedReview(noticeReviews)) return false;
      }
      const surfaces = await objects.follow(venueRef, 'apiSurfaces');
      for (const surface of surfaces) {
        if (!impactScopeMatchesMandate(surface.properties?.impactScope, venueScopes)) continue;
        if (BLOCKING_SURFACE_DRIFT_GUARD.has(surface.properties?.driftStatus)) return false;
        const surfReviews = await objects.follow(surface.ref, 'reviews');
        if (hasUnresolvedReview(surfReviews)) return false;
      }
    }

    // 6b. TransferCorridor pause guard for cross-venue arbitrage mandates
    if (programParadigm === 'cross_arb_carry' && inspectedUnitIds.size > 0) {
      for (const unitId of inspectedUnitIds) {
        const unitRef = { type: 'SettlementUnit', id: unitId };
        const outbound = await objects.follow(unitRef, 'outboundCorridors');
        const inbound = await objects.follow(unitRef, 'inboundCorridors');
        for (const corridor of [...outbound, ...inbound]) {
          if (corridor.properties?.status === 'paused') return false;
          const corReviews = await objects.follow(corridor.ref, 'reviews');
          if (hasUnresolvedReview(corReviews)) return false;
        }
      }
    }

    // 7. Downstream PositionGroup imbalance / review cascade guard
    const groups = await objects.follow(mandate, 'positionGroups');
    for (const grp of groups) {
      if (grp.properties?.state === 'LegImbalanced') return false;
      const grpReviews = await objects.follow(grp.ref, 'reviews');
      if (hasUnresolvedReview(grpReviews)) return false;
    }

    return true;
  }

  function isValidStudyBudgetCapJsonGuard(raw) {
    if (raw === undefined || raw === null) return true;
    if (typeof raw !== 'string' || raw.trim().length < 2) return false;
    let parsed;
    try {
      parsed = JSON.parse(raw);
    } catch {
      return false;
    }
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return false;
    if (replicationBudgetMode(parsed) === 'invalid') return false;
    const entries = Object.entries(parsed);
    if (entries.length === 0) return false;
    let hasPositiveNumericCap = false;
    for (const [, val] of entries) {
      if (typeof val === 'number') {
        if (!Number.isFinite(val) || val < 0) return false;
        if (val > 0) hasPositiveNumericCap = true;
      } else if (typeof val !== 'string' && typeof val !== 'boolean') {
        return false;
      }
    }
    return hasPositiveNumericCap;
  }

  async function hasStudyParentCycleGuard(objects, studyId, parentStudyRef) {
    if (!parentStudyRef) return false;
    if (parentStudyRef === studyId) return true;
    if (!objects) return false;
    const visited = new Set([studyId]);
    let curId = parentStudyRef;
    for (let depth = 0; depth < 32 && curId; depth += 1) {
      if (visited.has(curId)) return true;
      visited.add(curId);
      const doc = await tryRead(objects, { type: 'Study', id: curId });
      if (!doc) return depth === 0; // immediate parent must exist; missing ancestor terminates chain
      curId = doc.properties?.parentStudyRef ?? null;
    }
    return Boolean(curId);
  }

  const guardHandlers = {
    async CanCreateGovernanceRecord({ id }) {
      return typeof id === 'string' && id.length > 0 && !SOURCE_MIRROR_KEY_RE.test(id);
    },

    CanPrecommitForwardReplication: canPrecommitForward,
    CanVerifyForwardReplicationInputs: canVerifyForward,
    CanFreezeResearchReplication: canFreezeReplication,
    CanAttestResearchReplication: canAttestReplication,

    async CanRequestCexReplay({ study, arm, variable, requestJson, engineSha256 }, context) {
      if (!replayUser(context, 'RequestCexReplay') || replayUser(context, 'ApproveResearchRun')
          || study?.type !== 'Study' || !replayHash(engineSha256)
          || !['unguided_control', 'guided', 'manual'].includes(arm)) return false;
      const req = parseCexReplayRequest(requestJson);
      if (!req || req.studyId !== study.id || SOURCE_MIRROR_KEY_RE.test(study.id)) return false;
      const doc = await tryRead(context.objects, study);
      const sp = doc?.properties;
      if (!sp || sp.state !== 'Executing' || !Number.isSafeInteger(doc.revision) || doc.revision < 1
          || Object.keys(sp).some(k => k.startsWith('cexReplay')) || !trialBudget(sp)
          || !sp.falsifiableHypothesis?.trim() || !sp.acceptanceCriteria?.trim()
          || await hasBlockingStudyReview(context.objects, study.id, true)) return false;
      const splits = await replaySplits(context.objects);
      if (!splits) return false;
      const knownAt = new Date().toISOString();
      const split = await replaySplitForRequest(context.objects, sp, req, splits, knownAt);
      if (!split) return false;
      if (req.schema === FORWARD_REQUEST_SCHEMA) {
        const design = await readForwardDesign(context.objects, sp, splits);
        const requestedBy = cexReplayActor(context.principal);
        if (!matchesForwardRecipe(design, req, { requestedBy, variable, arm, engineSha256, knownAt })) return false;
      }
      const trials = await studyTrials(context.objects, study.id);
      if (!trials || trials.length > trialBudget(sp)) return false;
      const runId = researchRunRef(requestJson).id;
      if (!trials.length) return variable === 'baseline' && arm !== 'guided';
      const snapshot = { study: doc, splits, reviewBlocked: false, planDigest: trialPlanDigest(sp, split) };
      const canonicalRequest = canonicalJsonBoundary(req);
      let retry = false;
      for (const { ref, properties: p } of trials) {
        if (p.studyRef !== study.id || p.engineSha256 !== engineSha256
            || p.splitId !== req.splitId || p.splitRevision !== split.revision) return false;
        // Terminal runs still consume the original budget. Only open trials require the exact Study revision.
        const view = await inspectTrial(ref.id, p, context.objects, snapshot);
        if (view.status === 'blocked') return false;
        if (ref.id === runId) {
          if (view.status !== 'pending' || p.arm !== arm || p.variable !== variable
              || p.requestedBy !== cexReplayActor(context.principal) || p.requestJson !== requestJson) return false;
          retry = true;
        } else if (canonicalJsonBoundary(JSON.parse(p.requestJson)) === canonicalRequest) return false;
      }
      if (retry) return true;
      if (trials.length >= trialBudget(sp)) return false;
      const baseline = trials.find(row => row.properties.variable === 'baseline')?.properties;
      return Boolean(baseline) && oneVariableChange(baseline, req, variable);
    },

    async CanApproveResearchRun({ run, requestSha256, engineSha256 }, context) {
      if (!replayUser(context, 'ApproveResearchRun') || run?.type !== 'ResearchRun') return false;
      const p = (await tryRead(context.objects, run))?.properties;
      const actor = cexReplayActor(context.principal);
      if (!p || p.runId !== run.id || p.requestSha256 !== requestSha256 || p.engineSha256 !== engineSha256
          || p.requestedBy === actor || p.receiptJson || p.receiptSha256) return false;
      const scope = await trialScope(p, context.objects);
      if (scope?.req.schema === FORWARD_REQUEST_SCHEMA && (actor === p.forwardReviewer
          || !await reviewedForwardRun(context.objects, p))) return false;
      return Boolean(scope) && (!replicationMode(scope.sp) || replayHash(p.replicationDigest)) && scope.sp.owner !== actor && (
        (p.state === 'requested' && !p.approvedBy) || (p.state === 'approved' && p.approvedBy === actor));
    },

    async CanRecordCexReplayResult({ run, requestSha256, engineSha256, receiptJson }, context) {
      if (!replayUser(context, 'RecordCexReplayResult') || run?.type !== 'ResearchRun') return false;
      const current = await inspectCexReplay({ runId: run.id }, context);
      if (current.state !== 'Executing' || current.requestSha256 !== requestSha256 || current.engineSha256 !== engineSha256) return false;
      if (current.status === 'completed' || current.status === 'failed') return current.receiptJson === receiptJson;
      return current.status === 'ready' && Boolean(parseCexReplayResult(receiptJson, JSON.parse(current.requestJson), requestSha256, engineSha256, current.forwardPermitSha256));
    },

    async CanCreateStudy(
      { studyId, parentStudyRef, paradigm, hypothesisAxis, researchAllocationMode, budgetCapJson, knownAt },
      { objects } = {},
    ) {
      if (typeof studyId !== 'string' || !studyId.trim() || SOURCE_MIRROR_KEY_RE.test(studyId)) return false;
      if (typeof paradigm !== 'string' || !VALID_STUDY_PARADIGMS_GUARD.has(paradigm.trim())) return false;
      if (typeof hypothesisAxis !== 'string' || !VALID_HYPOTHESIS_AXES_GUARD.has(hypothesisAxis.trim())) return false;
      if (typeof researchAllocationMode !== 'string' || !VALID_RESEARCH_ALLOCATION_MODES_GUARD.has(researchAllocationMode.trim())) {
        return false;
      }
      if (!isValidStudyBudgetCapJsonGuard(budgetCapJson)) return false;
      if (parentStudyRef !== undefined && parentStudyRef !== null) {
        if (typeof parentStudyRef !== 'string' || !parentStudyRef.trim() || parentStudyRef === studyId) return false;
        if (objects && !(await tryRead(objects, { type: 'Study', id: parentStudyRef }))) return false;
      }
      if (replicationMode({ budgetCapJson }) === 'forward' && knownAt !== undefined) return false;
      if (knownAt !== undefined && knownAt !== null && !isValidStrictIsoUtcGuard(knownAt)) {
        return false;
      }
      return true;
    },

    async CanUpdateStudyPlan(
      {
        study, parentStudyRef, studySlug, stageKey, branchRole,
        problem, falsifiableHypothesis, acceptanceCriteria, screeningSpecDigest, budgetCapJson,
        addressedDirectiveRefs, periodFrom, periodTo, datasetFamily,
      },
      { objects } = {},
    ) {
      if (!study || study.type !== 'Study' || typeof study.id !== 'string' || !study.id) return false;
      const doc = await tryRead(objects, study);
      if (!doc) return false;
      const currentState = doc.properties?.state;
      if (['Concluded', 'Stopped'].includes(currentState)) return false;

      // Once submitted for approval or executing, block direct mutation of execution-critical plan fields;
      // allow only harmless Git/report provenance updates. Revising an approved plan requires returning to Planning.
      const mutatesExecutionCriticalPlan = [
        parentStudyRef, studySlug, stageKey, branchRole,
        problem, falsifiableHypothesis, acceptanceCriteria, screeningSpecDigest, budgetCapJson,
        addressedDirectiveRefs, periodFrom, periodTo, datasetFamily,
      ].some((v) => v !== undefined);
      if (mutatesExecutionCriticalPlan && (doc.properties.forwardDigest || !['Proposed', 'Planning', 'Blocked'].includes(currentState))) {
        return false;
      }

      if (!isValidStudyBudgetCapJsonGuard(budgetCapJson)) return false;
      // A blocked Study must never become feedback by removing or relabelling its replication mode.
      if (budgetCapJson !== undefined && replicationMode(doc.properties) !== replicationMode({ budgetCapJson })) return false;
      if (parentStudyRef !== undefined && parentStudyRef !== null) {
        if (typeof parentStudyRef !== 'string' || !parentStudyRef.trim()) return false;
        if (await hasStudyParentCycleGuard(objects, study.id, parentStudyRef)) return false;
      }
      return true;
    },

    async ScenarioIsApprovedForMerge({ scenario, expectedRevision }, { objects }) {
      if (!scenario) return false;
      const doc = await tryRead(objects, { type: 'OntologyScenario', id: scenario });
      if (!doc) return false;
      const sp = doc.properties ?? {};
      if (sp.state !== 'open') return false;
      if (sp.reviewStatus !== 'approved') return false;
      if (typeof expectedRevision === 'number' && Number(sp.revision) !== expectedRevision) return false;
      return true;
    },

    async CanCreateLearningDirective(
      { directiveId, title, scope, summary, falsifiedClaim, dataClassification, markings, supersededByRef },
      context = {},
    ) {
      if (typeof directiveId !== 'string' || !directiveId || SOURCE_MIRROR_KEY_RE.test(directiveId)) return false;
      if (supersededByRef) return false;
      const m = sortedUniqueStringsGuard(markings);
      const c = sortedUniqueStringsGuard(dataClassification?.compartments);
      if (m.length !== c.length || m.some((v, idx) => v !== c[idx])) return false;

      // Fail closed if an unmarked directive embeds sealed/restricted leakage payloads or cites restricted/contaminated splits or reports
      if (m.length === 0) {
        if (QUARANTINED_DIRECTIVE_IDS_GUARD.has(directiveId)) return false;
        const combinedText = [directiveId, title, scope, summary, falsifiedClaim]
          .filter((v) => typeof v === 'string' && v.length > 0)
          .join('\n');
        if (combinedText && (SEALED_LEAKAGE_TEXT_RE_GUARD.test(combinedText) || CONTAMINATED_REFS_RE_GUARD.test(combinedText))) {
          return false;
        }
        if (combinedText && context?.objects) {
          // Exclude SEALED_HOLDOUT / FOLD_VALIDATION rows in SQL BEFORE reading so privileged callers never MAC-taint unmarked directive writes
          const [evals, splits, studies] = await Promise.all([
            queryAll(context.objects, { type: 'EvaluationReport', filter: UNMARKED_SQL_FILTER_GUARD }),
            queryAll(context.objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
            queryAll(context.objects, { type: 'Study' }),
          ]);
          const splitById = new Map(splits.map((sp) => [sp.ref?.id ?? sp.properties?.splitId, sp]));
          const studyById = new Map(studies.map((st) => [st.ref?.id ?? st.properties?.studyId, st]));
          const {
            digests: boundaryRestrictedDigests,
            hasCorruptedProjection: hasCorruptedBoundaryProjection,
          } = collectVerifiedBoundaryRestrictedDigests(splits);
          if (hasCorruptedBoundaryProjection) return false;
          if (textReferencesRestrictedDigest(combinedText, boundaryRestrictedDigests)) return false;
          for (const st of studies) {
            const sid = st.ref?.id ?? st.properties?.studyId;
            if (sid && sid.length >= 6 && combinedText.includes(sid)) {
              const fam = st.properties?.datasetFamily ?? null;
              if (!resolveDatasetBoundaryProjection(fam, splits).ok) return false;
            }
          }
          for (const sp of splits) {
            const spp = sp.properties ?? {};
            const sid = sp.ref?.id ?? spp.splitId;
            if (spp.role === 'boundary_projection') continue;
            const isRestrictedSplit = !PERMITTED_RESEARCH_SPLIT_ROLES_GUARD.has(spp.role)
              || hasRestrictedMarkingGuard(spp)
              || HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(sid);
            if (isRestrictedSplit && sid && combinedText.includes(sid)) return false;
          }
          for (const ev of evals) {
            const ep = ev.properties ?? {};
            const eid = ev.ref?.id ?? ep.reportId;
            const linkedSp = ep.splitRef ? splitById.get(ep.splitRef)?.properties : null;
            const isRestrictedEval = hasRestrictedMarkingGuard(ep)
              || (ep.splitRef && HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(ep.splitRef))
              || (linkedSp && linkedSp.role !== 'boundary_projection'
                && (!PERMITTED_RESEARCH_SPLIT_ROLES_GUARD.has(linkedSp.role) || hasRestrictedMarkingGuard(linkedSp)));
            if (isRestrictedEval && eid && combinedText.includes(eid)) return false;
            if (eid && eid.length >= 6 && combinedText.includes(eid) && ep.studyRef) {
              const parentSt = studyById.get(ep.studyRef);
              const fam = parentSt?.properties?.datasetFamily ?? linkedSp?.datasetFamily ?? null;
              if (!resolveDatasetBoundaryProjection(fam, splits).ok) return false;
            }
          }
        }
      }
      return true;
    },

    async CanRegisterValidationSplit(input, context) {
      const { objects } = context;
      const { splitId, studyRef, datasetFamily, role, rangeFrom, rangeTo, purgeGapSeconds, dataClassification, markings } = input;
      if (typeof splitId !== 'string' || !splitId || SOURCE_MIRROR_KEY_RE.test(splitId)) return false;
      if (role === 'boundary_projection') return false;
      const startMs = Date.parse(rangeFrom ?? '');
      const endMs = Date.parse(rangeTo ?? '');
      if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || startMs >= endMs) return false;
      const m = sortedUniqueStringsGuard(markings);
      const c = sortedUniqueStringsGuard(dataClassification?.compartments);
      if (m.length !== c.length || m.some((v, idx) => v !== c[idx])) return false;
      if (role === 'sealed_holdout' && !m.includes('SEALED_HOLDOUT')) return false;

      if (typeof studyRef !== 'string' || !studyRef.trim()) return false;
      const studyDoc = await tryRead(objects, { type: 'Study', id: studyRef });
      if (!studyDoc) return false;
      const reqFamily = typeof datasetFamily === 'string' && datasetFamily.trim() ? datasetFamily.trim() : null;
      if (!reqFamily || (datasetFamily !== reqFamily && [...CEX_REPLAY_FAMILIES.values()].includes(reqFamily))) return false;
      const studyFamily = typeof studyDoc.properties?.datasetFamily === 'string' && studyDoc.properties.datasetFamily.trim()
        ? studyDoc.properties.datasetFamily.trim()
        : null;
      if (studyFamily && studyFamily !== reqFamily) return false;
      if (PERMITTED_RESEARCH_SPLIT_ROLES_GUARD.has(role) && replicationMode(studyDoc.properties) === 'forward') {
        if (!replicationPrincipal(context, 'research-agent', 'PrecommitForwardReplication')
            || replicationPrincipal(context, 'independent-evaluator', 'VerifyForwardReplicationInputs')
            || replicationPrincipal(context, 'operator', 'ApproveResearchRun')
            || cexReplayActor(context.principal) !== studyDoc.properties.forwardCommittedBy
            || !forwardSplitAllowed(studyDoc.properties, input)) return false;
      }

      // Only a frozen or restricted holdout takes priority over a reserved split key.
      if (role === 'holdout' && input.frozen === false && !hasRestrictedMarkingGuard(input)) {
        const studies = await forwardStudyRows(objects);
        return Boolean(studies) && !studies.some(st => forwardSplitConflict(st.properties, [splitId], input));
      }
      if (['train', 'inner_dev', 'validation'].includes(role)) {
        // Exclude marked SEALED_HOLDOUT / FOLD_VALIDATION rows in SQL; enforce dynamic protected windows via
        // authoritative non-sensitive unmarked boundary projections (fail-closed if missing/expired/incomplete/tampered).
        const [allSplits, allStudies] = await Promise.all([replaySplits(objects), forwardStudyRows(objects)]);
        if (!allSplits || !allStudies) return false;
        const studyFamilyById = new Map();
        for (const st of allStudies) {
          if (forwardSplitConflict(st.properties, [splitId], input)) return false;
          const id = st.ref?.id ?? st.properties?.studyId;
          if (id && st.properties?.datasetFamily) studyFamilyById.set(id, st.properties.datasetFamily);
        }
        const effectiveFamily = reqFamily;
        const boundaryRes = resolveDatasetBoundaryProjection(effectiveFamily, allSplits);
        if (!boundaryRes.ok) return false;
        if (splitWindowViolatesHoldoutGuard(rangeFrom, rangeTo, effectiveFamily, allSplits, studyFamilyById, {
          purgeGapSeconds: purgeGapSeconds ?? DEFAULT_PURGE_GAP_SECONDS_GUARD,
          excludeSplitId: splitId,
          checkContaminated: true,
          dynamicProtectedWindows: boundaryRes.windows,
        })) {
          return false;
        }
      }
      return true;
    },

    async CanRegisterProtectedWindowBoundary(input, { principal } = {}) {
      if (!input || typeof input.boundaryId !== 'string' || !input.boundaryId || SOURCE_MIRROR_KEY_RE.test(input.boundaryId)) {
        return false;
      }
      if (principal && typeof principal === 'object') {
        const authorizedPrincipals = new Set(['operator', 'independent-evaluator', 'proerror77/monday']);
        const actorId = String(principal.role ?? principal.subject ?? principal.actorOwner ?? principal.owner ?? '').trim();
        if (!actorId || actorId.startsWith('org:')) return false;
        // Live @mdn-foundry/engine RBAC (roles.json) authenticates operator/independent-evaluator and passes a
        // 64-hex SHA-256 actorOwner digest; for human-readable actor/role names, enforce strict allowlist!
        if (!SHA256_RE.test(actorId) && !authorizedPrincipals.has(actorId.toLowerCase())) {
          return false;
        }
      }
      const verdict = validateProtectedWindowBoundaryRecord(input, {
        nowMs: Date.now(),
        allowExpired: false,
        requireRole: false,
      });
      return verdict.ok;
    },

    async CanRegisterHistoricalDataSource(input = {}, { objects, principal } = {}) {
      if (!input || typeof input !== 'object') return false;
      const {
        sourceId, title, sourceSlug, providerName, status,
        indexUrl, docsUrl, repositoryUrl, indexSha256, changelogRevision, datasetFamily,
        supportedVenues, excludedVenues = [], supportedGranularities,
        supportedSeriesJson, partitioningSpecJson,
        coverageStartUtc, coverageEndUtc, upstreamUpdatedAt,
        licenseSpdx, attributionTerms, knownIssuesJson,
        createdAt, knownAt, sourceSystem,
      } = input;

      // 1. Single-writer governance namespace & strict principal steward gate (`operator` only — zero 64-hex or omitted-principal bypass!)
      if (typeof sourceId !== 'string' || !sourceId.trim() || SOURCE_MIRROR_KEY_RE.test(sourceId)) return false;
      const liveAccess = objects?.access;
      const hasLiveAccessGrants = Boolean(liveAccess && typeof liveAccess.allows === 'function');
      if (!hasLiveAccessGrants && (!principal || typeof principal !== 'object')) {
        return false;
      }
      if (hasLiveAccessGrants) {
        const ontId = objects.model?.document?.id ?? 'MondayV3';
        if (!liveAccess.allows({ ontology: ontId, permission: 'apply_action', resource: `${ontId}/action/RegisterHistoricalDataSource` })) {
          return false;
        }
        if (typeof liveAccess.organizationRole === 'function' && liveAccess.organizations?.has?.('monday') && liveAccess.organizationRole('monday') !== 'admin') {
          return false;
        }
      }
      if (principal && typeof principal === 'object') {
        const explicitRole = typeof principal.role === 'string'
          ? principal.role.trim()
          : (typeof principal.subject === 'string' ? principal.subject.trim() : '');
        const anyOwner = String(principal.actorOwner ?? principal.owner ?? '').trim();
        if (anyOwner.startsWith('org:') || explicitRole.startsWith('org:')) return false;
        if (principal.organizationRole && principal.organizationRole !== 'admin') return false;
        if (!hasLiveAccessGrants) {
          if (!explicitRole || explicitRole.toLowerCase() !== 'operator') return false;
        } else if (explicitRole && !SHA256_RE.test(explicitRole) && explicitRole.toLowerCase() !== 'operator') {
          return false;
        }
      }

      // 2. Identity, URLs, SHA-256, status & strict causal UTC timestamps (`createdAt <= knownAt`, `upstreamUpdatedAt <= knownAt`, `coverageEndUtc <= knownAt`)
      const slugNorm = typeof sourceSlug === 'string' ? sourceSlug.trim().toLowerCase() : '';
      if (!slugNorm || !/^[a-z0-9][a-z0-9._-]{0,79}$/.test(slugNorm)) return false;
      if (typeof title !== 'string' || !title.trim()) return false;
      if (typeof providerName !== 'string' || !providerName.trim()) return false;
      if (!['active', 'quarantined', 'deprecated'].includes(status)) return false;
      if (!isValidPublicHttpsUrlGuard(indexUrl)) return false;
      if (docsUrl !== undefined && docsUrl !== null && !isValidPublicHttpsUrlGuard(docsUrl)) return false;
      if (repositoryUrl !== undefined && repositoryUrl !== null && !isValidPublicHttpsUrlGuard(repositoryUrl)) return false;
      if (!SHA256_RE.test(indexSha256 ?? '')) return false;
      if (typeof changelogRevision !== 'string' || !changelogRevision.trim()) return false;
      const familyNorm = typeof datasetFamily === 'string' ? datasetFamily.trim() : '';
      if (!familyNorm) return false;
      if (typeof licenseSpdx !== 'string' || !licenseSpdx.trim()) return false;
      if (typeof attributionTerms !== 'string' || !attributionTerms.trim()) return false;
      if (typeof sourceSystem !== 'string' || !sourceSystem.trim()) return false;

      if (!isValidStrictIsoUtcGuard(coverageStartUtc) || !isValidStrictIsoUtcGuard(coverageEndUtc)) return false;
      if (!isValidStrictIsoUtcGuard(upstreamUpdatedAt) || !isValidStrictIsoUtcGuard(knownAt)) return false;
      if (createdAt !== undefined && createdAt !== null && !isValidStrictIsoUtcGuard(createdAt)) return false;
      const covStartMs = Date.parse(coverageStartUtc);
      const covEndMs = Date.parse(coverageEndUtc);
      const upstreamUpdatedMs = Date.parse(upstreamUpdatedAt);
      const knownMs = Date.parse(knownAt);
      const createdMs = createdAt ? Date.parse(createdAt) : knownMs;
      if (covStartMs > covEndMs) return false;
      if (createdMs > knownMs) return false;
      if (covEndMs > knownMs) return false;
      if (upstreamUpdatedMs > knownMs) return false;
      if (knownMs > Date.now() + 300_000) return false;

      // 3. Venue allowlist & explicit Bybit / excluded-venue anti-substitution gate
      if (!Array.isArray(supportedVenues) || supportedVenues.length === 0) return false;
      const venueSet = new Set();
      for (const v of supportedVenues) {
        if (typeof v !== 'string') return false;
        const vn = v.trim().toLowerCase();
        if (!VENUE_SLUG_RE_GUARD.test(vn) || vn !== v.trim()) return false;
        venueSet.add(vn);
      }
      const excludedSet = new Set();
      if (excludedVenues !== undefined && excludedVenues !== null) {
        if (!Array.isArray(excludedVenues)) return false;
        for (const ev of excludedVenues) {
          if (typeof ev !== 'string') return false;
          const evn = ev.trim().toLowerCase();
          if (!VENUE_SLUG_RE_GUARD.test(evn) || venueSet.has(evn)) return false;
          excludedSet.add(evn);
        }
      }
      // Hard Redline #1: AlphaPilot official index has NO Bybit — forbid registering bybit under alphapilot!
      if (slugNorm === 'alphapilot' && venueSet.has('bybit')) return false;

      if (!Array.isArray(supportedGranularities) || supportedGranularities.length === 0) return false;
      const granSet = new Set();
      for (const g of supportedGranularities) {
        if (typeof g !== 'string' || !GRANULARITY_RE_GUARD.test(g.trim())) return false;
        granSet.add(g.trim().toLowerCase());
      }

      // 4. Closed schema bounds, byte caps, crossMarketSubstitutionAllowed === false, & series timestamp bounds (zero raw market rows!)
      if (typeof supportedSeriesJson !== 'string' || supportedSeriesJson.length < 2 || supportedSeriesJson.length > 65536) return false;
      if (typeof partitioningSpecJson !== 'string' || partitioningSpecJson.length < 2 || partitioningSpecJson.length > 16384) return false;
      if (typeof knownIssuesJson !== 'string' || knownIssuesJson.length < 2 || knownIssuesJson.length > 65536) return false;

      const indexOrigin = httpsOriginOfGuard(indexUrl);
      if (!indexOrigin) return false;
      let parsedSeries;
      let parsedPartSpec;
      let parsedIssues;
      try {
        parsedSeries = JSON.parse(supportedSeriesJson);
        parsedPartSpec = JSON.parse(partitioningSpecJson);
        parsedIssues = JSON.parse(knownIssuesJson);
      } catch {
        return false;
      }
      if (!validateBoundedMetadataTreeGuard(parsedSeries, 0, 4)) return false;
      if (!validateBoundedMetadataTreeGuard(parsedPartSpec, 0, 3)) return false;
      if (!validateBoundedMetadataTreeGuard(parsedIssues, 0, 3)) return false;

      if (!Array.isArray(parsedSeries) || parsedSeries.length === 0 || parsedSeries.length > 128) return false;
      for (const s of parsedSeries) {
        if (!s || typeof s !== 'object' || Array.isArray(s)) return false;
        for (const k of Object.keys(s)) {
          if (FORBIDDEN_RAW_DATA_KEYS_GUARD.has(k) || !ALLOWED_SERIES_KEYS_GUARD.has(k)) return false;
        }
        const sp = typeof s.seriesPath === 'string' ? s.seriesPath.trim() : '';
        const sv = typeof s.venue === 'string' ? s.venue.trim().toLowerCase() : '';
        const sg = typeof s.granularity === 'string' ? s.granularity.trim().toLowerCase() : '';
        if (!sp || !sv || !venueSet.has(sv) || excludedSet.has(sv)) return false;
        if (slugNorm === 'alphapilot' && sv === 'bybit') return false;
        if (!sg || !granSet.has(sg)) return false;
        if (!['month', 'year', 'none'].includes(s.partitionUnit)) return false;
        if (s.partitionUnit !== 'none') {
          if (!Array.isArray(s.periods) || s.periods.length === 0 || s.periods.length > 2000) return false;
          const pRe = s.partitionUnit === 'month' ? /^\d{4}-\d{2}$/ : /^\d{4}$/;
          if (!s.periods.every((p) => typeof p === 'string' && pRe.test(p.trim()))) return false;
        } else if (s.periods !== undefined) {
          if (!Array.isArray(s.periods) || s.periods.length > 2000) return false;
        }
        if (s.symbols !== undefined) {
          if (!Array.isArray(s.symbols) || s.symbols.length === 0 || s.symbols.length > 10000) return false;
          if (!s.symbols.every((sym) => typeof sym === 'string' && sym.trim().length >= 1 && sym.trim().length <= 40)) return false;
        }
        if (s.delistedSymbols !== undefined) {
          if (!Array.isArray(s.delistedSymbols) || s.delistedSymbols.length > 10000) return false;
          if (!s.delistedSymbols.every((sym) => typeof sym === 'string' && sym.trim().length >= 1 && sym.trim().length <= 40)) return false;
        }
        if (s.sampleSymbols !== undefined) {
          if (!Array.isArray(s.sampleSymbols) || s.sampleSymbols.length > 128) return false;
          if (!s.sampleSymbols.every((sym) => typeof sym === 'string' && sym.trim().length >= 1 && sym.trim().length <= 40)) return false;
        }
        if (s.settlementIntervalHours !== undefined) {
          if (typeof s.settlementIntervalHours !== 'number' || !Number.isSafeInteger(s.settlementIntervalHours) || s.settlementIntervalHours < 1 || s.settlementIntervalHours > 24) {
            return false;
          }
        }
        if (typeof s.urlTemplate !== 'string' || httpsOriginOfGuard(s.urlTemplate.replace(/\{[a-zA-Z0-9_]+\}/g, 'x')) !== indexOrigin) {
          return false;
        }
        if (!Array.isArray(s.columns) || s.columns.length === 0 || s.columns.length > 64 || !s.columns.every((c) => typeof c === 'string' && c.trim())) {
          return false;
        }
        if (!s.physicalUnits || typeof s.physicalUnits !== 'object' || Array.isArray(s.physicalUnits)) return false;
        const declaredColSet = new Set(s.columns);
        for (const uKey of Object.keys(s.physicalUnits)) {
          if (!declaredColSet.has(uKey) || typeof s.physicalUnits[uKey] !== 'string' || !s.physicalUnits[uKey].trim()) {
            return false;
          }
        }
        for (const col of s.columns) {
          if (typeof s.physicalUnits[col] !== 'string' || !s.physicalUnits[col].trim()) return false;
        }
        if (!isValidStrictIsoUtcGuard(s.coverageStartUtc) || !isValidStrictIsoUtcGuard(s.coverageEndUtc)) return false;
        const sCovStartMs = Date.parse(s.coverageStartUtc);
        const sCovEndMs = Date.parse(s.coverageEndUtc);
        if (sCovStartMs > sCovEndMs || sCovEndMs > knownMs) return false;
        if (s.syncedUntilUtc !== undefined && s.syncedUntilUtc !== null) {
          if (!isValidStrictIsoUtcGuard(s.syncedUntilUtc) || Date.parse(s.syncedUntilUtc) > knownMs) return false;
        }
      }

      if (!parsedPartSpec || typeof parsedPartSpec !== 'object' || Array.isArray(parsedPartSpec)) return false;
      for (const k of Object.keys(parsedPartSpec)) {
        if (FORBIDDEN_RAW_DATA_KEYS_GUARD.has(k) || !ALLOWED_PARTITION_SPEC_KEYS_GUARD.has(k)) return false;
      }
      if (parsedPartSpec.forbidMixedProtectedBundle !== true) return false;
      if (parsedPartSpec.crossMarketSubstitutionAllowed !== false) return false;
      if (typeof parsedPartSpec.partitionedUrlTemplate !== 'string'
        || httpsOriginOfGuard(parsedPartSpec.partitionedUrlTemplate.replace(/\{[a-zA-Z0-9_]+\}/g, 'x')) !== indexOrigin) {
        return false;
      }
      if (parsedPartSpec.unpartitionedUrlTemplate !== undefined
        && (typeof parsedPartSpec.unpartitionedUrlTemplate !== 'string'
          || httpsOriginOfGuard(parsedPartSpec.unpartitionedUrlTemplate.replace(/\{[a-zA-Z0-9_]+\}/g, 'x')) !== indexOrigin)) {
        return false;
      }
      const hasMinPurgeKey = parsedPartSpec.minPurgeGapSeconds !== undefined;
      const hasLegacyMinPurgeKey = parsedPartSpec.minimumProtectedPurgeGapSeconds !== undefined;
      if (!hasMinPurgeKey && !hasLegacyMinPurgeKey) return false;
      for (const purgeKey of ['minPurgeGapSeconds', 'minimumProtectedPurgeGapSeconds']) {
        if (parsedPartSpec[purgeKey] !== undefined) {
          if (
            typeof parsedPartSpec[purgeKey] !== 'number'
            || !Number.isSafeInteger(parsedPartSpec[purgeKey])
            || parsedPartSpec[purgeKey] < ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS
          ) {
            return false;
          }
        }
      }

      if (!Array.isArray(parsedIssues) || parsedIssues.length === 0 || parsedIssues.length > 128) return false;
      for (const iss of parsedIssues) {
        if (!iss || typeof iss !== 'object' || Array.isArray(iss)) return false;
        for (const k of Object.keys(iss)) {
          if (FORBIDDEN_RAW_DATA_KEYS_GUARD.has(k) || !ALLOWED_KNOWN_ISSUE_KEYS_GUARD.has(k)) return false;
        }
        if (typeof iss.issueId !== 'string' || !iss.issueId.trim()) return false;
        if (typeof iss.scope !== 'string' || !iss.scope.trim()) return false;
        if (!['info', 'caveat', 'warning', 'high'].includes(iss.severity)) return false;
        if (typeof iss.summary !== 'string' || !iss.summary.trim()) return false;
        if (typeof iss.caveatRule !== 'string' || !iss.caveatRule.trim()) return false;
      }

      // 5. Monotonic PIT `knownAt` & exact-replay vs conflicting-update check on existing catalog entry
      if (objects) {
        const existingDoc = await tryRead(objects, { type: 'HistoricalDataSource', id: sourceId });
        if (existingDoc) {
          const ep = existingDoc.properties ?? {};
          const prevKnownMs = Date.parse(ep.knownAt ?? '');
          if (!Number.isFinite(prevKnownMs)) return false;
          const effCreatedAt = ep.createdAt ?? new Date(createdMs).toISOString();
          const prevComparable = buildHistCatalogComparableGuard(sourceId, {
            ...ep,
            supportedSeriesJson: canonicalJsonBoundary(JSON.parse(ep.supportedSeriesJson ?? '[]')),
            partitioningSpecJson: canonicalJsonBoundary(JSON.parse(ep.partitioningSpecJson ?? '{}')),
            knownIssuesJson: canonicalJsonBoundary(JSON.parse(ep.knownIssuesJson ?? '[]')),
          }, effCreatedAt);
          const nextComparable = buildHistCatalogComparableGuard(sourceId, {
            ...input,
            supportedSeriesJson: canonicalJsonBoundary(parsedSeries),
            partitioningSpecJson: canonicalJsonBoundary(parsedPartSpec),
            knownIssuesJson: canonicalJsonBoundary(parsedIssues),
          }, effCreatedAt);
          const isExactReplay = sha256HexBoundary(canonicalJsonBoundary(prevComparable))
            === sha256HexBoundary(canonicalJsonBoundary(nextComparable));
          if (!isExactReplay) {
            if (knownMs <= prevKnownMs) return false;
          }
        }
      }

      // 5. Anti-leakage & MAC-zero-taint unmarked boundary check
      const combinedText = [
        sourceId, title, sourceSlug, providerName, indexUrl, docsUrl, repositoryUrl,
        changelogRevision, attributionTerms, supportedSeriesJson, partitioningSpecJson, knownIssuesJson,
      ].filter((v) => typeof v === 'string' && v.length > 0).join('\n');
      if (SEALED_LEAKAGE_TEXT_RE_GUARD.test(combinedText) || CONTAMINATED_REFS_RE_GUARD.test(combinedText)) {
        return false;
      }
      if (objects) {
        const unmarkedSplits = await queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD });
        const {
          digests: boundaryRestrictedDigests,
          hasCorruptedProjection,
        } = collectVerifiedBoundaryRestrictedDigests(unmarkedSplits);
        if (hasCorruptedProjection) return false;
        if (textReferencesRestrictedDigest(combinedText, boundaryRestrictedDigests)) return false;
      }
      return true;
    },

    async CanRecordHistoricalBackfillReceipt(input = {}, { objects, principal } = {}) {
      if (!input || typeof input !== 'object' || !objects) return false;
      const {
        source, receiptId, seriesPath, venue, symbol, granularity,
        partitionPeriod, partitionStartUtc, partitionEndUtc, purgeGapSeconds,
        sourceUri, partitionSha256, indexSha256, changelogRevision,
        gapStartUtc, gapEndUtc, filledSlotCount, conflictCount,
        preservedAuthoritativeCount, quarantinedAnomalyCount,
        conflictTimestampsJson, remainingGapsJson, stagedOutputSha256, recordedAt,
      } = input;

      // 1. Authorized writer check (`operator` or `research-agent` — zero 64-hex or omitted-principal bypass!) + governance namespace
      if (!source || source.type !== 'HistoricalDataSource' || typeof source.id !== 'string' || SOURCE_MIRROR_KEY_RE.test(source.id)) {
        return false;
      }
      if (typeof receiptId !== 'string' || !receiptId.trim() || SOURCE_MIRROR_KEY_RE.test(receiptId)) return false;
      const liveAccess = objects?.access;
      const hasLiveAccessGrants = Boolean(liveAccess && typeof liveAccess.allows === 'function');
      if (!hasLiveAccessGrants && (!principal || typeof principal !== 'object')) {
        return false;
      }
      if (hasLiveAccessGrants) {
        const ontId = objects.model?.document?.id ?? 'MondayV3';
        if (!liveAccess.allows({ ontology: ontId, permission: 'apply_action', resource: `${ontId}/action/RecordHistoricalBackfillReceipt` })) {
          return false;
        }
      }
      if (principal && typeof principal === 'object') {
        const authorized = new Set(['operator', 'research-agent']);
        const explicitRole = typeof principal.role === 'string'
          ? principal.role.trim()
          : (typeof principal.subject === 'string' ? principal.subject.trim() : '');
        const anyOwner = String(principal.actorOwner ?? principal.owner ?? '').trim();
        if (anyOwner.startsWith('org:') || explicitRole.startsWith('org:')) return false;
        if (!hasLiveAccessGrants) {
          if (!explicitRole || !authorized.has(explicitRole.toLowerCase())) return false;
        } else if (explicitRole && !SHA256_RE.test(explicitRole) && !authorized.has(explicitRole.toLowerCase())) {
          return false;
        }
      }

      // 2. Registered HistoricalDataSource existence, wall-clock HEAD active kill-switch, & verified PIT snapshot resolution (`P1-R2-2`)
      const srcDoc = await tryRead(objects, source);
      if (!srcDoc) return false;
      const sp = srcDoc.properties ?? {};
      // Wall-clock HEAD safety invariant: quarantined/deprecated sources or revoked venues NEVER accept new receipts!
      if (sp.status !== 'active') return false;
      const venueNorm = typeof venue === 'string' ? venue.trim().toLowerCase() : '';
      const granNorm = typeof granularity === 'string' ? granularity.trim().toLowerCase() : '';
      const headSupportedVenues = new Set((sp.supportedVenues ?? []).map((v) => String(v).trim().toLowerCase()));
      const headExcludedVenues = new Set((sp.excludedVenues ?? []).map((v) => String(v).trim().toLowerCase()));
      if (!venueNorm || !headSupportedVenues.has(venueNorm) || headExcludedVenues.has(venueNorm)) return false;
      if (String(sp.sourceSlug ?? '').toLowerCase() === 'alphapilot' && venueNorm === 'bybit') return false;
      if (typeof symbol !== 'string' || !symbol.trim()) return false;
      if (!SHA256_RE.test(partitionSha256 ?? '') || !SHA256_RE.test(indexSha256 ?? '') || !SHA256_RE.test(stagedOutputSha256 ?? '')) {
        return false;
      }

      // Resolve the verified catalog snapshot governing `indexSha256` from Foundry engine bi-temporal history:
      // - Matches HEAD `sp` directly, or walks engine-managed historical snapshots (`objects.read(source, { validAt })`)
      //   from newest to oldest to locate the latest revision for `indexSha256`, requiring `matchedSnap.status === 'active'`.
      const matchedSnap = await resolveHistoricalCatalogSnapshotByDigest(objects, source, sp, indexSha256);
      if (!matchedSnap || matchedSnap.status !== 'active') return false;

      const snapSupportedVenues = new Set((matchedSnap.supportedVenues ?? []).map((v) => String(v).trim().toLowerCase()));
      const snapExcludedVenues = new Set((matchedSnap.excludedVenues ?? []).map((v) => String(v).trim().toLowerCase()));
      if (!snapSupportedVenues.has(venueNorm) || snapExcludedVenues.has(venueNorm)) return false;
      if (String(matchedSnap.sourceSlug ?? sp.sourceSlug ?? '').toLowerCase() === 'alphapilot' && venueNorm === 'bybit') return false;
      const supportedGrans = new Set((matchedSnap.supportedGranularities ?? []).map((g) => String(g).trim().toLowerCase()));
      if (!granNorm || !supportedGrans.has(granNorm)) return false;

      let declaredSeries = [];
      try {
        declaredSeries = JSON.parse(matchedSnap.supportedSeriesJson ?? '[]');
      } catch {
        return false;
      }
      const matchedSeries = Array.isArray(declaredSeries)
        ? declaredSeries.find((s) => s?.seriesPath === seriesPath && String(s?.venue ?? '').toLowerCase() === venueNorm && String(s?.granularity ?? '').toLowerCase() === granNorm)
        : null;
      if (!matchedSeries) return false;
      const resolvedCoin = normalizeHistSymbolCoinGuard(symbol, matchedSeries.quote, matchedSeries.symbols);
      if (!resolvedCoin) return false;
      if (Array.isArray(matchedSeries.symbols) && matchedSeries.symbols.length > 0) {
        const officialSymSet = new Set(matchedSeries.symbols.map((x) => String(x).trim().toUpperCase()));
        if (!officialSymSet.has(resolvedCoin)) return false;
      }

      // 3. Exact partitionUnit, indexed periods membership, exact template-bound HTTPS Parquet URI & SHA-256 digests
      const periodNorm = typeof partitionPeriod === 'string' ? partitionPeriod.trim() : '';
      if (matchedSeries.partitionUnit === 'month') {
        if (!/^\d{4}-\d{2}$/.test(periodNorm)) return false;
      } else if (matchedSeries.partitionUnit === 'year') {
        if (!/^\d{4}$/.test(periodNorm)) return false;
      } else {
        return false;
      }
      if (!Array.isArray(matchedSeries.periods) || matchedSeries.periods.length === 0 || !matchedSeries.periods.includes(periodNorm)) {
        return false;
      }
      const expectedOrigin = httpsOriginOfGuard(matchedSnap.indexUrl ?? sp.indexUrl);
      if (typeof matchedSeries.urlTemplate !== 'string' || !matchedSeries.urlTemplate.includes('{period}')) return false;
      const expectedUri = matchedSeries.urlTemplate
        .replace('{seriesPath}', matchedSeries.seriesPath)
        .replace('{period}', periodNorm);
      if (!expectedOrigin || typeof sourceUri !== 'string' || sourceUri.trim() !== expectedUri) {
        return false;
      }
      if (!isValidPublicHttpsUrlGuard(sourceUri) || httpsOriginOfGuard(sourceUri) !== expectedOrigin) {
        return false;
      }
      if (!sourceUri.trim().endsWith('.parquet')) return false;
      if (typeof changelogRevision !== 'string' || !changelogRevision.trim()) return false;
      if (matchedSnap.changelogRevision && changelogRevision.trim() !== String(matchedSnap.changelogRevision).trim()) {
        return false;
      }

      // 4. Strict UTC bounds, causal recordedAt lower bound against matchedSnap, & gap containment inside partition bounds
      if (
        !isValidStrictIsoUtcGuard(partitionStartUtc)
        || !isValidStrictIsoUtcGuard(partitionEndUtc)
        || !isValidStrictIsoUtcGuard(gapStartUtc)
        || !isValidStrictIsoUtcGuard(gapEndUtc)
        || !isValidStrictIsoUtcGuard(recordedAt)
      ) {
        return false;
      }
      const partStartMs = Date.parse(partitionStartUtc);
      const partEndMs = Date.parse(partitionEndUtc);
      const gapStartMs = Date.parse(gapStartUtc);
      const gapEndMs = Date.parse(gapEndUtc);
      const recMs = Date.parse(recordedAt);
      const snapCreatedMs = Date.parse(matchedSnap.createdAt ?? sp.createdAt ?? sp.knownAt ?? '');
      const snapKnownMs = Date.parse(matchedSnap.knownAt ?? matchedSnap.createdAt ?? sp.createdAt ?? '');
      if (!Number.isFinite(snapCreatedMs) || !Number.isFinite(snapKnownMs)) return false;
      if (partStartMs >= partEndMs || gapStartMs >= gapEndMs) return false;
      if (gapStartMs < partStartMs || gapEndMs > partEndMs) return false;
      if (recMs < Math.max(partEndMs, gapEndMs, snapCreatedMs, snapKnownMs)) return false;
      if (recMs > Date.now() + 300_000) return false;
      // Verify deterministic monthly/yearly partition bounds match partitionPeriod!
      if (/^\d{4}-\d{2}$/.test(periodNorm)) {
        const [yrStr, moStr] = periodNorm.split('-');
        const yr = Number(yrStr);
        const mo = Number(moStr);
        if (mo < 1 || mo > 12) return false;
        const expStartMs = Date.UTC(yr, mo - 1, 1, 0, 0, 0, 0);
        const expEndExclusiveMs = Date.UTC(mo === 12 ? yr + 1 : yr, mo === 12 ? 0 : mo, 1, 0, 0, 0, 0);
        if (partStartMs !== expStartMs) return false;
        if (partEndMs !== expEndExclusiveMs && partEndMs !== (expEndExclusiveMs - 1)) return false;
      } else if (/^\d{4}$/.test(periodNorm)) {
        const yr = Number(periodNorm);
        const expStartMs = Date.UTC(yr, 0, 1, 0, 0, 0, 0);
        const expEndExclusiveMs = Date.UTC(yr + 1, 0, 1, 0, 0, 0, 0);
        if (partStartMs !== expStartMs) return false;
        if (partEndMs !== expEndExclusiveMs && partEndMs !== (expEndExclusiveMs - 1)) return false;
      }

      // 5. Counts, non-overwrite conflict invariant, in-partition conflictTimestamps, & closed in-gap remainingGaps
      for (const cnt of [filledSlotCount, conflictCount, preservedAuthoritativeCount, quarantinedAnomalyCount]) {
        if (typeof cnt !== 'number' || !Number.isSafeInteger(cnt) || cnt < 0) return false;
      }
      if (preservedAuthoritativeCount !== conflictCount) return false;

      const normConflictsForDigest = [];
      if (conflictTimestampsJson !== undefined && conflictTimestampsJson !== null) {
        let parsedConflicts;
        try { parsedConflicts = JSON.parse(conflictTimestampsJson); } catch { return false; }
        if (!Array.isArray(parsedConflicts) || parsedConflicts.length > 32) return false;
        for (const ts of parsedConflicts) {
          if (!isValidStrictIsoUtcGuard(ts)) return false;
          const tsMs = Date.parse(ts);
          if (tsMs < partStartMs || tsMs >= partEndMs) return false;
          normConflictsForDigest.push(new Date(tsMs).toISOString());
        }
      }
      let parsedRemainingGaps;
      try { parsedRemainingGaps = JSON.parse(remainingGapsJson); } catch { return false; }
      if (!Array.isArray(parsedRemainingGaps) || parsedRemainingGaps.length > 128) return false;
      const normRemainingForDigest = [];
      for (const rg of parsedRemainingGaps) {
        if (!rg || typeof rg !== 'object' || Array.isArray(rg)) return false;
        const rgKeys = Object.keys(rg);
        if (rgKeys.length !== 3 || !rgKeys.every((k) => k === 'startUtc' || k === 'endUtc' || k === 'missingSlots')) {
          return false;
        }
        if (!isValidStrictIsoUtcGuard(rg.startUtc) || !isValidStrictIsoUtcGuard(rg.endUtc)) return false;
        const rgStartMs = Date.parse(rg.startUtc);
        const rgEndMs = Date.parse(rg.endUtc);
        if (!(gapStartMs <= rgStartMs && rgStartMs < rgEndMs && rgEndMs <= gapEndMs)) return false;
        if (typeof rg.missingSlots !== 'number' || !Number.isSafeInteger(rg.missingSlots) || rg.missingSlots < 1) return false;
        normRemainingForDigest.push({
          startUtc: new Date(rgStartMs).toISOString(),
          endUtc: new Date(rgEndMs).toISOString(),
          missingSlots: Number(rg.missingSlots),
        });
      }

      // 5a. Non-downgradeable 24h (86,400s) purge floor on RecordHistoricalBackfillReceipt
      if (purgeGapSeconds !== undefined) {
        if (
          typeof purgeGapSeconds !== 'number'
          || !Number.isSafeInteger(purgeGapSeconds)
          || purgeGapSeconds < ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS
        ) {
          return false;
        }
      }
      const effPurgeSec = purgeGapSeconds ?? ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS;

      // 5b. Replay-conflict check (`HTTP 409`, never `500`!) & hard capacity bound (`MAX_BACKFILL_RECEIPTS_GUARD = 64`, zero silent eviction!)
      let existingReceipts = [];
      try {
        existingReceipts = JSON.parse(sp.backfillReceiptsJson ?? '[]');
      } catch {
        return false;
      }
      if (!Array.isArray(existingReceipts)) return false;
      const normRecordedAtIso = new Date(recMs).toISOString();
      const expectedReceiptCore = {
        receiptId: receiptId.trim(),
        seriesPath: seriesPath.trim(),
        venue: venueNorm,
        symbol: resolvedCoin,
        granularity: granNorm,
        partitionPeriod: periodNorm,
        partitionStartUtc: new Date(partStartMs).toISOString(),
        partitionEndUtc: new Date(partEndMs).toISOString(),
        purgeGapSeconds: effPurgeSec,
        sourceUri: sourceUri.trim(),
        partitionSha256,
        indexSha256,
        changelogRevision: changelogRevision.trim(),
        gapStartUtc: new Date(gapStartMs).toISOString(),
        gapEndUtc: new Date(gapEndMs).toISOString(),
        filledSlotCount,
        conflictCount,
        preservedAuthoritativeCount,
        quarantinedAnomalyCount,
        conflictTimestamps: normConflictsForDigest,
        remainingGaps: normRemainingForDigest,
        stagedOutputSha256,
        simulatedGap: Boolean(input.simulatedGap),
        recordedAt: normRecordedAtIso,
      };
      const expectedReceiptDigest = sha256HexBoundary(canonicalJsonBoundary(expectedReceiptCore));
      const prevSameId = existingReceipts.find((r) => r?.receiptId === expectedReceiptCore.receiptId);
      if (prevSameId) {
        if (prevSameId.receiptDigest !== expectedReceiptDigest || prevSameId.recordedAt !== normRecordedAtIso) {
          return false;
        }
      } else if (existingReceipts.length >= MAX_BACKFILL_RECEIPTS_GUARD) {
        return false;
      }

      // 6. ENTIRE PARTITION `[partitionStartUtc, partitionEndUtc]` Protected-Window Boundary Gate (`UNMARKED_SQL_FILTER_GUARD`, ZERO MAC taint!)
      const [unmarkedSplits, allStudies] = await Promise.all([
        queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
        queryAll(objects, { type: 'Study' }),
      ]);
      const {
        digests: boundaryRestrictedDigests,
        hasCorruptedProjection,
      } = collectVerifiedBoundaryRestrictedDigests(unmarkedSplits);
      if (hasCorruptedProjection) return false;
      const receiptBlob = [receiptId, sourceUri, remainingGapsJson, conflictTimestampsJson ?? ''].join('\n');
      if (SEALED_LEAKAGE_TEXT_RE_GUARD.test(receiptBlob) || CONTAMINATED_REFS_RE_GUARD.test(receiptBlob)) return false;
      if (textReferencesRestrictedDigest(receiptBlob, boundaryRestrictedDigests)) return false;

      const effFamily = typeof sp.datasetFamily === 'string' && sp.datasetFamily.trim() ? sp.datasetFamily.trim() : null;
      if (!effFamily) return false;
      const boundaryRes = resolveDatasetBoundaryProjection(effFamily, unmarkedSplits);
      if (!boundaryRes.ok) return false;

      const studyFamilyById = new Map();
      for (const st of allStudies) {
        const sid = st.ref?.id ?? st.properties?.studyId;
        if (sid && st.properties?.datasetFamily) studyFamilyById.set(sid, st.properties.datasetFamily);
      }
      const flooredBoundaryWindows = boundaryRes.windows.map((w) => ({
        ...w,
        purgeGapSeconds: Math.max(
          ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
          Number.isFinite(w?.purgeGapSeconds) ? w.purgeGapSeconds : 0,
        ),
      }));
      if (windowViolatesDynamicBoundaries(partStartMs, partEndMs, effPurgeSec, flooredBoundaryWindows).violated) {
        return false;
      }
      if (splitWindowViolatesHoldoutGuard(partitionStartUtc, partitionEndUtc, effFamily, unmarkedSplits, studyFamilyById, {
        purgeGapSeconds: effPurgeSec,
        checkContaminated: true,
        dynamicProtectedWindows: flooredBoundaryWindows,
      })) {
        return false;
      }
      return true;
    },

    async CanTransitionLearningDirectiveStatus({ directive, toStatus, supersededBy }, { objects }) {
      const doc = await tryRead(objects, directive);
      if (!doc) return false;
      const cur = doc.properties?.status;
      if (cur === 'archived') return false;
      if (cur === 'superseded' && toStatus === 'superseded') return false;
      if (toStatus === 'superseded') {
        if (!supersededBy || supersededBy.id === directive.id) return false;
        const supDoc = await tryRead(objects, supersededBy);
        if (!supDoc || supDoc.properties?.status === 'archived') return false;
      }
      return true;
    },

    async VerifyEvaluationCostIdentity({ metrics, costBreakdown }) {
      return verifyEvaluationCostIdentityGuard(metrics, costBreakdown);
    },

    async CanRecordProgramEvaluationAttestation({ program, evaluationReport, conclusion, sealedEvaluationHash }, { objects }) {
      const doc = await tryRead(objects, program);
      if (!doc) return false;
      if (conclusion !== 'meets_objectives') return true;
      if (!SHA256_RE.test(sealedEvaluationHash ?? '')) return false;

      let reportDoc;
      if (evaluationReport) {
        reportDoc = await tryRead(objects, evaluationReport);
      } else {
        const [linked, queried] = await Promise.all([
          objects.follow(program, 'evaluations'),
          queryAll(objects, {
            type: 'EvaluationReport',
            where: { programRef: program.id },
            filter: UNMARKED_SQL_FILTER_GUARD,
          }, 1000, true),
        ]);
        if (!Array.isArray(linked) || !queried) return false;
        const reports = new Map();
        for (const report of [...linked, ...queried]) {
          const id = evaluationReportId(report);
          if (!id) return false;
          reports.set(id, report);
        }
        if (reports.size !== 1) return false;
        [reportDoc] = reports.values();
      }

      const rp = reportDoc?.properties;
      if (!rp?.studyRef || rp.conclusion !== 'meets_objectives' || (rp.programRef && rp.programRef !== program.id)) return false;
      if (!verifyEvaluationCostIdentityGuard(rp.metrics, rp.costBreakdown)) return false;
      const gate = await evaluateMultipleTestingGate({
        study: { type: 'Study', id: rp.studyRef }, program,
      }, { objects }, { report: reportDoc, program: doc });
      return gate.pass;
    },

    async CanRegisterPlaybookProgram(
      {
        programId,
        paradigm,
        strategyFamily,
        isBaselineAnchor,
        studyRef,
        baselineProgramRef,
        primaryEvaluationRef,
        targetUnderlyingRefs,
        factorAstJson,
        strategyConfigJson,
        knownAt,
      },
      { objects },
    ) {
      // 0. Validate optional PIT knownAt timestamp (defense-in-depth ISO-8601 UTC check)
      if (knownAt !== undefined && knownAt !== null && !isValidStrictIsoUtcGuard(knownAt)) {
        return false;
      }
      // 1. Validate executable FactorAst contract & separate strategy configuration (`策略配置单列`)
      if (factorAstJson !== undefined && factorAstJson !== null) {
        if (!validateFactorAst(factorAstJson).ok) return false;
      }
      if (strategyConfigJson !== undefined && strategyConfigJson !== null) {
        if (!validateStrategyConfigJson(strategyConfigJson).ok) return false;
      }

      // 2. Unconditional no-self-reference rule for BOTH baseline anchors and challengers
      if (baselineProgramRef && baselineProgramRef === programId) return false;

      // 3. Baseline anchors must NOT bind a conflicting baselineProgramRef AND cannot duplicate an existing comparable anchor
      if (isBaselineAnchor === true) {
        if (baselineProgramRef) return false;
        const existingPrograms = await queryAll(objects, { type: 'PlaybookProgram' });
        const reqFamily = typeof strategyFamily === 'string' && strategyFamily.trim() ? strategyFamily.trim() : null;
        for (const existing of existingPrograms) {
          const pid = existing.ref?.id ?? existing.properties?.programId;
          if (!pid || pid === programId) continue;
          const ep = existing.properties ?? {};
          const isExistingAnchor = ep.isBaselineAnchor === true || !ep.baselineProgramRef;
          if (!isExistingAnchor) continue;
          const sameStudy = Boolean(studyRef && ep.studyRef && ep.studyRef === studyRef);
          if (sameStudy) return false;
          const sameParadigm = Boolean(paradigm && ep.paradigm && ep.paradigm === paradigm);
          if (sameParadigm) {
            const existFamily = typeof ep.strategyFamily === 'string' && ep.strategyFamily.trim() ? ep.strategyFamily.trim() : null;
            // Fail closed if same (paradigm, strategyFamily) OR if either side omits strategyFamily within the same paradigm
            if (!reqFamily || !existFamily || reqFamily === existFamily) return false;
          }
        }
      }

      let studyDoc = null;
      if (studyRef) {
        studyDoc = await tryRead(objects, { type: 'Study', id: studyRef });
        if (!studyDoc) return false;
      }
      if (primaryEvaluationRef) {
        const evalDoc = await tryRead(objects, { type: 'EvaluationReport', id: primaryEvaluationRef });
        if (!evalDoc) return false;
      }

      // 4. Challengers (!isBaselineAnchor) MUST bind baselineProgramRef to a real comparable existing PlaybookProgram
      if (isBaselineAnchor !== true) {
        if (!baselineProgramRef || typeof baselineProgramRef !== 'string') return false;
        const baseDoc = await tryRead(objects, { type: 'PlaybookProgram', id: baselineProgramRef });
        if (!baseDoc) return false;
        const bp = baseDoc.properties ?? {};

        // Paradigm comparability (fail closed on missing or mismatched paradigm)
        if (paradigm) {
          if (!bp.paradigm || bp.paradigm !== paradigm) return false;
        }

        // Strategy family comparability when both declare strategyFamily
        const reqFamily = typeof strategyFamily === 'string' && strategyFamily.trim() ? strategyFamily.trim() : null;
        const baseFamily = typeof bp.strategyFamily === 'string' && bp.strategyFamily.trim() ? bp.strategyFamily.trim() : null;
        if (reqFamily && baseFamily && reqFamily !== baseFamily) return false;

        // Study datasetFamily comparability when both reference studies with declared datasetFamily
        if (studyDoc && bp.studyRef && bp.studyRef !== studyRef) {
          const baseStudyDoc = await tryRead(objects, { type: 'Study', id: bp.studyRef });
          const reqDsFam = studyDoc.properties?.datasetFamily;
          const baseDsFam = baseStudyDoc?.properties?.datasetFamily;
          if (reqDsFam && baseDsFam && reqDsFam !== baseDsFam) return false;
        }

        // Universe comparability when both declare targetUnderlyingRefs and are not in the exact same Study
        const reqUnderlyings = Array.isArray(targetUnderlyingRefs) ? targetUnderlyingRefs.filter(Boolean) : [];
        const baseUnderlyings = Array.isArray(bp.targetUnderlyingRefs) ? bp.targetUnderlyingRefs.filter(Boolean) : [];
        const sameStudy = Boolean(studyRef && bp.studyRef && studyRef === bp.studyRef);
        if (!sameStudy && reqUnderlyings.length > 0 && baseUnderlyings.length > 0) {
          const baseSet = new Set(baseUnderlyings);
          if (!reqUnderlyings.some((u) => baseSet.has(u))) return false;
        }
      }
      return true;
    },

    async CanUpdateRiskPolicy({ riskPolicy, validFrom, validUntil, allowLiveExecution, allowCrossOracleBasis, ...limits },
      { objects, scenarioEvaluation }) {
      if (!riskPolicy?.id || SOURCE_MIRROR_KEY_RE.test(riskPolicy.id)) return false;
      const current = (await tryRead(objects, riskPolicy))?.properties;
      if (!current) return false;
      const from = validFrom ?? current.validFrom;
      const until = validUntil ?? current.validUntil;
      if ((from !== undefined && !isValidStrictIsoUtcGuard(from)) || (until !== undefined && !isValidStrictIsoUtcGuard(until))
          || (from && until && Date.parse(until) <= Date.parse(from))) return false;

      // A Scenario can change the direction of a limit, never its numeric domain.
      const inScenario = scenarioEvaluation || objects.model?.scenario;
      const defaults = {
        ...RISK_POLICY_DEFAULTS,
        // AtomicOnchain also uses this policy field when market fees are absent.
        maxSlippageBps: Math.min(RISK_POLICY_DEFAULTS.maxSlippageBps, MEV_FALLBACK_FEE_BPS),
        maxAbsDeltaUsd: current.maxOrderNotionalUsd,
        minMarginBufferRatio: 0,
      };
      for (const [field, value] of Object.entries(limits)) {
        if (value === undefined) continue;
        const prior = current[field] ?? defaults[field];
        if (field === 'dailyKillSwitchPct') {
          // This is a signed return threshold. Moving toward zero halts losses sooner.
          if (!isValidDailyKillSwitchPct(value)) return false;
          if (!inScenario && (!isValidDailyKillSwitchPct(prior) || value < prior)) return false;
          continue;
        }
        // A shorter promotion window lets old promotions roll off earlier.
        const floor = field === 'minMarginBufferRatio' || field === 'promotionWindowDays';
        if (!Number.isFinite(value) || value < 0 || (floor && value === 0)) return false;
        if (inScenario) continue;
        if (field === 'maxSingleLegUnhedgedMs') {
          // The compiler maps an unset or zero duration to its default quote age.
          if (compiledMaxCexAgeMs(value) > compiledMaxCexAgeMs(prior)) return false;
          if (prior == null) continue;
        }
        if (!Number.isFinite(prior) || (floor ? value < prior : value > prior)) return false;
      }
      // Persisted staging and merge replay both use the Scenario view. The merge
      // action independently checks approval of this exact revision under lock.
      if (inScenario) return true;
      if (allowLiveExecution === true && current.allowLiveExecution !== true) return false;
      if (allowCrossOracleBasis === true && current.allowCrossOracleBasis !== true) return false;
      if (allowLiveExecution ?? current.allowLiveExecution) {
        if (validUntil && current.validUntil && !(Date.parse(validUntil) <= Date.parse(current.validUntil))) return false;
        if (validFrom && current.validFrom && !(Date.parse(validFrom) >= Date.parse(current.validFrom))) return false;
      }
      return true;
    },

    async CanRecordOpportunityTriage({ opportunity, riskState, forecastAssessment }, { objects }) {
      if (!opportunity?.id || !(await tryRead(objects, opportunity))) return false;
      try {
        await assertForwardTriage(objects, opportunity, riskState, forecastAssessment);
        return true;
      } catch {
        return false;
      }
    },

    async CanRelateV3DomainRecords({ domain, objectTypes }, { objects } = {}) {
      // The runtime expands the caller's domain grants to concrete view_objects
      // permissions. Never trust a role label or a domain supplied as evidence.
      const { model, access } = objects ?? {};
      const group = model?.document?.typeGroups?.find(g => g.apiName === domain);
      if (!group || typeof access?.allows !== 'function') return false;
      const types = objectTypes === undefined ? group.objectTypes : objectTypes;
      if (!Array.isArray(types) || !types.length || new Set(types).size !== types.length) return false;
      const ontology = model.document.id;
      const canRead = type => access.allows({ ontology, permission: 'view_objects', resource: `${ontology}/object/${type}` });
      // Regime batches also update the standing Market pointer.
      if (types.includes('MarketRegime') && !canRead('Market')) return false;
      return types.every(type => group.objectTypes.includes(type)
        && !(objectTypes && type === 'ResearchRun')
        && canRead(type));
    },

    async CanUpdateOpportunityCostAssumption({ opportunity, totalCostBps, coverage }, { objects, principal, scenarioEvaluation }) {
      if (!opportunity?.id || SOURCE_MIRROR_KEY_RE.test(opportunity.id)
          || !Number.isFinite(totalCostBps) || totalCostBps < 0) return false;
      const current = (await tryRead(objects, opportunity))?.properties;
      if (!current) return false;
      if (coverage !== 'complete' || (current.costCoverage === 'complete'
          && (current.costBreakdown?.coverage ?? 'complete') === 'complete')) return true;
      if (scenarioEvaluation || objects.model?.scenario) return true;
      // Foundry supplies verified grants and an opaque actor digest, not a role label.
      const ontology = objects.model?.document?.id;
      if (objects.access) {
        const owner = principal?.owner;
        if (owner?.startsWith('org:') && objects.access.organizationRole?.(owner.slice(4)) !== 'admin') return false;
        return Boolean(ontology && objects.access.allows?.({ ontology, permission: 'edit_definition', resource: ontology }));
      }
      return (principal?.role ?? principal?.subject ?? principal?.actorOwner ?? principal?.owner) === 'operator';
    },

    async CanCreateTradingMandate({ mandateId, environment, initialState, targetMarketRefs = [], marginAccountRefs = [] }, { objects }) {
      if (typeof mandateId !== 'string' || !mandateId || SOURCE_MIRROR_KEY_RE.test(mandateId)) return false;
      if (isLiveEnvGuard(environment) && initialState && initialState !== 'Draft') return false;
      for (const mId of targetMarketRefs) {
        if (!(await tryRead(objects, { type: 'Market', id: mId }))) return false;
      }
      for (const aId of marginAccountRefs) {
        if (!(await tryRead(objects, { type: 'MarginAccount', id: aId }))) return false;
      }
      return true;
    },

    async CanUpdateTradingMandateConfig({ mandate, riskPolicy, targetMarketRefs, marginAccountRefs }, { objects }) {
      if (!mandate?.id || SOURCE_MIRROR_KEY_RE.test(mandate.id)) return false;
      const doc = await tryRead(objects, mandate);
      if (!doc) return false;
      if (!MUTABLE_MANDATE_CONFIG_STATES.has(doc.properties?.state)) return false;
      if (riskPolicy && !(await tryRead(objects, riskPolicy))) return false;
      for (const mId of targetMarketRefs ?? []) {
        if (!(await tryRead(objects, { type: 'Market', id: mId }))) return false;
      }
      for (const aId of marginAccountRefs ?? []) {
        if (!(await tryRead(objects, { type: 'MarginAccount', id: aId }))) return false;
      }
      return true;
    },

    async CanOpenOperationalReview({ reviewId, target }, { objects }) {
    if (!reviewId || SOURCE_MIRROR_KEY_RE.test(reviewId)) return false;
    if (!target || !REVIEWABLE_TYPES.has(target.type)) return false;
    const found = await tryRead(objects, target);
    return Boolean(found);
  },

  async ProgramAddressesActiveDirectives({ addressedDirectiveRefs }, { objects }) {
    const addressed = new Set(addressedDirectiveRefs ?? []);
    // Push array exclusion into SQL filter so principals holding SEALED_HOLDOUT do not taint unmarked programs.
    const [allDirectives, unmarkedSplits] = await Promise.all([
      queryAll(objects, {
        type: 'LearningDirective',
        where: { status: 'active' },
        filter: UNMARKED_SQL_FILTER_GUARD,
      }),
      queryAll(objects, {
        type: 'ValidationSplit',
        filter: UNMARKED_SQL_FILTER_GUARD,
      }),
    ]);
    const restrictedUnmarkedSplitIds = [];
    const {
      digests: boundaryRestrictedDigests,
      hasCorruptedProjection: hasCorruptedBoundaryProjection,
    } = collectVerifiedBoundaryRestrictedDigests(unmarkedSplits);
    if (hasCorruptedBoundaryProjection) return false;
    for (const sp of unmarkedSplits) {
      const p = sp.properties ?? {};
      const sid = sp.ref?.id ?? p.splitId;
      if (!sid || p.role === 'boundary_projection') continue;
      if (!PERMITTED_RESEARCH_SPLIT_ROLES_GUARD.has(p.role) || hasRestrictedMarkingGuard(p) || HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(sid)) {
        restrictedUnmarkedSplitIds.push(sid);
      }
    }
    const eligibleActive = allDirectives.filter((item) => {
      const p = item.properties ?? item;
      const id = item.ref?.id ?? p.directiveId;
      const marks = p.markings ?? [];
      const comps = p.dataClassification?.compartments ?? [];
      if (marks.length > 0 || comps.length > 0) return false;
      // Parity with ListEligibleResearchDirectives: never require addressing quarantined/leaked directives!
      if (QUARANTINED_DIRECTIVE_IDS_GUARD.has(id)) return false;
      const blob = [id, p.title, p.scope, p.summary, p.falsifiedClaim].filter(Boolean).join('\n');
      if (CONTAMINATED_REFS_RE_GUARD.test(blob) || SEALED_LEAKAGE_TEXT_RE_GUARD.test(blob)) return false;
      if (textReferencesRestrictedDigest(blob, boundaryRestrictedDigests)) return false;
      if (restrictedUnmarkedSplitIds.some((sid) => sid.length >= 6 && blob.includes(sid))) return false;
      return true;
    });
    return eligibleActive.every((item) => addressed.has(item.ref?.id ?? item.properties?.directiveId));
  },

  async MandateApprovalIsEligible({ mandate }, { objects, principal }) {
    const doc = await tryRead(objects, mandate);
    if (!doc) return false;
    const mp = doc.properties;

    // 0. Strict Machinery pre-state guard: ApproveMandate is legal ONLY from AwaitingApproval -> Authorized
    if (!isAllowedTransition('TradingMandate', 'ApproveMandate', mp.state, 'Authorized')) return false;

    // 1. Strict four-eyes separation using individual actorOwner (not shared org: scope)
    const approverActor = principal?.actorOwner ?? principal?.owner;
    if (!approverActor || !mp.requestedBy || approverActor === mp.requestedBy) return false;
    if (mp.requestedBy.startsWith('org:') || approverActor.startsWith('org:')) return false;

    return evaluateMandateGatesGuard(mandate, mp, objects);
  },

  async MandateCanActivate({ mandate }, { objects }) {
    const doc = await tryRead(objects, mandate);
    if (!doc) return false;
    const mp = doc.properties;
    // Strict Machinery pre-state guard: closes Draft -> Activating four-eyes bypass!
    if (!isAllowedTransition('TradingMandate', 'ActivateMandate', mp.state, 'Activating')) return false;
    // Full TOCTOU gate re-verification under write lock!
    return evaluateMandateGatesGuard(mandate, mp, objects, Date.now(), { excludeSelfPromotion: true });
  },

  async MandateTransitionIsValid({ mandate, action, toState, receipt }, { objects }) {
    const doc = await tryRead(objects, mandate);
    if (!doc) return false;
    const mp = doc.properties;

    if (action === 'TransitionTradingMandate') {
      if (isLiveEnvGuard(mp.environment) && ['ShadowProbing', 'PaperSimulating'].includes(toState)) {
        return false;
      }
      return isAllowedTransition('TradingMandate', action, mp.state, toState);
    }

    const receiptActions = new Set([
      'RecordMandateActivated',
      'RecordMandateActivationFailed',
      'RecordMandateSuspended',
      'RecordMandateRetired',
    ]);
    if (receiptActions.has(action)) {
      const targetState = action === 'RecordMandateActivated'
        ? resolveActivatedTargetState(mp.environment)
        : toState;
      if (!isAllowedTransition('TradingMandate', action, mp.state, targetState)) return false;
      if (action === 'RecordMandateActivated' && targetState === 'LiveGuarded') {
        const policy = mp.riskPolicyRef
          ? await tryRead(objects, { type: 'RiskPolicy', id: mp.riskPolicyRef })
          : null;
        if (!policy || !isRiskPolicyActiveGuard(policy.properties) || !policy.properties?.allowLiveExecution) {
          return false;
        }
      }
      if (receipt) {
        const recDoc = await tryRead(objects, receipt);
        if (!recDoc) return false;
        const lastRecDoc = mp.lastReceiptRef && mp.lastReceiptRef !== receipt.id
          ? await tryRead(objects, { type: 'ExecutionReceipt', id: mp.lastReceiptRef })
          : null;
        if (!receiptMatchesActionGuard(action, recDoc.properties, mandate.id, mp, lastRecDoc?.properties)) {
          return false;
        }
      }
      return true;
    }

    return isAllowedTransition('TradingMandate', action, mp.state, toState);
  },

  async StudyTransitionIsValid({ study, toState }, { objects, principal }) {
    const doc = await tryRead(objects, study);
    if (!doc) return false;
    const sp = doc.properties ?? {};
    const fromState = sp.state;
    if (!isAllowedTransition('Study', 'AdvanceStudyState', fromState, toState)) return false;

    if (['Executing', 'RunningOnCloud', 'Concluded'].includes(toState)
        && await hasBlockingStudyReview(objects, study.id)) return false;

    if (replicationMode(sp) === 'forward') {
      if (toState === 'RunningOnCloud' || (sp.forwardDigest && toState === 'Planning')) return false;
      if (fromState === 'AwaitingPlanApproval' && toState === 'Executing'
          && !isAuthorizedP3ActionGuardPrincipal(principal, objects, new Set(['independent-evaluator', 'operator']), 'VerifyForwardReplicationInputs')) return false;
    }
    if (fromState === 'AwaitingPlanApproval' && (toState === 'Executing' || toState === 'RunningOnCloud')) {
      const approver = principal?.actorOwner ?? principal?.owner;
      const owner = sp.owner;
      if (!approver || approver.startsWith('org:')) return false;
      if (approver === sp.createdByActor || sp.createdByActor?.startsWith('org:')) return false;
      if (owner && approver === owner) return false;
      if (sp.cexReplayStatus && (!sp.cexReplayRequestedBy || sp.cexReplayRequestedBy === approver)) return false;
      // Structured lab studies (with studySlug, branchRole, or budgetCapJson) must declare falsifiableHypothesis + acceptanceCriteria before compute
      const usesStructuredLabWorkflow = Boolean(sp.studySlug || sp.branchRole || sp.budgetCapJson);
      if (usesStructuredLabWorkflow) {
        if (typeof sp.falsifiableHypothesis !== 'string' || !sp.falsifiableHypothesis.trim()) return false;
        if (typeof sp.acceptanceCriteria !== 'string' || !sp.acceptanceCriteria.trim()) return false;
        if (!isValidStudyBudgetCapJsonGuard(sp.budgetCapJson)) return false;
      }
    }
    if (toState === 'Executing' || toState === 'RunningOnCloud') {
      const [allSplits, allStudies] = await Promise.all([
        queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
        queryAll(objects, { type: 'Study' }),
      ]);
      const studyFamilyById = new Map();
      for (const st of allStudies) {
        const id = st.ref?.id ?? st.properties?.studyId;
        if (id && st.properties?.datasetFamily) studyFamilyById.set(id, st.properties.datasetFamily);
      }
      const studySearchSplits = allSplits.filter(
        (sp) => sp.properties?.studyRef === study.id && ['train', 'inner_dev', 'validation'].includes(sp.properties?.role),
      );
      if (studySearchSplits.length > 0) {
        for (const sp of studySearchSplits) {
          const sid = sp.ref?.id ?? sp.properties?.splitId;
          const fam = sp.properties?.datasetFamily ?? doc.properties?.datasetFamily ?? null;
          const boundaryRes = resolveDatasetBoundaryProjection(fam, allSplits);
          if (!boundaryRes.ok) return false;
          if (splitWindowViolatesHoldoutGuard(sp.properties?.rangeFrom, sp.properties?.rangeTo, fam, allSplits, studyFamilyById, {
            purgeGapSeconds: DEFAULT_PURGE_GAP_SECONDS_GUARD,
            excludeSplitId: sid,
            checkContaminated: true,
            dynamicProtectedWindows: boundaryRes.windows,
          })) {
            return false;
          }
        }
      } else {
        const studyFamily = typeof doc.properties?.datasetFamily === 'string' && doc.properties.datasetFamily.trim()
          ? doc.properties.datasetFamily.trim()
          : null;
        const boundaryRes = resolveDatasetBoundaryProjection(studyFamily, allSplits);
        if (!boundaryRes.ok) return false;
        if (doc.properties?.periodFrom && doc.properties?.periodTo) {
          const otherHoldoutSplits = allSplits.filter((sp) => sp.properties?.studyRef !== study.id);
          if (splitWindowViolatesHoldoutGuard(
            doc.properties.periodFrom,
            doc.properties.periodTo,
            studyFamily,
            otherHoldoutSplits,
            studyFamilyById,
            {
              purgeGapSeconds: DEFAULT_PURGE_GAP_SECONDS_GUARD,
              checkContaminated: true,
              dynamicProtectedWindows: boundaryRes.windows,
            },
          )) {
            return false;
          }
        }
      }
    }
    return true;
  },

  async PositionGroupTransitionIsValid({ positionGroup, toState }, { objects }) {
    const doc = await tryRead(objects, positionGroup);
    if (!doc) return false;
    return isAllowedTransition('PositionGroup', 'AdvancePositionGroup', doc.properties?.state, toState);
  },

  async OperationalReviewTransitionIsValid({ review, toStatus }, { objects }) {
    const doc = await tryRead(objects, review);
    if (!doc) return false;
    return isAllowedTransition('OperationalReview', 'AdvanceOperationalReview', doc.properties?.status, toStatus);
  },

  async VenueApiNoticeTriageIsValid({ notice, mitigationStatus, remediationRef }, { objects }) {
    if (!notice || notice.type !== 'VenueApiChangeNotice') return false;
    const found = await tryRead(objects, notice);
    if (!found) return false;
    if (['mitigated', 'verified'].includes(mitigationStatus)) {
      if (typeof remediationRef !== 'string' || remediationRef.trim().length < 3) return false;
    }
    return true;
  },

  async ExecutionReceiptIsVerified({ receiptId, operationId, payloadDigest, evidenceDigest }) {
    if (!receiptId || SOURCE_MIRROR_KEY_RE.test(receiptId)) return false;
    if (typeof payloadDigest !== 'string' || !SHA256_RE.test(payloadDigest)) return false;
    if (evidenceDigest !== undefined && (typeof evidenceDigest !== 'string' || !SHA256_RE.test(evidenceDigest))) return false;
    if (FORBIDDEN_RECEIPT_PREFIX_RE.test(operationId ?? '')) return false;
    return ALLOWED_RECEIPT_PREFIX_RE.test(operationId ?? '');
  },

  async MandateHeartbeatIsValid(
    { mandate, operationId, observedState, observedAt, observedDigest, evidenceDigest, verifiedSource },
    { objects },
  ) {
    if (!mandate?.id || SOURCE_MIRROR_KEY_RE.test(mandate.id)) return false;
    if (!SHA256_RE.test(evidenceDigest ?? '')) return false;
    if (observedDigest !== undefined && !SHA256_RE.test(observedDigest)) return false;
    if (!['active', 'suspended', 'retired', 'unknown'].includes(observedState)) return false;
    if (!operationId || FORBIDDEN_RECEIPT_PREFIX_RE.test(operationId)) return false;
    if (!ALLOWED_RECEIPT_PREFIX_RE.test(operationId) || !/(?:HeartbeatMandate|heartbeat)/i.test(operationId)) {
      return false;
    }
    if (!verifiedSource || typeof verifiedSource !== 'string' || FORBIDDEN_RECEIPT_PREFIX_RE.test(verifiedSource)) {
      return false;
    }
    const obsMs = Date.parse(observedAt ?? '');
    const nowMs = Date.now();
    if (!Number.isFinite(obsMs) || obsMs > nowMs + 300_000) return false;
    const doc = await tryRead(objects, mandate);
    if (!doc) return false;
    const mp = doc.properties ?? {};
    if (!['ShadowProbing', 'PaperSimulating', 'LiveGuarded'].includes(mp.state)) return false;
    if (mp.desiredState !== 'active') return false;
    if (mp.observedAt) {
      const prevMs = Date.parse(mp.observedAt);
      if (Number.isFinite(prevMs) && obsMs < prevMs) return false;
    }
    return true;
  },

  async DecisionOutcomeIsVerifiable({ decision, observation }, { objects }) {
    const d = await tryRead(objects, decision);
    const o = await tryRead(objects, observation);
    if (!d || !o) return false;
    const dp = d.properties ?? {};
    const op = o.properties ?? {};
    const openStates = new Set(['pending_observation', 'ready_for_review']);
    if (!openStates.has(dp.state)) return false;
    if (dp.outcome != null) return false;
    if (op.decisionId !== decision.id) return false;
    if (dp.approvedAt && dp.verifyBy) {
      const obsMs = Date.parse(op.observedAt);
      const appMs = Date.parse(dp.approvedAt);
      const verMs = Date.parse(dp.verifyBy);
      if (!Number.isFinite(obsMs) || !Number.isFinite(appMs) || !Number.isFinite(verMs)) return false;
      if (obsMs < appMs || obsMs > verMs) return false;
    }
    const existingObs = await objects.follow(decision, 'observation');
    if (existingObs.some((item) => item.ref.id !== observation.id)) return false;

    // Strict domain separation between research decision evaluation and trading PnL
    const isResearchDecision = dp.decisionDomain === 'research_evaluation' || dp.decisionKind === 'ResearchDecisionLoop';
    const isTradingDecision = dp.decisionDomain === 'trading_pnl'
      || dp.decisionKind === 'MandatePromotionDecisionLoop'
      || dp.decisionKind === 'PortfolioRiskDecisionLoop';
    const hasResearchObsLinkage = Boolean(op.studyRef || op.evaluationReportRef || op.splitRef)
      && !op.mandateRef && !op.telemetryRef;
    const isResearchObs = op.observationDomain === 'research_evaluation';
    const isTradingObs = op.observationDomain === 'trading_pnl'
      || (!op.observationDomain && Boolean(op.mandateRef || op.telemetryRef) && !op.studyRef && !op.evaluationReportRef && !op.splitRef);

    if (isTradingDecision && (isResearchObs || (!op.observationDomain && hasResearchObsLinkage))) return false;
    if (!isResearchDecision && (isResearchObs || (!op.observationDomain && hasResearchObsLinkage))) return false;

    if (isResearchDecision) {
      // Reject trading PnL / unlinked Paper observations fail-closed
      if (isTradingObs || !isResearchObs) return false;
      if (op.mandateRef || op.telemetryRef) return false;
      if (!dp.studyRef || !op.studyRef || op.studyRef !== dp.studyRef) return false;
      if (!op.evaluationReportRef || !op.splitRef) return false;
      if (dp.evaluationReportRef && dp.evaluationReportRef !== op.evaluationReportRef) return false;
      if (dp.splitRef && dp.splitRef !== op.splitRef) return false;

      const obsText = [op.evidence, JSON.stringify(op.metrics ?? {})].filter(Boolean).join('\n');
      if (SEALED_LEAKAGE_TEXT_RE_GUARD.test(obsText)) return false;

      const [studyDoc, evalDoc, splitDoc, allSplits, allStudies] = await Promise.all([
        tryRead(objects, { type: 'Study', id: dp.studyRef }),
        tryRead(objects, { type: 'EvaluationReport', id: op.evaluationReportRef }),
        tryRead(objects, { type: 'ValidationSplit', id: op.splitRef }),
        queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
        queryAll(objects, { type: 'Study' }),
      ]);
      if (!studyDoc || !evalDoc || !splitDoc || replicationMode(studyDoc.properties)) return false;

      const ep = evalDoc.properties ?? {};
      const sp = splitDoc.properties ?? {};
      if (!ep.studyRef || ep.studyRef !== dp.studyRef) return false;
      // Strict non-borrowing lineage: EvaluationReport MUST declare its own splitRef matching op.splitRef
      if (typeof ep.splitRef !== 'string' || !ep.splitRef.trim() || ep.splitRef !== op.splitRef) return false;

      const evalMarks = [...(ep.markings ?? []), ...(ep.dataClassification?.compartments ?? [])];
      if (evalMarks.some((m) => RESTRICTED_MARKINGS_GUARD.has(m))) return false;
      const evalText = [op.evaluationReportRef, ep.title, ep.protocolVersion].filter(Boolean).join('\n');
      if (SEALED_LEAKAGE_TEXT_RE_GUARD.test(evalText)) return false;

      // Require verified pre_all_costs accounting identity on linked research EvaluationReport
      if (ep.metrics?.grossAccountingBasis !== 'pre_all_costs') return false;
      if (!verifyEvaluationCostIdentityGuard(ep.metrics, ep.costBreakdown)) return false;

      // Anti-spoofing: DecisionObservation.metrics (when present) MUST match authoritative EvaluationReport.metrics
      if (!observationMetricsMatchEvaluationReportGuard(ep, op.metrics).ok) return false;

      // Permitted split allowlist: ONLY train / inner_dev with zero markings, explicit matching studyRef & datasetFamily, and zero holdout/contaminated overlap
      if (!PERMITTED_RESEARCH_SPLIT_ROLES_GUARD.has(sp.role)) return false;
      if (HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(op.splitRef)) return false;
      const splitMarks = [...(sp.markings ?? []), ...(sp.dataClassification?.compartments ?? [])];
      if (splitMarks.some((m) => RESTRICTED_MARKINGS_GUARD.has(m))) return false;
      if (typeof sp.studyRef !== 'string' || !sp.studyRef.trim() || sp.studyRef !== dp.studyRef) return false;

      const splitFamily = typeof sp.datasetFamily === 'string' && sp.datasetFamily.trim() ? sp.datasetFamily.trim() : null;
      const studyFamily = typeof studyDoc.properties?.datasetFamily === 'string' && studyDoc.properties.datasetFamily.trim()
        ? studyDoc.properties.datasetFamily.trim()
        : null;
      if (!splitFamily || !studyFamily || splitFamily !== studyFamily) return false;

      const studyFamilyById = new Map();
      for (const st of allStudies) {
        const sid = st.ref?.id ?? st.properties?.studyId;
        if (sid && st.properties?.datasetFamily) studyFamilyById.set(sid, st.properties.datasetFamily);
      }
      const boundaryRes = resolveDatasetBoundaryProjection(splitFamily, allSplits);
      if (!boundaryRes.ok) return false;
      if (splitWindowViolatesHoldoutGuard(sp.rangeFrom, sp.rangeTo, splitFamily, allSplits, studyFamilyById, {
        purgeGapSeconds: DEFAULT_PURGE_GAP_SECONDS_GUARD,
        excludeSplitId: op.splitRef,
        checkContaminated: true,
        dynamicProtectedWindows: boundaryRes.windows,
      })) {
        return false;
      }
    }
    return true;
  },

  async CanRegisterFactor(
    {
      factorId, canonicalSlug, title, family, paradigm, factorCategory,
      hypothesis, definitionSpecJson, canonicalDefinitionDigest, datasetFamily, knownAt, createdAt,
    },
    { objects, principal } = {},
  ) {
    const isAllowedFactorPrincipal = (pObj, allowedSet) => {
      if (!pObj || typeof pObj !== 'object') return true;
      if (typeof pObj.role === 'string' && pObj.role.trim()) {
        // Never allow arbitrary 64-hex in principal.role; role must explicitly match allowlist
        return allowedSet.has(pObj.role.trim().toLowerCase());
      }
      const subject = typeof pObj.subject === 'string' ? pObj.subject.trim() : '';
      if (subject) return allowedSet.has(subject.toLowerCase());
      const ownerId = String(pObj.actorOwner ?? pObj.owner ?? '').trim();
      if (!ownerId || ownerId.startsWith('org:')) return false;
      // Live @mdn-foundry/engine RBAC (roles.json) authenticates role and passes 64-hex owner digest
      return SHA256_RE.test(ownerId) || allowedSet.has(ownerId.toLowerCase());
    };
    const textHasLeakGuard = (parts, digests) => {
      const blob = parts.filter((s) => typeof s === 'string' && s.trim().length > 0).join('\n');
      if (!blob) return false;
      return SEALED_LEAKAGE_TEXT_RE_GUARD.test(blob)
        || CONTAMINATED_REFS_RE_GUARD.test(blob)
        || textReferencesRestrictedDigest(blob, digests);
    };

    if (!isAllowedFactorPrincipal(principal, new Set(['research-agent', 'operator']))) return false;
    if (typeof factorId !== 'string' || !factorId.trim() || SOURCE_MIRROR_KEY_RE.test(factorId)) return false;
    if (typeof canonicalSlug !== 'string' || !canonicalSlug.trim() || canonicalSlug.length > 200) return false;
    if (typeof title !== 'string' || !title.trim() || title.length > 4000) return false;
    if (typeof family !== 'string' || !family.trim() || family.length > 200) return false;
    if (typeof paradigm !== 'string' || !VALID_STUDY_PARADIGMS_GUARD.has(paradigm.trim())) return false;
    if (typeof factorCategory !== 'string' || !FACTOR_CATEGORIES.has(factorCategory.trim())) return false;
    if (typeof hypothesis !== 'string' || !hypothesis.trim() || hypothesis.length > 4000) return false;
    const effFamily = typeof datasetFamily === 'string' && datasetFamily.trim() ? datasetFamily.trim() : '';
    if (!effFamily || effFamily.length > 200) return false;
    if (!isValidStrictIsoUtcGuard(knownAt)) return false;
    if (createdAt !== undefined && createdAt !== null && !isValidStrictIsoUtcGuard(createdAt)) return false;

    const specVerdict = validateFactorDefinitionSpecJson(definitionSpecJson);
    if (!specVerdict.ok) return false;
    const expectedDigest = computeCanonicalFactorDefinitionDigest({
      family: family.trim(),
      factorCategory: factorCategory.trim(),
      definitionSpec: specVerdict.value,
    });
    if (canonicalDefinitionDigest !== undefined && canonicalDefinitionDigest !== null && canonicalDefinitionDigest !== '') {
      if (typeof canonicalDefinitionDigest !== 'string' || canonicalDefinitionDigest.trim().toLowerCase() !== expectedDigest) {
        return false;
      }
    }

    const [allSplits, allFactors] = await Promise.all([
      queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
      queryAll(objects, { type: 'Factor' }),
    ]);
    const {
      digests: boundaryRestrictedDigests,
      hasCorruptedProjection: hasCorruptedBoundaryProjection,
    } = collectVerifiedBoundaryRestrictedDigests(allSplits);
    if (hasCorruptedBoundaryProjection) return false;
    if (!resolveDatasetBoundaryProjection(effFamily, allSplits).ok) return false;
    if (textHasLeakGuard([factorId, title, hypothesis, definitionSpecJson], boundaryRestrictedDigests)) return false;

    const normKnownAt = new Date(Date.parse(knownAt.trim())).toISOString();
    const normCreatedAt = createdAt !== undefined && createdAt !== null
      ? new Date(Date.parse(createdAt.trim())).toISOString()
      : normKnownAt;
    const normSpecJson = canonicalizeJsonStringFactor(specVerdict.value);

    for (const existing of allFactors) {
      const eid = existing.ref?.id ?? existing.properties?.factorId;
      const ep = existing.properties ?? {};
      if (eid === factorId) {
        // Exact identical submission is idempotent; any conflicting mutation fails closed (409)
        let existingNormSpec = null;
        try { existingNormSpec = canonicalizeJsonStringFactor(ep.definitionSpecJson); } catch { existingNormSpec = null; }
        const existingNormKnownAt = isValidStrictIsoUtcGuard(ep.knownAt)
          ? new Date(Date.parse(ep.knownAt.trim())).toISOString()
          : ep.knownAt;
        const existingNormCreatedAt = isValidStrictIsoUtcGuard(ep.createdAt)
          ? new Date(Date.parse(ep.createdAt.trim())).toISOString()
          : ep.createdAt;
        const identical = ep.canonicalSlug === canonicalSlug.trim()
          && ep.title === title.trim()
          && ep.family === family.trim()
          && ep.paradigm === paradigm.trim()
          && ep.factorCategory === factorCategory.trim()
          && ep.hypothesis === hypothesis.trim()
          && ep.canonicalDefinitionDigest === expectedDigest
          && existingNormSpec === normSpecJson
          && ep.datasetFamily === effFamily
          && existingNormKnownAt === normKnownAt
          && existingNormCreatedAt === normCreatedAt;
        if (!identical) return false;
      } else if (ep.family === family.trim() && ep.canonicalDefinitionDigest === expectedDigest) {
        // Duplicate definition under a different factorId -> 409 duplicate_factor_definition
        return false;
      }
    }
    return true;
  },

  async CanUpdateFactorStatus(
    { factor, toStatus, falsifiedReason, falsifyingEvaluation, falsifyingDirective, updatedAt },
    { objects, principal } = {},
  ) {
    if (principal && typeof principal === 'object') {
      const allowed = new Set(['independent-evaluator', 'operator']);
      if (typeof principal.role === 'string' && principal.role.trim()) {
        if (!allowed.has(principal.role.trim().toLowerCase())) return false;
      } else {
        const subject = typeof principal.subject === 'string' ? principal.subject.trim() : '';
        if (subject) {
          if (!allowed.has(subject.toLowerCase())) return false;
        } else {
          const ownerId = String(principal.actorOwner ?? principal.owner ?? '').trim();
          if (!ownerId || ownerId.startsWith('org:')) return false;
          if (!SHA256_RE.test(ownerId) && !allowed.has(ownerId.toLowerCase())) return false;
        }
      }
    }
    if (!factor?.id || SOURCE_MIRROR_KEY_RE.test(factor.id)) return false;
    if (!FACTOR_STATUSES.has(toStatus)) return false;
    if (!isValidStrictIsoUtcGuard(updatedAt)) return false;
    const doc = await tryRead(objects, factor);
    if (!doc) return false;
    const fp = doc.properties ?? {};
    if (toStatus === 'falsified_retained') {
      if (typeof falsifiedReason !== 'string' || !falsifiedReason.trim()) return false;
    }

    const updatedMs = Date.parse(updatedAt.trim());
    const normUpdatedAt = new Date(updatedMs).toISOString();
    const factorKnownMs = Date.parse(fp.knownAt ?? '');
    const factorCreatedMs = Date.parse(fp.createdAt ?? '');
    const minFactorMs = Math.max(
      Number.isFinite(factorKnownMs) ? factorKnownMs : Number.NEGATIVE_INFINITY,
      Number.isFinite(factorCreatedMs) ? factorCreatedMs : Number.NEGATIVE_INFINITY,
    );
    if (Number.isFinite(minFactorMs) && updatedMs < minFactorMs) return false;

    // Validate statusLedgerJson monotonicity & exact idempotent replay
    let statusLedger = [];
    if (typeof fp.statusLedgerJson === 'string' && fp.statusLedgerJson.trim()) {
      try { statusLedger = JSON.parse(fp.statusLedgerJson); } catch { return false; }
      if (!Array.isArray(statusLedger)) return false;
    }
    const candReason = typeof falsifiedReason === 'string' && falsifiedReason.trim() ? falsifiedReason.trim() : null;
    const candEvalRef = falsifyingEvaluation?.id ?? null;
    const candDirRef = falsifyingDirective?.id ?? null;
    if (statusLedger.length > 0) {
      const sortedStatusLedger = [...statusLedger].sort(compareFactorStatusLedgerEntries);
      const latest = sortedStatusLedger[sortedStatusLedger.length - 1];
      const latestMs = Date.parse(latest?.updatedAt ?? '');
      if (!Number.isFinite(latestMs)) return false;
      const isExactReplay = latest.status === toStatus
        && (latest.reason ?? null) === candReason
        && (latest.falsifyingEvaluationRef ?? null) === candEvalRef
        && (latest.falsifyingDirectiveRef ?? null) === candDirRef
        && new Date(latestMs).toISOString() === normUpdatedAt;
      if (!isExactReplay && updatedMs <= latestMs) return false;
    }

    // ALWAYS validate dynamic protected-window boundary projection & restricted digests (ZERO marked-row scans!)
    const unmarkedSplits = await queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD });
    const {
      digests: boundaryRestrictedDigests,
      hasCorruptedProjection: hasCorruptedBoundaryProjection,
    } = collectVerifiedBoundaryRestrictedDigests(unmarkedSplits);
    if (hasCorruptedBoundaryProjection) return false;
    const boundaryRes = resolveDatasetBoundaryProjection(fp.datasetFamily, unmarkedSplits);
    if (!boundaryRes.ok) return false;

    const hasLeakText = (parts) => {
      const blob = parts.filter((s) => typeof s === 'string' && s.trim().length > 0).join('\n');
      if (!blob) return false;
      return SEALED_LEAKAGE_TEXT_RE_GUARD.test(blob)
        || CONTAMINATED_REFS_RE_GUARD.test(blob)
        || textReferencesRestrictedDigest(blob, boundaryRestrictedDigests);
    };
    if (hasLeakText([falsifiedReason])) return false;

    if (falsifyingEvaluation) {
      const [unmarkedEvals, allStudies] = await Promise.all([
        queryAll(objects, { type: 'EvaluationReport', filter: UNMARKED_SQL_FILTER_GUARD }),
        queryAll(objects, { type: 'Study' }),
      ]);
      const evDoc = unmarkedEvals.find((e) => (e.ref?.id ?? e.properties?.reportId) === falsifyingEvaluation.id);
      if (!evDoc) return false;
      const ep = evDoc.properties ?? {};
      if (hasRestrictedMarkingGuard(ep)) return false;
      if (hasLeakText([falsifyingEvaluation.id, ep.title, ep.protocolVersion, ep.restatementBasis, ep.reconciliationMethod, ep.costBreakdown?.unverifiedNotes])) {
        return false;
      }
      if (ep.metrics?.grossAccountingBasis !== 'pre_all_costs' || !verifyEvaluationCostIdentityGuard(ep.metrics, ep.costBreakdown)) {
        return false;
      }
      if (typeof ep.splitRef !== 'string' || !ep.splitRef.trim()) return false;
      const spDoc = unmarkedSplits.find((s) => (s.ref?.id ?? s.properties?.splitId) === ep.splitRef.trim());
      if (!spDoc) return false;
      const sp = spDoc.properties ?? {};
      if (!PERMITTED_RESEARCH_SPLIT_ROLES_GUARD.has(sp.role)) return false;
      if (hasRestrictedMarkingGuard(sp)) return false;
      if (HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(ep.splitRef.trim())) return false;
      if (sp.datasetFamily !== fp.datasetFamily) return false;
      if (updatedMs < Date.parse(sp.rangeTo ?? '')) return false;

      const studyFamilyById = new Map();
      for (const st of allStudies) {
        const sid = st.ref?.id ?? st.properties?.studyId;
        if (sid && st.properties?.datasetFamily) studyFamilyById.set(sid, st.properties.datasetFamily);
      }
      if (splitWindowViolatesHoldoutGuard(sp.rangeFrom, sp.rangeTo, fp.datasetFamily, unmarkedSplits, studyFamilyById, {
        purgeGapSeconds: DEFAULT_PURGE_GAP_SECONDS_GUARD,
        excludeSplitId: ep.splitRef.trim(),
        checkContaminated: true,
        dynamicProtectedWindows: boundaryRes.windows,
      })) {
        return false;
      }
    }
    if (falsifyingDirective) {
      const unmarkedDirs = await queryAll(objects, { type: 'LearningDirective', filter: UNMARKED_SQL_FILTER_GUARD });
      const dirDoc = unmarkedDirs.find((d) => (d.ref?.id ?? d.properties?.directiveId) === falsifyingDirective.id);
      if (!dirDoc || hasRestrictedMarkingGuard(dirDoc.properties)) return false;
      if (QUARANTINED_DIRECTIVE_IDS_GUARD.has(falsifyingDirective.id)) return false;
      const dp = dirDoc.properties ?? {};
      if (hasLeakText([falsifyingDirective.id, dp.title, dp.scope, dp.summary, dp.falsifiedClaim])) return false;
    }
    return true;
  },

  async CanRegisterFactorVersion(
    {
      factorVersionId, factorRef, version, title,
      expressionKind, expressionAstJson, transformConfigJson, horizonMappingJson,
      datasetFamily, splitRef, studyRef,
      codeRepo, codeCommitSha, codePath, codeDigest, paramsDigest,
      featureMatrixRef, featureMatrixDigest, immutabilityDigest, knownAt, createdAt,
    },
    { objects, principal } = {},
  ) {
    if (principal && typeof principal === 'object') {
      const allowed = new Set(['research-agent', 'operator']);
      if (typeof principal.role === 'string' && principal.role.trim()) {
        if (!allowed.has(principal.role.trim().toLowerCase())) return false;
      } else {
        const subject = typeof principal.subject === 'string' ? principal.subject.trim() : '';
        if (subject) {
          if (!allowed.has(subject.toLowerCase())) return false;
        } else {
          const ownerId = String(principal.actorOwner ?? principal.owner ?? '').trim();
          if (!ownerId || ownerId.startsWith('org:')) return false;
          if (!SHA256_RE.test(ownerId) && !allowed.has(ownerId.toLowerCase())) return false;
        }
      }
    }
    if (typeof factorVersionId !== 'string' || !factorVersionId.trim() || SOURCE_MIRROR_KEY_RE.test(factorVersionId)) return false;
    if (typeof factorRef !== 'string' || !factorRef.trim()) return false;
    if (typeof version !== 'string' || !version.trim() || version.length > 200) return false;
    if (typeof title !== 'string' || !title.trim() || title.length > 4000) return false;
    const effFamily = typeof datasetFamily === 'string' && datasetFamily.trim() ? datasetFamily.trim() : '';
    if (!effFamily || effFamily.length > 200) return false;
    if (typeof splitRef !== 'string' || !splitRef.trim()) return false;
    if (typeof codeRepo !== 'string' || !codeRepo.trim() || codeRepo.length > 200) return false;
    if (typeof codeCommitSha !== 'string' || !FACTOR_COMMIT_SHA_RE.test(codeCommitSha.trim().toLowerCase())) return false;
    if (typeof codePath !== 'string' || !codePath.trim() || codePath.length > 200) return false;
    if (typeof codeDigest !== 'string' || !FACTOR_SHA256_RE.test(codeDigest.trim().toLowerCase())) return false;
    if (typeof paramsDigest !== 'string' || !FACTOR_SHA256_RE.test(paramsDigest.trim().toLowerCase())) return false;
    if (typeof featureMatrixDigest !== 'string' || !FACTOR_SHA256_RE.test(featureMatrixDigest.trim().toLowerCase())) return false;
    const uriVerdict = validateReferenceUriOnly(featureMatrixRef, 'featureMatrixRef');
    if (!uriVerdict.ok) return false;
    if (!isValidStrictIsoUtcGuard(knownAt)) return false;
    if (createdAt !== undefined && createdAt !== null && !isValidStrictIsoUtcGuard(createdAt)) return false;

    const exprVerdict = validateFactorExpressionAstJson(expressionKind, expressionAstJson);
    if (!exprVerdict.ok) return false;
    const transformVerdict = validateFactorTransformConfigJson(transformConfigJson);
    if (!transformVerdict.ok) return false;
    const horizonVerdict = validateFactorHorizonMappingJson(horizonMappingJson);
    if (!horizonVerdict.ok) return false;

    const expectedDigest = computeFactorVersionImmutabilityDigest({
      factorRef: factorRef.trim(),
      expressionKind: expressionKind.trim(),
      expressionAstJson: exprVerdict.value,
      transformConfigJson: transformVerdict.value,
      horizonMappingJson: horizonVerdict.value,
      datasetFamily: effFamily,
      splitRef: splitRef.trim(),
      codeRepo: codeRepo.trim(),
      codeCommitSha: codeCommitSha.trim().toLowerCase(),
      codePath: codePath.trim(),
      codeDigest: codeDigest.trim().toLowerCase(),
      paramsDigest: paramsDigest.trim().toLowerCase(),
      featureMatrixRef: uriVerdict.value,
      featureMatrixDigest: featureMatrixDigest.trim().toLowerCase(),
    });
    if (immutabilityDigest !== undefined && immutabilityDigest !== null && immutabilityDigest !== '') {
      if (typeof immutabilityDigest !== 'string' || immutabilityDigest.trim().toLowerCase() !== expectedDigest) {
        return false;
      }
    }

    const [factorDoc, allSplits, allStudies, allVersions] = await Promise.all([
      tryRead(objects, { type: 'Factor', id: factorRef.trim() }),
      queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
      queryAll(objects, { type: 'Study' }),
      // Check both possible collisions without loading every historical version.
      queryAll(objects, { type: 'FactorVersion', filter: { op: 'any', predicates: [
        { op: 'in', property: 'factorVersionId', values: [factorVersionId] },
        { op: 'in', property: 'immutabilityDigest', values: [expectedDigest] },
      ] } }),
    ]);
    if (!factorDoc) return false;
    if (factorDoc.properties?.datasetFamily !== effFamily) return false;
    if (!validateFactorProduction(horizonVerdict.value, transformVerdict.value,
      factorDoc.properties, effFamily, knownAt, paramsDigest.trim().toLowerCase(), expressionKind, exprVerdict.value)) return false;

    const knownMs = Date.parse(knownAt.trim());
    const normKnownAt = new Date(knownMs).toISOString();
    const normCreatedAt = createdAt !== undefined && createdAt !== null
      ? new Date(Date.parse(createdAt.trim())).toISOString()
      : normKnownAt;
    const createdMs = Date.parse(normCreatedAt);

    // Enforce FactorVersion timestamps >= parent Factor timestamps
    const parentKnownMs = Date.parse(factorDoc.properties?.knownAt ?? '');
    const parentCreatedMs = Date.parse(factorDoc.properties?.createdAt ?? '');
    if (Number.isFinite(parentKnownMs) && knownMs < parentKnownMs) return false;
    if (Number.isFinite(parentCreatedMs) && createdMs < parentCreatedMs) return false;

    // Resolve split strictly from UNMARKED splits (zero marked-row reads -> zero MAC taint!)
    const splitDoc = allSplits.find((sp) => (sp.ref?.id ?? sp.properties?.splitId) === splitRef.trim());
    if (!splitDoc) return false;
    const spProps = splitDoc.properties ?? {};
    if (!PERMITTED_RESEARCH_SPLIT_ROLES_GUARD.has(spProps.role)) return false;
    if (hasRestrictedMarkingGuard(spProps)) return false;
    if (HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(splitRef.trim())) return false;
    if (typeof spProps.datasetFamily !== 'string' || spProps.datasetFamily.trim() !== effFamily) return false;

    const splitEndMs = Date.parse(spProps.rangeTo ?? '');
    if (!Number.isFinite(splitEndMs) || knownMs < splitEndMs) return false;
    if (Date.parse(transformVerdict.value.sourceShardMaxAvailableAtUtc) > splitEndMs) return false;

    const studyById = new Map();
    const studyFamilyById = new Map();
    for (const st of allStudies) {
      const sid = st.ref?.id ?? st.properties?.studyId;
      if (!sid) continue;
      studyById.set(sid, st);
      if (st.properties?.datasetFamily) studyFamilyById.set(sid, st.properties.datasetFamily);
    }
    const effStudyRef = typeof studyRef === 'string' && studyRef.trim() ? studyRef.trim() : null;
    if (effStudyRef) {
      const stDoc = studyById.get(effStudyRef);
      if (!stDoc) return false;
      if (stDoc.properties?.datasetFamily && stDoc.properties.datasetFamily !== effFamily) return false;
      if (spProps.studyRef && spProps.studyRef !== effStudyRef) return false;
    }

    const {
      digests: boundaryRestrictedDigests,
      hasCorruptedProjection: hasCorruptedBoundaryProjection,
    } = collectVerifiedBoundaryRestrictedDigests(allSplits);
    if (hasCorruptedBoundaryProjection) return false;
    const boundaryRes = resolveDatasetBoundaryProjection(effFamily, allSplits);
    if (!boundaryRes.ok) return false;
    const fvLeakBlob = [factorVersionId, title, codePath, featureMatrixRef, transformConfigJson, horizonMappingJson]
      .filter((s) => typeof s === 'string' && s.trim().length > 0)
      .join('\n');
    if (fvLeakBlob && (SEALED_LEAKAGE_TEXT_RE_GUARD.test(fvLeakBlob)
      || CONTAMINATED_REFS_RE_GUARD.test(fvLeakBlob)
      || textReferencesRestrictedDigest(fvLeakBlob, boundaryRestrictedDigests))) {
      return false;
    }
    if (!factorWindowsAllowed({
      splitRef: splitRef.trim(), studyRef: effStudyRef, datasetFamily: effFamily, purgeGapHours: horizonVerdict.value.purgeGapHours,
      knownAt: normKnownAt, createdAt: normCreatedAt,
    }, allSplits, studyFamilyById, boundaryRes, Math.max(knownMs, createdMs))) return false;

    const normExprJson = exprVerdict.value === null ? null : canonicalizeJsonStringFactor(exprVerdict.value);
    const normTransformJson = canonicalizeJsonStringFactor(transformVerdict.value);
    const normHorizonJson = canonicalizeJsonStringFactor(horizonVerdict.value);

    for (const existing of allVersions) {
      const vid = existing.ref?.id ?? existing.properties?.factorVersionId;
      const vp = existing.properties ?? {};
      if (vid === factorVersionId) {
        let exExpr = null;
        let exTrans = null;
        let exHor = null;
        try {
          exExpr = vp.expressionAstJson ? canonicalizeJsonStringFactor(vp.expressionAstJson) : null;
          exTrans = canonicalizeJsonStringFactor(vp.transformConfigJson);
          exHor = canonicalizeJsonStringFactor(vp.horizonMappingJson);
        } catch {
          return false;
        }
        const exKnownAt = isValidStrictIsoUtcGuard(vp.knownAt)
          ? new Date(Date.parse(vp.knownAt.trim())).toISOString()
          : vp.knownAt;
        const exCreatedAt = isValidStrictIsoUtcGuard(vp.createdAt)
          ? new Date(Date.parse(vp.createdAt.trim())).toISOString()
          : vp.createdAt;
        const identical = vp.factorRef === factorRef.trim()
          && vp.version === version.trim()
          && vp.title === title.trim()
          && vp.expressionKind === expressionKind.trim()
          && exExpr === normExprJson
          && exTrans === normTransformJson
          && exHor === normHorizonJson
          && vp.datasetFamily === effFamily
          && vp.splitRef === splitRef.trim()
          && (vp.studyRef ?? null) === effStudyRef
          && vp.codeRepo === codeRepo.trim()
          && vp.codeCommitSha === codeCommitSha.trim().toLowerCase()
          && vp.codePath === codePath.trim()
          && vp.codeDigest === codeDigest.trim().toLowerCase()
          && vp.paramsDigest === paramsDigest.trim().toLowerCase()
          && vp.featureMatrixRef === uriVerdict.value
          && vp.featureMatrixDigest === featureMatrixDigest.trim().toLowerCase()
          && vp.immutabilityDigest === expectedDigest
          && exKnownAt === normKnownAt
          && exCreatedAt === normCreatedAt;
        if (!identical) return false;
      } else if (vp.factorRef === factorRef.trim() && vp.immutabilityDigest === expectedDigest) {
        // Duplicate immutable version under a different factorVersionId -> 409 duplicate_factor_version
        return false;
      }
    }
    return true;
  },

  async CanRecordModelFactorConsumption(
    {
      factorVersion, consumerKind, consumerId, modelFamily, armName,
      trainingRunResourceId, modelArtifactResourceId, artifactUri, artifactDigest,
      playbookProgram, studyRef, datasetFamily, consumedFeatureNames, recordedAt,
    },
    { objects, principal } = {},
  ) {
    if (principal && typeof principal === 'object') {
      const allowed = new Set(['research-agent', 'operator']);
      if (typeof principal.role === 'string' && principal.role.trim()) {
        if (!allowed.has(principal.role.trim().toLowerCase())) return false;
      } else {
        const subject = typeof principal.subject === 'string' ? principal.subject.trim() : '';
        if (subject) {
          if (!allowed.has(subject.toLowerCase())) return false;
        } else {
          const ownerId = String(principal.actorOwner ?? principal.owner ?? '').trim();
          if (!ownerId || ownerId.startsWith('org:')) return false;
          if (!SHA256_RE.test(ownerId) && !allowed.has(ownerId.toLowerCase())) return false;
        }
      }
    }
    if (!factorVersion?.id || SOURCE_MIRROR_KEY_RE.test(factorVersion.id)) return false;
    if (!FACTOR_CONSUMER_KINDS.has(consumerKind)) return false;
    if (typeof consumerId !== 'string' || !consumerId.trim() || consumerId.length > 200) return false;
    if (typeof modelFamily !== 'string' || !modelFamily.trim() || modelFamily.length > 200) return false;
    const effFamily = typeof datasetFamily === 'string' && datasetFamily.trim() ? datasetFamily.trim() : '';
    if (!effFamily) return false;
    if (!isValidStrictIsoUtcGuard(recordedAt)) return false;

    if (consumerKind === 'ModelArtifact') {
      if (!validateReferenceUriOnly(artifactUri, 'artifactUri').ok) return false;
      if (typeof artifactDigest !== 'string' || !FACTOR_SHA256_RE.test(artifactDigest.trim().toLowerCase())) return false;
    } else {
      if (artifactUri !== undefined && artifactUri !== null && !validateReferenceUriOnly(artifactUri, 'artifactUri').ok) {
        return false;
      }
      if (artifactDigest !== undefined && artifactDigest !== null
        && (typeof artifactDigest !== 'string' || !FACTOR_SHA256_RE.test(artifactDigest.trim().toLowerCase()))) {
        return false;
      }
    }
    if (consumerKind === 'TrainingRun') {
      const runId = typeof trainingRunResourceId === 'string' ? trainingRunResourceId.trim() : consumerId.trim();
      if (!runId) return false;
    }
    if (consumedFeatureNames !== undefined && consumedFeatureNames !== null) {
      if (!Array.isArray(consumedFeatureNames) || consumedFeatureNames.length > 128) return false;
      if (!consumedFeatureNames.every((f) => typeof f === 'string' && f.trim().length > 0 && f.length <= 200)) return false;
    }

    const [fvDoc, allSplits, allStudies] = await Promise.all([
      tryRead(objects, factorVersion),
      queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
      queryAll(objects, { type: 'Study' }),
    ]);
    if (!fvDoc) return false;
    const vp = fvDoc.properties ?? {};
    if (vp.datasetFamily !== effFamily) return false;
    if (Date.parse(recordedAt.trim()) < Date.parse(vp.knownAt ?? '')) return false;

    const {
      digests: boundaryRestrictedDigests,
      hasCorruptedProjection: hasCorruptedBoundaryProjection,
    } = collectVerifiedBoundaryRestrictedDigests(allSplits);
    if (hasCorruptedBoundaryProjection) return false;
    const studyFamilyById = new Map(allStudies.map(st => [st.ref?.id ?? st.properties?.studyId, st.properties?.datasetFamily]));
    if (!factorWindowsAllowed(vp, allSplits, studyFamilyById, resolveDatasetBoundaryProjection(effFamily, allSplits), Date.parse(recordedAt))) return false;

    const consumeLeakBlob = [consumerId, modelFamily, armName, artifactUri]
      .filter((s) => typeof s === 'string' && s.trim().length > 0)
      .join('\n');
    if (consumeLeakBlob && (SEALED_LEAKAGE_TEXT_RE_GUARD.test(consumeLeakBlob)
      || CONTAMINATED_REFS_RE_GUARD.test(consumeLeakBlob)
      || textReferencesRestrictedDigest(consumeLeakBlob, boundaryRestrictedDigests))) {
      return false;
    }

    if (studyRef) {
      const stDoc = await tryRead(objects, { type: 'Study', id: studyRef.trim() });
      if (!stDoc) return false;
      if (stDoc.properties?.datasetFamily && stDoc.properties.datasetFamily !== effFamily) return false;
    }
    if (consumerKind === 'PlaybookProgram' || playbookProgram) {
      if (!playbookProgram?.id) return false;
      const progDoc = await tryRead(objects, playbookProgram);
      if (!progDoc) return false;
      if (progDoc.properties?.studyRef) {
        const progStudy = await tryRead(objects, { type: 'Study', id: progDoc.properties.studyRef });
        if (progStudy?.properties?.datasetFamily && progStudy.properties.datasetFamily !== effFamily) return false;
      }
    }

    // Check consumption ledger for conflicting duplicate (consumerKind, consumerId) with full metadata parity
    let ledger = [];
    if (typeof vp.consumptionLedgerJson === 'string' && vp.consumptionLedgerJson.trim()) {
      try { ledger = JSON.parse(vp.consumptionLedgerJson); } catch { return false; }
    }
    if (!Array.isArray(ledger)) return false;
    const existingEntry = ledger.find((e) => e?.consumerKind === consumerKind && e?.consumerId === consumerId.trim());
    if (existingEntry) {
      const normRecorded = new Date(Date.parse(recordedAt.trim())).toISOString();
      const normArm = typeof armName === 'string' && armName.trim() ? armName.trim() : null;
      const normStudy = typeof studyRef === 'string' && studyRef.trim() ? studyRef.trim() : null;
      const normFeatures = Array.isArray(consumedFeatureNames) && consumedFeatureNames.length
        ? [...new Set(consumedFeatureNames.map((f) => f.trim()))].sort()
        : [];
      const existingFeatures = Array.isArray(existingEntry.consumedFeatureNames)
        ? [...existingEntry.consumedFeatureNames].sort()
        : [];
      const same = existingEntry.modelFamily === modelFamily.trim()
        && (existingEntry.armName ?? null) === normArm
        && (existingEntry.studyRef ?? null) === normStudy
        && existingEntry.datasetFamily === effFamily
        && (existingEntry.artifactUri ?? null) === (artifactUri ? artifactUri.trim() : null)
        && (existingEntry.artifactDigest ?? null) === (artifactDigest ? artifactDigest.trim().toLowerCase() : null)
        && (existingEntry.trainingRunResourceId ?? null) === (trainingRunResourceId ? trainingRunResourceId.trim() : null)
        && (existingEntry.modelArtifactResourceId ?? null) === (modelArtifactResourceId ? modelArtifactResourceId.trim() : null)
        && (existingEntry.playbookProgramRef ?? null) === (playbookProgram?.id ?? null)
        && existingEntry.recordedAt === normRecorded
        && JSON.stringify(existingFeatures) === JSON.stringify(normFeatures);
      if (!same) return false;
    }
    return true;
  },

  async CanRecordFactorEvaluation(
    { factorVersion, evaluationReport, lifecycleState, failureDirective, failureRationale, updateFactorStatus = false, evaluatedAt },
    { objects, principal } = {},
  ) {
    if (principal && typeof principal === 'object') {
      const allowed = new Set(['independent-evaluator', 'operator']);
      if (typeof principal.role === 'string' && principal.role.trim()) {
        if (!allowed.has(principal.role.trim().toLowerCase())) return false;
      } else {
        const subject = typeof principal.subject === 'string' ? principal.subject.trim() : '';
        if (subject) {
          if (!allowed.has(subject.toLowerCase())) return false;
        } else {
          const ownerId = String(principal.actorOwner ?? principal.owner ?? '').trim();
          if (!ownerId || ownerId.startsWith('org:')) return false;
          if (!SHA256_RE.test(ownerId) && !allowed.has(ownerId.toLowerCase())) return false;
        }
      }
    }
    if (!factorVersion?.id || !evaluationReport?.id) return false;
    if (!FACTOR_VERSION_LIFECYCLE_STATES.has(lifecycleState)
      || lifecycleState === 'registered'
      || lifecycleState === 'pending_independent_review') {
      return false;
    }
    if (!isValidStrictIsoUtcGuard(evaluatedAt)) return false;
    if (lifecycleState === 'falsified_retained' && (typeof failureRationale !== 'string' || !failureRationale.trim())) {
      return false;
    }

    const factoryRunQueryArgs = hasMarkingsPropertyGuard(objects, 'FactorFactoryRun')
      ? { type: 'FactorFactoryRun', filter: UNMARKED_SQL_FILTER_GUARD }
      : { type: 'FactorFactoryRun' };
    const [fvDoc, unmarkedEvals, allSplits, allStudies, unmarkedFactoryRuns] = await Promise.all([
      tryRead(objects, factorVersion),
      queryAll(objects, { type: 'EvaluationReport', filter: UNMARKED_SQL_FILTER_GUARD }),
      queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
      queryAll(objects, { type: 'Study' }),
      queryAll(objects, factoryRunQueryArgs),
    ]);
    if (!fvDoc) return false;
    const vp = fvDoc.properties ?? {};
    const parentFactor = await tryRead(objects, { type: 'Factor', id: vp.factorRef });
    if (!parentFactor) return false;
    const pfp = parentFactor.properties ?? {};

    // P0-1: Factory-originated candidates MUST NEVER advance to `evaluated_supported` via P2 RecordFactorEvaluation
    // (they may advance beyond `pending_independent_review` exclusively through ReviewFactorCandidateAdmission with
    // verified independent holdout PlaybookProgram attestation).
    if (lifecycleState === 'evaluated_supported') {
      if (vp.lifecycleState === 'pending_independent_review') return false;
      if (typeof vp.admissionReviewLedgerJson === 'string' && vp.admissionReviewLedgerJson.trim()) {
        let parsedAdm = null;
        try { parsedAdm = JSON.parse(vp.admissionReviewLedgerJson); } catch { return false; }
        if (!Array.isArray(parsedAdm) || parsedAdm.length > 0) return false;
      }
      for (const runDoc of unmarkedFactoryRuns) {
        const rp = runDoc.properties ?? {};
        if (hasRestrictedMarkingGuard(rp)) continue;
        if (typeof rp.candidateLedgerJson !== 'string' || !rp.candidateLedgerJson.trim()) continue;
        let cands = null;
        try { cands = JSON.parse(rp.candidateLedgerJson); } catch { return false; }
        if (!Array.isArray(cands)) continue;
        const matchesFactoryCandidate = cands.some((c) =>
          (c?.factorVersionId && c.factorVersionId === factorVersion.id)
          || (pfp.canonicalSlug && c?.canonicalSlug === pfp.canonicalSlug));
        if (matchesFactoryCandidate) return false;
      }
    }

    const evalMs = Date.parse(evaluatedAt.trim());
    const normEvaluatedAt = new Date(evalMs).toISOString();
    if (evalMs < Date.parse(vp.knownAt ?? '')) return false;

    // EvaluationReport MUST be unmarked (zero SEALED_HOLDOUT / FOLD_VALIDATION reads -> zero MAC taint)
    const evalDoc = unmarkedEvals.find((e) => (e.ref?.id ?? e.properties?.reportId) === evaluationReport.id);
    if (!evalDoc) return false;
    const ep = evalDoc.properties ?? {};
    if (hasRestrictedMarkingGuard(ep)) return false;
    if (ep.metrics?.grossAccountingBasis !== 'pre_all_costs') return false;
    if (!verifyEvaluationCostIdentityGuard(ep.metrics, ep.costBreakdown)) return false;

    if (lifecycleState === 'evaluated_supported' && ep.conclusion !== 'meets_objectives') return false;
    if (lifecycleState === 'falsified_retained' && !['does_not_meet', 'inconclusive'].includes(ep.conclusion)) return false;

    if (vp.studyRef && ep.studyRef && ep.studyRef !== vp.studyRef) return false;
    if (typeof ep.splitRef !== 'string' || !ep.splitRef.trim()) return false;
    const splitDoc = allSplits.find((sp) => (sp.ref?.id ?? sp.properties?.splitId) === ep.splitRef.trim());
    if (!splitDoc) return false;
    const sp = splitDoc.properties ?? {};
    if (!PERMITTED_RESEARCH_SPLIT_ROLES_GUARD.has(sp.role)) return false;
    if (hasRestrictedMarkingGuard(sp)) return false;
    if (HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(ep.splitRef.trim())) return false;
    if (sp.datasetFamily !== vp.datasetFamily) return false;
    if (evalMs < Date.parse(sp.rangeTo ?? '')) return false;

    const {
      digests: boundaryRestrictedDigests,
      hasCorruptedProjection: hasCorruptedBoundaryProjection,
    } = collectVerifiedBoundaryRestrictedDigests(allSplits);
    if (hasCorruptedBoundaryProjection) return false;
    const boundaryRes = resolveDatasetBoundaryProjection(vp.datasetFamily, allSplits);
    if (!boundaryRes.ok) return false;

    const hasLeakText = (parts) => {
      const blob = parts.filter((s) => typeof s === 'string' && s.trim().length > 0).join('\n');
      if (!blob) return false;
      return SEALED_LEAKAGE_TEXT_RE_GUARD.test(blob)
        || CONTAMINATED_REFS_RE_GUARD.test(blob)
        || textReferencesRestrictedDigest(blob, boundaryRestrictedDigests);
    };
    if (hasLeakText([failureRationale, evaluationReport.id, ep.title, ep.protocolVersion, ep.restatementBasis, ep.reconciliationMethod, ep.costBreakdown?.unverifiedNotes])) {
      return false;
    }

    const studyFamilyById = new Map();
    for (const st of allStudies) {
      const sid = st.ref?.id ?? st.properties?.studyId;
      if (sid && st.properties?.datasetFamily) studyFamilyById.set(sid, st.properties.datasetFamily);
    }
    if (!factorWindowsAllowed(vp, allSplits, studyFamilyById, boundaryRes, evalMs, ep.splitRef.trim())) return false;

    if (failureDirective) {
      const unmarkedDirs = await queryAll(objects, { type: 'LearningDirective', filter: UNMARKED_SQL_FILTER_GUARD });
      const dirDoc = unmarkedDirs.find((d) => (d.ref?.id ?? d.properties?.directiveId) === failureDirective.id);
      if (!dirDoc || hasRestrictedMarkingGuard(dirDoc.properties)) return false;
      if (QUARANTINED_DIRECTIVE_IDS_GUARD.has(failureDirective.id)) return false;
      const dp = dirDoc.properties ?? {};
      if (hasLeakText([failureDirective.id, dp.title, dp.scope, dp.summary, dp.falsifiedClaim])) return false;
    }

    // Immutability of existing evaluationLedgerJson entries: allow ONLY exact idempotent replay
    let evalLedger = [];
    if (typeof vp.evaluationLedgerJson === 'string' && vp.evaluationLedgerJson.trim()) {
      try { evalLedger = JSON.parse(vp.evaluationLedgerJson); } catch { return false; }
      if (!Array.isArray(evalLedger)) return false;
    }
    const candRationale = typeof failureRationale === 'string' && failureRationale.trim() ? failureRationale.trim() : null;
    const candDirRef = failureDirective?.id ?? null;
    const existingEval = evalLedger.find((e) => e?.reportId === evaluationReport.id);
    if (existingEval) {
      const existingEvalMs = Date.parse(existingEval.evaluatedAt ?? '');
      const existingNormEvalAt = Number.isFinite(existingEvalMs) ? new Date(existingEvalMs).toISOString() : existingEval.evaluatedAt;
      const sameEval = existingEval.lifecycleState === lifecycleState
        && (existingEval.failureDirectiveRef ?? null) === candDirRef
        && (existingEval.failureRationale ?? null) === candRationale
        && existingNormEvalAt === normEvaluatedAt;
      if (!sameEval) return false;
    }

    // When updateFactorStatus=true, allow historical out-of-order and same-timestamp distinct reports
    // (edits.mjs sorts statusLedgerJson deterministically and derives current Factor state strictly from the latest entry),
    // while enforcing parent Factor timeline bounds and immutability of any existing entry for this reportId!
    if (updateFactorStatus && lifecycleState === 'falsified_retained') {
      const pfp = parentFactor.properties ?? {};
      const factorKnownMs = Date.parse(pfp.knownAt ?? '');
      const factorCreatedMs = Date.parse(pfp.createdAt ?? '');
      const minFactorMs = Math.max(
        Number.isFinite(factorKnownMs) ? factorKnownMs : Number.NEGATIVE_INFINITY,
        Number.isFinite(factorCreatedMs) ? factorCreatedMs : Number.NEGATIVE_INFINITY,
      );
      if (Number.isFinite(minFactorMs) && evalMs < minFactorMs) return false;
      let statusLedger = [];
      if (typeof pfp.statusLedgerJson === 'string' && pfp.statusLedgerJson.trim()) {
        try { statusLedger = JSON.parse(pfp.statusLedgerJson); } catch { return false; }
        if (!Array.isArray(statusLedger)) return false;
      }
      const candReason = candRationale || `Falsified by ${evaluationReport.id}`;
      const existingStatusForReport = statusLedger.find((s) => s?.falsifyingEvaluationRef === evaluationReport.id);
      if (existingStatusForReport) {
        const exMs = Date.parse(existingStatusForReport.updatedAt ?? '');
        const exactStatusReplay = existingStatusForReport.status === 'falsified_retained'
          && (existingStatusForReport.reason ?? null) === candReason
          && (existingStatusForReport.falsifyingDirectiveRef ?? null) === candDirRef
          && Number.isFinite(exMs)
          && new Date(exMs).toISOString() === normEvaluatedAt;
        if (!exactStatusReplay) return false;
      }
    }
    return true;
  },

  async CanRecordFactorFactoryRun(
    {
      factoryRunId, title, studyRef, datasetFamily, factorFamily,
      trainSplitRef, innerDevSplitRef, frozenRulesDigest, sourceShardDigest,
      stopReason, maxCandidatesGenerated, maxInnerDevEvaluations, maxCpuSeconds, maxWallSeconds,
      consumedCpuSeconds, consumedWallSeconds,
      generatedCount, pitCoverageRejectedCount, exprDedupRejectedCount, corrDedupRejectedCount,
      innerDevEvaluatedCount, budgetSkippedCount, pendingIndependentReviewCount, falsifiedRetainedCount,
      priorCumulativeTrials, newEvaluatedTrials, cumulativeTrialsDenominator,
      candidateLedgerJson, baselineContextJson, runDigest,
      startedAt, completedAt, knownAt,
    },
    { objects, principal } = {},
  ) {
    if (!isAuthorizedP3ActionGuardPrincipal(
      principal,
      objects,
      new Set(['research-agent', 'operator']),
      'RecordFactorFactoryRun',
    )) {
      return false;
    }
    if (typeof factoryRunId !== 'string' || !factoryRunId.trim() || SOURCE_MIRROR_KEY_RE.test(factoryRunId)) return false;
    if (typeof title !== 'string' || !title.trim() || title.length > 4000) return false;
    if (typeof studyRef !== 'string' || !studyRef.trim() || studyRef.length > 200) return false;
    const effDatasetFamily = typeof datasetFamily === 'string' && datasetFamily.trim() ? datasetFamily.trim() : '';
    const effFactorFamily = typeof factorFamily === 'string' && factorFamily.trim() ? factorFamily.trim() : '';
    if (!effDatasetFamily || effDatasetFamily.length > 200 || !effFactorFamily || effFactorFamily.length > 200) return false;
    if (typeof trainSplitRef !== 'string' || !trainSplitRef.trim() || typeof innerDevSplitRef !== 'string' || !innerDevSplitRef.trim()) return false;
    if (trainSplitRef.trim() === innerDevSplitRef.trim()) return false;
    if (typeof frozenRulesDigest !== 'string' || !FACTOR_SHA256_RE.test(frozenRulesDigest.trim().toLowerCase())) return false;
    if (typeof sourceShardDigest !== 'string' || !FACTOR_SHA256_RE.test(sourceShardDigest.trim().toLowerCase())) return false;
    const normFrozenRulesDigest = frozenRulesDigest.trim().toLowerCase();
    const normShardDigest = sourceShardDigest.trim().toLowerCase();
    if (FORBIDDEN_MONOLITHIC_SHARD_DIGESTS.has(normShardDigest)) return false;
    if (!FACTORY_RUN_STOP_REASONS.has(stopReason)) return false;

    // P1-2: Fail-closed R28 governed shard allowlist, frozenRulesDigest pin, and historical prior-trial floor (>= 32)
    if (effDatasetFamily === R28_DATASET_FAMILY_CONTRACT || effFactorFamily === R28_FACTOR_FAMILY_CONTRACT) {
      if (effDatasetFamily !== R28_DATASET_FAMILY_CONTRACT || effFactorFamily !== R28_FACTOR_FAMILY_CONTRACT) {
        return false;
      }
      if (normShardDigest !== R28_AUTHORIZED_SHARD_SHA256) return false;
      if (normFrozenRulesDigest !== R28_FROZEN_FACTORY_RULES_SHA256) return false;
      if (!Number.isInteger(priorCumulativeTrials) || priorCumulativeTrials < R28_PRIOR_CUMULATIVE_TRIALS_FLOOR) {
        return false;
      }
    }

    // Overrides may only tighten the pre-registered R28 caps. Both clocks must be measured.
    if (!Number.isInteger(maxCandidatesGenerated) || maxCandidatesGenerated < 1 || maxCandidatesGenerated > 12) return false;
    if (!Number.isInteger(maxInnerDevEvaluations) || maxInnerDevEvaluations < 1 || maxInnerDevEvaluations > 8) return false;
    for (const [cap, consumed, ceiling] of [
      [maxCpuSeconds, consumedCpuSeconds, 120],
      [maxWallSeconds, consumedWallSeconds, 180],
    ]) {
      if (!Number.isFinite(cap) || cap <= 0 || cap > ceiling) return false;
      if (!Number.isFinite(consumed) || consumed < 0 || consumed > cap) return false;
    }

    const effBudgetSkipped = budgetSkippedCount === undefined || budgetSkippedCount === null ? 0 : budgetSkippedCount;
    for (const cnt of [
      generatedCount, pitCoverageRejectedCount, exprDedupRejectedCount, corrDedupRejectedCount,
      innerDevEvaluatedCount, effBudgetSkipped, pendingIndependentReviewCount, falsifiedRetainedCount,
      priorCumulativeTrials, newEvaluatedTrials, cumulativeTrialsDenominator,
    ]) {
      if (!Number.isInteger(cnt) || cnt < 0) return false;
    }
    if (generatedCount > maxCandidatesGenerated) return false;
    if (innerDevEvaluatedCount > maxInnerDevEvaluations) return false;

    // Exact funnel conservation & stopping invariants
    const funnelSum = pitCoverageRejectedCount + exprDedupRejectedCount + corrDedupRejectedCount + innerDevEvaluatedCount + effBudgetSkipped;
    if (funnelSum !== generatedCount) return false;
    if (pendingIndependentReviewCount + falsifiedRetainedCount !== innerDevEvaluatedCount) return false;
    if (stopReason === 'zero_candidates_after_filters') {
      if (innerDevEvaluatedCount !== 0 || pendingIndependentReviewCount !== 0 || effBudgetSkipped !== 0) return false;
    }
    if (effBudgetSkipped > 0 && !['budget_exhausted', 'aborted_safety'].includes(stopReason)) return false;

    // Cumulative multiple-testing denominator: NEVER omit failed evaluations, NEVER reset or decrease!
    if (newEvaluatedTrials !== innerDevEvaluatedCount) return false;
    if (cumulativeTrialsDenominator !== priorCumulativeTrials + newEvaluatedTrials) return false;
    if (cumulativeTrialsDenominator < 1 && generatedCount > 0 && priorCumulativeTrials === 0 && newEvaluatedTrials === 0) {
      // Allowed only when 0 prior trials and 0 evaluated candidates (e.g. all rejected pre-eval)
    }

    if (!isValidStrictIsoUtcGuard(startedAt) || !isValidStrictIsoUtcGuard(completedAt) || !isValidStrictIsoUtcGuard(knownAt)) {
      return false;
    }
    const startedMs = Date.parse(startedAt.trim());
    const completedMs = Date.parse(completedAt.trim());
    const knownMs = Date.parse(knownAt.trim());
    if (completedMs < startedMs || knownMs < completedMs) return false;
    const normStartedAt = new Date(startedMs).toISOString();
    const normCompletedAt = new Date(completedMs).toISOString();
    const normKnownAt = new Date(knownMs).toISOString();

    const ledgerVerdict = validateFactorFactoryCandidateLedgerJson(candidateLedgerJson, {
      generatedCount,
      pitCoverageRejectedCount,
      exprDedupRejectedCount,
      corrDedupRejectedCount,
      budgetSkippedCount: effBudgetSkipped,
      innerDevEvaluatedCount,
      pendingIndependentReviewCount,
      falsifiedRetainedCount,
    });
    if (!ledgerVerdict.ok) return false;
    const baselineVerdict = validateFactorFactoryBaselineContextJson(baselineContextJson);
    if (!baselineVerdict.ok) return false;

    const expectedRunDigest = computeFactorFactoryRunDigest({
      factoryRunId: factoryRunId.trim(),
      studyRef: studyRef.trim(),
      datasetFamily: effDatasetFamily,
      factorFamily: effFactorFamily,
      trainSplitRef: trainSplitRef.trim(),
      innerDevSplitRef: innerDevSplitRef.trim(),
      frozenRulesDigest: frozenRulesDigest.trim().toLowerCase(),
      sourceShardDigest: normShardDigest,
      stopReason,
      maxCandidatesGenerated,
      maxInnerDevEvaluations,
      maxCpuSeconds,
      maxWallSeconds: maxWallSeconds ?? null,
      consumedCpuSeconds,
      consumedWallSeconds: consumedWallSeconds ?? null,
      generatedCount,
      pitCoverageRejectedCount,
      exprDedupRejectedCount,
      corrDedupRejectedCount,
      innerDevEvaluatedCount,
      budgetSkippedCount: effBudgetSkipped,
      pendingIndependentReviewCount,
      falsifiedRetainedCount,
      priorCumulativeTrials,
      newEvaluatedTrials,
      cumulativeTrialsDenominator,
      candidateLedger: ledgerVerdict.value,
      baselineContext: baselineVerdict.value,
      startedAt: normStartedAt,
      completedAt: normCompletedAt,
      knownAt: normKnownAt,
    });
    if (runDigest !== undefined && runDigest !== null && runDigest !== '') {
      if (typeof runDigest !== 'string' || runDigest.trim().toLowerCase() !== expectedRunDigest) return false;
    }

    // Strict UNMARKED_SQL_FILTER_GUARD queries (zero marked-row reads -> zero MAC taint!)
    const [studyDoc, unmarkedSplits, allStudies, existingRuns] = await Promise.all([
      tryRead(objects, { type: 'Study', id: studyRef.trim() }),
      queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
      queryAll(objects, { type: 'Study' }),
      queryAll(objects, { type: 'FactorFactoryRun' }),
    ]);
    if (!studyDoc) return false;
    const stProps = studyDoc.properties ?? {};
    if (stProps.datasetFamily && stProps.datasetFamily !== effDatasetFamily) return false;
    const studyKnownMs = Date.parse(stProps.knownAt ?? '');
    if (Number.isFinite(studyKnownMs) && startedMs < studyKnownMs) return false;

    const {
      digests: boundaryRestrictedDigests,
      hasCorruptedProjection: hasCorruptedBoundaryProjection,
    } = collectVerifiedBoundaryRestrictedDigests(unmarkedSplits);
    if (hasCorruptedBoundaryProjection) return false;
    const boundaryRes = resolveDatasetBoundaryProjection(effDatasetFamily, unmarkedSplits);
    if (!boundaryRes.ok) return false;

    const leakBlob = [factoryRunId, title, candidateLedgerJson, baselineContextJson]
      .filter((s) => typeof s === 'string' && s.trim().length > 0)
      .join('\n');
    if (leakBlob && (SEALED_LEAKAGE_TEXT_RE_GUARD.test(leakBlob)
      || CONTAMINATED_REFS_RE_GUARD.test(leakBlob)
      || textReferencesRestrictedDigest(leakBlob, boundaryRestrictedDigests))) {
      return false;
    }

    const trainSplitDoc = unmarkedSplits.find((s) => (s.ref?.id ?? s.properties?.splitId) === trainSplitRef.trim());
    const innerDevSplitDoc = unmarkedSplits.find((s) => (s.ref?.id ?? s.properties?.splitId) === innerDevSplitRef.trim());
    if (!trainSplitDoc || !innerDevSplitDoc) return false;
    const trSp = trainSplitDoc.properties ?? {};
    const devSp = innerDevSplitDoc.properties ?? {};
    if (trSp.role !== 'train' || devSp.role !== 'inner_dev') return false;
    if (hasRestrictedMarkingGuard(trSp) || hasRestrictedMarkingGuard(devSp)) return false;
    if (HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(trainSplitRef.trim())
      || HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(innerDevSplitRef.trim())) {
      return false;
    }
    if (trSp.datasetFamily !== effDatasetFamily || devSp.datasetFamily !== effDatasetFamily) return false;
    if (trSp.studyRef && trSp.studyRef !== studyRef.trim()) return false;
    if (devSp.studyRef && devSp.studyRef !== studyRef.trim()) return false;

    const trEndMs = Date.parse(trSp.rangeTo ?? '');
    const devStartMs = Date.parse(devSp.rangeFrom ?? '');
    const devEndMs = Date.parse(devSp.rangeTo ?? '');
    if (!Number.isFinite(trEndMs) || !Number.isFinite(devStartMs) || !Number.isFinite(devEndMs)) return false;
    if (devStartMs < trEndMs) return false;
    // Honest timestamp separation: factory run cannot be backdated before historical market split completion
    // or before the referenced splits/study were known in PIT!
    if (startedMs < Math.max(trEndMs, devEndMs)) return false;
    if (!isValidStrictIsoUtcGuard(trSp.knownAt) || !isValidStrictIsoUtcGuard(devSp.knownAt)) return false;
    const maxSplitKnownMs = Math.max(
      Date.parse(trSp.knownAt.trim()),
      Date.parse(devSp.knownAt.trim()),
      isValidStrictIsoUtcGuard(trSp.createdAt) ? Date.parse(trSp.createdAt.trim()) : Number.NEGATIVE_INFINITY,
      isValidStrictIsoUtcGuard(devSp.createdAt) ? Date.parse(devSp.createdAt.trim()) : Number.NEGATIVE_INFINITY,
    );
    if (knownMs < maxSplitKnownMs) return false;
    if (Number.isFinite(studyKnownMs) && knownMs < studyKnownMs) return false;

    const studyFamilyById = new Map();
    for (const st of allStudies) {
      const sid = st.ref?.id ?? st.properties?.studyId;
      if (sid && st.properties?.datasetFamily) studyFamilyById.set(sid, st.properties.datasetFamily);
    }
    for (const [spId, spObj] of [[trainSplitRef.trim(), trSp], [innerDevSplitRef.trim(), devSp]]) {
      if (splitWindowViolatesHoldoutGuard(spObj.rangeFrom, spObj.rangeTo, effDatasetFamily, unmarkedSplits, studyFamilyById, {
        purgeGapSeconds: DEFAULT_PURGE_GAP_SECONDS_GUARD,
        excludeSplitId: spId,
        checkContaminated: true,
        dynamicProtectedWindows: boundaryRes.windows,
      })) {
        return false;
      }
    }

    // Check existing runs for idempotent replay vs conflict AND monotonic cumulative denominator
    for (const ex of existingRuns) {
      const exId = ex.ref?.id ?? ex.properties?.factoryRunId;
      const ep = ex.properties ?? {};
      if (exId === factoryRunId.trim()) {
        const same = ep.runDigest === expectedRunDigest
          && ep.title === title.trim()
          && ep.studyRef === studyRef.trim()
          && ep.datasetFamily === effDatasetFamily
          && ep.factorFamily === effFactorFamily
          && ep.trainSplitRef === trainSplitRef.trim()
          && ep.innerDevSplitRef === innerDevSplitRef.trim();
        if (!same) return false;
      } else if (ep.datasetFamily === effDatasetFamily) {
        const exCompletedMs = Date.parse(ep.completedAt ?? '');
        const exPrior = Number(ep.priorCumulativeTrials ?? 0);
        const exDenom = Number(ep.cumulativeTrialsDenominator ?? 0);
        if (Number.isFinite(exCompletedMs) && exCompletedMs <= completedMs) {
          if (priorCumulativeTrials < exDenom) return false;
        } else if (Number.isFinite(exCompletedMs) && exCompletedMs > completedMs) {
          if (cumulativeTrialsDenominator > exPrior) return false;
        }
      }
    }
    return true;
  },

  async CanReviewFactorCandidateAdmission(
    {
      factorVersion, factoryRun, evaluationReport, outcome,
      cumulativeTrialsDenominator, deflatedSharpeRatio, bhFdrQValue,
      incrementalValueJson, eliminationStage, eliminationReason,
      failureDirective, independentAttestedProgram, updateFactorStatus = false, reviewedAt,
    },
    { objects, principal } = {},
  ) {
    if (!isAuthorizedP3ActionGuardPrincipal(
      principal,
      objects,
      new Set(['independent-evaluator', 'operator']),
      'ReviewFactorCandidateAdmission',
    )) {
      return false;
    }
    if (!factorVersion?.id || SOURCE_MIRROR_KEY_RE.test(factorVersion.id)) return false;
    if (!factoryRun?.id || SOURCE_MIRROR_KEY_RE.test(factoryRun.id)) return false;
    if (!FACTORY_ADMISSION_OUTCOMES.has(outcome)) return false;
    if (!FACTORY_ELIMINATION_STAGES.has(eliminationStage)) return false;
    if (!isValidStrictIsoUtcGuard(reviewedAt)) return false;

    const [fvDoc, runDoc, unmarkedEvals, unmarkedSplits, allStudies] = await Promise.all([
      tryRead(objects, factorVersion),
      tryRead(objects, factoryRun),
      queryAll(objects, { type: 'EvaluationReport', filter: UNMARKED_SQL_FILTER_GUARD }),
      queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
      queryAll(objects, { type: 'Study' }),
    ]);
    if (!fvDoc || !runDoc) return false;
    const vp = fvDoc.properties ?? {};
    const rp = runDoc.properties ?? {};
    if (hasRestrictedMarkingGuard(vp) || hasRestrictedMarkingGuard(rp)) return false;
    const parentFactor = await tryRead(objects, { type: 'Factor', id: vp.factorRef });
    if (!parentFactor) return false;
    const pfp = parentFactor.properties ?? {};
    if (!vp.datasetFamily || vp.datasetFamily !== rp.datasetFamily || vp.datasetFamily !== pfp.datasetFamily) {
      return false;
    }
    if (!rp.studyRef || QUARANTINED_STUDY_IDS_GUARD.has(rp.studyRef)) return false;
    if (vp.studyRef && vp.studyRef !== rp.studyRef) return false;

    // P0-3: Strict PIT timestamp ordering across FactorVersion, parent Factor, and FactorFactoryRun
    if (!isValidStrictIsoUtcGuard(vp.knownAt) || !isValidStrictIsoUtcGuard(rp.completedAt) || !isValidStrictIsoUtcGuard(rp.knownAt)) {
      return false;
    }
    if (vp.createdAt !== undefined && vp.createdAt !== null && !isValidStrictIsoUtcGuard(vp.createdAt)) {
      return false;
    }
    const reviewedMs = Date.parse(reviewedAt.trim());
    const normReviewedAt = new Date(reviewedMs).toISOString();
    const minReviewBaseMs = Math.max(
      Date.parse(vp.knownAt.trim()),
      vp.createdAt ? Date.parse(vp.createdAt.trim()) : Number.NEGATIVE_INFINITY,
      Date.parse(rp.completedAt.trim()),
      Date.parse(rp.knownAt.trim()),
    );
    if (reviewedMs < minReviewBaseMs) return false;
    if (updateFactorStatus) {
      if (!isValidStrictIsoUtcGuard(pfp.knownAt)) return false;
      const minFactorMs = Math.max(
        Date.parse(pfp.knownAt.trim()),
        isValidStrictIsoUtcGuard(pfp.createdAt) ? Date.parse(pfp.createdAt.trim()) : Number.NEGATIVE_INFINITY,
      );
      if (reviewedMs < minFactorMs) return false;
    }

    // P1-3: Exact denominator match with FactorFactoryRun & verified innerDevEvaluated membership in candidateLedgerJson
    if (!Number.isInteger(cumulativeTrialsDenominator) || cumulativeTrialsDenominator < 1) return false;
    if (cumulativeTrialsDenominator !== Number(rp.cumulativeTrialsDenominator)) return false;
    let runCandidates = null;
    if (typeof rp.candidateLedgerJson !== 'string' || !rp.candidateLedgerJson.trim()) return false;
    try { runCandidates = JSON.parse(rp.candidateLedgerJson); } catch { return false; }
    if (!Array.isArray(runCandidates)) return false;
    const matches = runCandidates.filter((c) => c?.innerDevEvaluated === true && c.factorVersionId === factorVersion.id);
    if (matches.length !== 1) return false;
    const candidate = matches[0];
    if (candidate.factorId !== vp.factorRef || candidate.canonicalSlug !== pfp.canonicalSlug
      || candidate.canonicalDefinitionDigest !== pfp.canonicalDefinitionDigest
      || candidate.immutabilityDigest !== vp.immutabilityDigest
      || vp.splitRef !== rp.innerDevSplitRef || vp.studyRef !== rp.studyRef
      || !candidate.reportId || !evaluationReport?.id) return false;
    const followupRejection = candidate.outcome === 'pending_independent_review'
      && (outcome === 'falsified_retained' || outcome === 'rejected_retained');
    // Bind the new evaluator report to the original passing report, run and immutable version.
    const expectedReportId = followupRejection
      ? `src:eval:p3-rejection-${sha256HexBoundary(JSON.stringify([factoryRun.id, factorVersion.id, candidate.reportId]))}`
      : candidate.reportId;
    if (evaluationReport.id !== expectedReportId) return false;
    // A negative factory decision cannot be upgraded by attaching a different review.
    if (candidate.outcome !== 'pending_independent_review'
      && (candidate.outcome !== outcome || candidate.eliminationStage !== eliminationStage)) return false;

    const {
      digests: boundaryRestrictedDigests,
      hasCorruptedProjection: hasCorruptedBoundaryProjection,
    } = collectVerifiedBoundaryRestrictedDigests(unmarkedSplits);
    if (hasCorruptedBoundaryProjection) return false;
    const boundaryRes = resolveDatasetBoundaryProjection(vp.datasetFamily, unmarkedSplits);
    if (!boundaryRes.ok) return false;

    const hasLeakText = (parts) => {
      const blob = parts.filter((s) => typeof s === 'string' && s.trim().length > 0).join('\n');
      if (!blob) return false;
      return SEALED_LEAKAGE_TEXT_RE_GUARD.test(blob)
        || CONTAMINATED_REFS_RE_GUARD.test(blob)
        || textReferencesRestrictedDigest(blob, boundaryRestrictedDigests);
    };

    // P0-2: HARD NO-AUTO-PROMOTION INVARIANT + HOLDOUT-ATTESTATION FORGERY CONTAINMENT:
    // Attempting `approved_for_production` or `promoted` without an unmarked, same-study, non-quarantined,
    // pre-attestation-consumed, PIT-valid PlaybookProgram carrying verified sealed holdout attestation
    // MUST fail closed (409 independent_validation_required_for_promotion)!
    const isPromotionAttempt = outcome === 'approved_for_production' || outcome === 'promoted';
    if (isPromotionAttempt) {
      if (!independentAttestedProgram?.id) return false;
      const progQueryArgs = hasMarkingsPropertyGuard(objects, 'PlaybookProgram')
        ? { type: 'PlaybookProgram', where: { programId: independentAttestedProgram.id }, filter: UNMARKED_SQL_FILTER_GUARD }
        : { type: 'PlaybookProgram', where: { programId: independentAttestedProgram.id } };
      const progMatches = await queryAll(objects, progQueryArgs);
      const progDoc = progMatches.find((d) => (d.ref?.id ?? d.properties?.programId) === independentAttestedProgram.id);
      if (!progDoc) return false;
      const pp = progDoc.properties ?? {};
      if (hasRestrictedMarkingGuard(pp)) return false;
      if (!pp.studyRef || pp.studyRef !== rp.studyRef || (vp.studyRef && pp.studyRef !== vp.studyRef)) return false;
      if (QUARANTINED_STUDY_IDS_GUARD.has(pp.studyRef)) return false;
      if (hasLeakText([independentAttestedProgram.id, pp.title, pp.hypothesis, pp.objective])) return false;
      if (pp.sealedEvaluationConclusion !== 'meets_objectives') return false;
      if (typeof pp.sealedEvaluationHash !== 'string' || !FACTOR_SHA256_RE.test(pp.sealedEvaluationHash.trim().toLowerCase())) {
        return false;
      }
      if (!isValidStrictIsoUtcGuard(pp.sealedEvaluationAttestedAt) || !isValidStrictIsoUtcGuard(pp.knownAt)) {
        return false;
      }
      if (pp.createdAt !== undefined && pp.createdAt !== null && !isValidStrictIsoUtcGuard(pp.createdAt)) {
        return false;
      }
      const attestedMs = Date.parse(pp.sealedEvaluationAttestedAt.trim());
      const progKnownMs = Date.parse(pp.knownAt.trim());
      const progCreatedMs = pp.createdAt ? Date.parse(pp.createdAt.trim()) : progKnownMs;
      if (progKnownMs > attestedMs || progCreatedMs > attestedMs) return false;
      if (attestedMs < Date.parse(vp.knownAt.trim()) || attestedMs > reviewedMs) return false;

      let consLedger = [];
      if (typeof vp.consumptionLedgerJson === 'string' && vp.consumptionLedgerJson.trim()) {
        try { consLedger = JSON.parse(vp.consumptionLedgerJson); } catch { return false; }
      }
      if (!Array.isArray(consLedger)) return false;
      const validPreAttestationConsumption = consLedger.some((c) => {
        if (!c || typeof c !== 'object') return false;
        if (c.consumerKind !== 'PlaybookProgram' || c.playbookProgramRef !== independentAttestedProgram.id) return false;
        if (c.datasetFamily !== vp.datasetFamily) return false;
        if (c.studyRef && c.studyRef !== rp.studyRef) return false;
        if (!isValidStrictIsoUtcGuard(c.recordedAt)) return false;
        const consMs = Date.parse(c.recordedAt.trim());
        return consMs <= attestedMs && consMs <= reviewedMs;
      });
      if (!validPreAttestationConsumption) return false;
    } else if (independentAttestedProgram?.id) {
      return false;
    }

    const isPassing = outcome === 'pending_independent_review' || isPromotionAttempt;
    if (isPassing) {
      if (eliminationStage !== 'none') return false;
      if (!evaluationReport?.id) return false;
      if (typeof deflatedSharpeRatio !== 'number' || !Number.isFinite(deflatedSharpeRatio) || deflatedSharpeRatio < 0 || deflatedSharpeRatio > 1) {
        return false;
      }
      if (typeof bhFdrQValue !== 'number' || !Number.isFinite(bhFdrQValue) || bhFdrQValue < 0 || bhFdrQValue > 1) {
        return false;
      }
      const incVerdict = validateFactorIncrementalValueJson(incrementalValueJson, { requireComplete: true });
      if (!incVerdict.ok) return false;
      // P1-3: Enforce all pre-registered passing statistical & incremental gates
      if (deflatedSharpeRatio < R28_FACTORY_PASSING_GATES.minDeflatedSharpeRatioProb) return false;
      if (bhFdrQValue > R28_FACTORY_PASSING_GATES.maxBhFdrQValue) return false;
      if (incVerdict.value.incrementalRankIc24h <= R28_FACTORY_PASSING_GATES.minIncrementalRankIc24h) return false;
      if (incVerdict.value.incrementalNetReturnBps6bp <= R28_FACTORY_PASSING_GATES.minIncrementalNetReturnBps6bp) return false;
    } else {
      // falsified_retained or rejected_retained
      if (eliminationStage === 'none') return false;
      if (typeof eliminationReason !== 'string' || !eliminationReason.trim()) return false;
      if (deflatedSharpeRatio !== undefined && deflatedSharpeRatio !== null) {
        if (typeof deflatedSharpeRatio !== 'number' || !Number.isFinite(deflatedSharpeRatio) || deflatedSharpeRatio < 0 || deflatedSharpeRatio > 1) {
          return false;
        }
      }
      if (bhFdrQValue !== undefined && bhFdrQValue !== null) {
        if (typeof bhFdrQValue !== 'number' || !Number.isFinite(bhFdrQValue) || bhFdrQValue < 0 || bhFdrQValue > 1) {
          return false;
        }
      }
      const incVerdict = validateFactorIncrementalValueJson(incrementalValueJson, { requireComplete: false });
      if (!incVerdict.ok) return false;
    }

    if (hasLeakText([eliminationReason, incrementalValueJson])) return false;

    if (evaluationReport?.id) {
      const evalDoc = unmarkedEvals.find((e) => (e.ref?.id ?? e.properties?.reportId) === evaluationReport.id);
      if (!evalDoc) return false;
      const ep = evalDoc.properties ?? {};
      if (hasRestrictedMarkingGuard(ep)) return false;
      if (ep.metrics?.grossAccountingBasis !== 'pre_all_costs') return false;
      if (!verifyEvaluationCostIdentityGuard(ep.metrics, ep.costBreakdown)) return false;
      if (!isValidStrictIsoUtcGuard(ep.knownAt)) return false;
      if (ep.evaluatedAt !== undefined && ep.evaluatedAt !== null && !isValidStrictIsoUtcGuard(ep.evaluatedAt)) return false;
      if (ep.createdAt !== undefined && ep.createdAt !== null && !isValidStrictIsoUtcGuard(ep.createdAt)) return false;
      const maxEvalTimestampMs = Math.max(
        Date.parse(ep.knownAt.trim()),
        ep.evaluatedAt ? Date.parse(ep.evaluatedAt.trim()) : Number.NEGATIVE_INFINITY,
        ep.createdAt ? Date.parse(ep.createdAt.trim()) : Number.NEGATIVE_INFINITY,
      );
      if (reviewedMs < maxEvalTimestampMs) return false;
      if (isPassing) {
        if (ep.conclusion !== 'meets_objectives') return false;
        if (typeof ep.metrics?.netReturnBps !== 'number' || !Number.isFinite(ep.metrics.netReturnBps)
          || ep.metrics.netReturnBps <= R28_FACTORY_PASSING_GATES.minNetReturnBps6bp) {
          return false;
        }
        if (typeof ep.metrics?.sharpe !== 'number' || !Number.isFinite(ep.metrics.sharpe)
          || ep.metrics.sharpe < R28_FACTORY_PASSING_GATES.minSharpeNet6bp) {
          return false;
        }
      } else if (!['does_not_meet', 'inconclusive'].includes(ep.conclusion)) {
        return false;
      }
      if (ep.studyRef !== rp.studyRef) return false;
      if (vp.studyRef && ep.studyRef && ep.studyRef !== vp.studyRef) return false;
      if (typeof ep.splitRef !== 'string' || !ep.splitRef.trim()) return false;
      if (ep.splitRef.trim() !== rp.innerDevSplitRef) return false;
      const splitDoc = unmarkedSplits.find((sp) => (sp.ref?.id ?? sp.properties?.splitId) === ep.splitRef.trim());
      if (!splitDoc) return false;
      const sp = splitDoc.properties ?? {};
      if (!PERMITTED_RESEARCH_SPLIT_ROLES_GUARD.has(sp.role) || hasRestrictedMarkingGuard(sp)) return false;
      if (HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(ep.splitRef.trim())) return false;
      if (sp.datasetFamily !== vp.datasetFamily) return false;
      if (reviewedMs < Date.parse(sp.rangeTo ?? '')) return false;
      if (hasLeakText([evaluationReport.id, ep.title, ep.protocolVersion, ep.restatementBasis, ep.reconciliationMethod, ep.costBreakdown?.unverifiedNotes])) {
        return false;
      }
      const studyFamilyById = new Map();
      for (const st of allStudies) {
        const sid = st.ref?.id ?? st.properties?.studyId;
        if (sid && st.properties?.datasetFamily) studyFamilyById.set(sid, st.properties.datasetFamily);
      }
      if (!factorWindowsAllowed(vp, unmarkedSplits, studyFamilyById, boundaryRes, reviewedMs, ep.splitRef.trim())) return false;
    }

    if (failureDirective?.id) {
      const unmarkedDirs = await queryAll(objects, { type: 'LearningDirective', filter: UNMARKED_SQL_FILTER_GUARD });
      const dirDoc = unmarkedDirs.find((d) => (d.ref?.id ?? d.properties?.directiveId) === failureDirective.id);
      if (!dirDoc || hasRestrictedMarkingGuard(dirDoc.properties)) return false;
      if (QUARANTINED_DIRECTIVE_IDS_GUARD.has(failureDirective.id)) return false;
      const dp = dirDoc.properties ?? {};
      const hasValidDirTime = isValidStrictIsoUtcGuard(dp.recordedAt) || isValidStrictIsoUtcGuard(dp.knownAt);
      if (!hasValidDirTime) return false;
      if (dp.recordedAt !== undefined && dp.recordedAt !== null && !isValidStrictIsoUtcGuard(dp.recordedAt)) return false;
      if (dp.knownAt !== undefined && dp.knownAt !== null && !isValidStrictIsoUtcGuard(dp.knownAt)) return false;
      if (dp.createdAt !== undefined && dp.createdAt !== null && !isValidStrictIsoUtcGuard(dp.createdAt)) return false;
      const maxDirTimestampMs = Math.max(
        dp.recordedAt ? Date.parse(dp.recordedAt.trim()) : Number.NEGATIVE_INFINITY,
        dp.knownAt ? Date.parse(dp.knownAt.trim()) : Number.NEGATIVE_INFINITY,
        dp.createdAt ? Date.parse(dp.createdAt.trim()) : Number.NEGATIVE_INFINITY,
      );
      if (reviewedMs < maxDirTimestampMs) return false;
      if (hasLeakText([failureDirective.id, dp.title, dp.scope, dp.summary, dp.falsifiedClaim])) return false;
    }

    // Append at most one terminal decision after pending. Both entries remain replayable.
    let admLedger = [];
    if (typeof vp.admissionReviewLedgerJson === 'string' && vp.admissionReviewLedgerJson.trim()) {
      try { admLedger = JSON.parse(vp.admissionReviewLedgerJson); } catch { return false; }
      if (!Array.isArray(admLedger)) return false;
    }
    const normIncJson = incrementalValueJson !== undefined && incrementalValueJson !== null
      ? canonicalizeJsonStringFactor(incrementalValueJson)
      : null;
    const candReason = typeof eliminationReason === 'string' && eliminationReason.trim() ? eliminationReason.trim() : null;
    const candReportId = evaluationReport?.id ?? null;
    const candDirId = failureDirective?.id ?? null;
    const candProgId = independentAttestedProgram?.id ?? null;
    const runReviews = admLedger.filter((e) => e?.factoryRunId === factoryRun.id);
    const pending = runReviews.find((e) => e.outcome === 'pending_independent_review');
    const terminal = runReviews.find((e) => e.outcome !== 'pending_independent_review');
    if (runReviews.length !== Number(Boolean(pending)) + Number(Boolean(terminal))) return false;
    const isPending = outcome === 'pending_independent_review';
    if (followupRejection) {
      if (!pending || pending.reportId !== candidate.reportId || !isValidStrictIsoUtcGuard(pending.reviewedAt)
        || pending.reportConclusion !== 'meets_objectives' || pending.cumulativeTrialsDenominator !== cumulativeTrialsDenominator) return false;
      const report = unmarkedEvals.find((e) => (e.ref?.id ?? e.properties?.reportId) === candReportId)?.properties;
      if (report?.evaluatorRole !== 'independent-evaluator' || report.reportId !== candReportId) return false;
      const pendingMs = Date.parse(pending.reviewedAt);
      if ([report.knownAt, report.evaluatedAt, report.createdAt].some((at) => at != null && Date.parse(at) <= pendingMs)) return false;
    }
    const existingAdm = isPending ? pending : terminal;
    if (!existingAdm && runReviews.length) {
      if (isPending || !pending || !isValidStrictIsoUtcGuard(pending.reviewedAt)
        || reviewedMs <= Date.parse(pending.reviewedAt)) return false;
      // An attestation confirms the pending evidence. It cannot replace the original statistics.
      if (isPromotionAttempt && (pending.reportId !== candReportId
        || pending.deflatedSharpeRatio !== deflatedSharpeRatio
        || pending.bhFdrQValue !== bhFdrQValue
        || canonicalizeJsonStringFactor(pending.incrementalValue) !== normIncJson)) return false;
    }
    if (existingAdm) {
      const exIncJson = existingAdm.incrementalValue
        ? canonicalizeJsonStringFactor(existingAdm.incrementalValue)
        : null;
      const exMs = Date.parse(existingAdm.reviewedAt ?? '');
      const exNormAt = Number.isFinite(exMs) ? new Date(exMs).toISOString() : existingAdm.reviewedAt;
      const sameAdm = existingAdm.outcome === outcome
        && existingAdm.lifecycleState === normalizeAdmissionOutcomeToLifecycleState(outcome)
        && (existingAdm.reportId ?? null) === candReportId
        && Number(existingAdm.cumulativeTrialsDenominator) === cumulativeTrialsDenominator
        && (existingAdm.deflatedSharpeRatio ?? null) === (deflatedSharpeRatio ?? null)
        && (existingAdm.bhFdrQValue ?? null) === (bhFdrQValue ?? null)
        && exIncJson === normIncJson
        && existingAdm.eliminationStage === eliminationStage
        && (existingAdm.eliminationReason ?? null) === candReason
        && (existingAdm.failureDirectiveRef ?? null) === candDirId
        && (existingAdm.independentAttestedProgramRef ?? null) === candProgId
        && exNormAt === normReviewedAt;
      if (!sameAdm) return false;
    }

    const normLifecycle = normalizeAdmissionOutcomeToLifecycleState(outcome);
    if (updateFactorStatus && normLifecycle === 'falsified_retained') {
      const factorKnownMs = Date.parse(pfp.knownAt ?? '');
      const factorCreatedMs = Date.parse(pfp.createdAt ?? '');
      const minFactorMs = Math.max(
        Number.isFinite(factorKnownMs) ? factorKnownMs : Number.NEGATIVE_INFINITY,
        Number.isFinite(factorCreatedMs) ? factorCreatedMs : Number.NEGATIVE_INFINITY,
      );
      if (Number.isFinite(minFactorMs) && reviewedMs < minFactorMs) return false;
      let statusLedger = [];
      if (typeof pfp.statusLedgerJson === 'string' && pfp.statusLedgerJson.trim()) {
        try { statusLedger = JSON.parse(pfp.statusLedgerJson); } catch { return false; }
        if (!Array.isArray(statusLedger)) return false;
      }
      const statusReason = candReason || `Rejected in factory run ${factoryRun.id}`;
      const existingStatus = statusLedger.find((s) =>
        (candReportId && s?.falsifyingEvaluationRef === candReportId)
        || (!candReportId && s?.factoryRunRef === factoryRun.id));
      if (existingStatus) {
        const exStatusMs = Date.parse(existingStatus.updatedAt ?? '');
        const exactStatusReplay = existingStatus.status === 'falsified_retained'
          && (existingStatus.reason ?? null) === statusReason
          && (existingStatus.falsifyingEvaluationRef ?? null) === candReportId
          && (existingStatus.falsifyingDirectiveRef ?? null) === candDirId
          && Number.isFinite(exStatusMs)
          && new Date(exStatusMs).toISOString() === normReviewedAt;
        if (!exactStatusReplay) return false;
      }
    }
    return true;
  },

  // ===========================================================================
  // P4 Researcher Self-Improvement Governance Guards
  // ===========================================================================
  async CanRegisterResearcherVersion(
    {
      versionId, title, family, parentVersionRef, status,
      policySpecJson, configDigest, codeCommitSha, codeDigest,
      addressedDirectiveRefsJson, feedbackLineageJson,
      knownAt, effectiveAt, createdAt, updatedAt,
    },
    { objects, principal } = {},
  ) {
    if (!isAuthorizedP3ActionGuardPrincipal(
      principal,
      objects,
      new Set(['independent-evaluator', 'operator']),
      'RegisterResearcherVersion',
    )) {
      return false;
    }
    if (typeof versionId !== 'string' || !versionId.trim() || SOURCE_MIRROR_KEY_RE.test(versionId.trim())) {
      return false;
    }
    if (typeof title !== 'string' || !title.trim()) return false;
    if (typeof family !== 'string' || !family.trim() || family.trim().length > 200) return false;
    if (!RESEARCHER_VERSION_STATUSES.has(status)) return false;
    if (typeof configDigest !== 'string' || !P4_SHA256_RE.test(configDigest.trim().toLowerCase())) return false;
    if (typeof codeCommitSha !== 'string' || !P4_COMMIT_SHA_RE.test(codeCommitSha.trim().toLowerCase())) return false;
    if (typeof codeDigest !== 'string' || !P4_SHA256_RE.test(codeDigest.trim().toLowerCase())) return false;
    if (!isValidStrictIsoUtcGuard(knownAt) || !isValidStrictIsoUtcGuard(effectiveAt)) return false;
    if (createdAt !== undefined && createdAt !== null && !isValidStrictIsoUtcGuard(createdAt)) return false;
    if (updatedAt !== undefined && updatedAt !== null && !isValidStrictIsoUtcGuard(updatedAt)) return false;

    const cleanId = versionId.trim();
    const cleanFamily = family.trim();
    const cleanParentRef = typeof parentVersionRef === 'string' && parentVersionRef.trim() ? parentVersionRef.trim() : null;
    if (cleanParentRef && (cleanParentRef === cleanId || SOURCE_MIRROR_KEY_RE.test(cleanParentRef))) {
      return false;
    }

    const policyVerdict = validateResearcherPolicySpecJson(policySpecJson);
    if (!policyVerdict.ok) return false;
    if (policyVerdict.configDigest !== configDigest.trim().toLowerCase()) return false;

    const dirRefsVerdict = validateAddressedDirectiveRefsJson(addressedDirectiveRefsJson);
    if (!dirRefsVerdict.ok) return false;

    const lineageVerdict = validateFeedbackLineageJson(feedbackLineageJson, { requireCompleteForAdoption: false });
    if (!lineageVerdict.ok) return false;

    const normKnownAt = new Date(Date.parse(knownAt.trim())).toISOString();
    const normEffectiveAt = new Date(Date.parse(effectiveAt.trim())).toISOString();
    const normUpdatedAt = updatedAt ? new Date(Date.parse(updatedAt.trim())).toISOString() : normEffectiveAt;
    const normCreatedAt = createdAt ? new Date(Date.parse(createdAt.trim())).toISOString() : normKnownAt;
    const knownMs = Date.parse(normKnownAt);
    const effectiveMs = Date.parse(normEffectiveAt);
    const updatedMs = Date.parse(normUpdatedAt);
    const createdMs = Date.parse(normCreatedAt);
    // P0-5: Strict monotonic creation/knowledge/effective/updated ordering so knownAt can never exceed effectiveAt/updatedAt
    if (createdMs > knownMs || knownMs > effectiveMs || effectiveMs > updatedMs) return false;

    const [allVersions, unmarkedSplits, unmarkedDirs] = await Promise.all([
      queryAll(objects, { type: 'ResearcherVersion' }),
      queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
      queryAll(objects, { type: 'LearningDirective', filter: UNMARKED_SQL_FILTER_GUARD }),
    ]);

    const {
      digests: boundaryRestrictedDigests,
      hasCorruptedProjection: hasCorruptedBoundaryProjection,
    } = collectVerifiedBoundaryRestrictedDigests(unmarkedSplits);
    if (hasCorruptedBoundaryProjection) return false;
    const boundaryRes = resolveDatasetBoundaryProjection(lineageVerdict.value.datasetFamily, unmarkedSplits);
    if (!boundaryRes.ok) return false;

    const textBlob = [cleanId, title, cleanFamily, policySpecJson, addressedDirectiveRefsJson, feedbackLineageJson].join('\n');
    if (
      SEALED_LEAKAGE_TEXT_RE_GUARD.test(textBlob)
      || CONTAMINATED_REFS_RE_GUARD.test(textBlob)
      || P4_LOCAL_PATH_RE.test(textBlob)
      || textReferencesRestrictedDigest(textBlob, boundaryRestrictedDigests)
    ) {
      return false;
    }

    // Verify all addressed directives exist, are unmarked, and not quarantined
    const dirById = new Map();
    for (const d of unmarkedDirs) {
      const did = d.ref?.id ?? d.properties?.directiveId;
      if (did && !hasRestrictedMarkingGuard(d.properties)) dirById.set(did, d);
    }
    for (const dirId of dirRefsVerdict.refs) {
      if (QUARANTINED_DIRECTIVE_IDS_GUARD.has(dirId)) return false;
      if (!dirById.has(dirId)) return false;
    }

    const versionById = new Map();
    const existingFamilyVersions = [];
    for (const v of allVersions) {
      const vid = v.ref?.id ?? v.properties?.versionId;
      if (vid) {
        versionById.set(vid, v);
        if (v.properties?.family === cleanFamily) {
          existingFamilyVersions.push(v);
        }
      }
    }

    if (cleanParentRef) {
      const parentDoc = versionById.get(cleanParentRef);
      if (!parentDoc) return false;
      if (parentDoc.properties?.family !== cleanFamily) return false;
    }

    // P0-1: ResearcherVersion content & lifecycle are strictly immutable via RegisterResearcherVersion after creation!
    // Existing versionId permits ONLY exact idempotent replay; ALL lifecycle transitions must go through RecordImprovementDecision!
    const existingDoc = versionById.get(cleanId) ?? null;
    if (existingDoc) {
      const ep = existingDoc.properties ?? {};
      return (
        ep.family === cleanFamily
        && ep.title === title.trim()
        && (ep.parentVersionRef ?? null) === cleanParentRef
        && ep.status === status
        && ep.configDigest === policyVerdict.configDigest
        && ep.codeCommitSha === codeCommitSha.trim().toLowerCase()
        && ep.codeDigest === codeDigest.trim().toLowerCase()
        && ep.addressedDirectiveRefsJson === dirRefsVerdict.canonicalJson
        && ep.feedbackLineageJson === lineageVerdict.canonicalJson
        && ep.knownAt === normKnownAt
        && ep.effectiveAt === normEffectiveAt
        && ep.createdAt === normCreatedAt
        && ep.updatedAt === normUpdatedAt
      );
    }

    // P0-1 & P0-2: Strict initial creation status & baseline zero-prior-feedback discipline:
    // - An empty family MUST be bootstrapped ONLY with the zero-prior active baseline
    //   (existingFamilyVersions.length === 0, status === 'active', parentVersionRef == null, isBaselineZeroPriorFeedback === true).
    //   Rejecting candidate-first prevents permanently bricking an empty family with zero active baseline.
    // - Every subsequent version in that family MUST be created with status='candidate' ONLY and isBaselineZeroPriorFeedback === false.
    const isZeroPrior = lineageVerdict.value.isBaselineZeroPriorFeedback === true;
    if (existingFamilyVersions.length === 0) {
      if (status !== 'active' || cleanParentRef !== null || !isZeroPrior) return false;
    } else {
      if (status !== 'candidate') return false;
      if (isZeroPrior) return false;
    }
    if (cleanParentRef !== null && isZeroPrior) return false;

    // Single-Active Concurrency Invariant (re-evaluated serially under engine write lock):
    if (status === 'active') {
      for (const vDoc of existingFamilyVersions) {
        if (vDoc.properties?.status === 'active') {
          return false;
        }
      }
    }
    return true;
  },

  async CanRecordResearchTrajectory(
    {
      trajectoryId, title, studyRef, researcherVersionRef, factoryRunRef,
      datasetFamily, frozenProtocolDigest, datasetSourceDigest, datasetSourceUri, evalSplitRef,
      evalLabelRangeFrom, evalLabelRangeTo, evalLabelHorizonHours, evalPurgeHours,
      seed, maxCandidates, candidatesEvaluated,
      trialsPlanned, trialsExecuted, validCount, falsifiedCount,
      preEvalEliminatedCount, repeatedFailureCount,
      cpuSecondsUsed, cpuSecondsCap, wallClockSecondsUsed, wallClockSecondsCap,
      stopReason, costAccountingJson, netReturnBps, orthogonalizedIncrementalNetBps,
      cumulativeTrialsDenominator, trajectoryDigest, startedAt, completedAt, knownAt,
    },
    { objects, principal } = {},
  ) {
    if (!isAuthorizedP3ActionGuardPrincipal(
      principal,
      objects,
      new Set(['research-agent', 'operator']),
      'RecordResearchTrajectory',
    )) {
      return false;
    }
    if (typeof trajectoryId !== 'string' || !trajectoryId.trim() || SOURCE_MIRROR_KEY_RE.test(trajectoryId.trim())) {
      return false;
    }
    if (typeof title !== 'string' || !title.trim()) return false;
    if (typeof studyRef !== 'string' || !studyRef.trim() || QUARANTINED_STUDY_IDS_GUARD.has(studyRef.trim())) return false;
    if (typeof researcherVersionRef !== 'string' || !researcherVersionRef.trim()) return false;
    if (typeof datasetFamily !== 'string' || !datasetFamily.trim()) return false;
    // Bind strictly to a pre-registered canonical frozen protocol spec (reject unknown/forged digests 409!)
    const protocol = resolveRegisteredP4Protocol(frozenProtocolDigest);
    if (!protocol) return false;
    const normProtocolDigest = frozenProtocolDigest.trim().toLowerCase();
    if (typeof datasetSourceDigest !== 'string' || !P4_SHA256_RE.test(datasetSourceDigest.trim().toLowerCase())) return false;
    const normSourceDigest = datasetSourceDigest.trim().toLowerCase();
    if (FORBIDDEN_MONOLITHIC_SHARD_DIGESTS.has(normSourceDigest)) return false;
    if (typeof datasetSourceUri !== 'string' || !validateReferenceUriOnly(datasetSourceUri).ok) return false;
    if (P4_LOCAL_PATH_RE.test(datasetSourceUri)) return false;
    if (typeof evalSplitRef !== 'string' || !evalSplitRef.trim()) return false;
    if (typeof seed !== 'string' || !seed.trim()) return false;
    if (!RESEARCH_TRAJECTORY_STOP_REASONS.has(stopReason)) return false;

    if (!isValidStrictIsoUtcGuard(evalLabelRangeFrom) || !isValidStrictIsoUtcGuard(evalLabelRangeTo)) return false;
    if (!isValidStrictIsoUtcGuard(startedAt) || !isValidStrictIsoUtcGuard(completedAt) || !isValidStrictIsoUtcGuard(knownAt)) {
      return false;
    }
    if (typeof evalLabelHorizonHours !== 'number' || !Number.isFinite(evalLabelHorizonHours) || evalLabelHorizonHours <= 0) {
      return false;
    }
    if (typeof evalPurgeHours !== 'number' || !Number.isFinite(evalPurgeHours) || evalPurgeHours < P4_MIN_PURGE_HOURS) {
      return false;
    }

    // Bind seed, task datasetFamily/horizon/purge, exact budget caps (12/8/30/45), funnel, & strict stopReason completeness!
    const cleanDatasetFamily = datasetFamily.trim();
    const budgetAndStopVerdict = validateP4TrajectoryStopReasonAndBudget({
      datasetFamily: cleanDatasetFamily,
      evalLabelHorizonHours,
      evalPurgeHours,
      seed: seed.trim(),
      maxCandidates,
      candidatesEvaluated,
      trialsPlanned,
      trialsExecuted,
      validCount,
      falsifiedCount,
      preEvalEliminatedCount,
      repeatedFailureCount,
      cpuSecondsUsed,
      cpuSecondsCap,
      wallClockSecondsUsed,
      wallClockSecondsCap,
      stopReason,
    }, protocol);
    if (!budgetAndStopVerdict.ok) return false;

    if (!Number.isInteger(cumulativeTrialsDenominator) || cumulativeTrialsDenominator < trialsExecuted) return false;
    if (typeof netReturnBps !== 'number' || !Number.isFinite(netReturnBps)) return false;
    if (typeof orthogonalizedIncrementalNetBps !== 'number' || !Number.isFinite(orthogonalizedIncrementalNetBps)) return false;

    // Exact pre_all_costs identity (gross - fee - slippage == net, residual == 0)
    const costVerdict = validateResearchTrajectoryCostAccountingJson(costAccountingJson, netReturnBps);
    if (!costVerdict.ok) return false;

    // P0-4: Zero-trial trajectory cannot carry fabricated non-zero PnL or non-error stopReason!
    if (trialsExecuted === 0) {
      if (
        stopReason !== 'fail_closed_gate_error'
        || costVerdict.value.grossReturnBps !== 0
        || costVerdict.value.feeBps !== 0
        || costVerdict.value.slippageBps !== 0
        || costVerdict.value.totalCostBps !== 0
        || costVerdict.value.netReturnBps !== 0
        || netReturnBps !== 0
        || orthogonalizedIncrementalNetBps !== 0
      ) {
        return false;
      }
    }

    const normFrom = new Date(Date.parse(evalLabelRangeFrom.trim())).toISOString();
    const normTo = new Date(Date.parse(evalLabelRangeTo.trim())).toISOString();
    const normStarted = new Date(Date.parse(startedAt.trim())).toISOString();
    const normCompleted = new Date(Date.parse(completedAt.trim())).toISOString();
    const normKnown = new Date(Date.parse(knownAt.trim())).toISOString();
    const fromMs = Date.parse(normFrom);
    const toMs = Date.parse(normTo);
    const startedMs = Date.parse(normStarted);
    const completedMs = Date.parse(normCompleted);
    const knownMs = Date.parse(normKnown);
    if (fromMs >= toMs) return false;
    if (startedMs < toMs || completedMs < startedMs || knownMs < completedMs) return false;

    const cleanId = trajectoryId.trim();
    const cleanStudy = studyRef.trim();
    const cleanVersion = researcherVersionRef.trim();
    const cleanFactoryRun = typeof factoryRunRef === 'string' && factoryRunRef.trim() ? factoryRunRef.trim() : null;

    const expectedDigest = computeResearchTrajectoryDigest({
      trajectoryId: cleanId,
      studyRef: cleanStudy,
      researcherVersionRef: cleanVersion,
      factoryRunRef: cleanFactoryRun,
      datasetFamily: cleanDatasetFamily,
      frozenProtocolDigest: normProtocolDigest,
      datasetSourceDigest: normSourceDigest,
      datasetSourceUri: datasetSourceUri.trim(),
      evalSplitRef: evalSplitRef.trim(),
      evalLabelRangeFrom: normFrom,
      evalLabelRangeTo: normTo,
      evalLabelHorizonHours,
      evalPurgeHours,
      seed: seed.trim(),
      maxCandidates,
      candidatesEvaluated,
      trialsPlanned,
      trialsExecuted,
      validCount,
      falsifiedCount,
      preEvalEliminatedCount,
      repeatedFailureCount,
      cpuSecondsUsed,
      cpuSecondsCap,
      wallClockSecondsUsed,
      wallClockSecondsCap,
      stopReason,
      costAccounting: costVerdict.value,
      netReturnBps,
      orthogonalizedIncrementalNetBps,
      cumulativeTrialsDenominator,
      startedAt: normStarted,
      completedAt: normCompleted,
      knownAt: normKnown,
    });
    if (trajectoryDigest !== undefined && trajectoryDigest !== null) {
      if (typeof trajectoryDigest !== 'string' || trajectoryDigest.trim().toLowerCase() !== expectedDigest) {
        return false;
      }
    }

    const [studyDoc, rvDoc, existingDoc, unmarkedSplits] = await Promise.all([
      tryRead(objects, { type: 'Study', id: cleanStudy }),
      tryRead(objects, { type: 'ResearcherVersion', id: cleanVersion }),
      tryRead(objects, { type: 'ResearchTrajectory', id: cleanId }),
      queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
    ]);
    if (!studyDoc || !rvDoc) return false;
    if (hasRestrictedMarkingGuard(studyDoc.properties) || hasRestrictedMarkingGuard(rvDoc.properties)) return false;

    if (cleanFactoryRun) {
      const frDoc = await tryRead(objects, { type: 'FactorFactoryRun', id: cleanFactoryRun });
      if (!frDoc || hasRestrictedMarkingGuard(frDoc.properties)) return false;
    }

    // Fail-closed ProtectedWindowBoundary check + clearance for [evalLabelRangeFrom, evalLabelRangeTo + horizon] with purge >= 24h
    const {
      digests: boundaryRestrictedDigests,
      hasCorruptedProjection: hasCorruptedBoundaryProjection,
    } = collectVerifiedBoundaryRestrictedDigests(unmarkedSplits);
    if (hasCorruptedBoundaryProjection) return false;
    const boundaryRes = resolveDatasetBoundaryProjection(cleanDatasetFamily, unmarkedSplits);
    if (!boundaryRes.ok) return false;

    const textBlob = [cleanId, title, datasetSourceUri, evalSplitRef, costAccountingJson].join('\n');
    if (
      SEALED_LEAKAGE_TEXT_RE_GUARD.test(textBlob)
      || CONTAMINATED_REFS_RE_GUARD.test(textBlob)
      || textReferencesRestrictedDigest(textBlob, boundaryRestrictedDigests)
    ) {
      return false;
    }

    // P1-3 + Task Binding: Resolve evalSplitRef against unmarked ValidationSplits and verify frozen, allowed role, datasetFamily & exact window agreement!
    const cleanEvalSplitRef = evalSplitRef.trim();
    if (HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD.has(cleanEvalSplitRef)) return false;
    const evalSplitDoc = unmarkedSplits.find((sp) => (sp.ref?.id ?? sp.properties?.splitId) === cleanEvalSplitRef);
    if (!evalSplitDoc) return false;
    const esp = evalSplitDoc.properties ?? {};
    if (hasRestrictedMarkingGuard(esp)) return false;
    if (esp.frozen !== true) return false;
    if (!PERMITTED_RESEARCH_SPLIT_ROLES_GUARD.has(esp.role)) return false;
    if (!protocol.taskBinding.allowedEvalSplitRoles.includes(esp.role)) return false;
    if (esp.datasetFamily && esp.datasetFamily !== cleanDatasetFamily) return false;
    if (!esp.datasetFamily) return false;
    const spFromMs = Date.parse(esp.rangeFrom ?? '');
    const spToMs = Date.parse(esp.rangeTo ?? '');
    if (!Number.isFinite(spFromMs) || !Number.isFinite(spToMs) || spFromMs !== fromMs || spToMs !== toMs) {
      return false;
    }

    const evalEffectiveEndMs = toMs + (evalLabelHorizonHours * 3600_000);
    const dynViolation = windowViolatesDynamicBoundaries(
      fromMs,
      evalEffectiveEndMs,
      Math.round(Math.max(P4_MIN_PURGE_HOURS, evalPurgeHours) * 3600),
      boundaryRes.windows,
    );
    if (dynViolation.violated) return false;

    // Exact idempotent replay vs conflicting replay (409)
    if (existingDoc) {
      const ep = existingDoc.properties ?? {};
      return ep.trajectoryDigest === expectedDigest && ep.title === title.trim();
    }
    return true;
  },

  async CanRecordResearchEfficiency(
    {
      efficiencyId, title, studyRef, researcherVersionRef, baselineVersionRef,
      datasetFamily, benchmarkId, frozenProtocolDigest, trajectoryRefsJson, evalSplitRef,
      datasetSourceDigest, evalCoverageFrom, evalCoverageTo,
      evalLabelHorizonHours, evalPurgeHours,
      maxCandidatesPerSeed, trialsPlannedPerSeed, cpuSecondsCapPerSeed, wallClockSecondsCapPerSeed,
      incompleteOrFailedSeedCount,
      seedCount, totalTrialsExecuted, validYieldPerTrial, validYieldPerCpuSec,
      repeatedFailureRate, preEvalWasteRate, meanNetReturnBps,
      meanOrthogonalizedIncrementalNetBps, totalCpuSeconds, totalWallClockSeconds,
      cumulativeTrialsDenominator, efficiencyDigest, evaluatedAt, knownAt,
    },
    { objects, principal } = {},
  ) {
    if (!isAuthorizedP3ActionGuardPrincipal(
      principal,
      objects,
      new Set(['independent-evaluator', 'operator']),
      'RecordResearchEfficiency',
    )) {
      return false;
    }
    if (typeof efficiencyId !== 'string' || !efficiencyId.trim() || SOURCE_MIRROR_KEY_RE.test(efficiencyId.trim())) {
      return false;
    }
    if (typeof title !== 'string' || !title.trim()) return false;
    if (typeof studyRef !== 'string' || !studyRef.trim() || QUARANTINED_STUDY_IDS_GUARD.has(studyRef.trim())) return false;
    if (typeof researcherVersionRef !== 'string' || !researcherVersionRef.trim()) return false;
    if (typeof datasetFamily !== 'string' || !datasetFamily.trim()) return false;
    if (typeof benchmarkId !== 'string' || !benchmarkId.trim()) return false;
    if (typeof evalSplitRef !== 'string' || !evalSplitRef.trim()) return false;
    // Bind strictly to a pre-registered canonical frozen protocol spec!
    const protocol = resolveRegisteredP4Protocol(frozenProtocolDigest);
    if (!protocol) return false;
    const normProtocolDigest = frozenProtocolDigest.trim().toLowerCase();
    const cleanDatasetFamily = datasetFamily.trim();
    if (!protocol.taskBinding.allowedDatasetFamilies.includes(cleanDatasetFamily)) return false;

    if (typeof datasetSourceDigest !== 'string' || !P4_SHA256_RE.test(datasetSourceDigest.trim().toLowerCase())) return false;
    if (FORBIDDEN_MONOLITHIC_SHARD_DIGESTS.has(datasetSourceDigest.trim().toLowerCase())) return false;
    if (!isValidStrictIsoUtcGuard(evalCoverageFrom) || !isValidStrictIsoUtcGuard(evalCoverageTo)) return false;
    if (!isValidStrictIsoUtcGuard(evaluatedAt) || !isValidStrictIsoUtcGuard(knownAt)) return false;
    if (typeof evalLabelHorizonHours !== 'number' || !Number.isFinite(evalLabelHorizonHours) || evalLabelHorizonHours !== protocol.taskBinding.evalLabelHorizonHours) {
      return false;
    }
    if (typeof evalPurgeHours !== 'number' || !Number.isFinite(evalPurgeHours) || evalPurgeHours < protocol.taskBinding.minEvalPurgeHours) {
      return false;
    }

    const caps = protocol.equalBudgetCaps;
    const requiredSeeds = caps.seeds;
    if (maxCandidatesPerSeed !== caps.maxCandidatesPerSeed) return false;
    if (trialsPlannedPerSeed !== caps.trialsPlannedPerSeed) return false;
    if (typeof cpuSecondsCapPerSeed !== 'number' || !Number.isFinite(cpuSecondsCapPerSeed) || Math.abs(cpuSecondsCapPerSeed - caps.cpuSecondsCapPerSeed) > 1e-9) {
      return false;
    }
    if (typeof wallClockSecondsCapPerSeed !== 'number' || !Number.isFinite(wallClockSecondsCapPerSeed) || Math.abs(wallClockSecondsCapPerSeed - caps.wallClockSecondsCapPerSeed) > 1e-9) {
      return false;
    }
    if (!Number.isInteger(incompleteOrFailedSeedCount) || incompleteOrFailedSeedCount < 0) return false;

    let trajRefs;
    try {
      trajRefs = JSON.parse(trajectoryRefsJson);
    } catch {
      return false;
    }
    if (!Array.isArray(trajRefs) || trajRefs.length !== requiredSeeds.length || trajRefs.length > P4_MAX_TRAJECTORIES_PER_EFFICIENCY) {
      return false;
    }
    const cleanTrajRefs = [];
    const seenTraj = new Set();
    for (const r of trajRefs) {
      if (typeof r !== 'string' || !r.trim() || seenTraj.has(r.trim())) return false;
      seenTraj.add(r.trim());
      cleanTrajRefs.push(r.trim());
    }
    cleanTrajRefs.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));

    const cleanId = efficiencyId.trim();
    const cleanStudy = studyRef.trim();
    const cleanVersion = researcherVersionRef.trim();
    const cleanBaseVersion = typeof baselineVersionRef === 'string' && baselineVersionRef.trim() ? baselineVersionRef.trim() : null;
    const cleanEvalSplitRef = evalSplitRef.trim();
    const normSourceDigest = datasetSourceDigest.trim().toLowerCase();
    const normEvalFrom = new Date(Date.parse(evalCoverageFrom.trim())).toISOString();
    const normEvalTo = new Date(Date.parse(evalCoverageTo.trim())).toISOString();
    const normEvaluatedAt = new Date(Date.parse(evaluatedAt.trim())).toISOString();
    const normKnownAt = new Date(Date.parse(knownAt.trim())).toISOString();
    const evaluatedMs = Date.parse(normEvaluatedAt);
    const knownMs = Date.parse(normKnownAt);
    if (knownMs < evaluatedMs) return false;

    const [studyDoc, rvDoc, existingDoc, unmarkedSplits, ...trajDocs] = await Promise.all([
      tryRead(objects, { type: 'Study', id: cleanStudy }),
      tryRead(objects, { type: 'ResearcherVersion', id: cleanVersion }),
      tryRead(objects, { type: 'ResearchEfficiency', id: cleanId }),
      queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
      ...cleanTrajRefs.map((tid) => tryRead(objects, { type: 'ResearchTrajectory', id: tid })),
    ]);
    if (!studyDoc || !rvDoc) return false;
    if (cleanBaseVersion) {
      const baseDoc = await tryRead(objects, { type: 'ResearcherVersion', id: cleanBaseVersion });
      if (!baseDoc) return false;
    }

    const { hasCorruptedProjection: hasCorruptedBoundaryProjection } = collectVerifiedBoundaryRestrictedDigests(unmarkedSplits);
    if (hasCorruptedBoundaryProjection) return false;
    const boundaryRes = resolveDatasetBoundaryProjection(cleanDatasetFamily, unmarkedSplits);
    if (!boundaryRes.ok) return false;

    if (trajDocs.some((d) => !d || hasRestrictedMarkingGuard(d.properties))) return false;
    for (const td of trajDocs) {
      const tp = td.properties ?? {};
      if (tp.frozenProtocolDigest !== normProtocolDigest) return false;
      if (tp.studyRef !== cleanStudy) return false;
      if (tp.researcherVersionRef !== cleanVersion) return false;
      if (tp.datasetFamily !== cleanDatasetFamily) return false;
      if (tp.datasetSourceDigest !== normSourceDigest) return false;
      if (tp.evalSplitRef !== cleanEvalSplitRef) return false;
      if (Number(tp.evalLabelHorizonHours) !== evalLabelHorizonHours) return false;
      if (Number(tp.evalPurgeHours) !== evalPurgeHours) return false;
      if (!validateP4TrajectoryStopReasonAndBudget(tp, protocol).ok) return false;
      if (tp.stopReason !== 'fail_closed_gate_error' && Number(tp.trialsExecuted ?? 0) < 1) return false;
    }

    // Deterministically recompute EVERY aggregate metric from the complete 3-seed unmarked trajectories (reject drift 409!)
    const recomp = recomputeResearchEfficiencyFromTrajectories(trajDocs, protocol);
    if (!recomp.ok) return false;
    const m = recomp.metrics;
    // Complete 3-seed enforcement: exact pre-registered 3-seed set (zero missing, zero duplicate, zero cherry-picking!)
    if (m.seedCount !== requiredSeeds.length || seedCount !== requiredSeeds.length) return false;
    const expectedSeedsSorted = [...requiredSeeds].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    if (m.seedsSorted.length !== expectedSeedsSorted.length || !m.seedsSorted.every((s, idx) => s === expectedSeedsSorted[idx])) {
      return false;
    }
    if (m.evalSplitRef !== cleanEvalSplitRef || m.frozenProtocolDigest !== normProtocolDigest) return false;
    if (m.maxCandidatesPerSeed !== maxCandidatesPerSeed || m.trialsPlannedPerSeed !== trialsPlannedPerSeed) return false;
    if (Math.abs(m.cpuSecondsCapPerSeed - cpuSecondsCapPerSeed) > 1e-9 || Math.abs(m.wallClockSecondsCapPerSeed - wallClockSecondsCapPerSeed) > 1e-9) {
      return false;
    }
    if (m.incompleteOrFailedSeedCount !== incompleteOrFailedSeedCount) return false;
    // When all seeds are healthy (incompleteOrFailedSeedCount === 0), enforce >= 1 executed trial per seed
    if (m.incompleteOrFailedSeedCount === 0) {
      if (m.totalTrialsExecuted < m.seedCount) return false;
      if (trajDocs.some((d) => Number(d.properties?.trialsExecuted ?? 0) < 1)) return false;
    }
    const tol = protocol.independentEvaluatorThresholds.metricDriftTolerance;
    if (totalTrialsExecuted !== m.totalTrialsExecuted) return false;
    if (cumulativeTrialsDenominator !== m.cumulativeTrialsDenominator) return false;
    if (m.evalCoverageFrom !== normEvalFrom || m.evalCoverageTo !== normEvalTo) return false;
    if (evaluatedMs < m.maxCompletedOrKnownMs) return false;
    const floatChecks = [
      [validYieldPerTrial, m.validYieldPerTrial],
      [validYieldPerCpuSec, m.validYieldPerCpuSec],
      [repeatedFailureRate, m.repeatedFailureRate],
      [preEvalWasteRate, m.preEvalWasteRate],
      [meanNetReturnBps, m.meanNetReturnBps],
      [meanOrthogonalizedIncrementalNetBps, m.meanOrthogonalizedIncrementalNetBps],
      [totalCpuSeconds, m.totalCpuSeconds],
      [totalWallClockSeconds, m.totalWallClockSeconds],
    ];
    for (const [supplied, expected] of floatChecks) {
      if (typeof supplied !== 'number' || !Number.isFinite(supplied) || Math.abs(supplied - expected) > tol) {
        return false;
      }
    }

    const expectedDigest = computeResearchEfficiencyDigest({
      efficiencyId: cleanId,
      studyRef: cleanStudy,
      researcherVersionRef: cleanVersion,
      baselineVersionRef: cleanBaseVersion,
      datasetFamily: cleanDatasetFamily,
      benchmarkId: benchmarkId.trim(),
      frozenProtocolDigest: normProtocolDigest,
      trajectoryRefs: cleanTrajRefs,
      evalSplitRef: cleanEvalSplitRef,
      datasetSourceDigest: normSourceDigest,
      evalCoverageFrom: normEvalFrom,
      evalCoverageTo: normEvalTo,
      evalLabelHorizonHours,
      evalPurgeHours,
      maxCandidatesPerSeed: m.maxCandidatesPerSeed,
      trialsPlannedPerSeed: m.trialsPlannedPerSeed,
      cpuSecondsCapPerSeed: m.cpuSecondsCapPerSeed,
      wallClockSecondsCapPerSeed: m.wallClockSecondsCapPerSeed,
      incompleteOrFailedSeedCount: m.incompleteOrFailedSeedCount,
      seedCount: m.seedCount,
      totalTrialsExecuted: m.totalTrialsExecuted,
      validYieldPerTrial: m.validYieldPerTrial,
      validYieldPerCpuSec: m.validYieldPerCpuSec,
      repeatedFailureRate: m.repeatedFailureRate,
      preEvalWasteRate: m.preEvalWasteRate,
      meanNetReturnBps: m.meanNetReturnBps,
      meanOrthogonalizedIncrementalNetBps: m.meanOrthogonalizedIncrementalNetBps,
      totalCpuSeconds: m.totalCpuSeconds,
      totalWallClockSeconds: m.totalWallClockSeconds,
      cumulativeTrialsDenominator: m.cumulativeTrialsDenominator,
      evaluatedAt: normEvaluatedAt,
      knownAt: normKnownAt,
    });
    if (efficiencyDigest !== undefined && efficiencyDigest !== null) {
      if (typeof efficiencyDigest !== 'string' || efficiencyDigest.trim().toLowerCase() !== expectedDigest) {
        return false;
      }
    }

    if (existingDoc) {
      const ep = existingDoc.properties ?? {};
      return ep.efficiencyDigest === expectedDigest && ep.title === title.trim();
    }
    return true;
  },

  async CanRecordImprovementDecision(
    {
      decisionId, title, studyRef, family, datasetFamily, benchmarkId,
      frozenProtocolDigest, baselineVersionRef, candidateVersionRef,
      baselineEfficiency, candidateEfficiency,
      verdict, rationale, overlapAuditJson, decisionDigest, decidedAt, knownAt,
    },
    { objects, principal } = {},
  ) {
    if (!isAuthorizedP3ActionGuardPrincipal(
      principal,
      objects,
      new Set(['independent-evaluator', 'operator']),
      'RecordImprovementDecision',
    )) {
      return false;
    }
    if (typeof decisionId !== 'string' || !decisionId.trim() || SOURCE_MIRROR_KEY_RE.test(decisionId.trim())) {
      return false;
    }
    if (typeof title !== 'string' || !title.trim()) return false;
    if (typeof studyRef !== 'string' || !studyRef.trim() || QUARANTINED_STUDY_IDS_GUARD.has(studyRef.trim())) return false;
    if (typeof family !== 'string' || !family.trim()) return false;
    if (typeof datasetFamily !== 'string' || !datasetFamily.trim()) return false;
    if (typeof benchmarkId !== 'string' || !benchmarkId.trim()) return false;
    if (typeof frozenProtocolDigest !== 'string' || !P4_SHA256_RE.test(frozenProtocolDigest.trim().toLowerCase())) return false;
    if (typeof baselineVersionRef !== 'string' || !baselineVersionRef.trim()) return false;
    if (typeof candidateVersionRef !== 'string' || !candidateVersionRef.trim()) return false;
    if (baselineVersionRef.trim() === candidateVersionRef.trim()) return false;
    if (!baselineEfficiency?.id || !candidateEfficiency?.id) return false;
    if (baselineEfficiency.id === candidateEfficiency.id) return false;
    if (!IMPROVEMENT_DECISION_VERDICTS.has(verdict)) return false;
    if (typeof rationale !== 'string' || !rationale.trim()) return false;
    if (!isValidStrictIsoUtcGuard(decidedAt) || !isValidStrictIsoUtcGuard(knownAt)) return false;

    let parsedOverlapAudit;
    try {
      parsedOverlapAudit = JSON.parse(overlapAuditJson);
    } catch {
      return false;
    }
    if (!parsedOverlapAudit || typeof parsedOverlapAudit !== 'object' || Array.isArray(parsedOverlapAudit)) {
      return false;
    }

    const cleanId = decisionId.trim();
    const cleanStudy = studyRef.trim();
    const cleanFamily = family.trim();
    const cleanDatasetFamily = datasetFamily.trim();
    const cleanBenchmarkId = benchmarkId.trim();
    const normProtocolDigest = frozenProtocolDigest.trim().toLowerCase();
    const cleanBaseVer = baselineVersionRef.trim();
    const cleanCandVer = candidateVersionRef.trim();
    const normDecidedAt = new Date(Date.parse(decidedAt.trim())).toISOString();
    const normKnownAt = new Date(Date.parse(knownAt.trim())).toISOString();
    const decidedMs = Date.parse(normDecidedAt);
    const knownMs = Date.parse(normKnownAt);
    if (knownMs < decidedMs) return false;

    const expectedDecisionDigest = computeImprovementDecisionDigest({
      decisionId: cleanId,
      studyRef: cleanStudy,
      family: cleanFamily,
      datasetFamily: cleanDatasetFamily,
      benchmarkId: cleanBenchmarkId,
      frozenProtocolDigest: normProtocolDigest,
      baselineVersionRef: cleanBaseVer,
      candidateVersionRef: cleanCandVer,
      baselineEfficiencyRef: baselineEfficiency.id,
      candidateEfficiencyRef: candidateEfficiency.id,
      verdict,
      rationale: rationale.trim(),
      overlapAudit: parsedOverlapAudit,
      decidedAt: normDecidedAt,
      knownAt: normKnownAt,
    });
    if (decisionDigest !== undefined && decisionDigest !== null) {
      if (typeof decisionDigest !== 'string' || decisionDigest.trim().toLowerCase() !== expectedDecisionDigest) {
        return false;
      }
    }

    // Check exact idempotent replay BEFORE checking version transition state!
    const existingDecision = await tryRead(objects, { type: 'ImprovementDecision', id: cleanId });
    if (existingDecision) {
      const ep = existingDecision.properties ?? {};
      return ep.decisionDigest === expectedDecisionDigest && ep.title === title.trim();
    }

    const [
      studyDoc,
      baseEffDoc,
      candEffDoc,
      allVersions,
      unmarkedSplits,
      allFactoryRuns,
      unmarkedEvals,
      unmarkedDirs,
      allStudies,
      allTrajectories,
      allEfficiencies,
      allDecisions,
    ] = await Promise.all([
      tryRead(objects, { type: 'Study', id: cleanStudy }),
      tryRead(objects, baselineEfficiency),
      tryRead(objects, candidateEfficiency),
      queryAll(objects, { type: 'ResearcherVersion' }),
      queryAll(objects, { type: 'ValidationSplit', filter: UNMARKED_SQL_FILTER_GUARD }),
      queryAll(objects, { type: 'FactorFactoryRun' }),
      queryAll(objects, { type: 'EvaluationReport', filter: UNMARKED_SQL_FILTER_GUARD }),
      queryAll(objects, { type: 'LearningDirective', filter: UNMARKED_SQL_FILTER_GUARD }),
      queryAll(objects, { type: 'Study' }),
      queryAll(objects, { type: 'ResearchTrajectory' }),
      queryAll(objects, { type: 'ResearchEfficiency' }),
      queryAll(objects, { type: 'ImprovementDecision' }),
    ]);

    if (!studyDoc || !baseEffDoc || !candEffDoc) return false;
    const {
      digests: boundaryRestrictedDigests,
      hasCorruptedProjection: hasCorruptedBoundaryProjection,
    } = collectVerifiedBoundaryRestrictedDigests(unmarkedSplits);
    if (hasCorruptedBoundaryProjection) return false;
    const boundaryRes = resolveDatasetBoundaryProjection(cleanDatasetFamily, unmarkedSplits);
    if (!boundaryRes.ok) return false;

    const textBlob = [cleanId, title, rationale, overlapAuditJson].join('\n');
    if (
      SEALED_LEAKAGE_TEXT_RE_GUARD.test(textBlob)
      || CONTAMINATED_REFS_RE_GUARD.test(textBlob)
      || P4_LOCAL_PATH_RE.test(textBlob)
      || textReferencesRestrictedDigest(textBlob, boundaryRestrictedDigests)
    ) {
      return false;
    }

    const versionById = new Map();
    const activeInFamily = [];
    for (const v of allVersions) {
      const vid = v.ref?.id ?? v.properties?.versionId;
      if (!vid) continue;
      versionById.set(vid, v);
      if (v.properties?.family === cleanFamily && v.properties?.status === 'active') {
        activeInFamily.push(vid);
      }
    }
    const baseVerDoc = versionById.get(cleanBaseVer);
    const candVerDoc = versionById.get(cleanCandVer);
    if (!baseVerDoc || !candVerDoc) return false;
    const bvp = baseVerDoc.properties ?? {};
    const cvp = candVerDoc.properties ?? {};
    if (bvp.family !== cleanFamily || cvp.family !== cleanFamily) return false;

    // Single-Active Precondition Enforcement under write lock!
    if (activeInFamily.length !== 1) return false;
    const baseEffP = baseEffDoc.properties ?? {};
    const candEffP = candEffDoc.properties ?? {};
    if (baseEffP.studyRef !== cleanStudy || candEffP.studyRef !== cleanStudy) return false;
    if (baseEffP.datasetFamily !== cleanDatasetFamily || candEffP.datasetFamily !== cleanDatasetFamily) return false;
    if (baseEffP.researcherVersionRef !== cleanBaseVer || candEffP.researcherVersionRef !== cleanCandVer) return false;

    const minDecisionTsMs = Math.max(
      Date.parse(baseEffP.evaluatedAt ?? ''),
      Date.parse(baseEffP.knownAt ?? ''),
      Date.parse(candEffP.evaluatedAt ?? ''),
      Date.parse(candEffP.knownAt ?? ''),
    );
    if (!Number.isFinite(minDecisionTsMs) || decidedMs < minDecisionTsMs) return false;

    const baseUpdMs = Date.parse(bvp.updatedAt ?? bvp.effectiveAt ?? '');
    const candUpdMs = Date.parse(cvp.updatedAt ?? cvp.effectiveAt ?? '');
    const baseKnownMs = Date.parse(bvp.knownAt ?? '');
    const candKnownMs = Date.parse(cvp.knownAt ?? '');
    const candCreatedMs = Date.parse(cvp.createdAt ?? '');
    if (
      !Number.isFinite(baseUpdMs)
      || !Number.isFinite(candUpdMs)
      || !Number.isFinite(baseKnownMs)
      || !Number.isFinite(candKnownMs)
      || !Number.isFinite(candCreatedMs)
    ) {
      return false;
    }
    // P0-5: Neither baseline nor candidate may have knownAt > decidedAt (prevents bricking ResolveActiveResearcherVersion!)
    if (baseKnownMs > decidedMs || candKnownMs > decidedMs || candCreatedMs > decidedMs) {
      return false;
    }

    // Effective bi-temporal transition timestamp is max(decidedAt, knownAt) (which equals knownAt since knownMs >= decidedMs).
    // Enforce strict forward monotonicity against prior active-state transitions in the family so no transition can backdate
    // before a prior decision's effective knowledge time!
    const familyDecisions = [];
    for (const d of allDecisions ?? []) {
      const dp = d?.properties ?? d;
      if (!dp || dp.family !== cleanFamily) continue;
      const dMs = Date.parse(dp.decidedAt ?? '');
      const kMs = Date.parse(dp.knownAt ?? dp.decidedAt ?? '');
      if (!Number.isFinite(dMs) || !Number.isFinite(kMs)) return false;
      familyDecisions.push({ dp, dMs, kMs, effMs: Math.max(dMs, kMs) });
    }
    if (verdict === 'adopt' || verdict === 'rollback') {
      for (const prior of familyDecisions) {
        if (prior.dp.verdict === 'adopt' || prior.dp.verdict === 'rollback') {
          if (decidedMs <= prior.effMs) return false;
        }
      }
    }

    if (verdict === 'adopt') {
      if (bvp.status !== 'active' || cvp.status !== 'candidate') return false;
      if (decidedMs <= baseUpdMs || decidedMs <= candUpdMs) return false;
    } else if (verdict === 'reject') {
      if (bvp.status !== 'active' || cvp.status !== 'candidate') return false;
      if (decidedMs <= candUpdMs) return false;
    } else if (verdict === 'rollback') {
      if (cvp.status !== 'active' || bvp.status !== 'retired') return false;
      if (decidedMs <= baseUpdMs || decidedMs <= candUpdMs) return false;

      // P0-R2-1: Enforce ImprovementDecision lineage on rollback!
      // A rollback may ONLY unwind the most recent prior `adopt(cleanBaseVer -> cleanCandVer)` in the same family,
      // and a rejected candidate can NEVER become the target of a rollback (closes 2-step `reject -> rollback` hijack!).
      // Defense-in-depth: never allow rolling back to any version that was previously rejected!
      if (familyDecisions.some(({ dp }) => dp.verdict === 'reject' && dp.candidateVersionRef === cleanBaseVer)) {
        return false;
      }
      const priorFamilyDecisions = familyDecisions.filter(({ dMs, effMs }) => dMs < decidedMs && effMs < decidedMs);
      // Require an unambiguous latest prior `adopt` that activated `cleanCandVer` by replacing `cleanBaseVer`
      const priorAdoptsForCand = priorFamilyDecisions.filter(
        ({ dp }) => dp.verdict === 'adopt' && dp.candidateVersionRef === cleanCandVer,
      );
      if (priorAdoptsForCand.length === 0) return false;
      const maxAdoptEffMs = Math.max(...priorAdoptsForCand.map((x) => x.effMs));
      const latestAdopts = priorAdoptsForCand.filter((x) => x.effMs === maxAdoptEffMs);
      const distinctBaselines = new Set(latestAdopts.map((x) => x.dp.baselineVersionRef));
      if (distinctBaselines.size !== 1) return false;
      const latestAdopt = latestAdopts[0];
      if (latestAdopt.dp.baselineVersionRef !== cleanBaseVer) return false;
      // Reject stale adopt replay if `cleanCandVer` was already rolled back at or after that adopt
      if (priorFamilyDecisions.some(({ dp, effMs }) => dp.verdict === 'rollback' && dp.candidateVersionRef === cleanCandVer && effMs >= maxAdoptEffMs)) {
        return false;
      }
    }

    // Pre-Registered Canonical Protocol, Complete 3-Seed & Equal-Budget Parity Verification!
    const protocol = resolveRegisteredP4Protocol(normProtocolDigest);
    if (!protocol) return false;
    if (!protocol.taskBinding.allowedDatasetFamilies.includes(cleanDatasetFamily)) return false;
    const caps = protocol.equalBudgetCaps;
    const requiredSeeds = caps.seeds;

    if (baseEffP.benchmarkId !== cleanBenchmarkId || candEffP.benchmarkId !== cleanBenchmarkId) return false;
    if (baseEffP.frozenProtocolDigest !== normProtocolDigest || candEffP.frozenProtocolDigest !== normProtocolDigest) return false;
    if (baseEffP.datasetSourceDigest !== candEffP.datasetSourceDigest) return false;
    if (!baseEffP.evalSplitRef || baseEffP.evalSplitRef !== candEffP.evalSplitRef) return false;
    if (baseEffP.evalCoverageFrom !== candEffP.evalCoverageFrom || baseEffP.evalCoverageTo !== candEffP.evalCoverageTo) return false;
    if (Number(baseEffP.evalLabelHorizonHours) !== protocol.taskBinding.evalLabelHorizonHours || Number(candEffP.evalLabelHorizonHours) !== protocol.taskBinding.evalLabelHorizonHours) return false;
    if (Number(baseEffP.evalPurgeHours) < protocol.taskBinding.minEvalPurgeHours || Number(baseEffP.evalPurgeHours) !== Number(candEffP.evalPurgeHours)) return false;
    if (Number(baseEffP.seedCount) !== requiredSeeds.length || Number(candEffP.seedCount) !== requiredSeeds.length) return false;
    if (
      Number(baseEffP.maxCandidatesPerSeed) !== caps.maxCandidatesPerSeed
      || Number(candEffP.maxCandidatesPerSeed) !== caps.maxCandidatesPerSeed
      || Number(baseEffP.trialsPlannedPerSeed) !== caps.trialsPlannedPerSeed
      || Number(candEffP.trialsPlannedPerSeed) !== caps.trialsPlannedPerSeed
      || Math.abs(Number(baseEffP.cpuSecondsCapPerSeed) - caps.cpuSecondsCapPerSeed) > 1e-9
      || Math.abs(Number(candEffP.cpuSecondsCapPerSeed) - caps.cpuSecondsCapPerSeed) > 1e-9
      || Math.abs(Number(baseEffP.wallClockSecondsCapPerSeed) - caps.wallClockSecondsCapPerSeed) > 1e-9
      || Math.abs(Number(candEffP.wallClockSecondsCapPerSeed) - caps.wallClockSecondsCapPerSeed) > 1e-9
    ) {
      return false;
    }

    let baseTrajIds;
    let candTrajIds;
    try {
      baseTrajIds = JSON.parse(baseEffP.trajectoryRefsJson ?? '[]');
      candTrajIds = JSON.parse(candEffP.trajectoryRefsJson ?? '[]');
    } catch {
      return false;
    }
    if (!Array.isArray(baseTrajIds) || !Array.isArray(candTrajIds) || baseTrajIds.length !== requiredSeeds.length || candTrajIds.length !== requiredSeeds.length) {
      return false;
    }
    const [baseTrajDocs, candTrajDocs] = await Promise.all([
      Promise.all(baseTrajIds.map((id) => tryRead(objects, { type: 'ResearchTrajectory', id }))),
      Promise.all(candTrajIds.map((id) => tryRead(objects, { type: 'ResearchTrajectory', id }))),
    ]);
    if (baseTrajDocs.some((d) => !d) || candTrajDocs.some((d) => !d)) return false;

    const baseBySeed = new Map();
    for (const d of baseTrajDocs) {
      const tp = d.properties ?? {};
      if (tp.frozenProtocolDigest !== normProtocolDigest) return false;
      if (tp.evalSplitRef !== baseEffP.evalSplitRef) return false;
      if (!validateP4TrajectoryStopReasonAndBudget(tp, protocol).ok) return false;
      if (!validateResearchTrajectoryCostAccountingJson(tp.costAccountingJson, tp.netReturnBps).ok) return false;
      baseBySeed.set(tp.seed, tp);
    }
    const candBySeed = new Map();
    for (const d of candTrajDocs) {
      const tp = d.properties ?? {};
      if (tp.frozenProtocolDigest !== normProtocolDigest) return false;
      if (tp.evalSplitRef !== candEffP.evalSplitRef) return false;
      if (!validateP4TrajectoryStopReasonAndBudget(tp, protocol).ok) return false;
      if (!validateResearchTrajectoryCostAccountingJson(tp.costAccountingJson, tp.netReturnBps).ok) return false;
      candBySeed.set(tp.seed, tp);
    }
    if (baseBySeed.size !== requiredSeeds.length || candBySeed.size !== requiredSeeds.length) return false;
    const baseRecomp = recomputeResearchEfficiencyFromTrajectories(baseTrajDocs, protocol);
    const candRecomp = recomputeResearchEfficiencyFromTrajectories(candTrajDocs, protocol);
    if (!baseRecomp.ok || !candRecomp.ok) return false;
    if (
      Number(baseEffP.totalTrialsExecuted) !== baseRecomp.metrics.totalTrialsExecuted
      || Number(baseEffP.cumulativeTrialsDenominator) !== baseRecomp.metrics.cumulativeTrialsDenominator
      || Number(candEffP.totalTrialsExecuted) !== candRecomp.metrics.totalTrialsExecuted
      || Number(candEffP.cumulativeTrialsDenominator) !== candRecomp.metrics.cumulativeTrialsDenominator
    ) {
      return false;
    }
    for (const reqSeed of requiredSeeds) {
      const btp = baseBySeed.get(reqSeed);
      const ctp = candBySeed.get(reqSeed);
      if (!btp || !ctp) return false;
      if (
        Number(btp.maxCandidates) !== Number(ctp.maxCandidates)
        || Number(btp.trialsPlanned) !== Number(ctp.trialsPlanned)
        || Number(btp.cpuSecondsCap) !== Number(ctp.cpuSecondsCap)
        || Number(btp.wallClockSecondsCap) !== Number(ctp.wallClockSecondsCap)
        || btp.datasetSourceDigest !== ctp.datasetSourceDigest
        || btp.evalSplitRef !== ctp.evalSplitRef
        || btp.evalLabelRangeFrom !== ctp.evalLabelRangeFrom
        || btp.evalLabelRangeTo !== ctp.evalLabelRangeTo
      ) {
        return false;
      }
    }

    // P1-2: Semantic validation of overlapAuditJson (for adopt, rejects empty {} or contradictory audit claims!)
    const auditSchemaVerdict = validateP4OverlapAuditJson(overlapAuditJson, {
      verdict,
      expectedDatasetSourceDigest: candEffP.datasetSourceDigest,
      expectedPurgeHours: Number(candEffP.evalPurgeHours),
    });
    if (!auditSchemaVerdict.ok) return false;

    // For verdict === 'adopt', enforce ALL strict independence, completeness, anti-overlap, anti-future-knowledge & restored threshold gates!
    if (verdict === 'adopt') {
      // Reject incomplete or failed candidate/baseline samples on adopt!
      const forbiddenAdoptStops = new Set(caps.stopReasonCompletenessContract.adoptForbidsStopReasons);
      if (Number(baseEffP.incompleteOrFailedSeedCount ?? 0) !== 0 || Number(candEffP.incompleteOrFailedSeedCount ?? 0) !== 0) {
        return false;
      }
      for (const td of [...baseTrajDocs, ...candTrajDocs]) {
        const tp = td.properties ?? {};
        if (forbiddenAdoptStops.has(tp.stopReason) || Number(tp.trialsExecuted ?? 0) < 1) {
          return false;
        }
      }
      const candTotalValid = candTrajDocs.reduce((acc, td) => acc + Number(td.properties?.validCount ?? 0), 0);
      if (candTotalValid < 1) return false;

      // P0-3: Candidate MUST be created & known before the unseen evaluation window opened!
      const evalStartMs = Date.parse(candEffP.evalCoverageFrom ?? '');
      if (!Number.isFinite(evalStartMs) || candCreatedMs > evalStartMs || candKnownMs > evalStartMs) {
        return false;
      }

      const baseLineage = validateFeedbackLineageJson(bvp.feedbackLineageJson, { requireCompleteForAdoption: false });
      const candLineage = validateFeedbackLineageJson(cvp.feedbackLineageJson, { requireCompleteForAdoption: true });
      const candDirRefs = validateAddressedDirectiveRefsJson(cvp.addressedDirectiveRefsJson);
      if (!baseLineage.ok || !candLineage.ok || !candDirRefs.ok) return false;
      // P0-2 defense-in-depth: an adopted candidate over an existing baseline can NEVER claim isBaselineZeroPriorFeedback!
      if (candLineage.value.isBaselineZeroPriorFeedback === true) return false;

      const studyById = new Map(allStudies.map((s) => [s.ref?.id ?? s.properties?.studyId, s]));
      const factoryRunById = new Map(allFactoryRuns.map((r) => [r.ref?.id ?? r.properties?.factoryRunId, r]));
      const evalReportById = new Map(unmarkedEvals.map((e) => [e.ref?.id ?? e.properties?.reportId, e]));
      const splitById = new Map(unmarkedSplits.map((sp) => [sp.ref?.id ?? sp.properties?.splitId, sp]));
      const directiveById = new Map(unmarkedDirs.map((d) => [d.ref?.id ?? d.properties?.directiveId, d]));

      const overlapVerdict = evaluateP4OverlapAndCausality({
        candidateLineage: candLineage.value,
        candidateAddressedDirectiveRefs: candDirRefs.refs,
        candidateCreatedAt: cvp.createdAt,
        candidateKnownAt: cvp.knownAt,
        evalCoverageFrom: candEffP.evalCoverageFrom,
        evalCoverageTo: candEffP.evalCoverageTo,
        evalLabelHorizonHours: candEffP.evalLabelHorizonHours,
        evalPurgeHours: candEffP.evalPurgeHours,
        datasetSourceDigest: candEffP.datasetSourceDigest,
        datasetFamily: cleanDatasetFamily,
        decidedAt: normDecidedAt,
        studyById,
        factoryRunById,
        evalReportById,
        splitById,
        directiveById,
        allFactoryRuns,
        allEvalReports: unmarkedEvals,
        allTrajectories,
        allEfficiencies,
        currentTrajectoryIds: new Set([...baseTrajIds, ...candTrajIds]),
        currentEfficiencyIds: new Set([baselineEfficiency.id, candidateEfficiency.id]),
        dynamicProtectedWindows: boundaryRes.windows,
      });
      if (!overlapVerdict.ok) return false;

      const thresholdVerdict = evaluateP4AdoptionThresholds(baseEffP, candEffP, P4_ADOPTION_THRESHOLDS, protocol);
      if (!thresholdVerdict.ok) return false;
    }

    return true;
  },
  };
  for (const fn of Object.values(guardHandlers)) {
    if (typeof fn === 'function') fn.scenarioEvaluation = true;
  }
  return guardHandlers;
}
