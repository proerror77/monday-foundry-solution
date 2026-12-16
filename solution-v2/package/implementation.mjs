// The code Monday V2 runs inside MDN Foundry:
// - P2: resource catalogue projections and idempotent RelateProviderResources
// - P3: governance-only guards, read-only inspection functions, and edit handlers (§6.5, §7.3, §8.2, §11)
//
// Architectural boundary: zero handler executes trades, mutates live risk limits, deploys live strategy code,
// signs credentials, reads holdout rows, or directly pauses/resumes live trading.
//
// Loaded by the engine from its exact bytes, so this file imports nothing.

const CATALOGUE_TYPES = [
  'CloudProvider', 'CloudAccount', 'CloudScope', 'CloudRegion', 'InfrastructureResource', 'ComputePool',
  'ComputeInstance', 'StorageResource', 'ResourceQuota', 'CredentialBinding', 'ProviderAdapterBinding', 'ResourceCapability',
];

const DOMAIN_SOURCE_TYPES = [
  'Experiment', 'ExperimentRun', 'ResearchArtifact', 'BacktestReport', 'Evidence', 'Finding', 'ResearchEvaluation',
  'DataSource', 'Dataset', 'DatasetVersion', 'DataQualityReport', 'DataUsagePolicy', 'ValidationSplit', 'DataExposureRecord',
  'Strategy', 'StrategyVersion', 'TrialDeployment', 'PerformanceObservation', 'TrialReport',
  'Portfolio', 'TradingAccount', 'Position', 'Balance', 'PortfolioSnapshot', 'CapitalAllocation',
  'RiskPolicy', 'RiskLimit', 'RiskObservation', 'StressTestReport',
  'ExecutionVenue', 'Instrument', 'TradingRuntime', 'Order', 'Fill', 'TradingPerformanceSnapshot', 'ExecutionHealthObservation',
  'PaperSession', 'SearcherStrategy', 'TradingOpportunity', 'TradingRoute', 'OpportunityLeg',
  'MarketState', 'OrderBookSnapshot', 'ExecutionCostEstimate', 'OpportunitySimulation', 'OpportunityOutcome',
  'Asset', 'BlockchainNetwork', 'AssetRepresentation', 'ProtocolDeployment', 'Market', 'MarketObservation',
  'SearchRun', 'OpportunityCandidate', 'StrategyRunMetrics',
  'ResourceHealthObservation',
];

const DOMAIN_SOURCE_DOMAINS_SET = new Set(['Research', 'Data', 'Strategy', 'Portfolio', 'Risk', 'Trading', 'Infrastructure']);
const DOMAIN_ACL_PROBE_TYPE = { Infrastructure: 'ResourceHealthObservation' };
const SOURCE_MIRROR_KEY_RE = /^(?:src|sync|duckdb|mirror):/i;
const DAY_MS = 86_400_000;
const MAX_WINDOW_DAYS = 366;
const DAY_RE = /^\d{4}-\d{2}-\d{2}$/;
const HOLDOUT_PURPOSE_RE = /^(?:holdout_scored|sealed_holdout|holdout)$/i;
const ZERO_FIT_EVIDENCE_KIND_RE = /^(?:zero[_-]?fit(?:[_-][a-z0-9_-]+)?|pre[_-]?compute[_-]?baseline|baseline[_-]?precheck)$/i;
const ZERO_FIT_REPORT_METHOD_RE = /(?:zero[_-]?fit|pre[_-]?compute[_-]?baseline|baseline[_-]?precheck)/i;

function assertGovernanceWritableKey(type, id) {
  if (typeof id === 'string' && SOURCE_MIRROR_KEY_RE.test(id)) {
    throw new Error(`Single-writer violation: ${type} key "${id}" is in a read-only source-mirror namespace and cannot be written by a Governance Action`);
  }
}

function parseJsonObject(value) {
  if (typeof value !== 'string') return undefined;
  const trimmed = value.trim();
  if (!trimmed.startsWith('{')) return undefined;
  try {
    const parsed = JSON.parse(trimmed);
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : undefined;
  } catch {
    return undefined;
  }
}

function parseDateBoundary(value, isEnd) {
  if (typeof value !== 'string' || !value.trim()) return undefined;
  const trimmed = value.trim();
  if (DAY_RE.test(trimmed)) {
    const ms = Date.parse(`${trimmed}T00:00:00.000Z`);
    if (!Number.isFinite(ms) || new Date(ms).toISOString().slice(0, 10) !== trimmed) return undefined;
    const iso = `${trimmed}T${isEnd ? '23:59:59.999Z' : '00:00:00.000Z'}`;
    return { iso, day: trimmed, ms: Date.parse(iso) };
  }
  const ms = Date.parse(trimmed);
  if (!Number.isFinite(ms)) return undefined;
  const iso = new Date(ms).toISOString();
  return { iso, day: iso.slice(0, 10), ms };
}

export function daysBetween(firstDay, lastDay, maxDays = MAX_WINDOW_DAYS) {
  const first = Date.parse(`${firstDay}T00:00:00.000Z`), last = Date.parse(`${lastDay}T00:00:00.000Z`);
  const real = (value, at) => Number.isFinite(at) && new Date(at).toISOString().slice(0, 10) === value;
  if (!real(firstDay, first) || !real(lastDay, last) || last < first) return undefined;
  const count = Math.round((last - first) / DAY_MS) + 1;
  if (count > maxDays) return undefined;
  return Array.from({ length: count }, (_, n) => new Date(first + n * DAY_MS).toISOString().slice(0, 10));
}

function parseWindow(rangeFrom, rangeTo, { maxDays = MAX_WINDOW_DAYS } = {}) {
  const from = parseDateBoundary(rangeFrom, false);
  const to = parseDateBoundary(rangeTo, true);
  if (!from || !to || from.ms > to.ms) return undefined;
  const days = daysBetween(from.day, to.day, maxDays);
  return { from, to, days };
}

function collapseDaysToIntervals(days) {
  if (!days.length) return [];
  const intervals = [];
  let start = days[0], prev = days[0];
  for (let i = 1; i < days.length; i += 1) {
    const cur = days[i];
    const nextExpected = new Date(Date.parse(`${prev}T00:00:00.000Z`) + DAY_MS).toISOString().slice(0, 10);
    if (cur === nextExpected) {
      prev = cur;
    } else {
      intervals.push({ rangeFrom: `${start}T00:00:00.000Z`, rangeTo: `${prev}T23:59:59.999Z` });
      start = cur;
      prev = cur;
    }
  }
  intervals.push({ rangeFrom: `${start}T00:00:00.000Z`, rangeTo: `${prev}T23:59:59.999Z` });
  return intervals;
}

const utcDay = value => (typeof value === 'string' && Number.isFinite(Date.parse(value)) ? new Date(value).toISOString().slice(0, 10) : '');

function splitHoldoutInfo(split) {
  const p = split.properties ?? {};
  const fromDay = utcDay(p.rangeFrom);
  const toDay = utcDay(p.rangeTo);
  const ruleObj = parseJsonObject(p.rule);
  if (p.role !== 'holdout') {
    return { isHoldout: false, active: false, scored: false, withdrawn: false, state: 'non_holdout', studyRef: null, datasetRef: null, exactDays: null, fromDay, toDay, ruleObj };
  }
  if (ruleObj?.v1Type === 'MarketMonth') {
    const reserved = Array.isArray(ruleObj.reservedDays) ? ruleObj.reservedDays : [];
    const exactDays = reserved.map(r => `${ruleObj.month}-${String(r.day).padStart(2, '0')}`);
    const datasetRef = ruleObj.marketId ? `v1:market:${ruleObj.marketId}` : null;
    const studyRef = reserved[0]?.study ?? null;
    return {
      isHoldout: true, active: exactDays.length > 0, scored: false, withdrawn: exactDays.length === 0,
      state: exactDays.length > 0 ? 'active' : 'empty_month', studyRef, datasetRef, exactDays, fromDay, toDay, ruleObj,
    };
  }
  if (ruleObj?.v1Type === 'HoldoutClaim') {
    const v1State = ruleObj.v1State ?? 'accepted';
    const datasetRef = ruleObj.datasetRef ?? (ruleObj.marketId ? `v1:market:${ruleObj.marketId}` : null);
    const studyRef = ruleObj.studyId ?? null;
    return {
      isHoldout: true, active: v1State === 'accepted', scored: v1State === 'scored', withdrawn: v1State === 'withdrawn',
      state: v1State, studyRef, datasetRef, exactDays: null, fromDay, toDay, ruleObj,
    };
  }
  if (ruleObj?.kind === 'holdout_claim') {
    const state = ruleObj.state ?? (p.frozen ? 'active' : 'withdrawn');
    return {
      isHoldout: true, active: Boolean(p.frozen) && state === 'active', scored: state === 'scored', withdrawn: state === 'withdrawn' || !p.frozen,
      state, studyRef: ruleObj.studyRef ?? null, datasetRef: ruleObj.datasetRef ?? null, exactDays: null, fromDay, toDay, ruleObj,
    };
  }
  const frozen = Boolean(p.frozen);
  return {
    isHoldout: true, active: frozen, scored: false, withdrawn: !frozen,
    state: frozen ? 'active' : 'released', studyRef: ruleObj?.studyRef ?? null, datasetRef: ruleObj?.datasetRef ?? null, exactDays: null, fromDay, toDay, ruleObj,
  };
}

function exposureRecordInfo(exp) {
  const p = exp.properties ?? {};
  const fromDay = utcDay(p.rangeFrom);
  const toDay = utcDay(p.rangeTo);
  const purposeObj = parseJsonObject(p.purpose);
  if (purposeObj?.v1Type === 'MarketMonth') {
    const exposed = Array.isArray(purposeObj.exposedDays) ? purposeObj.exposedDays : [];
    const exactDays = exposed.map(d => `${purposeObj.month}-${String(d).padStart(2, '0')}`);
    const datasetRef = purposeObj.marketId ? `v1:market:${purposeObj.marketId}` : null;
    return { studyRef: p.studyRef ?? null, datasetRef, exactDays, fromDay, toDay, purposeObj };
  }
  const datasetRef = purposeObj?.datasetRef ?? (purposeObj?.marketId ? `v1:market:${purposeObj.marketId}` : null);
  return { studyRef: p.studyRef ?? null, datasetRef, exactDays: null, fromDay, toDay, purposeObj };
}

function matchesDatasetRef(candidate, datasetId) {
  if (!candidate || !datasetId) return false;
  if (candidate === datasetId) return true;
  if (datasetId.startsWith('v1:market:') && candidate === datasetId.slice('v1:market:'.length)) return true;
  if (candidate.startsWith('v1:market:') && datasetId === candidate.slice('v1:market:'.length)) return true;
  return false;
}

function touchesDayRange(fromDay, toDay, exactDays, qFromDay, qToDay) {
  if (Array.isArray(exactDays)) return exactDays.some(d => d >= qFromDay && d <= qToDay);
  if (!fromDay || !toDay) return false;
  return fromDay <= qToDay && toDay >= qFromDay;
}

function coversDayRange(fromDay, toDay, exactDays, qFromDay, qToDay) {
  if (Array.isArray(exactDays)) {
    const want = daysBetween(qFromDay, qToDay);
    if (!want) return false;
    const set = new Set(exactDays);
    return want.every(d => set.has(d));
  }
  if (!fromDay || !toDay) return false;
  return fromDay <= qFromDay && toDay >= qToDay;
}

function touchedDaysIn(fromDay, toDay, exactDays, windowDays) {
  if (Array.isArray(exactDays)) {
    const set = new Set(exactDays);
    return windowDays.filter(d => set.has(d));
  }
  return windowDays.filter(d => d >= fromDay && d <= toDay);
}

async function collectDatasetHoldoutState(objects, { datasetId, datasetVersionId }) {
  const allVersions = await allOf(objects, 'DatasetVersion');
  let effectiveDatasetId = datasetId;
  if (!effectiveDatasetId && datasetVersionId) {
    const ver = allVersions.find(v => v.ref.id === datasetVersionId) ?? await safeRead(objects, { type: 'DatasetVersion', id: datasetVersionId });
    effectiveDatasetId = ver?.properties?.datasetRef;
  }
  const versionIds = new Set();
  if (datasetVersionId) versionIds.add(datasetVersionId);
  if (effectiveDatasetId) {
    for (const v of allVersions) {
      if (matchesDatasetRef(v.properties?.datasetRef, effectiveDatasetId)) versionIds.add(v.ref.id);
    }
  }
  const [allSplits, allExposures] = await Promise.all([
    allOf(objects, 'ValidationSplit'),
    allOf(objects, 'DataExposureRecord'),
  ]);
  const splits = [];
  for (const split of allSplits) {
    const info = splitHoldoutInfo(split);
    const belongs = (split.properties?.datasetVersionRef && versionIds.has(split.properties.datasetVersionRef))
      || matchesDatasetRef(info.datasetRef, effectiveDatasetId);
    if (belongs) splits.push({ split, info });
  }
  const exposures = [];
  for (const exposure of allExposures) {
    const info = exposureRecordInfo(exposure);
    const belongs = (exposure.properties?.datasetVersionRef && versionIds.has(exposure.properties.datasetVersionRef))
      || matchesDatasetRef(info.datasetRef, effectiveDatasetId);
    if (belongs) exposures.push({ exposure, info });
  }
  return { datasetId: effectiveDatasetId ?? null, versionIds, splits, exposures };
}

const V1_MIGRATION_TYPES = new Set([
  'Dataset', 'DatasetVersion', 'Study', 'Hypothesis', 'Evidence',
  'DataExposureRecord', 'ValidationSplit', 'BacktestReport', 'Finding',
]);

const V1_MIGRATION_LINK_NAV = {
  StudyUsesDataset: { from: 'Study', to: 'DatasetVersion', nav: 'datasetVersions' },
  HypothesisStudy: { from: 'Hypothesis', to: 'Study', nav: 'study' },
  EvidenceStudy: { from: 'Evidence', to: 'Study', nav: 'study' },
  ValidationSplitReferences: { from: 'ValidationSplit', to: 'DatasetVersion', nav: 'datasetVersion' },
  DataExposureRecordStudy: { from: 'DataExposureRecord', to: 'Study', nav: 'study' },
  DataExposureRecordDatasetVersion: { from: 'DataExposureRecord', to: 'DatasetVersion', nav: 'datasetVersion' },
  DataExposureRecordSplit: { from: 'DataExposureRecord', to: 'ValidationSplit', nav: 'split' },
  BacktestReportDatasetVersion: { from: 'BacktestReport', to: 'DatasetVersion', nav: 'datasetVersion' },
  FindingStudy: { from: 'Finding', to: 'Study', nav: 'study' },
  FindingHypothesis: { from: 'Finding', to: 'Hypothesis', nav: 'hypothesis' },
  FindingEvidences: { from: 'Finding', to: 'Evidence', nav: 'evidences' },
};

/** The relations held by read-only Business Domain sources, in Ontology order. */
export const DOMAIN_RELATIONS = [
  { domain: 'Research', type: 'Experiment', key: 'planVersionRef', link: 'ExperimentPlanVersion', name: 'planVersion', to: 'ResearchPlanVersion', many: false },
  { domain: 'Research', type: 'Experiment', key: 'datasetVersionRefs', link: 'ExperimentUsesDataset', name: 'datasetVersions', to: 'DatasetVersion', many: true },
  { domain: 'Research', type: 'ExperimentRun', key: 'experimentRef', link: 'ExperimentRunExperiment', name: 'experiment', to: 'Experiment', many: false },
  { domain: 'Research', type: 'ExperimentRun', key: 'computeJobRef', link: 'ExperimentRunComputeJob', name: 'computeJob', to: 'ComputeJob', many: false },
  { domain: 'Research', type: 'ExperimentRun', key: 'environmentRef', link: 'ExperimentRunEnvironment', name: 'environment', to: 'ResearchEnvironmentInstance', many: false },
  { domain: 'Research', type: 'ExperimentRun', key: 'receiptRef', link: 'ExperimentRunReceipt', name: 'receipt', to: 'ExecutionReceipt', many: false },
  { domain: 'Research', type: 'ResearchArtifact', key: 'runRef', link: 'ResearchArtifactRun', name: 'run', to: 'ExperimentRun', many: false },
  { domain: 'Research', type: 'BacktestReport', key: 'artifactRefs', link: 'BacktestReportArtifacts', name: 'artifacts', to: 'ResearchArtifact', many: true },
  { domain: 'Research', type: 'BacktestReport', key: 'datasetVersionRef', link: 'BacktestReportDatasetVersion', name: 'datasetVersion', to: 'DatasetVersion', many: false },
  { domain: 'Research', type: 'Evidence', key: 'studyRef', link: 'EvidenceStudy', name: 'study', to: 'Study', many: false },
  { domain: 'Research', type: 'Evidence', key: 'receiptRef', link: 'EvidenceReceipt', name: 'receipt', to: 'ExecutionReceipt', many: false },
  { domain: 'Research', type: 'Evidence', key: 'reportRef', link: 'EvidenceReport', name: 'report', to: 'BacktestReport', many: false },
  { domain: 'Research', type: 'Finding', key: 'studyRef', link: 'FindingStudy', name: 'study', to: 'Study', many: false },
  { domain: 'Research', type: 'Finding', key: 'hypothesisRef', link: 'FindingHypothesis', name: 'hypothesis', to: 'Hypothesis', many: false },
  { domain: 'Research', type: 'Finding', key: 'evidenceRefs', link: 'FindingEvidences', name: 'evidences', to: 'Evidence', many: true },
  { domain: 'Research', type: 'ResearchEvaluation', key: 'reportRef', link: 'ResearchEvaluationReport', name: 'report', to: 'BacktestReport', many: false },
  { domain: 'Research', type: 'ResearchEvaluation', key: 'studyRef', link: 'ResearchEvaluationStudy', name: 'study', to: 'Study', many: false },
  { domain: 'Research', type: 'ResearchEvaluation', key: 'evidenceRefs', link: 'ResearchEvaluationEvidences', name: 'evidences', to: 'Evidence', many: true },
  { domain: 'Strategy', type: 'StrategyVersion', key: 'strategyRef', link: 'StrategyVersionStrategy', name: 'strategy', to: 'Strategy', many: false },
  { domain: 'Strategy', type: 'StrategyVersion', key: 'proposalRef', link: 'StrategyVersionProposal', name: 'proposal', to: 'StrategyProposal', many: false },
  { domain: 'Strategy', type: 'StrategyVersion', key: 'evidenceRefs', link: 'StrategyVersionEvidences', name: 'evidences', to: 'Evidence', many: true },
  { domain: 'Strategy', type: 'TrialDeployment', key: 'versionRef', link: 'TrialDeploymentVersion', name: 'version', to: 'StrategyVersion', many: false },
  { domain: 'Strategy', type: 'TrialDeployment', key: 'validationRef', link: 'TrialDeploymentValidation', name: 'validation', to: 'StrategyValidation', many: false },
  { domain: 'Strategy', type: 'TrialDeployment', key: 'receiptRef', link: 'TrialDeploymentReceipt', name: 'receipt', to: 'ExecutionReceipt', many: false },
  { domain: 'Strategy', type: 'TrialReport', key: 'trialRef', link: 'TrialReportTrial', name: 'trial', to: 'TrialDeployment', many: false },
  { domain: 'Strategy', type: 'TrialReport', key: 'evidenceRefs', link: 'TrialReportEvidences', name: 'evidences', to: 'Evidence', many: true },
  { domain: 'Portfolio', type: 'TradingAccount', key: 'venueRef', link: 'TradingAccountVenue', name: 'venue', to: 'ExecutionVenue', many: false },
  { domain: 'Portfolio', type: 'TradingAccount', key: 'environmentRef', link: 'TradingAccountEnvironment', name: 'environment', to: 'DeploymentEnvironment', many: false },
  { domain: 'Portfolio', type: 'Position', key: 'accountRef', link: 'PositionAccount', name: 'account', to: 'TradingAccount', many: false },
  { domain: 'Portfolio', type: 'Position', key: 'instrumentRef', link: 'PositionInstrument', name: 'instrument', to: 'Instrument', many: false },
  { domain: 'Portfolio', type: 'Balance', key: 'accountRef', link: 'BalanceAccount', name: 'account', to: 'TradingAccount', many: false },
  { domain: 'Portfolio', type: 'CapitalAllocation', key: 'portfolioRef', link: 'CapitalAllocationPortfolio', name: 'portfolio', to: 'Portfolio', many: false },
  { domain: 'Portfolio', type: 'CapitalAllocation', key: 'environmentRef', link: 'CapitalAllocationEnvironment', name: 'environment', to: 'DeploymentEnvironment', many: false },
  { domain: 'Risk', type: 'RiskLimit', key: 'policyRef', link: 'RiskLimitPolicy', name: 'policy', to: 'RiskPolicy', many: false },
  { domain: 'Risk', type: 'StressTestReport', key: 'assessmentRef', link: 'StressTestReportAssessment', name: 'assessment', to: 'RiskAssessment', many: false },
  { domain: 'Risk', type: 'StressTestReport', key: 'evidenceRefs', link: 'StressTestReportEvidences', name: 'evidences', to: 'Evidence', many: true },
  { domain: 'Trading', type: 'TradingRuntime', key: 'serviceDeploymentRef', link: 'TradingRuntimeServiceDeployment', name: 'serviceDeployment', to: 'ServiceDeployment', many: false },
  { domain: 'Trading', type: 'TradingRuntime', key: 'endpointRef', link: 'TradingRuntimeEndpoint', name: 'endpoint', to: 'ServiceEndpoint', many: false },
  { domain: 'Trading', type: 'TradingRuntime', key: 'capabilityRefs', link: 'TradingRuntimeCapabilities', name: 'capabilities', to: 'ResourceCapability', many: true },
  { domain: 'Trading', type: 'ExecutionVenue', key: 'capabilityRefs', link: 'ExecutionVenueCapabilities', name: 'capabilities', to: 'ResourceCapability', many: true },
  { domain: 'Trading', type: 'Instrument', key: 'venueRef', link: 'InstrumentVenue', name: 'venue', to: 'ExecutionVenue', many: false },
  { domain: 'Trading', type: 'Fill', key: 'orderRef', link: 'FillOrder', name: 'order', to: 'Order', many: false },
  { domain: 'Trading', type: 'SearcherStrategy', key: 'sessionRef', link: 'SearcherStrategySession', name: 'session', to: 'PaperSession', many: false },
  { domain: 'Trading', type: 'TradingOpportunity', key: 'searcherRef', link: 'TradingOpportunitySearcher', name: 'searcher', to: 'SearcherStrategy', many: false },
  { domain: 'Trading', type: 'TradingRoute', key: 'opportunityRef', link: 'TradingRouteOpportunity', name: 'opportunity', to: 'TradingOpportunity', many: false },
  { domain: 'Trading', type: 'OpportunityLeg', key: 'routeRef', link: 'OpportunityLegRoute', name: 'route', to: 'TradingRoute', many: false },
  { domain: 'Trading', type: 'MarketState', key: 'legRef', link: 'MarketStateLeg', name: 'leg', to: 'OpportunityLeg', many: false },
  { domain: 'Trading', type: 'OrderBookSnapshot', key: 'marketStateRef', link: 'OrderBookSnapshotMarketState', name: 'marketState', to: 'MarketState', many: false },
  { domain: 'Trading', type: 'ExecutionCostEstimate', key: 'opportunityRef', link: 'ExecutionCostEstimateOpportunity', name: 'opportunity', to: 'TradingOpportunity', many: false },
  { domain: 'Trading', type: 'OpportunitySimulation', key: 'routeRef', link: 'OpportunitySimulationRoute', name: 'route', to: 'TradingRoute', many: false },
  { domain: 'Trading', type: 'OpportunityOutcome', key: 'simulationRef', link: 'OpportunityOutcomeSimulation', name: 'simulation', to: 'OpportunitySimulation', many: false },
  { domain: 'Trading', type: 'AssetRepresentation', key: 'assetRef', link: 'AssetRepresentationAsset', name: 'asset', to: 'Asset', many: false },
  { domain: 'Trading', type: 'AssetRepresentation', key: 'networkRef', link: 'AssetRepresentationNetwork', name: 'network', to: 'BlockchainNetwork', many: false },
  { domain: 'Trading', type: 'ProtocolDeployment', key: 'networkRef', link: 'ProtocolDeploymentNetwork', name: 'network', to: 'BlockchainNetwork', many: false },
  { domain: 'Trading', type: 'Market', key: 'venueRef', link: 'MarketVenue', name: 'venue', to: 'ExecutionVenue', many: false },
  { domain: 'Trading', type: 'Market', key: 'instrumentRef', link: 'MarketInstrument', name: 'instrument', to: 'Instrument', many: false },
  { domain: 'Trading', type: 'Market', key: 'deploymentRef', link: 'MarketDeployment', name: 'deployment', to: 'ProtocolDeployment', many: false },
  { domain: 'Trading', type: 'Market', key: 'baseRef', link: 'MarketBase', name: 'base', to: 'AssetRepresentation', many: false },
  { domain: 'Trading', type: 'Market', key: 'quoteRef', link: 'MarketQuote', name: 'quote', to: 'AssetRepresentation', many: false },
  { domain: 'Trading', type: 'OpportunityCandidate', key: 'runRef', link: 'OpportunityCandidateRun', name: 'run', to: 'SearchRun', many: false },
  { domain: 'Trading', type: 'OpportunityCandidate', key: 'firstObservationRef', link: 'OpportunityCandidateFirstObservation', name: 'firstObservation', to: 'MarketObservation', many: false },
  { domain: 'Trading', type: 'OpportunityCandidate', key: 'secondObservationRef', link: 'OpportunityCandidateSecondObservation', name: 'secondObservation', to: 'MarketObservation', many: false },
  { domain: 'Trading', type: 'StrategyRunMetrics', key: 'runRef', link: 'StrategyRunMetricsRun', name: 'run', to: 'SearchRun', many: false },
  { domain: 'Data', type: 'Dataset', key: 'dataSourceRef', link: 'DataSourceProvides', name: 'dataSource', to: 'DataSource', many: false },
  { domain: 'Data', type: 'DataQualityReport', key: 'datasetVersionRef', link: 'DatasetVersionAssessedBy', name: 'datasetVersion', to: 'DatasetVersion', many: false },
  { domain: 'Data', type: 'DataUsagePolicy', key: 'datasetRefs', link: 'DataUsagePolicyDatasets', name: 'datasets', to: 'Dataset', many: true },
  { domain: 'Data', type: 'ValidationSplit', key: 'datasetVersionRef', link: 'ValidationSplitReferences', name: 'datasetVersion', to: 'DatasetVersion', many: false },
  { domain: 'Data', type: 'DataExposureRecord', key: 'studyRef', link: 'DataExposureRecordStudy', name: 'study', to: 'Study', many: false },
  { domain: 'Data', type: 'DataExposureRecord', key: 'experimentRef', link: 'DataExposureRecordExperiment', name: 'experiment', to: 'Experiment', many: false },
  { domain: 'Data', type: 'DataExposureRecord', key: 'datasetVersionRef', link: 'DataExposureRecordDatasetVersion', name: 'datasetVersion', to: 'DatasetVersion', many: false },
  { domain: 'Data', type: 'DataExposureRecord', key: 'splitRef', link: 'DataExposureRecordSplit', name: 'split', to: 'ValidationSplit', many: false },
];

/** The relations the resource catalogue holds: every key of a type it feeds, in Ontology order. */
export const RELATIONS = [
  { type: 'CloudAccount', key: 'providerRef', link: 'CloudProviderHasAccounts', name: 'provider', to: 'CloudProvider', many: false },
  { type: 'CloudScope', key: 'accountRef', link: 'CloudAccountContainsScopes', name: 'account', to: 'CloudAccount', many: false },
  { type: 'CloudScope', key: 'parentScopeRef', link: 'CloudScopeContainsScopes', name: 'parentScope', to: 'CloudScope', many: false },
  { type: 'CloudRegion', key: 'providerRef', link: 'CloudRegionProvider', name: 'provider', to: 'CloudProvider', many: false },
  { type: 'InfrastructureResource', key: 'providerRef', link: 'InfrastructureResourceProvider', name: 'provider', to: 'CloudProvider', many: false },
  { type: 'InfrastructureResource', key: 'scopeRef', link: 'CloudScopeOwnsResources', name: 'scope', to: 'CloudScope', many: false },
  { type: 'InfrastructureResource', key: 'regionRef', link: 'InfrastructureResourceLocatedIn', name: 'region', to: 'CloudRegion', many: false },
  { type: 'InfrastructureResource', key: 'capabilityRefs', link: 'InfrastructureResourceExposesCapabilities', name: 'capabilities', to: 'ResourceCapability', many: true },
  { type: 'ComputePool', key: 'scopeRef', link: 'ComputePoolScope', name: 'scope', to: 'CloudScope', many: false },
  { type: 'ComputePool', key: 'capabilityRefs', link: 'ComputePoolCapabilities', name: 'capabilities', to: 'ResourceCapability', many: true },
  { type: 'StorageResource', key: 'scopeRef', link: 'StorageResourceScope', name: 'scope', to: 'CloudScope', many: false },
  { type: 'StorageResource', key: 'regionRef', link: 'StorageResourceRegion', name: 'region', to: 'CloudRegion', many: false },
  { type: 'StorageResource', key: 'accessBindingRef', link: 'StorageResourceAccessBinding', name: 'accessBinding', to: 'CredentialBinding', many: false },
  { type: 'ResourceCapability', key: 'providerAdapterRef', link: 'ResourceCapabilityImplementedBy', name: 'providerAdapter', to: 'ProviderAdapterBinding', many: false },
  { type: 'ProviderAdapterBinding', key: 'providerRef', link: 'ProviderAdapterBindingProvider', name: 'provider', to: 'CloudProvider', many: false },
  { type: 'ProviderAdapterBinding', key: 'credentialBindingRefs', link: 'ProviderAdapterBindingAuthorizedBy', name: 'credentialBindings', to: 'CredentialBinding', many: true },
  { type: 'CredentialBinding', key: 'providerScopeRef', link: 'CredentialBindingProviderScope', name: 'providerScope', to: 'CloudScope', many: false },
  { type: 'ResourceQuota', key: 'scopeRef', link: 'ResourceQuotaScope', name: 'scope', to: 'CloudScope', many: false },
];

const SHA256_RE = /^[a-f0-9]{64}$/;
const ACTIVE_LEASE_STATES = new Set(['Requested', 'Authorized', 'BudgetReserved', 'Allocating', 'Allocated', 'Releasing']);

const isSha256 = value => typeof value === 'string' && SHA256_RE.test(value);
const isUnexpired = iso => typeof iso === 'string' && Number.isFinite(Date.parse(iso)) && Date.parse(iso) > Date.now();
const actorOf = context => context?.principal?.actorOwner ?? context?.principal?.owner ?? '';
const clean = props => Object.fromEntries(Object.entries(props).filter(([, value]) => value !== undefined));

function sameValue(a, b) {
  if (Object.is(a, b)) return true;
  if (typeof a !== typeof b || a === null || b === null) return false;
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
    return a.every((item, i) => sameValue(item, b[i]));
  }
  if (typeof a === 'object') {
    const ka = Object.keys(a).filter(k => a[k] !== undefined).sort();
    const kb = Object.keys(b).filter(k => b[k] !== undefined).sort();
    if (ka.length !== kb.length || ka.some((k, i) => k !== kb[i])) return false;
    return ka.every(k => sameValue(a[k], b[k]));
  }
  return false;
}

/**
 * The link changes needed so one object's relation matches its key property, linking only targets that exist.
 * Unlinks stale edges first so single-cardinality replacements never collide, and creates no duplicates.
 */
export function plan(object, relation, current, targets) {
  const raw = object?.properties?.[relation.key];
  const declared = relation.many
    ? (Array.isArray(raw) ? raw : [])
    : (typeof raw === 'string' && raw ? [raw] : []);
  const wanted = new Set();
  for (const id of declared) if (typeof id === 'string' && id && targets.has(id)) wanted.add(id);
  const existing = new Set(current);
  const unlink = [];
  for (const id of existing) if (!wanted.has(id)) unlink.push({ type: relation.link, from: object.ref, to: { type: relation.to, id } });
  const link = [];
  for (const id of wanted) if (!existing.has(id)) link.push({ type: relation.link, from: object.ref, to: { type: relation.to, id } });
  return { unlink, link };
}

async function allOf(graph, type, opts = {}) {
  const items = [];
  for (let cursor; ;) {
    const page = await graph.query({
      type,
      ...(opts.where ? { where: opts.where } : {}),
      ...(opts.filter ? { filter: opts.filter } : {}),
      limit: 100,
      cursor,
    });
    items.push(...page.items);
    if (!(cursor = page.cursor)) return items;
  }
}

/**
 * Fetches ONLY unmarked (`markings` containing neither `SEALED_HOLDOUT` nor `FOLD_VALIDATION`)
 * active LearningDirectives via SQL-pushed `where` + `filter` so Foundry's Mandatory Access Control
 * (no-write-down taint check in `writeRow`) never reads sealed rows or taints unmarked actions
 * (`SubmitResearchPlan`, `ApproveResearchPlan`) when invoked by cleared principals (`operator`).
 */
async function unmarkedActiveDirectives(graph) {
  const rows = await allOf(graph, 'LearningDirective', {
    where: { status: 'active' },
    filter: {
      op: 'all',
      predicates: [
        { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'SEALED_HOLDOUT' } },
        { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'FOLD_VALIDATION' } },
      ],
    },
  });
  return rows.filter(d =>
    d.properties?.status === 'active'
    && (!Array.isArray(d.properties?.markings) || d.properties.markings.length === 0));
}

async function safeRead(objects, ref) {
  try { return await objects.read(ref); } catch { return undefined; }
}

async function safeLink(graph, edge) {
  if (await safeRead(graph, edge.to)) await graph.link(edge);
}

async function replaceLink(graph, linkType, navName, from, to) {
  const current = await graph.follow(from, navName);
  let present = false;
  for (const item of current) {
    if (to && item.ref.type === to.type && item.ref.id === to.id) {
      present = true;
    } else {
      await graph.unlink({ type: linkType, from, to: item.ref });
    }
  }
  if (to && !present) await graph.link({ type: linkType, from, to });
}

async function clearLink(graph, linkType, navName, from) {
  await replaceLink(graph, linkType, navName, from, undefined);
}

async function linkIdList(graph, linkType, from, targetType, ids) {
  if (!Array.isArray(ids) || !ids.length) return;
  for (const id of [...new Set(ids)]) {
    await safeLink(graph, { type: linkType, from, to: { type: targetType, id } });
  }
}

const DEPLOYMENT_FORBIDDEN_PREFIXES = ['colab', 'gcp', 'governance'];
const RECONCILIATION_RECEIPT_RULES = {
  Active: {
    statuses: ['activated', 'active'],
    operations: ['ActivateStrategy', 'ReconcileDeployment', 'ReconcileStrategyDeployment'],
    forbiddenPrefixes: DEPLOYMENT_FORBIDDEN_PREFIXES,
  },
  Suspended: {
    statuses: ['suspended', 'paused'],
    operations: ['SuspendStrategy', 'PauseStrategy', 'ReconcileDeployment', 'ReconcileStrategyDeployment'],
    forbiddenPrefixes: DEPLOYMENT_FORBIDDEN_PREFIXES,
  },
  Retired: {
    statuses: ['retired', 'stopped', 'canceled'],
    operations: ['RetireStrategy', 'CancelStrategy', 'StopStrategy', 'ReconcileDeployment', 'ReconcileStrategyDeployment'],
    forbiddenPrefixes: DEPLOYMENT_FORBIDDEN_PREFIXES,
  },
};
const READY_RECEIPT_RULE = {
  statuses: ['ready'],
  operations: ['PrepareResearchEnvironment', 'VerifyResearchEnvironment'],
  forbiddenPrefixes: ['governance'],
};
const CANCEL_RECEIPT_RULE = {
  statuses: ['retired', 'stopped', 'canceled'],
  operations: ['CancelStrategy', 'RetireStrategy', 'StopStrategy'],
  forbiddenPrefixes: DEPLOYMENT_FORBIDDEN_PREFIXES,
};
const RESERVED_GOV_OP_RE = /^governance:/i;
const RESERVED_GOV_RECEIPT_ID_RE = /^(?:rcpt:(?:gov|resume|request):|governance:)/i;
const RESERVED_GOV_SOURCE_RE = /^foundry:governance(?:$|:)/i;

function exactIdentityMatch(value, token) {
  if (typeof value !== 'string' || typeof token !== 'string') return false;
  const v = value.trim(), t = token.trim();
  return Boolean(v && t && v === t);
}

/** Deterministic zero-import 64-bit hex fingerprint for collision-safe bounded keys. */
function shortHash64(text) {
  const s = String(text ?? '');
  let h1 = 0x811c9dc5;
  let h2 = 0x01000193;
  for (let i = 0; i < s.length; i += 1) {
    const c = s.charCodeAt(i);
    h1 ^= c;
    h1 = Math.imul(h1, 0x01000193);
    h2 ^= (c + i) & 0xff;
    h2 = Math.imul(h2, 0x85ebca6b);
  }
  return (h1 >>> 0).toString(16).padStart(8, '0') + (h2 >>> 0).toString(16).padStart(8, '0');
}

function approvalCoversAllocation(approvalProps, proposalProps, snapshotProps) {
  if (!approvalProps || !proposalProps) return false;
  const approved = approvalProps.amount;
  const allocated = proposalProps.amount;
  if (typeof approved !== 'number' || !Number.isFinite(approved)
    || typeof allocated !== 'number' || !Number.isFinite(allocated)
    || approved < allocated) return false;
  if (snapshotProps) {
    const snapRev = typeof snapshotProps.revision === 'string' ? snapshotProps.revision.trim() : '';
    const approvalRev = typeof approvalProps.portfolioRevision === 'string' ? approvalProps.portfolioRevision.trim() : '';
    if (!snapRev || approvalRev !== snapRev) return false;
  }
  return true;
}

async function deriveDirectiveMarkings(objects, { findingRefs, evidenceRefs }) {
  const derived = new Set();
  for (const findingId of Array.isArray(findingRefs) ? findingRefs : []) {
    const finding = await safeRead(objects, { type: 'Finding', id: findingId });
    if (!finding) return { ok: false, markings: [] };
    for (const m of finding.properties?.markings ?? []) {
      if (typeof m === 'string' && m) derived.add(m);
    }
  }
  for (const evidenceId of Array.isArray(evidenceRefs) ? evidenceRefs : []) {
    const ev = await safeRead(objects, { type: 'Evidence', id: evidenceId });
    if (!ev) return { ok: false, markings: [] };
    if (ev.properties?.reportRef) {
      const report = await safeRead(objects, { type: 'BacktestReport', id: ev.properties.reportRef });
      if (!report) return { ok: false, markings: [] };
      for (const m of report.properties?.markings ?? []) {
        if (typeof m === 'string' && m) derived.add(m);
      }
    }
  }
  return { ok: true, markings: [...derived].sort() };
}

async function latestLogEntry(objects, ref, actions, fallbackStates = []) {
  const logs = [];
  if (typeof objects.query === 'function') {
    for (let cursor; ;) {
      const page = await objects.query({ type: `${ref.type}StateLog`, where: { processId: ref.id }, limit: 100, cursor });
      logs.push(...page.items);
      if (!(cursor = page.cursor)) break;
    }
  } else {
    logs.push(...await objects.follow(ref, 'stateLogs'));
  }
  const matched = logs.filter(item => {
    const { action, newState } = item.properties ?? {};
    return (action && actions.includes(action)) || (!action && fallbackStates.includes(newState));
  });
  if (!matched.length) return undefined;
  matched.sort((a, b) => {
    const sa = BigInt(a.properties.sequence ?? '0'), sb = BigInt(b.properties.sequence ?? '0');
    return sa < sb ? -1 : sa > sb ? 1 : 0;
  });
  return matched.at(-1)?.properties;
}

async function latestLogActor(objects, ref, actions, fallbackStates = []) {
  const entry = await latestLogEntry(objects, ref, actions, fallbackStates);
  return entry?.actor;
}

async function latestDeploymentReset(objects, deployment) {
  return latestLogEntry(objects, deployment, ['RecordDeploymentSuspended', 'RequestResume'], ['Suspended']);
}

async function existedAt(objects, ref, knowledgeAt) {
  try {
    const prior = await objects.read(ref, { knowledgeAt });
    return Boolean(prior);
  } catch (error) {
    if (error?.status === 404 || error?.name === 'NotFound' || /not found|unavailable at the requested asOf/i.test(String(error?.message ?? ''))) {
      return false;
    }
    return true;
  }
}

async function isFreshAfterReset(objects, record, resetLog) {
  if (!resetLog) return true;
  const resetAt = resetLog.recordedAt ?? resetLog.timestamp;
  const resetMs = Date.parse(resetAt);
  if (!Number.isFinite(resetMs)) return false;
  if (record.properties?.dataAsOf !== undefined) {
    const dataAsOfMs = Date.parse(record.properties.dataAsOf);
    if (!Number.isFinite(dataAsOfMs) || dataAsOfMs < resetMs) return false;
  }
  if (await existedAt(objects, record.ref, resetAt)) return false;
  return true;
}

function parseReceiptOperation(operationId) {
  if (typeof operationId !== 'string') return undefined;
  const trimmed = operationId.trim();
  if (!trimmed) return undefined;
  const idx = trimmed.indexOf(':');
  if (idx === -1) return { full: trimmed, prefix: '', name: trimmed };
  return { full: trimmed, prefix: trimmed.slice(0, idx).toLowerCase(), name: trimmed.slice(idx + 1) };
}

function receiptVerified(receiptProps, expectedStatuses, { expectedOperations, forbiddenPrefixes } = {}) {
  if (!receiptProps) return false;
  if (!isSha256(receiptProps.payloadDigest)) return false;
  if (typeof receiptProps.externalId !== 'string' || !receiptProps.externalId.trim()) return false;
  if (typeof receiptProps.verifiedSource !== 'string' || !receiptProps.verifiedSource.trim()) return false;
  const src = receiptProps.verifiedSource.trim();
  if (RESERVED_GOV_SOURCE_RE.test(src)) return false;
  const op = parseReceiptOperation(receiptProps.operationId);
  if (op && RESERVED_GOV_OP_RE.test(op.full)) return false;
  if (Array.isArray(expectedStatuses) && expectedStatuses.length && !expectedStatuses.includes(receiptProps.status)) return false;
  if (Array.isArray(forbiddenPrefixes) && forbiddenPrefixes.length) {
    const blocked = new Set(forbiddenPrefixes.map(p => String(p).toLowerCase()));
    const providerPrefix = typeof receiptProps.providerRef === 'string' ? receiptProps.providerRef.trim().toLowerCase() : '';
    const srcPrefix = src.includes(':') ? src.slice(0, src.indexOf(':')).toLowerCase() : '';
    if ((op?.prefix && blocked.has(op.prefix)) || (providerPrefix && blocked.has(providerPrefix)) || (srcPrefix && blocked.has(srcPrefix))) {
      return false;
    }
  }
  if (Array.isArray(expectedOperations) && expectedOperations.length) {
    if (!op) return false;
    if (!expectedOperations.includes(op.name) && !expectedOperations.includes(op.full)) return false;
  }
  return true;
}

// ============================================================================
// P2 Catalogue Handlers
// ============================================================================

async function ReadResourceCatalogue() {
  throw new Error('The resource catalogue is fed through Data Connections and Pipelines; nothing pulls it directly');
}

async function ReadDomainSource() {
  throw new Error('Business Domain sources are fed through Data Connections and Pipelines; nothing pulls them directly');
}

const isPermissionError = error => error?.status === 403
  || error?.code === 'permission-denied'
  || /permission|denied|forbidden/i.test(String(error?.message ?? ''));

async function canViewType(graph, type) {
  if (typeof graph.read !== 'function') return true;
  try {
    await graph.read({ type, id: '__acl_probe__' });
    return true;
  } catch (error) {
    if (isPermissionError(error)) return false;
    return true;
  }
}

async function RelateDomainRecords({ domain }, context) {
  if (!DOMAIN_SOURCE_DOMAINS_SET.has(domain)) {
    throw new Error(`Unknown Business Domain for relation reconciliation: ${domain}`);
  }
  const relations = DOMAIN_RELATIONS.filter(r => r.domain === domain);
  const anchor = { type: 'DomainSync', id: domain };
  return context.edit(anchor, async graph => {
    if (!relations.length) {
      const probeType = DOMAIN_ACL_PROBE_TYPE[domain];
      if (probeType && typeof graph.read === 'function') {
        try {
          await graph.read({ type: probeType, id: '__acl_probe__' });
        } catch (error) {
          if (isPermissionError(error)) throw error;
        }
      }
      return;
    }
    const sourceTypes = [...new Set(relations.map(r => r.type))];
    const targetTypes = [...new Set(relations.map(r => r.to))];
    const byType = new Map();
    const idsByType = new Map();
    const unreadableTargets = new Set();
    for (const type of sourceTypes) {
      if (typeof graph.read === 'function') {
        try {
          await graph.read({ type, id: '__acl_probe__' });
        } catch (error) {
          if (isPermissionError(error)) throw error;
        }
      }
      const items = await allOf(graph, type);
      items.sort((a, b) => a.ref.id.localeCompare(b.ref.id));
      byType.set(type, items);
      idsByType.set(type, new Set(items.map(item => item.ref.id)));
    }
    for (const type of targetTypes) {
      if (idsByType.has(type)) continue;
      if (!await canViewType(graph, type)) {
        unreadableTargets.add(type);
        continue;
      }
      try {
        const items = await allOf(graph, type);
        idsByType.set(type, new Set(items.map(item => item.ref.id)));
      } catch (error) {
        if (isPermissionError(error)) {
          unreadableTargets.add(type);
        } else {
          throw error;
        }
      }
    }
    const unlinks = [];
    const links = [];
    for (const relation of relations) {
      if (unreadableTargets.has(relation.to)) continue;
      const targets = idsByType.get(relation.to) ?? new Set();
      for (const object of byType.get(relation.type) ?? []) {
        let current;
        try {
          current = (await graph.follow(object.ref, relation.name)).map(target => target.ref.id);
        } catch (error) {
          if (isPermissionError(error)) {
            unreadableTargets.add(relation.to);
            break;
          }
          throw error;
        }
        const changes = plan(object, relation, current, targets);
        unlinks.push(...changes.unlink);
        links.push(...changes.link);
      }
    }
    for (const edge of unlinks) await graph.unlink(edge);
    for (let i = 0; i < links.length; i += 500) await graph.linkBatch(links.slice(i, i + 500));
  });
}

async function RelateProviderResources({ provider }, context) {
  if (!provider || provider.type !== 'CloudProvider' || typeof provider.id !== 'string' || !provider.id) {
    throw new Error('RelateProviderResources requires a CloudProvider reference');
  }
  return context.edit(provider, async graph => {
    await graph.read(provider);
    const types = [...new Set(RELATIONS.flatMap(r => [r.type, r.to]))];
    const byType = new Map();
    const idsByType = new Map();
    for (const type of types) {
      const items = await allOf(graph, type);
      items.sort((a, b) => a.ref.id.localeCompare(b.ref.id));
      byType.set(type, items);
      idsByType.set(type, new Set(items.map(item => item.ref.id)));
    }
    const prefix = `${provider.id}:`;
    const unlinks = [];
    const links = [];
    for (const relation of RELATIONS) {
      const targets = idsByType.get(relation.to) ?? new Set();
      for (const object of byType.get(relation.type) ?? []) {
        if (!object.ref.id.startsWith(prefix)) continue;
        const current = (await graph.follow(object.ref, relation.name)).map(target => target.ref.id);
        const changes = plan(object, relation, current, targets);
        unlinks.push(...changes.unlink);
        links.push(...changes.link);
      }
    }
    for (const edge of unlinks) await graph.unlink(edge);
    for (let i = 0; i < links.length; i += 500) await graph.linkBatch(links.slice(i, i + 500));
  });
}

// ============================================================================
// P3 Read-Only Governance Guards (checked before submission and under write lock)
// ============================================================================

// Read only source-owned facts. Do not accept replacement quotes or costs from a caller.
function positiveWei(value) {
  return typeof value === 'string' && /^[1-9][0-9]{0,77}$/.test(value);
}

// This handler cannot import the collector. Test each chain against poolRoundtripSource.
const candidateNetworks = new Map([
  ['eip155:1', {
    factory: '0x1f98431c8ad98523631ae4a59f267346ea31f984', maximumBlockAgeMs: 45000,
    weth: '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2', usdc: '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48',
    pools: { 500: '0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640', 3000: '0x8ad599c3a0ff1de082011efddc58f1908eb6e6d8' },
  }],
  ['eip155:8453', {
    factory: '0x33128a8fc17869897dce68ed026d694621f6fdfd', maximumBlockAgeMs: 15000,
    weth: '0x4200000000000000000000000000000000000006', usdc: '0x833589fcd6edb6e08f4c7c32d4f71b54bda02913',
    pools: { 500: '0xd0b53d9277642d899df5c87a3966a349a798f224', 3000: '0x6c561b446416e1a00e8e93e221854d6ea4171372' },
  }],
  ['eip155:42161', {
    factory: '0x1f98431c8ad98523631ae4a59f267346ea31f984', maximumBlockAgeMs: 15000,
    weth: '0x82af49447d8a07e3bd95bd0d56f35241523fbab1', usdc: '0xaf88d065e77c8cc2239327c5edb3a432268e5831',
    pools: { 500: '0xc6962004f452be9203591991d15f6b388e09e8d0', 3000: '0xc473e2aee3441bf9240be85eb122abb059a3b57c' },
  }],
  ['eip155:10', {
    factory: '0x1f98431c8ad98523631ae4a59f267346ea31f984', maximumBlockAgeMs: 15000,
    weth: '0x4200000000000000000000000000000000000006', usdc: '0x0b2c639c533813f4aa9d7837caf62653d097ff85',
    pools: { 500: '0x1fb3cf6e48f1e7b10213e7b6d87d4c073c7fdb7b', 3000: '0xc1738d90e2e26c35784a0d3e3d8a9f795074bca4' },
  }],
]);

async function candidateEvidence(objects, candidate) {
  const digest = /^src:fact:candidate:([a-f0-9]{64})$/.exec(candidate?.id)?.[1];
  if (!digest || candidate.type !== 'OpportunityCandidate') return;
  async function read(type, id, primaryKey) {
    if (!id) return;
    const row = await safeRead(objects, { type, id });
    if (row?.properties[primaryKey] === id) return row.properties;
  }
  const data = await read('OpportunityCandidate', candidate.id, 'opportunityCandidateId');
  if (!data || data.evidenceDigest !== digest || data.runRef !== 'src:fact:run:' + digest
      || data.costCoverage !== 'partial' || data.executable !== false || !Array.isArray(data.unverifiedCosts)
      || !['router_overhead', 'inclusion_bid', 'funding', 'state_drift'].every(cost => data.unverifiedCosts.includes(cost))
      || ![data.principalWethWei, data.returnWethWei, data.gasUnitsEstimate, data.gasPriceWei, data.afterEstimatedGasWei].every(positiveWei)) return;
  const run = await read('SearchRun', data.runRef, 'searchRunId');
  if (!run || run.evidenceDigest !== digest || run.strategyId !== 'dex_dex') return;
  const quotes = [];
  for (const id of [data.firstObservationRef, data.secondObservationRef]) {
    const q = await read('MarketObservation', id, 'marketObservationId');
    if (!q || q.evidenceDigest !== digest || q.observationKind !== 'quote' || !q.inputRef || !q.outputRef
        || q.inputRef === q.outputRef || !positiveWei(q.inputAtoms) || !positiveWei(q.outputAtoms)
        || !q.blockHash || !q.blockNumber) return;
    quotes.push(q);
  }
  const [a, b] = quotes;
  const first = Date.parse(a.knownAt), second = Date.parse(b.knownAt), detected = Date.parse(data.detectedAt);
  const started = Date.parse(run.startedAt), event = Date.parse(a.eventAt);
  if (a.marketRef === b.marketRef || a.blockHash !== b.blockHash || a.blockNumber !== b.blockNumber
      || a.eventAt !== b.eventAt || !(event <= first && started <= first && first <= second && second <= detected
        && detected - started <= 12000)
      || a.inputRef !== b.outputRef || a.outputRef !== b.inputRef || a.outputAtoms !== b.inputAtoms
      || a.inputAtoms !== data.principalWethWei || b.outputAtoms !== data.returnWethWei) return;

  const buy = await read('Market', a.marketRef, 'marketId');
  const sell = await read('Market', b.marketRef, 'marketId');
  if (!buy || !sell || buy.deploymentRef !== sell.deploymentRef || buy.venueRef !== sell.venueRef
      || buy.baseRef !== sell.baseRef || buy.quoteRef !== sell.quoteRef || buy.poolId === sell.poolId
      || buy.baseRef !== a.inputRef || buy.quoteRef !== a.outputRef) return;
  const deployment = await read('ProtocolDeployment', buy.deploymentRef, 'protocolDeploymentId');
  const network = await read('BlockchainNetwork', deployment?.networkRef, 'blockchainNetworkId');
  const venue = await read('ExecutionVenue', buy.venueRef, 'venueId');
  const source = candidateNetworks.get(network?.chainId);
  if (!source || network.networkFamily !== 'evm' || detected - event > source.maximumBlockAgeMs
      || venue?.chainId !== network.chainId || venue.kind !== 'exchange' || venue.exchangeModel !== 'dex'
      || venue.protocolId !== source.factory || deployment.protocolId !== source.factory || deployment.factory !== source.factory
      || (network.chainId !== 'eip155:1' && !data.unverifiedCosts.includes('l1_data_fee'))) return;
  for (const [id, symbol, address] of [[buy.baseRef, 'WETH', source.weth], [buy.quoteRef, 'USDC', source.usdc]]) {
    const token = await read('AssetRepresentation', id, 'assetRepresentationId');
    if (!token || token.networkRef !== deployment.networkRef || token.nativeId !== network.chainId + '/erc20:' + address
        || !['token', 'wrapped'].includes(token.kind)) return;
    const asset = await read('Asset', token.assetRef, 'assetId');
    if (asset?.symbol !== symbol) return;
  }
  for (const market of [buy, sell]) {
    const instrument = await read('Instrument', market.instrumentRef, 'instrumentId');
    if (!instrument || ![500, 3000].includes(market.feePpm) || market.poolId !== source.pools[market.feePpm]
        || instrument.venueRef !== venue.venueId || instrument.poolId !== market.poolId || instrument.marketMechanism !== 'amm'
        || instrument.baseAssetId !== network.chainId + '/erc20:' + source.weth
        || instrument.quoteAssetId !== network.chainId + '/erc20:' + source.usdc) return;
  }
  const spread = BigInt(data.returnWethWei) - BigInt(data.principalWethWei);
  const units = BigInt(data.gasUnitsEstimate);
  if (!['10000000000000000', '100000000000000000'].includes(data.principalWethWei)
      || units < 21002n || units >= 21000n + 2n ** 65n || BigInt(data.gasPriceWei) >= 2n ** 256n
      || BigInt(data.returnWethWei) >= 2n ** 255n || BigInt(a.outputAtoms) >= 2n ** 255n
      || spread - units * BigInt(data.gasPriceWei) !== BigInt(data.afterEstimatedGasWei)) return;
  return { data, spread, units };
}

function compareGas({ data, spread, units }, assumedGasPriceWei) {
  if (!positiveWei(assumedGasPriceWei)) throw new Error('Expected a positive gas price in wei');
  return {
    evidenceDigest: data.evidenceDigest, baselineGasPriceWei: data.gasPriceWei, assumedGasPriceWei,
    baselineResidualWei: data.afterEstimatedGasWei, hypotheticalResidualWei: String(spread - units * BigInt(assumedGasPriceWei)),
    costCoverage: data.costCoverage, unverifiedCosts: data.unverifiedCosts, executable: false,
  };
}

export const guards = {
  async CandidateEvidenceIsConsistent({ candidate }, { objects }) {
    return Boolean(await candidateEvidence(objects, candidate));
  },
  async PlanApproverIsIndependent({ study, plan: planRef, approver }, context) {
    const planObj = await context.objects.read(planRef);
    const props = planObj.properties;
    if (props.studyRef !== study.id || props.approvalState !== 'proposed') return false;
    if (!approver || approver === props.proposedBy) return false;
    const caller = actorOf(context);
    if (caller && caller === props.proposedBy) return false;
    const submitter = await latestLogActor(context.objects, study, ['SubmitResearchPlan'], ['AwaitingPlanApproval']);
    if (caller && submitter && caller === submitter) return false;
    // Re-check coverage of active UNMARKED LearningDirectives only (SQL where excludes sealed rows so
    // Bell-LaPadula no-write-down is preserved for SEALED_HOLDOUT-cleared approvers like `operator`).
    if (typeof context.objects.query === 'function') {
      const active = await unmarkedActiveDirectives(context.objects);
      if (active.length) {
        const planAddressed = new Set(Array.isArray(props.addressedDirectiveRefs) ? props.addressedDirectiveRefs : []);
        const hasPlanRationale = typeof props.directiveComplianceRationale === 'string' && props.directiveComplianceRationale.trim().length > 0;
        if (!hasPlanRationale || !active.every(d => planAddressed.has(d.ref.id))) return false;
      }
    }
    return true;
  },

  async StudyReadyToConclude({ study }, { objects }) {
    const evidence = await objects.follow(study, 'evidence');
    if (!evidence.length) return false;
    const leases = await objects.follow(study, 'computeLeases');
    return leases.every(lease => !ACTIVE_LEASE_STATES.has(lease.properties.state));
  },

  async EvaluationKeepsReportMarkings({ report, markings }, { objects }) {
    const reportObj = await objects.read(report);
    const required = reportObj.properties.markings ?? [];
    return required.every(m => markings.includes(m));
  },

  async DataPrepResolutionIsValid({ request, targetState, qualityReportId }, { objects }) {
    if (targetState !== 'Accepted') return true;
    if (!qualityReportId) return false;
    const reqObj = await safeRead(objects, request);
    if (!reqObj || typeof reqObj.properties?.datasetRef !== 'string' || !reqObj.properties.datasetRef.trim()) return false;
    const report = await safeRead(objects, { type: 'DataQualityReport', id: qualityReportId });
    if (!report || report.properties.result !== 'pass' || !report.properties.datasetVersionRef) return false;
    // Point samples never demonstrate continuous research coverage, even if a later report claims a pass.
    if (report.properties.datasetVersionRef.startsWith('src:market:snapshot:')) return false;
    const version = await safeRead(objects, { type: 'DatasetVersion', id: report.properties.datasetVersionRef });
    if (!version || typeof version.properties?.datasetRef !== 'string' || !version.properties.datasetRef.trim()) return false;
    return version.properties.datasetRef === reqObj.properties.datasetRef;
  },

  async BudgetCoversComputeLease({ lease, estimatedAmount }, { objects }) {
    if (typeof estimatedAmount !== 'number' || !Number.isFinite(estimatedAmount) || estimatedAmount < 0) return false;
    const budgets = await objects.follow(lease, 'budget');
    const budget = budgets[0];
    if (!budget) return false;
    const { limit, committed = 0, spent = 0 } = budget.properties;
    return spent + committed + estimatedAmount <= limit;
  },

  async ExecutionReceiptIsVerified({ receipt, expectedStatuses, expectedOperations, forbiddenPrefixes }, { objects }) {
    const obj = await objects.read(receipt);
    return receiptVerified(obj.properties, expectedStatuses, { expectedOperations, forbiddenPrefixes });
  },

  async ValidationReadyForPortfolio({ validation, targetState, conclusion }, { objects }) {
    if (targetState !== 'EligibleForPortfolioReview') return true;
    const valObj = await objects.read(validation);
    const effectiveConclusion = conclusion ?? valObj.properties.conclusion;
    if (typeof effectiveConclusion !== 'string' || !effectiveConclusion.trim()) return false;
    const versions = await objects.follow(validation, 'version');
    return Boolean(versions[0] && isSha256(versions[0].properties.codeDigest));
  },

  async AllocationSnapshotIsReconciled({ proposal, targetState, portfolioSnapshotId }, { objects }) {
    if (targetState !== 'SnapshotReady') return true;
    if (!portfolioSnapshotId) return false;
    const propObj = await objects.read(proposal);
    const snap = await safeRead(objects, { type: 'PortfolioSnapshot', id: portfolioSnapshotId });
    return Boolean(snap && snap.properties.reconciled === 'yes' && snap.properties.portfolioRef === propObj.properties.portfolioRef);
  },

  async AllocationApproverIsIndependent({ proposal }, context) {
    const caller = actorOf(context);
    const requester = await latestLogActor(context.objects, proposal, ['RequestAllocationProposal'], ['Requested']);
    if (caller && requester && caller === requester) return false;
    return true;
  },

  async RiskApprovalIsIndependent({ assessment, approver, deploymentDigest, validUntil }, context) {
    if (!approver || !isSha256(deploymentDigest) || !isUnexpired(validUntil)) return false;
    const assessmentObj = await context.objects.read(assessment);
    if (assessmentObj.properties.result !== 'pass' || !isUnexpired(assessmentObj.properties.validUntil)) return false;
    const caller = actorOf(context);
    const proposals = await context.objects.follow(assessment, 'allocationProposal');
    if (proposals[0]) {
      const requester = await latestLogActor(context.objects, proposals[0].ref, ['RequestAllocationProposal'], ['Requested']);
      if (caller && requester && caller === requester) return false;
    }
    return true;
  },

  async DeploymentRequestIsValid({ strategyVersion, targetPortfolio, allocationProposal }, { objects }) {
    const [ver, prop] = await Promise.all([objects.read(strategyVersion), objects.read(allocationProposal)]);
    return isSha256(ver.properties.codeDigest)
      && prop.properties.versionRef === strategyVersion.id
      && prop.properties.portfolioRef === targetPortfolio.id;
  },

  async DeploymentRiskAssessmentIsValid({ deployment, riskAssessment }, { objects }) {
    const [dep, assessment, resetLog] = await Promise.all([
      objects.read(deployment),
      objects.read(riskAssessment),
      latestDeploymentReset(objects, deployment),
    ]);
    const p = assessment.properties;
    if (
      p.result !== 'pass'
      || !isUnexpired(p.validUntil)
      || p.strategyVersionRef !== dep.properties.strategyVersionRef
      || p.allocationProposalRef !== dep.properties.allocationProposalRef
    ) return false;
    const proposal = await safeRead(objects, { type: 'AllocationProposal', id: dep.properties.allocationProposalRef });
    if (!proposal || !proposal.properties?.portfolioSnapshotRef) return false;
    if (p.portfolioSnapshotRef !== proposal.properties.portfolioSnapshotRef) return false;
    const snap = await safeRead(objects, { type: 'PortfolioSnapshot', id: p.portfolioSnapshotRef });
    if (!snap || snap.properties?.reconciled !== 'yes' || snap.properties?.portfolioRef !== proposal.properties.portfolioRef) return false;
    return isFreshAfterReset(objects, assessment, resetLog);
  },

  async DeploymentApproverIsIndependent({ deployment, riskApproval }, context) {
    const [dep, approval, resetLog] = await Promise.all([
      context.objects.read(deployment),
      context.objects.read(riskApproval),
      latestDeploymentReset(context.objects, deployment),
    ]);
    const dp = dep.properties, ap = approval.properties;
    if (!dp.riskAssessmentRef || ap.assessmentRef !== dp.riskAssessmentRef) return false;
    if (ap.deploymentDigest !== dp.configDigest || !isUnexpired(ap.validUntil)) return false;
    const [assessment, proposal] = await Promise.all([
      safeRead(context.objects, { type: 'RiskAssessment', id: dp.riskAssessmentRef }),
      safeRead(context.objects, { type: 'AllocationProposal', id: dp.allocationProposalRef }),
    ]);
    if (!assessment || !proposal || assessment.properties.result !== 'pass' || !isUnexpired(assessment.properties.validUntil)) return false;
    const snap = assessment.properties.portfolioSnapshotRef
      ? await safeRead(context.objects, { type: 'PortfolioSnapshot', id: assessment.properties.portfolioSnapshotRef })
      : undefined;
    if (!snap || snap.properties?.reconciled !== 'yes' || !approvalCoversAllocation(ap, proposal.properties, snap.properties)) return false;
    if (!await isFreshAfterReset(context.objects, assessment, resetLog)) return false;
    if (!await isFreshAfterReset(context.objects, approval, resetLog)) return false;
    const caller = actorOf(context);
    if (!caller) return false;
    const latestReqLog = await latestLogEntry(context.objects, deployment, ['RequestDeployment', 'RequestResume'], ['Requested']);
    if (!latestReqLog) return false;
    const logActor = typeof latestReqLog.actor === 'string' && !latestReqLog.actor.startsWith('org:')
      ? latestReqLog.actor.trim()
      : '';
    const propRequester = typeof dp.requestedBy === 'string' ? dp.requestedBy.trim() : '';
    const requester = propRequester || logActor;
    if (!requester || caller === requester) return false;
    if (logActor && caller === logActor) return false;
    if (propRequester && caller === propRequester) return false;
    return true;
  },

  async DeploymentIsAuthorizedForActivation({ deployment }, { objects }) {
    const [dep, resetLog] = await Promise.all([
      objects.read(deployment),
      latestDeploymentReset(objects, deployment),
    ]);
    const dp = dep.properties;
    if (dp.desiredState !== 'active' || !dp.riskAssessmentRef || !dp.approvalRef || !dp.allocationProposalRef) return false;
    const [assessment, approval, proposal] = await Promise.all([
      safeRead(objects, { type: 'RiskAssessment', id: dp.riskAssessmentRef }),
      safeRead(objects, { type: 'RiskApproval', id: dp.approvalRef }),
      safeRead(objects, { type: 'AllocationProposal', id: dp.allocationProposalRef }),
    ]);
    if (!assessment || !approval || !proposal) return false;
    const snap = assessment.properties.portfolioSnapshotRef
      ? await safeRead(objects, { type: 'PortfolioSnapshot', id: assessment.properties.portfolioSnapshotRef })
      : undefined;
    if (
      !snap
      || snap.properties?.reconciled !== 'yes'
      || assessment.properties.result !== 'pass'
      || !isUnexpired(assessment.properties.validUntil)
      || !proposal.properties?.portfolioSnapshotRef
      || assessment.properties.portfolioSnapshotRef !== proposal.properties.portfolioSnapshotRef
      || approval.properties.assessmentRef !== dp.riskAssessmentRef
      || approval.properties.deploymentDigest !== dp.configDigest
      || !isUnexpired(approval.properties.validUntil)
      || !approvalCoversAllocation(approval.properties, proposal.properties, snap.properties)
    ) return false;
    if (!await isFreshAfterReset(objects, assessment, resetLog)) return false;
    if (!await isFreshAfterReset(objects, approval, resetLog)) return false;
    return true;
  },

  async DeploymentReconciliationIsValid({ deployment, targetState, receiptId }, { objects }) {
    if (targetState === 'Unknown') return !receiptId;
    const rule = RECONCILIATION_RECEIPT_RULES[targetState];
    if (!rule || !receiptId) return false;
    const [dep, receipt] = await Promise.all([
      objects.read(deployment),
      safeRead(objects, { type: 'ExecutionReceipt', id: receiptId }),
    ]);
    if (!receipt || !receiptVerified(receipt.properties, rule.statuses, {
      expectedOperations: rule.operations,
      forbiddenPrefixes: rule.forbiddenPrefixes,
    })) return false;
    const extId = receipt.properties.externalId;
    if (exactIdentityMatch(extId, deployment.id)) return true;
    if (dep.properties?.externalDeploymentId && exactIdentityMatch(extId, dep.properties.externalDeploymentId)) return true;
    if (dep.properties?.lastReceiptRef) {
      const prior = await safeRead(objects, { type: 'ExecutionReceipt', id: dep.properties.lastReceiptRef });
      if (prior && receiptVerified(prior.properties) && exactIdentityMatch(extId, prior.properties.externalId)) return true;
    }
    return false;
  },

  async IncidentCloseHasEvidence({ incident, targetState, receiptId, review }, { objects }) {
    if (targetState !== 'Closed') return true;
    const obj = await objects.read(incident);
    if (incident.type === 'RiskIncident') {
      const effectiveReview = review ?? obj.properties.review;
      if (typeof effectiveReview !== 'string' || !effectiveReview.trim()) return false;
    }
    if (receiptId) {
      const receipt = await safeRead(objects, { type: 'ExecutionReceipt', id: receiptId });
      if (receipt && receiptVerified(receipt.properties)) return true;
    }
    const existing = await objects.follow(incident, 'receipts');
    return existing.some(r => receiptVerified(r.properties));
  },

  async HoldoutWindowIsUntouched({ study, dataset, datasetVersionRef, rangeFrom, rangeTo }, { objects }) {
    const win = parseWindow(rangeFrom, rangeTo);
    if (!win?.days?.length) return false;
    if (datasetVersionRef) {
      const ver = await safeRead(objects, { type: 'DatasetVersion', id: datasetVersionRef });
      if (!ver || typeof ver.properties?.datasetRef !== 'string' || !ver.properties.datasetRef.trim()) return false;
      if (!matchesDatasetRef(ver.properties.datasetRef, dataset.id)) return false;
    }
    const state = await collectDatasetHoldoutState(objects, { datasetId: dataset.id, datasetVersionId: datasetVersionRef });
    if (state.exposures.some(({ info }) => touchesDayRange(info.fromDay, info.toDay, info.exactDays, win.from.day, win.to.day))) {
      return false;
    }
    if (state.splits.some(({ info }) => info.isHoldout && (info.active || info.scored) && touchesDayRange(info.fromDay, info.toDay, info.exactDays, win.from.day, win.to.day))) {
      return false;
    }
    return Boolean(study?.id);
  },

  async HoldoutClaimMayBeWithdrawn({ split }, { objects }) {
    const obj = await objects.read(split);
    const info = splitHoldoutInfo(obj);
    if (!info.isHoldout || !info.active) return false;
    if (info.ruleObj?.kind !== 'holdout_claim' && info.ruleObj?.v1Type !== 'HoldoutClaim') return false;
    const state = await collectDatasetHoldoutState(objects, { datasetId: info.datasetRef, datasetVersionId: obj.properties?.datasetVersionRef });
    const exposed = state.exposures.some(({ exposure, info: expInfo }) =>
      exposure.properties?.splitRef === split.id
      || touchesDayRange(expInfo.fromDay, expInfo.toDay, expInfo.exactDays, info.fromDay, info.toDay));
    return !exposed;
  },

  async ExposureRespectsHoldout({ studyRef, datasetVersion, splitRef, rangeFrom, rangeTo, purpose }, { objects }) {
    const win = parseWindow(rangeFrom, rangeTo, { maxDays: 3660 });
    if (!win) return false;
    const ver = await objects.read(datasetVersion);
    const datasetId = ver.properties?.datasetRef;
    if (typeof datasetId !== 'string' || !datasetId.trim()) return false;
    const state = await collectDatasetHoldoutState(objects, { datasetId, datasetVersionId: datasetVersion.id });
    const isHoldoutPurpose = HOLDOUT_PURPOSE_RE.test(String(purpose ?? '').trim());
    const overlappingHoldouts = state.splits.filter(({ info }) =>
      info.isHoldout && touchesDayRange(info.fromDay, info.toDay, info.exactDays, win.from.day, win.to.day));
    const overlappingExposures = state.exposures.filter(({ info }) =>
      touchesDayRange(info.fromDay, info.toDay, info.exactDays, win.from.day, win.to.day));

    if (splitRef) {
      const explicitSplit = await safeRead(objects, { type: 'ValidationSplit', id: splitRef });
      if (!explicitSplit) return false;
      const eInfo = splitHoldoutInfo(explicitSplit);
      if (eInfo.isHoldout) {
        const belongsToDataset = state.splits.some(({ split }) => split.ref.id === splitRef);
        if (!belongsToDataset || !eInfo.active || eInfo.scored) return false;
        if (eInfo.studyRef && eInfo.studyRef !== studyRef) return false;
        if (!isHoldoutPurpose) return false;
        if (!coversDayRange(eInfo.fromDay, eInfo.toDay, eInfo.exactDays, win.from.day, win.to.day)) return false;
        if (overlappingExposures.length > 0 || state.exposures.some(({ exposure }) => exposure.properties?.splitRef === splitRef)) {
          return false;
        }
      }
    }

    for (const { split, info } of overlappingHoldouts) {
      if (info.scored) return false;
      if (!info.active) continue;
      if (info.studyRef && info.studyRef !== studyRef) return false;
      if (splitRef !== split.ref.id || !isHoldoutPurpose) return false;
      if (!coversDayRange(info.fromDay, info.toDay, info.exactDays, win.from.day, win.to.day)) return false;
      if (overlappingExposures.length > 0 || state.exposures.some(({ exposure }) => exposure.properties?.splitRef === split.ref.id)) {
        return false;
      }
    }

    if (isHoldoutPurpose) {
      if (!splitRef) return false;
      const matched = overlappingHoldouts.find(({ split, info }) =>
        split.ref.id === splitRef
        && info.active
        && !info.scored
        && (!info.studyRef || info.studyRef === studyRef)
        && coversDayRange(info.fromDay, info.toDay, info.exactDays, win.from.day, win.to.day));
      if (!matched || overlappingExposures.length > 0) return false;
    }

    return true;
  },

  async PromotionDecisionIsAuthorized({ version, validation, allocationProposalRef, conclusion, approver, validUntil }, { objects }) {
    if (typeof approver !== 'string' || !approver.trim()) return false;
    const [ver, val] = await Promise.all([objects.read(version), objects.read(validation)]);
    if (val.properties?.versionRef !== version.id) return false;
    if (!isSha256(ver.properties?.codeDigest)) return false;
    if (validUntil !== undefined && !isUnexpired(validUntil)) return false;
    if (allocationProposalRef) {
      const prop = await safeRead(objects, { type: 'AllocationProposal', id: allocationProposalRef });
      if (!prop || prop.properties?.versionRef !== version.id || prop.properties?.validationRef !== validation.id) return false;
      if (conclusion === 'eligible' && (prop.properties?.state === 'Rejected' || prop.properties?.state === 'Expired')) return false;
    }
    if (conclusion === 'eligible') {
      if (val.properties?.state !== 'EligibleForPortfolioReview') return false;
      if (ver.properties?.strategyRef) {
        const strat = await safeRead(objects, { type: 'Strategy', id: ver.properties.strategyRef });
        if (!strat) return false;
      }
    }
    return true;
  },

  async PlanAddressesActiveDirectives({ addressedDirectiveRefs, directiveComplianceRationale }, { objects }) {
    const active = await unmarkedActiveDirectives(objects);
    if (!active.length) return true;
    if (!Array.isArray(addressedDirectiveRefs) || !addressedDirectiveRefs.length) return false;
    if (typeof directiveComplianceRationale !== 'string' || !directiveComplianceRationale.trim()) return false;
    const addressed = new Set(addressedDirectiveRefs);
    return active.every(d => addressed.has(d.ref.id));
  },

  async ZeroFitEvidenceExists({ lease }, { objects }) {
    const leaseObj = await objects.read(lease);
    const linkedStudies = await objects.follow(lease, 'study');
    const studyRef = linkedStudies[0]?.ref
      ?? (leaseObj.properties?.studyRef ? { type: 'Study', id: leaseObj.properties.studyRef } : undefined);
    if (!studyRef) return false;
    const evidenceList = await objects.follow(studyRef, 'evidence');
    for (const ev of evidenceList) {
      const props = ev.properties ?? {};
      if (!isSha256(props.digest) || typeof props.source !== 'string' || !props.source.trim()) continue;
      if (ZERO_FIT_EVIDENCE_KIND_RE.test(String(props.kind ?? '').trim())) return true;
      if (props.reportRef) {
        const report = await safeRead(objects, { type: 'BacktestReport', id: props.reportRef });
        if (report && ZERO_FIT_REPORT_METHOD_RE.test(String(report.properties?.method ?? ''))) return true;
      }
    }
    return false;
  },

  async LearningDirectiveTransitionIsValid({ directive, status, supersededByRef }, { objects }) {
    const current = await objects.read(directive);
    if (current.properties?.status !== 'active') return false;
    if (status === 'superseded') {
      if (!supersededByRef || supersededByRef === directive.id) return false;
      const replacement = await safeRead(objects, { type: 'LearningDirective', id: supersededByRef });
      if (!replacement) return false;
    }
    return true;
  },

  async LearningDirectiveMarkingsAreValid({ findingRefs, evidenceRefs, markings }, { objects }) {
    const derived = await deriveDirectiveMarkings(objects, { findingRefs, evidenceRefs });
    if (!derived.ok) return false;
    if (Array.isArray(markings)) {
      return derived.markings.every(m => markings.includes(m));
    }
    return true;
  },

  async DatasetVersionDatasetExists({ datasetRef }, { objects }) {
    if (typeof datasetRef !== 'string' || !datasetRef.trim()) return false;
    return Boolean(await safeRead(objects, { type: 'Dataset', id: datasetRef }));
  },
};

// ============================================================================
// P3 / P6 Read-Only Inspection Functions
// ============================================================================

export const queries = {
  async CompareCandidateGas({ candidate, assumedGasPriceWei }, { objects }) {
    const facts = await candidateEvidence(objects, candidate);
    if (!facts) throw new Error('Inconsistent public quote evidence');
    return compareGas(facts, assumedGasPriceWei);
  },

  async InspectDeploymentReadiness({ deployment }, { objects }) {
    const dep = await objects.read(deployment);
    const dp = dep.properties;
    const [proposal, assessment, approval, receipt] = await Promise.all([
      dp.allocationProposalRef ? safeRead(objects, { type: 'AllocationProposal', id: dp.allocationProposalRef }) : undefined,
      dp.riskAssessmentRef ? safeRead(objects, { type: 'RiskAssessment', id: dp.riskAssessmentRef }) : undefined,
      dp.approvalRef ? safeRead(objects, { type: 'RiskApproval', id: dp.approvalRef }) : undefined,
      dp.lastReceiptRef ? safeRead(objects, { type: 'ExecutionReceipt', id: dp.lastReceiptRef }) : undefined,
    ]);
    const snapshot = assessment?.properties?.portfolioSnapshotRef
      ? await safeRead(objects, { type: 'PortfolioSnapshot', id: assessment.properties.portfolioSnapshotRef })
      : undefined;
    return clean({
      deploymentId: dp.deploymentId,
      state: dp.state,
      desiredState: dp.desiredState,
      observedState: dp.observedState,
      allocationApproved: proposal?.properties?.state === 'Approved',
      riskPassed: Boolean(assessment && assessment.properties.result === 'pass' && isUnexpired(assessment.properties.validUntil)),
      approvalValid: Boolean(
        approval
        && snapshot
        && snapshot.properties?.reconciled === 'yes'
        && approval.properties.deploymentDigest === dp.configDigest
        && isUnexpired(approval.properties.validUntil)
        && approvalCoversAllocation(approval.properties, proposal?.properties, snapshot.properties),
      ),
      hasExternalReceipt: Boolean(receipt && receiptVerified(receipt.properties)),
      governanceOnly: true,
    });
  },

  async InspectStudyGovernance({ study }, { objects }) {
    const obj = await objects.read(study);
    const [plans, evidence, leases] = await Promise.all([
      objects.follow(study, 'planVersions'),
      objects.follow(study, 'evidence'),
      objects.follow(study, 'computeLeases'),
    ]);
    const approvedPlans = plans.filter(p => p.properties.approvalState === 'approved').length;
    const activeComputeLeases = leases.filter(l => ACTIVE_LEASE_STATES.has(l.properties.state)).length;
    return {
      studyId: obj.properties.studyId,
      state: obj.properties.state,
      approvedPlans,
      evidenceCount: evidence.length,
      activeComputeLeases,
      readyToConclude: obj.properties.state === 'Reviewing' && evidence.length > 0 && activeComputeLeases === 0,
    };
  },

  async InspectDataWindow({ dataset, rangeFrom, rangeTo }, { objects }) {
    const win = parseWindow(rangeFrom, rangeTo);
    if (!win?.days?.length) {
      return {
        datasetId: dataset.id,
        rangeFrom: String(rangeFrom),
        rangeTo: String(rangeTo),
        untouched: false,
        days: { total: 0, untouched: 0, claimed: 0, exposed: 0 },
        untouchedDates: [],
        untouchedIntervals: [],
        exposedIntervals: [],
        claimedIntervals: [],
        overlappingStudies: [],
        overlappingSplits: [],
      };
    }
    const state = await collectDatasetHoldoutState(objects, { datasetId: dataset.id });
    const exposedDaySet = new Set();
    const claimedDaySet = new Set();
    const studies = new Set();
    const splitIds = new Set();
    const exposedIntervals = [];
    const claimedIntervals = [];

    for (const { exposure, info } of state.exposures) {
      if (!touchesDayRange(info.fromDay, info.toDay, info.exactDays, win.from.day, win.to.day)) continue;
      for (const d of touchedDaysIn(info.fromDay, info.toDay, info.exactDays, win.days)) exposedDaySet.add(d);
      if (info.studyRef) studies.add(info.studyRef);
      const p = exposure.properties;
      if (p.splitRef) splitIds.add(p.splitRef);
      exposedIntervals.push(clean({
        exposureId: exposure.ref.id,
        studyRef: info.studyRef ?? undefined,
        datasetVersionRef: p.datasetVersionRef,
        splitRef: p.splitRef,
        purpose: p.purpose,
        rangeFrom: p.rangeFrom,
        rangeTo: p.rangeTo,
        exposedAt: p.exposedAt,
      }));
    }

    for (const { split, info } of state.splits) {
      if (!info.isHoldout || !touchesDayRange(info.fromDay, info.toDay, info.exactDays, win.from.day, win.to.day)) continue;
      if (info.active || info.scored) {
        for (const d of touchedDaysIn(info.fromDay, info.toDay, info.exactDays, win.days)) claimedDaySet.add(d);
      }
      if (info.active || info.scored) {
        splitIds.add(split.ref.id);
        if (info.studyRef) studies.add(info.studyRef);
      }
      if (info.state !== 'empty_month') {
        const p = split.properties;
        claimedIntervals.push(clean({
          splitId: split.ref.id,
          studyRef: info.studyRef ?? undefined,
          datasetVersionRef: p.datasetVersionRef,
          state: info.state,
          frozen: Boolean(p.frozen),
          rangeFrom: p.rangeFrom,
          rangeTo: p.rangeTo,
          statement: info.ruleObj?.statement,
        }));
      }
    }

    let exposedCount = 0, claimedCount = 0;
    const untouchedDates = [];
    for (const d of win.days) {
      if (exposedDaySet.has(d)) exposedCount += 1;
      else if (claimedDaySet.has(d)) claimedCount += 1;
      else untouchedDates.push(d);
    }

    exposedIntervals.sort((a, b) => a.rangeFrom.localeCompare(b.rangeFrom) || a.exposureId.localeCompare(b.exposureId));
    claimedIntervals.sort((a, b) => a.rangeFrom.localeCompare(b.rangeFrom) || a.splitId.localeCompare(b.splitId));

    return {
      datasetId: dataset.id,
      rangeFrom: win.from.iso,
      rangeTo: win.to.iso,
      untouched: exposedCount === 0 && claimedCount === 0,
      days: { total: win.days.length, untouched: untouchedDates.length, claimed: claimedCount, exposed: exposedCount },
      untouchedDates,
      untouchedIntervals: collapseDaysToIntervals(untouchedDates),
      exposedIntervals,
      claimedIntervals,
      overlappingStudies: [...studies].sort(),
      overlappingSplits: [...splitIds].sort(),
    };
  },
};

// ============================================================================
// P3 Governance Edit Handlers
// ============================================================================

const edits = {
  // --- Receipts & Artifacts ---
  async RecordExecutionReceipt(input, context) {
    if (typeof input.operationId === 'string' && RESERVED_GOV_OP_RE.test(input.operationId.trim())) {
      throw new Error('operationId prefix "governance:" is reserved for internal governance state');
    }
    if (typeof input.receiptId === 'string' && RESERVED_GOV_RECEIPT_ID_RE.test(input.receiptId.trim())) {
      throw new Error('receiptId prefix is reserved for internal governance state');
    }
    if (typeof input.verifiedSource === 'string' && RESERVED_GOV_SOURCE_RE.test(input.verifiedSource.trim())) {
      throw new Error('verifiedSource "foundry:governance" is reserved for internal governance state');
    }
    const ref = { type: 'ExecutionReceipt', id: input.receiptId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        receiptId: input.receiptId, title: input.title, operationId: input.operationId, externalId: input.externalId,
        providerRef: input.providerRef, status: input.status, sequence: input.sequence, observedAt: input.observedAt,
        payloadDigest: input.payloadDigest, artifactRefs: input.artifactRefs, verifiedSource: input.verifiedSource,
      }));
      await linkIdList(graph, 'ExecutionReceiptArtifacts', ref, 'SoftwareArtifact', input.artifactRefs);
    });
  },

  async RegisterSoftwareArtifact(input, context) {
    const ref = { type: 'SoftwareArtifact', id: input.artifactRef };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        artifactRef: input.artifactRef, title: input.title, artifactKind: input.artifactKind,
        version: input.version, digest: input.digest, storageRef: input.storageRef, provenance: input.provenance,
      }));
    });
  },

  // --- Standing Reference Registration ---
  async RegisterBudget(input, context) {
    const ref = { type: 'Budget', id: input.budgetId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        budgetId: input.budgetId, title: input.title, scope: input.scope, owner: input.owner, currency: input.currency,
        period: input.period, limit: input.limit, committed: input.committed ?? 0, spent: input.spent ?? 0, policyVersion: input.policyVersion,
      }));
    });
  },

  async RegisterResearchEnvironmentSpec(input, context) {
    const ref = { type: 'ResearchEnvironmentSpec', id: input.envSpecId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        envSpecId: input.envSpecId, title: input.title, version: input.version, imageDigest: input.imageDigest,
        commit: input.commit, python: input.python, rust: input.rust, cuda: input.cuda,
        lockfileDigest: input.lockfileDigest, resourceRequirements: input.resourceRequirements, networkAccessPolicy: input.networkAccessPolicy,
      }));
    });
  },

  async RegisterDataset(input, context) {
    assertGovernanceWritableKey('Dataset', input.datasetId);
    const ref = { type: 'Dataset', id: input.datasetId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        datasetId: input.datasetId, title: input.title, assetClass: input.assetClass, venue: input.venue,
        granularity: input.granularity, schemaRef: input.schemaRef, maintainer: input.maintainer,
      }));
    });
  },

  async RegisterDatasetVersion(input, context) {
    assertGovernanceWritableKey('DatasetVersion', input.snapshotId);
    const ref = { type: 'DatasetVersion', id: input.snapshotId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        snapshotId: input.snapshotId, title: input.title, datasetRef: input.datasetRef, coverageFrom: input.coverageFrom,
        coverageTo: input.coverageTo, asOf: input.asOf, version: input.version, hash: input.hash, storageRef: input.storageRef, lineage: input.lineage,
      }));
    });
  },

  async RegisterDataQualityReport(input, context) {
    assertGovernanceWritableKey('DataQualityReport', input.reportId);
    const ref = { type: 'DataQualityReport', id: input.reportId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        reportId: input.reportId, title: input.title, datasetVersionRef: input.datasetVersion.id,
        completeness: input.completeness, duplicates: input.duplicates, missing: input.missing, outOfOrder: input.outOfOrder,
        anomalies: input.anomalies, clockConsistency: input.clockConsistency, coverage: input.coverage, result: input.result, reportRef: input.reportRef,
      }));
      await graph.link({ type: 'DatasetVersionAssessedBy', from: ref, to: input.datasetVersion });
    });
  },

  async RegisterStrategy(input, context) {
    assertGovernanceWritableKey('Strategy', input.strategyId);
    const ref = { type: 'Strategy', id: input.strategyId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        strategyId: input.strategyId, title: input.title, objective: input.objective,
        methodCategory: input.methodCategory, markets: input.markets, owner: input.owner, mevFamily: input.mevFamily,
      }));
    });
  },

  async RegisterStrategyProposal(input, context) {
    const ref = { type: 'StrategyProposal', id: input.proposalId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        proposalId: input.proposalId, title: input.title, studyRefs: input.studyRefs, findingRefs: input.findingRefs,
        objective: input.objective, evidenceRefs: input.evidenceRefs, status: input.status,
      }));
      await linkIdList(graph, 'StrategyProposalStudies', ref, 'Study', input.studyRefs);
      await linkIdList(graph, 'StrategyProposalFindings', ref, 'Finding', input.findingRefs);
      await linkIdList(graph, 'StrategyProposalEvidences', ref, 'Evidence', input.evidenceRefs);
    });
  },

  async RegisterStrategyVersion(input, context) {
    assertGovernanceWritableKey('StrategyVersion', input.versionId);
    const ref = { type: 'StrategyVersion', id: input.versionId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        versionId: input.versionId, title: input.title, strategyRef: input.strategy.id, proposalRef: input.proposalRef,
        codeDigest: input.codeDigest, modelDigest: input.modelDigest, parameterDigest: input.parameterDigest,
        scope: input.scope, evidenceRefs: input.evidenceRefs,
      }));
      await graph.link({ type: 'StrategyVersionStrategy', from: ref, to: input.strategy });
      if (input.proposalRef) await safeLink(graph, { type: 'StrategyVersionProposal', from: ref, to: { type: 'StrategyProposal', id: input.proposalRef } });
      await linkIdList(graph, 'StrategyVersionEvidences', ref, 'Evidence', input.evidenceRefs);
    });
  },

  async RegisterValidationProtocol(input, context) {
    const ref = { type: 'ValidationProtocol', id: input.protocolId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        protocolId: input.protocolId, title: input.title, version: input.version, outOfSample: input.outOfSample,
        costs: input.costs, robustness: input.robustness, paperShadow: input.paperShadow, thresholds: input.thresholds, frozenAt: input.frozenAt,
      }));
    });
  },

  async RegisterPortfolio(input, context) {
    assertGovernanceWritableKey('Portfolio', input.portfolioId);
    const ref = { type: 'Portfolio', id: input.portfolioId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        portfolioId: input.portfolioId, title: input.title, kind: input.kind, benchmark: input.benchmark,
        objective: input.objective, currency: input.currency, status: input.status ?? 'active',
      }));
    });
  },

  async RegisterExecutionVenue(input, context) {
    assertGovernanceWritableKey('ExecutionVenue', input.venueId);
    const ref = { type: 'ExecutionVenue', id: input.venueId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        venueId: input.venueId, title: input.title, kind: input.kind, rulesVersion: input.rulesVersion, status: input.status ?? 'active',
        exchangeModel: input.exchangeModel, chainId: input.chainId, networkFamily: input.networkFamily,
        protocolId: input.protocolId, deploymentVersion: input.deploymentVersion,
        settlementChainId: input.settlementChainId, settlementModel: input.settlementModel, custodyModel: input.custodyModel,
      }));
    });
  },

  async RegisterTradingAccount(input, context) {
    assertGovernanceWritableKey('TradingAccount', input.accountId);
    const ref = { type: 'TradingAccount', id: input.accountId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        accountId: input.accountId, title: input.title, venueRef: input.venueRef, environmentRef: input.environmentRef,
        accountMode: input.accountMode, permissionRef: input.permissionRef,
      }));
      await safeLink(graph, { type: 'TradingAccountVenue', from: ref, to: { type: 'ExecutionVenue', id: input.venueRef } });
      await safeLink(graph, { type: 'TradingAccountEnvironment', from: ref, to: { type: 'DeploymentEnvironment', id: input.environmentRef } });
    });
  },

  async RegisterPortfolioSnapshot(input, context) {
    assertGovernanceWritableKey('PortfolioSnapshot', input.snapshotId);
    const ref = { type: 'PortfolioSnapshot', id: input.snapshotId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        snapshotId: input.snapshotId, title: input.title, portfolioRef: input.portfolioRef,
        revision: input.revision, takenAt: input.takenAt, hash: input.hash, reconciled: input.reconciled,
      }));
    });
  },

  async RegisterRiskPolicy(input, context) {
    assertGovernanceWritableKey('RiskPolicy', input.policyId);
    const ref = { type: 'RiskPolicy', id: input.policyId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        policyId: input.policyId, title: input.title, version: input.version, scope: input.scope,
        authority: input.authority, validFrom: input.validFrom, validUntil: input.validUntil,
      }));
    });
  },

  async RegisterDeploymentEnvironment(input, context) {
    const ref = { type: 'DeploymentEnvironment', id: input.environmentId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        environmentId: input.environmentId, title: input.title, kind: input.kind, isolationBoundary: input.isolationBoundary,
        allowedResourceScopeRefs: input.allowedResourceScopeRefs, status: input.status ?? 'active',
      }));
      await linkIdList(graph, 'DeploymentEnvironmentAllowedResourceScopes', ref, 'CloudScope', input.allowedResourceScopeRefs);
    });
  },

  async RegisterServiceDeployment(input, context) {
    const ref = { type: 'ServiceDeployment', id: input.deploymentId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        deploymentId: input.deploymentId, title: input.title, environmentRef: input.environment.id,
        desiredVersion: input.desiredVersion, observedVersion: input.observedVersion, health: input.health ?? 'unknown',
      }));
      await graph.link({ type: 'ServiceDeploymentDeployedToEnvironment', from: ref, to: input.environment });
    });
  },

  async RegisterTradingRuntime(input, context) {
    assertGovernanceWritableKey('TradingRuntime', input.runtimeId);
    const ref = { type: 'TradingRuntime', id: input.runtimeId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        runtimeId: input.runtimeId, title: input.title, engineVersion: input.engineVersion,
        serviceDeploymentRef: input.serviceDeploymentRef, health: input.health ?? 'unknown',
      }));
      await safeLink(graph, { type: 'TradingRuntimeServiceDeployment', from: ref, to: { type: 'ServiceDeployment', id: input.serviceDeploymentRef } });
    });
  },

  async RegisterBacktestReport(input, context) {
    assertGovernanceWritableKey('BacktestReport', input.reportId);
    const ref = { type: 'BacktestReport', id: input.reportId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        reportId: input.reportId, title: input.title, version: input.version, datasetVersionRef: input.datasetVersionRef,
        method: input.method, returnSummary: input.returnSummary, volumeSummary: input.volumeSummary,
        costSummary: input.costSummary, riskSummary: input.riskSummary, limitations: input.limitations, markings: input.markings,
      }));
      if (input.datasetVersionRef) await safeLink(graph, { type: 'BacktestReportDatasetVersion', from: ref, to: { type: 'DatasetVersion', id: input.datasetVersionRef } });
    });
  },

  // --- §6.5 Research & Data Lifecycle Governance ---
  async CreateStudy(input, context) {
    const ref = { type: 'Study', id: input.studyId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        studyId: input.studyId, title: input.title, problem: input.problem, owner: input.owner,
        objectives: input.objectives, measurement: input.measurement, constraints: input.constraints,
        complianceLimits: input.complianceLimits, budgetRef: input.budgetRef, periodFrom: input.periodFrom,
        periodTo: input.periodTo, stopCriteria: input.stopCriteria, datasetVersionRefs: input.datasetVersionRefs, state: 'Proposed',
      }));
      if (input.budgetRef) await safeLink(graph, { type: 'StudyBudget', from: ref, to: { type: 'Budget', id: input.budgetRef } });
      await linkIdList(graph, 'StudyUsesDataset', ref, 'DatasetVersion', input.datasetVersionRefs);
    });
  },

  async RegisterHypothesis(input, context) {
    const ref = { type: 'Hypothesis', id: input.hypothesisId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        hypothesisId: input.hypothesisId, title: input.title, studyRef: input.study.id,
        statement: input.statement, conditions: input.conditions, method: input.method, source: input.source,
      }));
      await graph.link({ type: 'HypothesisStudy', from: ref, to: input.study });
    });
  },

  async StartStudyPlanning({ study }, context) {
    return context.edit(study, async graph => {
      const current = await graph.read(study);
      await graph.edit(study, current.revision, { state: 'Planning' });
    });
  },

  async SubmitResearchPlan(input, context) {
    const planRef = { type: 'ResearchPlanVersion', id: input.planVersionId };
    return context.edit(planRef, async graph => {
      const currentStudy = await graph.read(input.study);
      await graph.create(planRef, clean({
        planVersionId: input.planVersionId, title: input.title, studyRef: input.study.id, version: input.version,
        proposedBy: input.proposedBy, methods: input.methods, dependencies: input.dependencies,
        datasetVersionRefs: input.datasetVersionRefs, environmentSpecRef: input.environmentSpecRef,
        codeDigest: input.codeDigest, capabilityRefs: input.capabilityRefs, budgetRef: input.budgetRef,
        validationProtocol: input.validationProtocol,
        addressedDirectiveRefs: input.addressedDirectiveRefs,
        directiveComplianceRationale: input.directiveComplianceRationale,
        approvalState: 'proposed',
      }));
      await graph.link({ type: 'ResearchPlanVersionStudy', from: planRef, to: input.study });
      if (input.budgetRef) await safeLink(graph, { type: 'ResearchPlanVersionBudget', from: planRef, to: { type: 'Budget', id: input.budgetRef } });
      if (input.environmentSpecRef) await safeLink(graph, { type: 'ResearchPlanVersionEnvironmentSpec', from: planRef, to: { type: 'ResearchEnvironmentSpec', id: input.environmentSpecRef } });
      await linkIdList(graph, 'ResearchPlanVersionDatasetVersions', planRef, 'DatasetVersion', input.datasetVersionRefs);
      await linkIdList(graph, 'ResearchPlanVersionCapabilities', planRef, 'ResourceCapability', input.capabilityRefs);
      await linkIdList(graph, 'ResearchPlanVersionAddressedDirectives', planRef, 'LearningDirective', input.addressedDirectiveRefs);
      await graph.edit(input.study, currentStudy.revision, { state: 'AwaitingPlanApproval' });
    });
  },

  async RecordLearningDirective(input, context) {
    const ref = { type: 'LearningDirective', id: input.directiveId };
    return context.edit(ref, async graph => {
      const derived = await deriveDirectiveMarkings(graph, { findingRefs: input.findingRefs, evidenceRefs: input.evidenceRefs });
      if (!derived.ok) throw new Error('LearningDirective cited Finding or Evidence report could not be resolved');
      const submittedMarkings = Array.isArray(input.markings) ? input.markings : [];
      const mergedMarkings = [...new Set([...derived.markings, ...submittedMarkings])].sort();
      await graph.create(ref, clean({
        directiveId: input.directiveId,
        title: input.title,
        status: input.status ?? 'active',
        scope: input.scope,
        summary: input.summary,
        falsifiedClaim: input.falsifiedClaim,
        evidenceRefs: input.evidenceRefs,
        findingRefs: input.findingRefs,
        supersededByRef: input.supersededByRef,
        recordedAt: input.recordedAt ?? new Date().toISOString(),
        recordedBy: input.recordedBy ?? (actorOf(context) || undefined),
        markings: mergedMarkings,
      }));
      await linkIdList(graph, 'LearningDirectiveEvidences', ref, 'Evidence', input.evidenceRefs);
      await linkIdList(graph, 'LearningDirectiveFindings', ref, 'Finding', input.findingRefs);
      if (input.supersededByRef) {
        await safeLink(graph, { type: 'LearningDirectiveSupersededBy', from: ref, to: { type: 'LearningDirective', id: input.supersededByRef } });
      }
    });
  },

  async SupersedeLearningDirective({ directive, status, supersededByRef }, context) {
    return context.edit(directive, async graph => {
      const current = await graph.read(directive);
      await graph.edit(directive, current.revision, clean({
        status,
        supersededByRef,
      }));
      if (supersededByRef) {
        await replaceLink(graph, 'LearningDirectiveSupersededBy', 'supersededBy', directive, { type: 'LearningDirective', id: supersededByRef });
      }
    });
  },

  async ApproveResearchPlan({ study, plan: planRef, approver }, context) {
    return context.edit(study, async graph => {
      const [currentStudy, currentPlan] = await Promise.all([graph.read(study), graph.read(planRef)]);
      await graph.edit(planRef, currentPlan.revision, { approvalState: 'approved', approvedBy: approver });
      await graph.edit(study, currentStudy.revision, { state: 'Executing' });
    });
  },

  async RecordResearchEvidence(input, context) {
    assertGovernanceWritableKey('Evidence', input.evidenceId);
    const ref = { type: 'Evidence', id: input.evidenceId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        evidenceId: input.evidenceId, title: input.title, studyRef: input.study.id, kind: input.kind,
        source: input.source, digest: input.digest, receiptRef: input.receiptRef, reportRef: input.reportRef,
      }));
      await graph.link({ type: 'EvidenceStudy', from: ref, to: input.study });
      if (input.receiptRef) await safeLink(graph, { type: 'EvidenceReceipt', from: ref, to: { type: 'ExecutionReceipt', id: input.receiptRef } });
      if (input.reportRef) await safeLink(graph, { type: 'EvidenceReport', from: ref, to: { type: 'BacktestReport', id: input.reportRef } });
    });
  },

  async RecordResearchEvaluation(input, context) {
    assertGovernanceWritableKey('ResearchEvaluation', input.evaluationId);
    const ref = { type: 'ResearchEvaluation', id: input.evaluationId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        evaluationId: input.evaluationId, title: input.title, studyRef: input.study.id, reportRef: input.report.id,
        protocolVersion: input.protocolVersion, conclusion: input.conclusion, failureReasons: input.failureReasons,
        thresholdResults: input.thresholdResults, evidenceRefs: input.evidenceRefs, evaluatorRole: input.evaluatorRole, markings: input.markings,
      }));
      await graph.linkBatch([
        { type: 'ResearchEvaluationStudy', from: ref, to: input.study },
        { type: 'ResearchEvaluationReport', from: ref, to: input.report },
      ]);
      await linkIdList(graph, 'ResearchEvaluationEvidences', ref, 'Evidence', input.evidenceRefs);
    });
  },

  async AdvanceStudyLifecycle({ study, targetState }, context) {
    return context.edit(study, async graph => {
      const current = await graph.read(study);
      await graph.edit(study, current.revision, { state: targetState });
    });
  },

  async ConcludeStudy(input, context) {
    const decisionRef = { type: 'ResearchDecision', id: input.decisionId };
    return context.edit(input.study, async graph => {
      const currentStudy = await graph.read(input.study);
      await graph.create(decisionRef, clean({
        decisionId: input.decisionId, title: input.title, studyRef: input.study.id, decision: input.decision,
        reason: input.reason, basisVersion: input.basisVersion, approvalRef: input.approvalRef,
      }));
      await graph.link({ type: 'ResearchDecisionStudy', from: decisionRef, to: input.study });
      await graph.edit(input.study, currentStudy.revision, { state: 'Concluded' });
    });
  },

  async RequestDataPreparation(input, context) {
    const ref = { type: 'DataPreparationRequest', id: input.requestId };
    return context.edit(ref, async graph => {
      await graph.create(ref, {
        requestId: input.requestId, title: input.title, studyRef: input.study.id, datasetRef: input.dataset.id,
        requestedBy: input.requestedBy, state: 'Requested',
      });
      await graph.linkBatch([
        { type: 'DataPreparationRequestStudy', from: ref, to: input.study },
        { type: 'DataPreparationRequestDataset', from: ref, to: input.dataset },
      ]);
    });
  },

  async SubmitDataPreparation({ request }, context) {
    return context.edit(request, async graph => {
      const current = await graph.read(request);
      await graph.edit(request, current.revision, { state: 'AwaitingPermission' });
    });
  },

  async AdvanceDataPreparation({ request, targetState }, context) {
    return context.edit(request, async graph => {
      const current = await graph.read(request);
      await graph.edit(request, current.revision, { state: targetState });
    });
  },

  async ResolveDataPreparation({ request, targetState, qualityReportId }, context) {
    return context.edit(request, async graph => {
      const current = await graph.read(request);
      await graph.edit(request, current.revision, clean({ state: targetState, qualityReportRef: qualityReportId }));
      if (qualityReportId) await replaceLink(graph, 'DataPreparationRequestQualityReport', 'qualityReport', request, { type: 'DataQualityReport', id: qualityReportId });
    });
  },

  async ClaimHoldout(input, context) {
    assertGovernanceWritableKey('ValidationSplit', input.splitId);
    const win = parseWindow(input.rangeFrom, input.rangeTo);
    if (!win?.days?.length) throw new Error('ClaimHoldout requires real, ordered UTC dates within 366 days');
    const ref = { type: 'ValidationSplit', id: input.splitId };
    const rule = JSON.stringify({
      kind: 'holdout_claim',
      state: 'active',
      studyRef: input.study.id,
      datasetRef: input.dataset.id,
      datasetVersionRef: input.datasetVersionRef ?? null,
      statement: input.statement ?? `${input.dataset.id} ${win.from.day}..${win.to.day} is untouched`,
      claimedAt: new Date().toISOString(),
    });
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        splitId: input.splitId,
        title: input.title,
        datasetVersionRef: input.datasetVersionRef,
        role: 'holdout',
        rangeFrom: win.from.iso,
        rangeTo: win.to.iso,
        rule,
        frozen: true,
      }));
      if (input.datasetVersionRef) {
        await safeLink(graph, { type: 'ValidationSplitReferences', from: ref, to: { type: 'DatasetVersion', id: input.datasetVersionRef } });
      }
    });
  },

  async WithdrawHoldoutClaim({ split, reason }, context) {
    return context.edit(split, async graph => {
      const current = await graph.read(split);
      const parsed = parseJsonObject(current.properties?.rule) ?? {};
      const nextRule = JSON.stringify(clean({
        ...parsed,
        kind: parsed.kind ?? 'holdout_claim',
        state: 'withdrawn',
        ...(parsed.v1Type === 'HoldoutClaim' ? { v1State: 'withdrawn' } : {}),
        withdrawnAt: new Date().toISOString(),
        reason,
      }));
      await graph.edit(split, current.revision, { frozen: false, rule: nextRule });
    });
  },

  async RecordDataExposure(input, context) {
    assertGovernanceWritableKey('DataExposureRecord', input.exposureId);
    const ref = { type: 'DataExposureRecord', id: input.exposureId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        exposureId: input.exposureId, title: input.title, principalRef: input.principalRef, studyRef: input.studyRef,
        experimentRef: input.experimentRef, datasetVersionRef: input.datasetVersion.id, splitRef: input.splitRef,
        rangeFrom: input.rangeFrom, rangeTo: input.rangeTo, purpose: input.purpose, exposedAt: input.exposedAt,
      }));
      await graph.link({ type: 'DataExposureRecordDatasetVersion', from: ref, to: input.datasetVersion });
      await safeLink(graph, { type: 'DataExposureRecordStudy', from: ref, to: { type: 'Study', id: input.studyRef } });
      if (input.experimentRef) await safeLink(graph, { type: 'DataExposureRecordExperiment', from: ref, to: { type: 'Experiment', id: input.experimentRef } });
      if (input.splitRef) {
        const splitObj = await safeRead(graph, { type: 'ValidationSplit', id: input.splitRef });
        if (splitObj) {
          await graph.link({ type: 'DataExposureRecordSplit', from: ref, to: splitObj.ref });
          const info = splitHoldoutInfo(splitObj);
          if (info.isHoldout && info.active && HOLDOUT_PURPOSE_RE.test(String(input.purpose ?? '').trim())) {
            const nextRule = JSON.stringify({
              ...(info.ruleObj ?? { kind: 'holdout_claim', studyRef: input.studyRef }),
              state: 'scored',
              ...(info.ruleObj?.v1Type === 'HoldoutClaim' ? { v1State: 'scored', scoredBy: input.exposureId } : {}),
              scoredByExposureId: input.exposureId,
              scoredAt: input.exposedAt,
            });
            await graph.edit(splitObj.ref, splitObj.revision, { rule: nextRule, frozen: true });
          }
        }
      }
    });
  },

  // --- §4.6 & §8.2 Compute Governance ---
  async RequestComputeLease(input, context) {
    const ref = { type: 'ComputeLease', id: input.leaseId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        leaseId: input.leaseId, title: input.title, requestId: input.requestId, studyRef: input.study.id,
        poolRef: input.poolRef, budgetRef: input.budget.id, expiresAt: input.expiresAt,
        desiredState: 'allocated', observedState: 'requested', state: 'Requested',
      }));
      await graph.linkBatch([
        { type: 'StudyHasComputeLeases', from: ref, to: input.study },
        { type: 'ComputeLeaseChargedAgainst', from: ref, to: input.budget },
      ]);
    });
  },

  async AuthorizeComputeLease({ lease }, context) {
    return context.edit(lease, async graph => {
      const current = await graph.read(lease);
      await graph.edit(lease, current.revision, { state: 'Authorized' });
    });
  },

  async ReserveComputeBudget({ lease, estimatedAmount }, context) {
    return context.edit(lease, async graph => {
      const current = await graph.read(lease);
      const budget = (await graph.follow(lease, 'budget'))[0];
      if (!budget) throw new Error('ComputeLease has no linked Budget');
      const nextCommitted = (budget.properties.committed ?? 0) + estimatedAmount;
      const { limit, spent = 0 } = budget.properties;
      if (typeof estimatedAmount !== 'number' || !Number.isFinite(estimatedAmount) || estimatedAmount < 0
        || typeof limit !== 'number' || !Number.isFinite(limit)
        || !(spent + nextCommitted <= limit)) {
        throw new Error('ComputeLease exceeds the Budget limit');
      }
      await graph.edit(budget.ref, budget.revision, { committed: nextCommitted });
      await graph.edit(lease, current.revision, { reservedAmount: estimatedAmount, state: 'BudgetReserved' });
    });
  },

  async StartComputeAllocation({ lease }, context) {
    return context.edit(lease, async graph => {
      const current = await graph.read(lease);
      await graph.edit(lease, current.revision, { state: 'Allocating' });
    });
  },

  async RecordComputeAllocated({ lease, receipt, externalLeaseId, allocationRef }, context) {
    return context.edit(lease, async graph => {
      const [current, receiptObj] = await Promise.all([graph.read(lease), graph.read(receipt)]);
      if (receiptObj.properties.externalId !== externalLeaseId) {
        throw new Error(`RecordComputeAllocated externalLeaseId "${externalLeaseId}" does not match verified receipt externalId "${receiptObj.properties.externalId}"`);
      }
      await graph.edit(lease, current.revision, clean({
        state: 'Allocated', externalLeaseId, allocationRef: allocationRef ?? externalLeaseId,
        allocationReceiptRef: receipt.id, observedState: 'allocated',
      }));
      await replaceLink(graph, 'ComputeLeaseAllocationReceipt', 'allocationReceipt', lease, receipt);
    });
  },

  async RequestComputeRelease({ lease }, context) {
    return context.edit(lease, async graph => {
      const current = await graph.read(lease);
      await graph.edit(lease, current.revision, { desiredState: 'released', state: 'Releasing' });
    });
  },

  async RecordComputeReleased({ lease, receipt }, context) {
    return context.edit(lease, async graph => {
      const current = await graph.read(lease);
      await graph.edit(lease, current.revision, { observedState: 'released', releaseReceiptRef: receipt.id, state: 'Released' });
      await replaceLink(graph, 'ComputeLeaseReleaseReceipt', 'releaseReceipt', lease, receipt);
    });
  },

  async FailComputeLease({ lease, observedState }, context) {
    return context.edit(lease, async graph => {
      const current = await graph.read(lease);
      await graph.edit(lease, current.revision, clean({ observedState: observedState ?? 'failed', state: 'Failed' }));
    });
  },

  async ReconcileComputeLease(input, context) {
    if (input.actualCost !== undefined && (typeof input.actualCost !== 'number' || !Number.isFinite(input.actualCost) || input.actualCost < 0)) {
      throw new Error('ReconcileComputeLease actualCost must be a finite non-negative number');
    }
    return context.edit(input.lease, async graph => {
      const current = await graph.read(input.lease);
      const budget = (await graph.follow(input.lease, 'budget'))[0];
      if (input.currency && budget?.properties?.currency && input.currency !== budget.properties.currency) {
        throw new Error(`ReconcileComputeLease currency "${input.currency}" does not match Budget currency "${budget.properties.currency}"`);
      }
      if (input.usageId && input.meteredQuantity !== undefined && input.unit && input.currency) {
        const usageRef = { type: 'UsageRecord', id: input.usageId };
        await graph.create(usageRef, clean({
          usageId: input.usageId, title: `Usage for ${input.lease.id}`, allocationRef: input.lease.id,
          meteredQuantity: input.meteredQuantity, unit: input.unit, actualCost: input.actualCost,
          currency: input.currency, sourceReceiptRef: input.sourceReceiptId,
        }));
        await graph.link({ type: 'UsageRecordAllocation', from: usageRef, to: input.lease });
        if (input.sourceReceiptId) await safeLink(graph, { type: 'UsageRecordSourceReceipt', from: usageRef, to: { type: 'ExecutionReceipt', id: input.sourceReceiptId } });
      }
      const reserved = typeof current.properties.reservedAmount === 'number' && Number.isFinite(current.properties.reservedAmount)
        ? Math.max(0, current.properties.reservedAmount)
        : 0;
      const actualCost = typeof input.actualCost === 'number' ? input.actualCost : 0;
      if ((reserved > 0 || actualCost > 0) && budget) {
        const spent = (budget.properties.spent ?? 0) + actualCost;
        const committed = Math.max(0, (budget.properties.committed ?? 0) - reserved);
        await graph.edit(budget.ref, budget.revision, { spent, committed });
      }
      await graph.edit(input.lease, current.revision, { state: 'Reconciled' });
    });
  },

  async CreateResearchEnvironment(input, context) {
    const ref = { type: 'ResearchEnvironmentInstance', id: input.environmentInstanceId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        environmentInstanceId: input.environmentInstanceId, title: input.title, environmentSpecRef: input.environmentSpecRef,
        computeLeaseRef: input.computeLease.id, health: 'unknown', expiresAt: input.expiresAt, state: 'Preparing',
      }));
      await graph.link({ type: 'ResearchEnvironmentInstanceRunsOn', from: ref, to: input.computeLease });
    });
  },

  async VerifyResearchEnvironment({ environment, targetState, receiptId, health }, context) {
    return context.edit(environment, async graph => {
      const current = await graph.read(environment);
      if (targetState === 'Ready' || receiptId) {
        if (!receiptId) throw new Error('Ready environment requires a verified startup ExecutionReceipt');
        const receipt = await graph.read({ type: 'ExecutionReceipt', id: receiptId });
        if (!receiptVerified(receipt.properties, READY_RECEIPT_RULE.statuses, {
          expectedOperations: READY_RECEIPT_RULE.operations,
          forbiddenPrefixes: READY_RECEIPT_RULE.forbiddenPrefixes,
        })) throw new Error('Startup ExecutionReceipt failed verification');
        if (targetState === 'Ready') {
          await replaceLink(graph, 'ResearchEnvironmentInstanceStartupReceipt', 'startupReceipt', environment, receipt.ref);
        }
      }
      await graph.edit(environment, current.revision, clean({
        state: targetState,
        startupReceiptRef: receiptId,
        health: health ?? (targetState === 'Ready' ? 'healthy' : undefined),
      }));
    });
  },

  async RetireResearchEnvironment({ environment, targetState }, context) {
    return context.edit(environment, async graph => {
      const current = await graph.read(environment);
      await graph.edit(environment, current.revision, { state: targetState, health: targetState === 'Failed' ? 'unhealthy' : 'unknown' });
    });
  },

  async RecordComputeJob(input, context) {
    const ref = { type: 'ComputeJob', id: input.jobId };
    return context.edit(ref, async graph => {
      const existing = await safeRead(graph, ref);
      let resolvedExpRef;
      let expReadPermDenied = false;
      if (input.experimentRef !== undefined) {
        const expRef = { type: 'Experiment', id: input.experimentRef };
        try {
          await graph.read(expRef);
          resolvedExpRef = expRef;
        } catch (err) {
          if (err?.name === 'PermissionDenied' || err?.status === 403) {
            // Caller (e.g. infrastructure-agent) does not hold Research domain read grants:
            // preserve the experimentRef key on ComputeJob without weakening least-privilege RBAC.
            expReadPermDenied = true;
          } else if (err?.name === 'NotFound' || err?.status === 404) {
            throw new Error(`RecordComputeJob experimentRef "${input.experimentRef}" does not reference an existing Experiment`);
          } else {
            throw err;
          }
        }
      }
      const props = clean({
        jobId: input.jobId, title: input.title, kind: input.kind, experimentRef: input.experimentRef,
        envInstanceRef: input.envInstance.id, capabilityRef: input.capabilityRef, budgetRef: input.budget.id,
        inputDigest: input.inputDigest, externalJobId: input.externalJobId, status: input.status,
        artifactRefs: input.artifactRefs, executionReceiptRef: input.receipt.id,
      });
      if (existing) {
        await graph.edit(ref, existing.revision, props);
        await replaceLink(graph, 'ComputeJobExecutesIn', 'envInstance', ref, input.envInstance);
        await replaceLink(graph, 'ComputeJobChargedAgainst', 'budget', ref, input.budget);
      } else {
        await graph.create(ref, props);
        await graph.linkBatch([
          { type: 'ComputeJobExecutesIn', from: ref, to: input.envInstance },
          { type: 'ComputeJobChargedAgainst', from: ref, to: input.budget },
        ]);
      }
      await replaceLink(graph, 'ComputeJobExecutionReceipt', 'executionReceipt', ref, input.receipt);
      if (resolvedExpRef) {
        await replaceLink(graph, 'ComputeJobExperiment', 'experiment', ref, resolvedExpRef);
      } else if (!expReadPermDenied && existing?.properties?.experimentRef && input.experimentRef === undefined) {
        try {
          await replaceLink(graph, 'ComputeJobExperiment', 'experiment', ref, undefined);
        } catch (err) {
          if (err?.name !== 'PermissionDenied' && err?.status !== 403) throw err;
        }
      }
      await linkIdList(graph, 'ComputeJobProducesArtifacts', ref, 'SoftwareArtifact', input.artifactRefs);
    });
  },

  // --- §7.2 & §7.3 Strategy Validation, Portfolio, Risk & Governance-Only Deployment/Resume ---
  async SubmitStrategyValidation(input, context) {
    const ref = { type: 'StrategyValidation', id: input.validationId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        validationId: input.validationId, title: input.title, versionRef: input.version.id, protocolRef: input.protocol.id,
        proposalRef: input.proposalRef, environment: input.environment, windowFrom: input.windowFrom, windowTo: input.windowTo, state: 'Submitted',
      }));
      await graph.linkBatch([
        { type: 'StrategyValidationVersion', from: ref, to: input.version },
        { type: 'StrategyValidationProtocol', from: ref, to: input.protocol },
      ]);
      if (input.proposalRef) await safeLink(graph, { type: 'StrategyValidationProposal', from: ref, to: { type: 'StrategyProposal', id: input.proposalRef } });
    });
  },

  async AdvanceStrategyValidation({ validation, targetState, conclusion }, context) {
    return context.edit(validation, async graph => {
      const current = await graph.read(validation);
      await graph.edit(validation, current.revision, clean({ state: targetState, conclusion }));
    });
  },

  async RecordPromotionDecision(input, context) {
    const ref = { type: 'PromotionDecision', id: input.promotionId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        promotionId: input.promotionId, title: input.title, versionRef: input.version.id, validationRef: input.validation.id,
        environment: input.environment, thresholds: input.thresholds, approver: input.approver,
        conclusion: input.conclusion, validUntil: input.validUntil,
      }));
      await graph.linkBatch([
        { type: 'PromotionDecisionVersion', from: ref, to: input.version },
        { type: 'PromotionDecisionValidation', from: ref, to: input.validation },
      ]);
    });
  },

  async RequestAllocationProposal(input, context) {
    const ref = { type: 'AllocationProposal', id: input.proposalId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        proposalId: input.proposalId, title: input.title, versionRef: input.version.id, validationRef: input.validation.id,
        portfolioRef: input.portfolio.id, amount: input.amount, currency: input.currency, riskLimits: input.riskLimits, state: 'Requested',
      }));
      await graph.linkBatch([
        { type: 'AllocationProposalVersion', from: ref, to: input.version },
        { type: 'AllocationProposalValidation', from: ref, to: input.validation },
        { type: 'AllocationProposalPortfolio', from: ref, to: input.portfolio },
      ]);
    });
  },

  async AdvanceAllocationProposal({ proposal, targetState, portfolioSnapshotId }, context) {
    return context.edit(proposal, async graph => {
      const current = await graph.read(proposal);
      await graph.edit(proposal, current.revision, clean({ state: targetState, portfolioSnapshotRef: portfolioSnapshotId }));
      if (portfolioSnapshotId) await replaceLink(graph, 'AllocationProposalPortfolioSnapshot', 'portfolioSnapshot', proposal, { type: 'PortfolioSnapshot', id: portfolioSnapshotId });
    });
  },

  async ApproveAllocationProposal({ proposal }, context) {
    return context.edit(proposal, async graph => {
      const current = await graph.read(proposal);
      await graph.edit(proposal, current.revision, { state: 'Approved' });
    });
  },

  async RejectOrExpireAllocationProposal({ proposal, targetState }, context) {
    return context.edit(proposal, async graph => {
      const current = await graph.read(proposal);
      await graph.edit(proposal, current.revision, { state: targetState });
    });
  },

  async RecordRiskAssessment(input, context) {
    const ref = { type: 'RiskAssessment', id: input.assessmentId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        assessmentId: input.assessmentId, title: input.title, portfolioSnapshotRef: input.portfolioSnapshot.id,
        strategyVersionRef: input.strategyVersion.id, allocationProposalRef: input.allocationProposal.id,
        policyRef: input.policy.id, artifactDigest: input.artifactDigest, dataAsOf: input.dataAsOf,
        result: input.result, validUntil: input.validUntil, evidenceRefs: input.evidenceRefs,
      }));
      await graph.linkBatch([
        { type: 'RiskAssessmentPortfolioSnapshot', from: ref, to: input.portfolioSnapshot },
        { type: 'RiskAssessmentStrategyVersion', from: ref, to: input.strategyVersion },
        { type: 'RiskAssessmentAllocationProposal', from: ref, to: input.allocationProposal },
        { type: 'RiskAssessmentPolicy', from: ref, to: input.policy },
      ]);
      await linkIdList(graph, 'RiskAssessmentEvidences', ref, 'Evidence', input.evidenceRefs);
    });
  },

  async RecordRiskApproval(input, context) {
    const ref = { type: 'RiskApproval', id: input.approvalId };
    return context.edit(ref, async graph => {
      await graph.create(ref, {
        approvalId: input.approvalId, title: input.title, assessmentRef: input.assessment.id, approver: input.approver,
        portfolioRevision: input.portfolioRevision, deploymentDigest: input.deploymentDigest, amount: input.amount, validUntil: input.validUntil,
      });
      await graph.link({ type: 'RiskApprovalAssessment', from: ref, to: input.assessment });
    });
  },

  async RequestDeployment(input, context) {
    const requester = actorOf(context);
    if (!requester) throw new Error('RequestDeployment requires an authenticated principal');
    const ref = { type: 'StrategyDeployment', id: input.deploymentId };
    return context.edit(ref, async graph => {
      await graph.create(ref, {
        deploymentId: input.deploymentId, title: input.title, strategyVersionRef: input.strategyVersion.id,
        targetPortfolioRef: input.targetPortfolio.id, tradingAccountRef: input.tradingAccount.id,
        targetRuntimeDeploymentRef: input.targetRuntimeDeploymentRef, environmentRef: input.environmentRef,
        allocationProposalRef: input.allocationProposal.id, desiredState: 'active', observedState: 'unknown',
        configDigest: input.configDigest, requestedBy: requester, state: 'Requested',
      });
      await graph.linkBatch([
        { type: 'StrategyDeploymentStrategyVersion', from: ref, to: input.strategyVersion },
        { type: 'StrategyDeploymentTargetPortfolio', from: ref, to: input.targetPortfolio },
        { type: 'StrategyDeploymentTradingAccount', from: ref, to: input.tradingAccount },
        { type: 'StrategyDeploymentAllocationProposal', from: ref, to: input.allocationProposal },
      ]);
      await safeLink(graph, { type: 'StrategyDeploymentTargetRuntimeDeployment', from: ref, to: { type: 'ServiceDeployment', id: input.targetRuntimeDeploymentRef } });
      await safeLink(graph, { type: 'StrategyDeploymentEnvironment', from: ref, to: { type: 'DeploymentEnvironment', id: input.environmentRef } });
    });
  },

  async SubmitDeploymentForRisk({ deployment }, context) {
    return context.edit(deployment, async graph => {
      const current = await graph.read(deployment);
      await graph.edit(deployment, current.revision, { state: 'AwaitingPortfolioRisk' });
    });
  },

  async SubmitDeploymentForApproval({ deployment, riskAssessment }, context) {
    return context.edit(deployment, async graph => {
      const current = await graph.read(deployment);
      await graph.edit(deployment, current.revision, { riskAssessmentRef: riskAssessment.id, state: 'AwaitingApproval' });
      await replaceLink(graph, 'StrategyDeploymentRiskAssessment', 'riskAssessment', deployment, riskAssessment);
    });
  },

  async ApproveDeployment({ deployment, riskApproval }, context) {
    return context.edit(deployment, async graph => {
      const current = await graph.read(deployment);
      await graph.edit(deployment, current.revision, { approvalRef: riskApproval.id, state: 'Authorized' });
      await replaceLink(graph, 'StrategyDeploymentApproval', 'approval', deployment, riskApproval);
    });
  },

  async ActivateStrategy({ deployment }, context) {
    return context.edit(deployment, async graph => {
      const current = await graph.read(deployment);
      await graph.edit(deployment, current.revision, { desiredState: 'active', state: 'Activating' });
    });
  },

  async RecordDeploymentActivated({ deployment, receipt, externalDeploymentId }, context) {
    return context.edit(deployment, async graph => {
      const [current, receiptObj] = await Promise.all([graph.read(deployment), graph.read(receipt)]);
      await graph.edit(deployment, current.revision, {
        observedState: 'active', externalDeploymentId, observedAt: receiptObj.properties.observedAt,
        lastReceiptRef: receipt.id, state: 'Active',
      });
      await replaceLink(graph, 'StrategyDeploymentLastReceipt', 'lastReceipt', deployment, receipt);
    });
  },

  async RecordDeploymentActivationFailed({ deployment, receipt }, context) {
    return context.edit(deployment, async graph => {
      const [current, receiptObj] = await Promise.all([graph.read(deployment), graph.read(receipt)]);
      await graph.edit(deployment, current.revision, {
        observedState: 'unknown', observedAt: receiptObj.properties.observedAt, lastReceiptRef: receipt.id, state: 'ActivationFailed',
      });
      await replaceLink(graph, 'StrategyDeploymentLastReceipt', 'lastReceipt', deployment, receipt);
    });
  },

  async RequestSuspendDeployment({ deployment }, context) {
    return context.edit(deployment, async graph => {
      const current = await graph.read(deployment);
      await graph.edit(deployment, current.revision, { desiredState: 'suspended', state: 'SuspensionRequested' });
    });
  },

  async RecordDeploymentSuspended({ deployment, receipt }, context) {
    return context.edit(deployment, async graph => {
      const [current, receiptObj] = await Promise.all([graph.read(deployment), graph.read(receipt)]);
      await graph.edit(deployment, current.revision, {
        observedState: 'suspended', observedAt: receiptObj.properties.observedAt, lastReceiptRef: receipt.id, state: 'Suspended',
      });
      await replaceLink(graph, 'StrategyDeploymentLastReceipt', 'lastReceipt', deployment, receipt);
    });
  },

  async RequestResume({ deployment }, context) {
    const requester = actorOf(context);
    if (!requester) throw new Error('RequestResume requires an authenticated principal');
    return context.edit(deployment, async graph => {
      const current = await graph.read(deployment);
      // Resuming clears prior assessment/approval so fresh risk assessment and four-eyes approval are mandatory.
      // Requester identity is persisted directly from the authenticated principal (never as a synthetic ExecutionReceipt).
      await clearLink(graph, 'StrategyDeploymentRiskAssessment', 'riskAssessment', deployment);
      await clearLink(graph, 'StrategyDeploymentApproval', 'approval', deployment);
      await graph.edit(deployment, current.revision, {
        desiredState: 'active', riskAssessmentRef: undefined, approvalRef: undefined,
        requestedBy: requester, state: 'AwaitingPortfolioRisk',
      });
    });
  },

  async RequestRetireDeployment({ deployment }, context) {
    return context.edit(deployment, async graph => {
      const current = await graph.read(deployment);
      await graph.edit(deployment, current.revision, { desiredState: 'retired', state: 'RetirementRequested' });
    });
  },

  async RecordDeploymentRetired({ deployment, receipt }, context) {
    return context.edit(deployment, async graph => {
      const [current, receiptObj] = await Promise.all([graph.read(deployment), graph.read(receipt)]);
      await graph.edit(deployment, current.revision, {
        observedState: 'retired', observedAt: receiptObj.properties.observedAt, lastReceiptRef: receipt.id, state: 'Retired',
      });
      await replaceLink(graph, 'StrategyDeploymentLastReceipt', 'lastReceipt', deployment, receipt);
    });
  },

  async BlockOrCancelDeployment({ deployment, targetState, receiptId }, context) {
    return context.edit(deployment, async graph => {
      const current = await graph.read(deployment);
      let observedAt;
      if (targetState === 'Retired' || receiptId) {
        if (!receiptId) throw new Error('Confirming cancellation to Retired requires a verified ExecutionReceipt');
        const receipt = await graph.read({ type: 'ExecutionReceipt', id: receiptId });
        if (!receiptVerified(receipt.properties, CANCEL_RECEIPT_RULE.statuses, {
          expectedOperations: CANCEL_RECEIPT_RULE.operations,
          forbiddenPrefixes: CANCEL_RECEIPT_RULE.forbiddenPrefixes,
        })) {
          throw new Error('Cancellation ExecutionReceipt failed verification');
        }
        if (targetState === 'Retired') {
          observedAt = receipt.properties.observedAt;
          await replaceLink(graph, 'StrategyDeploymentLastReceipt', 'lastReceipt', deployment, receipt.ref);
        }
      }
      await graph.edit(deployment, current.revision, clean({
        state: targetState,
        desiredState: targetState === 'CancelRequested' || targetState === 'Retired' ? 'retired' : undefined,
        observedState: targetState === 'Retired' ? 'retired' : undefined,
        lastReceiptRef: targetState === 'Retired' ? receiptId : undefined,
        observedAt,
      }));
    });
  },

  async StartDeploymentReconciliation({ deployment }, context) {
    return context.edit(deployment, async graph => {
      const current = await graph.read(deployment);
      await graph.edit(deployment, current.revision, { state: 'Reconciling' });
    });
  },

  async ResolveDeploymentReconciliation({ deployment, targetState, receiptId }, context) {
    return context.edit(deployment, async graph => {
      const current = await graph.read(deployment);
      const observedMap = { Active: 'active', Suspended: 'suspended', Retired: 'retired', Unknown: 'unknown' };
      let observedAt;
      let verifiedExternalId;
      const effectiveReceiptId = targetState === 'Unknown' ? undefined : receiptId;
      if (effectiveReceiptId) {
        const receipt = await graph.read({ type: 'ExecutionReceipt', id: effectiveReceiptId });
        observedAt = receipt.properties.observedAt;
        // Only verified receipt data may establish externalDeploymentId (never untrusted caller input).
        if (!current.properties.externalDeploymentId && typeof receipt.properties.externalId === 'string' && receipt.properties.externalId.trim()) {
          verifiedExternalId = receipt.properties.externalId.trim();
        }
        await replaceLink(graph, 'StrategyDeploymentLastReceipt', 'lastReceipt', deployment, receipt.ref);
      }
      await graph.edit(deployment, current.revision, clean({
        state: targetState, observedState: observedMap[targetState],
        lastReceiptRef: effectiveReceiptId, observedAt, externalDeploymentId: verifiedExternalId,
      }));
    });
  },

  // --- §8.2 Incident Response & Reconciliation ---
  async OpenRiskIncident(input, context) {
    const ref = { type: 'RiskIncident', id: input.incidentId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        incidentId: input.incidentId, title: input.title, severity: input.severity,
        evidence: input.evidence, deploymentRef: input.deploymentRef, state: 'Detected',
      }));
      if (input.deploymentRef) await safeLink(graph, { type: 'RiskIncidentDeployment', from: ref, to: { type: 'StrategyDeployment', id: input.deploymentRef } });
    });
  },

  async AdvanceRiskIncident({ incident, targetState, receiptId, review }, context) {
    return context.edit(incident, async graph => {
      const current = await graph.read(incident);
      const nextReceipts = receiptId ? [...new Set([...(current.properties.receiptRefs ?? []), receiptId])] : undefined;
      await graph.edit(incident, current.revision, clean({ state: targetState, review, receiptRefs: nextReceipts }));
      if (receiptId) await safeLink(graph, { type: 'RiskIncidentReceipts', from: incident, to: { type: 'ExecutionReceipt', id: receiptId } });
    });
  },

  async OpenSecurityIncident(input, context) {
    const ref = { type: 'SecurityIncident', id: input.incidentId };
    return context.edit(ref, async graph => {
      await graph.create(ref, {
        incidentId: input.incidentId, title: input.title, severity: input.severity,
        scope: input.scope, evidence: input.evidence, state: 'Detected',
      });
    });
  },

  async AdvanceSecurityIncident({ incident, targetState, receiptId }, context) {
    return context.edit(incident, async graph => {
      const current = await graph.read(incident);
      const nextReceipts = receiptId ? [...new Set([...(current.properties.receiptRefs ?? []), receiptId])] : undefined;
      await graph.edit(incident, current.revision, clean({ state: targetState, receiptRefs: nextReceipts }));
      if (receiptId) await safeLink(graph, { type: 'SecurityIncidentReceipts', from: incident, to: { type: 'ExecutionReceipt', id: receiptId } });
    });
  },

  async OpenInfrastructureIncident(input, context) {
    const ref = { type: 'InfrastructureIncident', id: input.incidentId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        incidentId: input.incidentId, title: input.title, resourceRef: input.resourceRef,
        severity: input.severity, evidence: input.evidence, responseOwner: input.responseOwner, state: 'Detected',
      }));
      if (input.resourceRef) await safeLink(graph, { type: 'InfrastructureIncidentResource', from: ref, to: { type: 'InfrastructureResource', id: input.resourceRef } });
    });
  },

  async AdvanceInfrastructureIncident({ incident, targetState, responseOwner, evidence }, context) {
    return context.edit(incident, async graph => {
      const current = await graph.read(incident);
      await graph.edit(incident, current.revision, clean({ state: targetState, responseOwner, evidence }));
    });
  },

  async OpenReconciliationCase(input, context) {
    const ref = { type: 'ReconciliationCase', id: input.caseId };
    return context.edit(ref, async graph => {
      await graph.create(ref, {
        caseId: input.caseId, title: input.title, accountRef: input.account.id,
        runtimeRef: input.runtime.id, evidence: input.evidence, state: 'Opened',
      });
      await graph.linkBatch([
        { type: 'ReconciliationCaseAccount', from: ref, to: input.account },
        { type: 'ReconciliationCaseRuntime', from: ref, to: input.runtime },
      ]);
    });
  },

  async AdvanceReconciliationCase({ reconciliationCase, targetState, evidence }, context) {
    return context.edit(reconciliationCase, async graph => {
      const current = await graph.read(reconciliationCase);
      await graph.edit(reconciliationCase, current.revision, clean({ state: targetState, evidence }));
    });
  },

  async RecordOperationalReview(input, context) {
    const ref = { type: 'OperationalReview', id: input.reviewId };
    return context.edit(ref, async graph => {
      await graph.create(ref, clean({
        reviewId: input.reviewId, title: input.title, deploymentRef: input.deployment.id,
        assessment: input.assessment, recommendations: input.recommendations, outcome: input.outcome,
      }));
      await graph.link({ type: 'OperationalReviewDeployment', from: ref, to: input.deployment });
    });
  },

  // --- §11 Automated Governance / Reconciliation / Alerting Handlers ---
  async ReviewOpportunityCandidate({ candidate }, context) {
    const digest = /^src:fact:candidate:([a-f0-9]{64})$/.exec(candidate?.id)?.[1];
    if (!digest || candidate.type !== 'OpportunityCandidate') throw new Error('Expected a source candidate');
    const ref = { type: 'OperationalReview', id: 'candidate-review:' + digest };
    return context.edit(ref, async graph => {
      const facts = await candidateEvidence(graph, candidate);
      if (!facts) throw new Error('Inconsistent public quote evidence');
      const stress = compareGas(facts, String(2n * BigInt(facts.data.gasPriceWei)));
      const assessment = 'Estimated residual in WETH wei at gas price ' + stress.baselineGasPriceWei + ' wei: '
        + stress.baselineResidualWei + '. Hypothetical at ' + stress.assumedGasPriceWei + ' wei: '
        + stress.hypotheticalResidualWei + '. Unverified costs: ' + stress.unverifiedCosts.join(', ') + '.';
      const prior = await safeRead(graph, ref);
      if (prior) {
        if (prior.properties.candidateRef !== candidate.id || prior.properties.assessment !== assessment
            || prior.properties.deploymentRef) throw new Error('Conflicting candidate review');
        return;
      }
      await graph.create(ref, {
        reviewId: ref.id, candidateRef: candidate.id, title: 'Review incomplete candidate costs', assessment,
        recommendations: 'Check the source observations and remaining costs. No execution authority.',
        outcome: 'pending_review',
      });
      await graph.link({ type: 'OperationalReviewCandidate', from: ref, to: candidate });
    });
  },

  async ReviewPaperSession({ session }, context) {
    const hash = /^src:paper:session:([a-f0-9]{64})$/.exec(session.id)?.[1];
    if (!hash || session.type !== 'PaperSession') throw new Error('Expected a paper session checkpoint');
    const ref = { type: 'OperationalReview', id: 'paper-review:' + hash };
    return context.edit(ref, async graph => {
      const { properties: data } = await graph.read(session);
      if (data.evidenceDigest !== hash || data.phase !== 'terminal' || !data.validScans || data.validScans > data.scans
          || !(Date.parse(data.through) - Date.parse(data.startedAt) >= DAY_MS)) {
        throw new Error('Incomplete or mismatched paper session');
      }
      const assessment = 'Paper window ' + (data.accepted ? 'accepted' : 'rejected') + ' by verifier. See ' + session.id;
      const prior = await safeRead(graph, ref);
      if (prior) {
        if (prior.properties.assessment !== assessment || (prior.properties.paperSessionRef !== undefined
            && prior.properties.paperSessionRef !== session.id)) throw new Error('Conflicting paper review');
        return;
      }
      await graph.create(ref, {
        reviewId: ref.id, paperSessionRef: session.id, title: 'Review paper observation window', assessment,
        recommendations: 'Replay the journal and inspect signal and control outcomes separately. No trading authorization.',
        outcome: 'pending_review',
      });
      await graph.link({ type: 'OperationalReviewPaperSession', from: ref, to: session });
    });
  },

  async ReviewMarketCoverage({ report }, context) {
    const hash = /^quality:market:([a-f0-9]{64})$/.exec(report.id)?.[1];
    if (!hash || report.type !== 'DataQualityReport') throw new Error('Expected a public market coverage report');
    const ref = { type: 'OperationalReview', id: 'coverage-review:' + hash };
    return context.edit(ref, async graph => {
      const quality = await graph.read(report);
      const snapshotId = 'src:market:snapshot:' + hash;
      if (quality.properties.result !== 'fail' || quality.properties.datasetVersionRef !== snapshotId
          || quality.properties.reportRef !== 'sha256:' + hash) throw new Error('Mismatched market coverage evidence');
      const snapshot = await graph.read({ type: 'DatasetVersion', id: snapshotId });
      if (snapshot.properties.hash !== hash) throw new Error('Mismatched market snapshot digest');
      const assessment = 'Continuous coverage unverified. See ' + report.id;
      const prior = await safeRead(graph, ref);
      if (prior) {
        if (prior.properties.assessment !== assessment) throw new Error('Conflicting market coverage review');
        return;
      }
      await graph.create(ref, {
        reviewId: ref.id, title: 'Review partial market coverage', assessment,
        recommendations: 'Verify the full window using a separate dataset version before research admission.',
        outcome: 'pending_review',
      });
    });
  },

  async OpenAutomatedOperationalReview({ deployment, deploymentRef, trigger, transitionId, reason, recommendations }, context) {
    const depRef = deployment ?? (typeof deploymentRef === 'string' && deploymentRef.trim()
      ? { type: 'StrategyDeployment', id: deploymentRef.trim() }
      : undefined);
    if (!depRef) throw new Error('OpenAutomatedOperationalReview requires deployment or deploymentRef');
    const reader = context?.objects;
    const depObj = reader ? await safeRead(reader, depRef) : undefined;
    const triggerState = String(trigger || depObj?.properties?.state || 'review').trim();
    const triggerKey = triggerState.toLowerCase().replace(/[^a-z0-9_-]+/g, '-').slice(0, 32) || 'review';
    const encodeTransitionKey = (prefix, raw) => {
      const trimmed = String(raw).trim();
      // Lossless disjoint namespaces: clean short tokens use `<prefix>-r-<token>`, while anything with
      // non-token characters (e.g. `rcpt:s1`) or >44 chars uses `<prefix>-h-<hash64>` so distinct IDs
      // like `rcpt:s1` and `rcpt-s1` never collide and hashed keys never collide with raw keys.
      return /^[A-Za-z0-9._-]{1,44}$/.test(trimmed)
        ? `${prefix}-r-${trimmed}`
        : `${prefix}-h-${shortHash64(trimmed)}`;
    };
    let transitionKey;
    if (typeof transitionId === 'string' && transitionId.trim()) {
      transitionKey = encodeTransitionKey('tr', transitionId);
    } else if (reader) {
      const logs = [];
      if (typeof reader.query === 'function') {
        for (let cursor; ;) {
          const page = await reader.query({ type: 'StrategyDeploymentStateLog', where: { processId: depRef.id }, limit: 100, cursor });
          logs.push(...page.items);
          if (!(cursor = page.cursor)) break;
        }
      } else if (typeof reader.follow === 'function') {
        logs.push(...await reader.follow(depRef, 'stateLogs'));
      }
      const matching = logs.filter(item => item.properties?.newState === triggerState);
      if (matching.length) {
        matching.sort((a, b) => {
          const sa = BigInt(a.properties.sequence ?? '0'), sb = BigInt(b.properties.sequence ?? '0');
          return sa < sb ? -1 : sa > sb ? 1 : 0;
        });
        transitionKey = `seq${matching.at(-1).properties.sequence}`;
      }
    }
    if (!transitionKey) {
      const rcpt = typeof depObj?.properties?.lastReceiptRef === 'string' ? depObj.properties.lastReceiptRef.trim() : '';
      transitionKey = rcpt ? encodeTransitionKey('rcpt', rcpt) : `rev${depObj?.revision ?? 0}`;
    }
    const suffix = `:${triggerKey}:${transitionKey}`;
    const fullCandidate = `auto-review:${depRef.id}${suffix}`;
    let reviewId;
    if (fullCandidate.length <= 200) {
      reviewId = fullCandidate;
    } else {
      const depHash = shortHash64(depRef.id);
      const maxPrefix = Math.max(1, 200 - 'auto-review:'.length - `-${depHash}`.length - suffix.length);
      reviewId = `auto-review:${depRef.id.slice(0, maxPrefix)}-${depHash}${suffix}`;
    }
    const ref = { type: 'OperationalReview', id: reviewId };
    return context.edit(ref, async graph => {
      const existing = await safeRead(graph, ref);
      if (existing) return;
      await graph.create(ref, clean({
        reviewId, title: `Automated governance review (${triggerState}) for ${depRef.id}`, deploymentRef: depRef.id,
        assessment: reason, recommendations: recommendations ?? 'Verify external runtime state and submit reconciliation receipt',
        outcome: 'pending_review',
      }));
      await safeLink(graph, { type: 'OperationalReviewDeployment', from: ref, to: depRef });
    });
  },

  async OpenAutomatedRiskIncident({ deployment, severity, evidence }, context) {
    const incidentId = `auto-risk:${deployment.id}`.slice(0, 200);
    const ref = { type: 'RiskIncident', id: incidentId };
    return context.edit(ref, async graph => {
      const existing = await safeRead(graph, ref);
      if (existing) return;
      await graph.create(ref, {
        incidentId, title: `Automated risk escalation for ${deployment.id}`, severity,
        evidence, deploymentRef: deployment.id, state: 'Detected',
      });
      await graph.link({ type: 'RiskIncidentDeployment', from: ref, to: deployment });
    });
  },

  async OpenAutomatedInfraIncident({ lease, severity, evidence }, context) {
    const incidentId = `auto-infra:${lease.id}`.slice(0, 200);
    const ref = { type: 'InfrastructureIncident', id: incidentId };
    return context.edit(ref, async graph => {
      const existing = await safeRead(graph, ref);
      if (existing) return;
      await graph.create(ref, {
        incidentId, title: `Automated compute lease alert for ${lease.id}`, severity,
        evidence, responseOwner: 'infrastructure-agent', state: 'Detected',
      });
    });
  },

  // --- P4 V1 -> V2 Idempotent Ledger Migration (operator-only) ---
  async MigrateV1LedgerObject({ objectType, objectId, properties, links = [] }, context) {
    if (!V1_MIGRATION_TYPES.has(objectType)) {
      throw new Error(`Unsupported V1 migration target type: ${objectType}`);
    }
    const ref = { type: objectType, id: objectId };
    const normalized = clean(properties ?? {});
    return context.edit(ref, async graph => {
      const existing = await safeRead(graph, ref);
      if (!existing) {
        await graph.create(ref, normalized);
      } else if (!sameValue(clean(existing.properties ?? {}), normalized)) {
        throw new Error(`V1 migration conflict: ${objectType}/${objectId} already exists with different properties`);
      }
      for (const { linkType, targetType, targetId } of links) {
        const spec = V1_MIGRATION_LINK_NAV[linkType];
        if (!spec || spec.from !== objectType || spec.to !== targetType) {
          throw new Error(`Unsupported V1 migration link: ${linkType} (${objectType} -> ${targetType})`);
        }
        const current = await graph.follow(ref, spec.nav);
        if (!current.some(item => item.ref.type === targetType && item.ref.id === targetId)) {
          await graph.link({ type: linkType, from: ref, to: { type: targetType, id: targetId } });
        }
      }
    });
  },
};

const catalogueProjection = {
  async assertCurrent() {},
  async apply() {
    throw new Error('The resource catalogue is fed through Data Connections and Pipelines');
  },
};

const domainSourceProjection = {
  async assertCurrent() {},
  async apply() {
    throw new Error('Business Domain sources are fed through Data Connections and Pipelines');
  },
};

export function register() {
  return {
    handlers: new Map(Object.entries({
      ReadResourceCatalogue,
      RelateProviderResources,
      ReadDomainSource,
      RelateDomainRecords,
      ...guards,
      ...queries,
      ...edits,
    })),
    sources: new Map([
      ...CATALOGUE_TYPES.map(type => [`${type}Catalogue`, catalogueProjection]),
      ...DOMAIN_SOURCE_TYPES.map(type => [`${type}Source`, domainSourceProjection]),
    ]),
  };
}
