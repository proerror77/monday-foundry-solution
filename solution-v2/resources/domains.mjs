// Read-only authoritative Business Domain sources (V2 P4 + P6):
// Research, Data, Strategy, Portfolio, Risk, Trading, plus Infrastructure health observations.
// Mirrors the P2 resource catalogue contract: facts stay in their authoritative stores (DuckDB, Parquet manifests,
// signed logs, native risk/trading engines, collector host monitors), are collected read-only on the workstation,
// stored redacted in Postgres `inventory` (`sources.*`), and ingested into MondayV2 strictly through native
// `postgres_readonly` Data Connections and Pipelines. Zero secrets, credentials, or raw holdout rows enter Postgres or Foundry.

export const DOMAIN_SOURCE_DOMAINS = ['Research', 'Data', 'Strategy', 'Portfolio', 'Risk', 'Trading', 'Infrastructure'];

/**
 * Authoritative read-only object types fed by Domain Data Connections (56 total), their owning Domain, and the `unknown`
 * status patch applied ONLY when a complete domain sync (`complete: true`) no longer observes a standing entity.
 * Immutable ledgers, snapshots, observations, reports, and exposure records keep `{}` (never erased or corrupted).
 */
export const DOMAIN_SOURCES = {
  // Research Domain (7)
  Experiment: { domain: 'Research', unknownPatch: {} },
  ExperimentRun: { domain: 'Research', unknownPatch: { status: 'unknown' } },
  ResearchArtifact: { domain: 'Research', unknownPatch: {} },
  BacktestReport: { domain: 'Research', unknownPatch: {} },
  Evidence: { domain: 'Research', unknownPatch: {} },
  Finding: { domain: 'Research', unknownPatch: {} },
  ResearchEvaluation: { domain: 'Research', unknownPatch: {} },

  // Data Domain (7)
  DataSource: { domain: 'Data', unknownPatch: {} },
  Dataset: { domain: 'Data', unknownPatch: {} },
  DatasetVersion: { domain: 'Data', unknownPatch: {} },
  DataQualityReport: { domain: 'Data', unknownPatch: {} },
  DataUsagePolicy: { domain: 'Data', unknownPatch: {} },
  ValidationSplit: { domain: 'Data', unknownPatch: {} },
  DataExposureRecord: { domain: 'Data', unknownPatch: {} },

  // Strategy Domain (5)
  Strategy: { domain: 'Strategy', unknownPatch: {} },
  StrategyVersion: { domain: 'Strategy', unknownPatch: {} },
  TrialDeployment: { domain: 'Strategy', unknownPatch: {} },
  PerformanceObservation: { domain: 'Strategy', unknownPatch: {} },
  TrialReport: { domain: 'Strategy', unknownPatch: {} },

  // Portfolio Domain (6)
  Portfolio: { domain: 'Portfolio', unknownPatch: {} },
  TradingAccount: { domain: 'Portfolio', unknownPatch: {} },
  Position: { domain: 'Portfolio', unknownPatch: { reconciliationStatus: 'unknown' } },
  Balance: { domain: 'Portfolio', unknownPatch: { reconciliationStatus: 'unknown' } },
  PortfolioSnapshot: { domain: 'Portfolio', unknownPatch: {} },
  CapitalAllocation: { domain: 'Portfolio', unknownPatch: {} },

  // Risk Domain (4)
  RiskPolicy: { domain: 'Risk', unknownPatch: {} },
  RiskLimit: { domain: 'Risk', unknownPatch: {} },
  RiskObservation: { domain: 'Risk', unknownPatch: {} },
  StressTestReport: { domain: 'Risk', unknownPatch: {} },

  // Trading Domain (7)
  ExecutionVenue: { domain: 'Trading', unknownPatch: { status: 'unknown' } },
  Instrument: { domain: 'Trading', unknownPatch: { status: 'unknown' } },
  TradingRuntime: { domain: 'Trading', unknownPatch: { health: 'unknown' } },
  Order: { domain: 'Trading', unknownPatch: {} },
  Fill: { domain: 'Trading', unknownPatch: {} },
  TradingPerformanceSnapshot: { domain: 'Trading', unknownPatch: {} },
  ExecutionHealthObservation: { domain: 'Trading', unknownPatch: {} },

  // Trading Domain, bounded paper checkpoints (10)
  PaperSession: { domain: 'Trading', unknownPatch: {} },
  SearcherStrategy: { domain: 'Trading', unknownPatch: {} },
  TradingOpportunity: { domain: 'Trading', unknownPatch: {} },
  TradingRoute: { domain: 'Trading', unknownPatch: {} },
  OpportunityLeg: { domain: 'Trading', unknownPatch: {} },
  MarketState: { domain: 'Trading', unknownPatch: {} },
  OrderBookSnapshot: { domain: 'Trading', unknownPatch: {} },
  ExecutionCostEstimate: { domain: 'Trading', unknownPatch: {} },
  OpportunitySimulation: { domain: 'Trading', unknownPatch: {} },
  OpportunityOutcome: { domain: 'Trading', unknownPatch: {} },

  // Trading Domain, public market facts and bounded research outputs (9)
  Asset: { domain: 'Trading', unknownPatch: {} },
  BlockchainNetwork: { domain: 'Trading', unknownPatch: {} },
  AssetRepresentation: { domain: 'Trading', unknownPatch: {} },
  ProtocolDeployment: { domain: 'Trading', unknownPatch: {} },
  Market: { domain: 'Trading', unknownPatch: {} },
  MarketObservation: { domain: 'Trading', unknownPatch: {} },
  SearchRun: { domain: 'Trading', unknownPatch: {} },
  OpportunityCandidate: { domain: 'Trading', unknownPatch: {} },
  StrategyRunMetrics: { domain: 'Trading', unknownPatch: {} },

  // Infrastructure Domain (1)
  ResourceHealthObservation: { domain: 'Infrastructure', unknownPatch: {} },
};

export const DOMAIN_SOURCE_TYPES = Object.keys(DOMAIN_SOURCES);

/** Types grouped by owning Business Domain, in declaration order. */
export const DOMAIN_TYPES_BY_DOMAIN = Object.fromEntries(
  DOMAIN_SOURCE_DOMAINS.map(domain => [
    domain,
    DOMAIN_SOURCE_TYPES.filter(type => DOMAIN_SOURCES[type].domain === domain),
  ]),
);

/** Unknown patches keyed by object type, passed into atomic Postgres reconciliation SQL. */
export const DOMAIN_UNKNOWN_PATCHES = Object.fromEntries(
  DOMAIN_SOURCE_TYPES.map(type => [type, DOMAIN_SOURCES[type].unknownPatch]),
);

/**
 * Single-writer hygiene contract (P6):
 * The 16 entity types that have both a Foundry Governance Action writer and a read-only `*Source` pipeline mirror
 * enforce strict namespace partitioning plus live Foundry lineage checks:
 * - Keys prefixed with `gov:`, `claim:`, `v1:`, `auto-review:`, `auto-risk:`, `auto-infra:` are strictly reserved
 *   for Foundry Governance Actions and V1 migration; `sync:domains` pipelines MUST reject them.
 * - Keys prefixed with `src:`, `sync:`, `duckdb:`, `mirror:` are strictly reserved for read-only `*Source` pipelines;
 *   Foundry Governance Actions MUST reject them.
 * - Additionally, live `sync:domains` refuses to overwrite any existing Foundry object lacking pipeline lineage
 *   (i.e. Action-authored objects), and `ValidationSplitSource` refuses any row masquerading as a governance holdout claim.
 */
export const GOVERNANCE_RESERVED_KEY_RE = /^(?:gov|claim|v1|auto-review|auto-risk|auto-infra):/i;
export const SOURCE_MIRROR_KEY_RE = /^(?:src|sync|duckdb|mirror):/i;

export const SINGLE_WRITER_CONTRACT = {
  BacktestReport: { authoritativeWriter: 'pipeline', actionWriter: 'RegisterBacktestReport', source: 'BacktestReportSource', rationale: 'External backtest runners emit reports; governance Actions register manual/review reports under non-mirror IDs.' },
  Evidence: { authoritativeWriter: 'action', actionWriter: 'RecordResearchEvidence', source: 'EvidenceSource', rationale: 'Governance actions attach verified evidence to Studies; source pipelines mirror external signed manifests.' },
  ResearchEvaluation: { authoritativeWriter: 'action', actionWriter: 'RecordResearchEvaluation', source: 'ResearchEvaluationSource', rationale: 'Independent evaluator records governed evaluations with markings; source mirrors archived external evaluations.' },
  Strategy: { authoritativeWriter: 'pipeline', actionWriter: 'RegisterStrategy', source: 'StrategySource', rationale: 'Strategy registry is mirrored read-only; governance registration covers pre-registry proposals.' },
  StrategyVersion: { authoritativeWriter: 'pipeline', actionWriter: 'RegisterStrategyVersion', source: 'StrategyVersionSource', rationale: 'Signed release manifests mirror immutable versions; governance Action registers candidate digests.' },
  Portfolio: { authoritativeWriter: 'pipeline', actionWriter: 'RegisterPortfolio', source: 'PortfolioSource', rationale: 'Portfolio ledger mirrors live/sim portfolios; governance Action registers governed target portfolios.' },
  TradingAccount: { authoritativeWriter: 'pipeline', actionWriter: 'RegisterTradingAccount', source: 'TradingAccountSource', rationale: 'Redacted account references mirror native ledger; governance Action registers reference metadata only.' },
  PortfolioSnapshot: { authoritativeWriter: 'pipeline', actionWriter: 'RegisterPortfolioSnapshot', source: 'PortfolioSnapshotSource', rationale: 'Reconciled portfolio snapshots come from ledger exports; governance Action registers audited snapshot hashes.' },
  RiskPolicy: { authoritativeWriter: 'pipeline', actionWriter: 'RegisterRiskPolicy', source: 'RiskPolicySource', rationale: 'Signed policy mirror from risk engine; operator-only Action registers governance policy references.' },
  TradingRuntime: { authoritativeWriter: 'pipeline', actionWriter: 'RegisterTradingRuntime', source: 'TradingRuntimeSource', rationale: 'Runtime engine telemetry mirrors health/version; governance Action registers target runtime mirrors.' },
  ExecutionVenue: { authoritativeWriter: 'pipeline', actionWriter: 'RegisterExecutionVenue', source: 'ExecutionVenueSource', rationale: 'Venue metadata mirrors exchange rules; governance Action registers venue reference records.' },
  Dataset: { authoritativeWriter: 'pipeline', actionWriter: 'RegisterDataset', source: 'DatasetSource', rationale: 'Data catalog mirrors datasets; governance Action registers datasets for studies/holdouts.' },
  DatasetVersion: { authoritativeWriter: 'pipeline', actionWriter: 'RegisterDatasetVersion', source: 'DatasetVersionSource', rationale: 'Parquet/DuckDB manifests mirror immutable snapshots; governance Action registers snapshot hashes.' },
  DataQualityReport: { authoritativeWriter: 'pipeline', actionWriter: 'RegisterDataQualityReport', source: 'DataQualityReportSource', rationale: 'Quality pipeline emits snapshot checks; governance Action records audited acceptance reports.' },
  DataExposureRecord: { authoritativeWriter: 'action', actionWriter: 'RecordDataExposure', source: 'DataExposureRecordSource', rationale: 'Live pre-look declarations are guarded by ExposureRespectsHoldout; source mirrors historical exposure logs.' },
  ValidationSplit: { authoritativeWriter: 'action', actionWriter: 'ClaimHoldout', source: 'ValidationSplitSource', rationale: 'Active holdout claims are governed by ClaimHoldout/WithdrawHoldoutClaim; source mirrors static dataset split definitions.' },
};

export const DUAL_PATH_TYPES = Object.keys(SINGLE_WRITER_CONTRACT);

/** Enforces that read-only `*Source` pipelines never write into governance/migration-reserved namespaces or forge holdout claims. */
export function assertPipelineWritableKey(kind, key, properties) {
  if (typeof key === 'string' && GOVERNANCE_RESERVED_KEY_RE.test(key)) {
    throw new Error(`Single-writer violation: ${kind} key "${key}" is in a governance/migration-reserved namespace and cannot be written by ${kind}Source`);
  }
  if (kind === 'ValidationSplit' && typeof properties?.rule === 'string' && properties.rule.trim().startsWith('{')) {
    try {
      const parsed = JSON.parse(properties.rule);
      if (parsed?.kind === 'holdout_claim' || parsed?.v1Type === 'HoldoutClaim') {
        throw new Error(`Single-writer violation: ValidationSplit "${key}" declares a governance holdout_claim and must be authored via ClaimHoldout, not ValidationSplitSource`);
      }
    } catch (error) {
      if (/Single-writer violation/.test(String(error?.message ?? ''))) throw error;
    }
  }
}

/** Enforces that Foundry Governance Actions never clobber read-only external mirror IDs. */
export function assertGovernanceWritableKey(kind, key) {
  if (typeof key === 'string' && SOURCE_MIRROR_KEY_RE.test(key)) {
    throw new Error(`Single-writer violation: ${kind} key "${key}" is in a read-only source-mirror namespace and cannot be written by a Governance Action`);
  }
}

/** Read-only source metadata for each Business Domain collector. */
export const DOMAIN_COLLECTORS = {
  Research: {
    sourceName: 'research-artifacts',
    collector: 'monday-v2/research-collector@1.0.0',
    authoritativeInputs: ['evidence-manifests', 'artifact-digests', 'backtest-reports', 'experiment-logs'],
    readOnly: true,
  },
  Data: {
    sourceName: 'data-catalogue',
    collector: 'monday-v2/data-collector@1.0.0',
    authoritativeInputs: ['parquet-manifests', 'duckdb-catalog-readonly', 'data-quality-reports', 'exposure-ledger'],
    readOnly: true,
  },
  Strategy: {
    sourceName: 'strategy-registry',
    collector: 'monday-v2/strategy-collector@1.0.0',
    authoritativeInputs: ['strategy-manifests', 'signed-release-digests', 'paper-shadow-reports', 'telemetry-windows'],
    readOnly: true,
  },
  Portfolio: {
    sourceName: 'portfolio-ledger',
    collector: 'monday-v2/portfolio-collector@1.0.0',
    authoritativeInputs: ['portfolio-snapshots', 'reconciled-positions', 'reconciled-balances', 'allocation-records'],
    readOnly: true,
  },
  Risk: {
    sourceName: 'risk-engine',
    collector: 'monday-v2/risk-collector@1.0.0',
    authoritativeInputs: ['signed-risk-policies', 'native-risk-limits-readonly', 'risk-observations', 'stress-test-reports'],
    readOnly: true,
  },
  Trading: {
    sourceName: 'trading-ledger',
    collector: 'monday-v2/trading-collector@1.0.0',
    authoritativeInputs: ['duckdb-order-summaries-readonly', 'duckdb-fill-summaries-readonly', 'venue-metadata', 'runtime-health-logs', 'verified-paper-journal', 'public-market-observations', 'public-pool-quotes'],
    readOnly: true,
  },
  Infrastructure: {
    sourceName: 'infrastructure-health',
    collector: 'monday-v2/infrastructure-health-collector@1.0.0',
    authoritativeInputs: ['collector-sla-observations', 'host-health-probes'],
    readOnly: true,
  },
};
