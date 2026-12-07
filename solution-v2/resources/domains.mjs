// Read-only authoritative Business Domain sources (V2 P4): Research, Data, Strategy, Portfolio, Risk, Trading.
// Mirrors the P2 resource catalogue contract: facts stay in their authoritative stores (DuckDB, Parquet manifests,
// signed logs, native risk/trading engines), are collected read-only on the workstation, stored redacted in Postgres
// `inventory` (`sources.*`), and ingested into MondayV2 strictly through native `postgres_readonly` Data Connections
// and Pipelines. Zero secrets, credentials, or raw holdout rows enter Postgres or Foundry.

export const DOMAIN_SOURCE_DOMAINS = ['Research', 'Data', 'Strategy', 'Portfolio', 'Risk', 'Trading'];

/**
 * Authoritative read-only object types fed by Domain Data Connections, their owning Domain, and the `unknown`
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
    authoritativeInputs: ['duckdb-order-summaries-readonly', 'duckdb-fill-summaries-readonly', 'venue-metadata', 'runtime-health-logs'],
    readOnly: true,
  },
};
