// Single source of truth for MondayV3 read-only DataSource projections,
// Pipeline Sync Schedules, Data Health Checks, and external TimeSeries sync definitions.
// Eliminates V2's manual copy-pasting of type arrays into implementation.mjs.

export const V3_DOMAINS = ['Market', 'Trading', 'Opportunity', 'Strategy', 'Risk', 'Research'];

/**
 * Authoritative read-only projections ingested via Foundry Data Connections & Pipelines
 * (or Inbound Stream Batches for cold execution telemetry).
 * Derived properties are excluded automatically when building dataSources mappings.
 */
export const V3_SOURCES = {
  // Market Core (8)
  Asset: { domain: 'Market', cadenceMinutes: 60, unknownPatch: {} },
  BlockchainNetwork: { domain: 'Market', cadenceMinutes: 60, unknownPatch: {} },
  AssetRepresentation: { domain: 'Market', cadenceMinutes: 60, unknownPatch: {} },
  ExecutionVenue: { domain: 'Market', cadenceMinutes: 15, unknownPatch: { status: 'unknown' } },
  ProtocolDeployment: { domain: 'Market', cadenceMinutes: 60, unknownPatch: {} },
  Instrument: { domain: 'Market', cadenceMinutes: 15, unknownPatch: { status: 'unknown' } },
  Market: { domain: 'Market', cadenceMinutes: 15, unknownPatch: {} },
  MarketObservation: { domain: 'Market', cadenceMinutes: 5, unknownPatch: {} },

  // Trading & Account Core (10 — ReconciliationCase is governance-owned)
  TradingRuntime: { domain: 'Trading', cadenceMinutes: 5, unknownPatch: { health: 'unknown', tradingMode: 'unknown' } },
  Portfolio: { domain: 'Trading', cadenceMinutes: 15, unknownPatch: {} },
  TradingAccount: { domain: 'Trading', cadenceMinutes: 15, unknownPatch: { status: 'unknown' } },
  Position: { domain: 'Trading', cadenceMinutes: 5, unknownPatch: { reconciliationStatus: 'unknown' } },
  Balance: { domain: 'Trading', cadenceMinutes: 5, unknownPatch: { reconciliationStatus: 'unknown' } },
  PortfolioSnapshot: { domain: 'Trading', cadenceMinutes: 5, unknownPatch: {} },
  Order: { domain: 'Trading', cadenceMinutes: 5, unknownPatch: {} },
  Fill: { domain: 'Trading', cadenceMinutes: 5, unknownPatch: {} },
  ExecutionQualityRollup: { domain: 'Trading', cadenceMinutes: 5, unknownPatch: {} },
  ExecutionHealthObservation: { domain: 'Trading', cadenceMinutes: 5, unknownPatch: {} },

  // Opportunity Core (4)
  SearchSession: { domain: 'Opportunity', cadenceMinutes: 5, unknownPatch: {} },
  Opportunity: { domain: 'Opportunity', cadenceMinutes: 5, unknownPatch: {} },
  OpportunityLeg: { domain: 'Opportunity', cadenceMinutes: 5, unknownPatch: {} },
  OpportunitySimulation: { domain: 'Opportunity', cadenceMinutes: 5, unknownPatch: {} },

  // Strategy Core mirrors (3 — ValidationProtocol/Validation/Proposal/Deployment/Receipt are governance-owned)
  Strategy: { domain: 'Strategy', cadenceMinutes: 30, unknownPatch: {} },
  StrategyVersion: { domain: 'Strategy', cadenceMinutes: 30, unknownPatch: {} },
  CapitalAllocation: { domain: 'Strategy', cadenceMinutes: 15, unknownPatch: {} },

  // Risk Core mirrors (3 — Assessment/Approval/Incident/Review are governance-owned)
  RiskPolicy: { domain: 'Risk', cadenceMinutes: 15, unknownPatch: {} },
  RiskLimit: { domain: 'Risk', cadenceMinutes: 15, unknownPatch: {} },
  RiskObservation: { domain: 'Risk', cadenceMinutes: 5, unknownPatch: {} },

  // Research & Data Core mirrors (9)
  DataSource: { domain: 'Research', cadenceMinutes: 60, unknownPatch: {} },
  Dataset: { domain: 'Research', cadenceMinutes: 60, unknownPatch: {} },
  DatasetVersion: { domain: 'Research', cadenceMinutes: 30, unknownPatch: {} },
  DataQualityReport: { domain: 'Research', cadenceMinutes: 30, unknownPatch: {} },
  ValidationSplit: { domain: 'Research', cadenceMinutes: 60, unknownPatch: {} },
  ExperimentRun: { domain: 'Research', cadenceMinutes: 15, unknownPatch: { status: 'unknown' } },
  ResearchArtifact: { domain: 'Research', cadenceMinutes: 15, unknownPatch: {} },
  EvaluationReport: { domain: 'Research', cadenceMinutes: 30, unknownPatch: {} },
  DecisionObservation: { domain: 'Research', cadenceMinutes: 15, unknownPatch: {} },
};

export const V3_SOURCE_TYPES = Object.keys(V3_SOURCES);

/** Single-writer namespace guards preventing governance vs read-only pipeline key collisions. */
export const GOVERNANCE_RESERVED_KEY_RE = /^(?:gov|claim|v1|auto-review|auto-risk|auto-recon|dec):/i;
export const SOURCE_MIRROR_KEY_RE = /^(?:src|sync|ledger|rollup|mirror):/i;

/** External TimeSeries sync channels bridging off-box QuestDB & cold monitors to Foundry TimeSeries. */
export const V3_TIMESERIES_SYNCS = [
  { sync: 'questdb-market-mid', objectType: 'Market', property: 'priceSeriesRef', unit: 'quote_price', valueKind: 'numeric' },
  { sync: 'questdb-runtime-latency', objectType: 'TradingRuntime', property: 'latencyMsSeriesRef', unit: 'ms', valueKind: 'numeric' },
  { sync: 'questdb-deployment-net-bps', objectType: 'StrategyDeployment', property: 'netBpsSeriesRef', unit: 'bps', valueKind: 'numeric' },
  { sync: 'questdb-portfolio-equity', objectType: 'Portfolio', property: 'equitySeriesRef', unit: 'base_asset', valueKind: 'numeric' },
];

/** Declarative Foundry Data Health Checks registered for critical trading/ledger pipelines. */
export const V3_DATA_HEALTH_CHECKS = [
  {
    name: 'PortfolioSnapshotFreshness',
    objectType: 'PortfolioSnapshot',
    kind: 'freshness',
    maxAgeSeconds: 900,
    severity: 'high',
    description: 'Alert when cold AccountLedger PortfolioSnapshot projections lag beyond 15 minutes',
  },
  {
    name: 'ExecutionQualityRollupFreshness',
    objectType: 'ExecutionQualityRollup',
    kind: 'freshness',
    maxAgeSeconds: 1800,
    severity: 'medium',
    description: 'Alert when Contract 4 ExecutionQualityRollup ingestion stalls beyond 30 minutes',
  },
  {
    name: 'PositionReconciliationIntegrity',
    objectType: 'Position',
    kind: 'row_count_non_negative',
    severity: 'high',
    description: 'Track Position pipeline completeness and quarantine malformed rows instead of dropping Trading/Portfolio domains',
  },
  {
    name: 'MarketObservationFreshness',
    objectType: 'MarketObservation',
    kind: 'freshness',
    maxAgeSeconds: 600,
    severity: 'medium',
    description: 'Ensure live public market observations remain fresh across configured venues',
  },
];
