// Single source of truth for MondayV3 (v3.1.0) read-only DataSource projections,
// Multi-Cloud ComputeEndpoint catalog specs, Pipeline Sync Schedules, Data Health Checks,
// and external TimeSeries sync definitions.

export const V3_DOMAINS = ['Market', 'Opportunity', 'Strategy', 'Trading', 'Risk', 'Research', 'Operations'];

/**
 * Read-only stream/pipeline projections for MondayV3 3.1.0.
 * Infrastructure entities (DataConnections, Pipelines, InputSnapshots, ComputeEndpoints,
 * TrainingRuns, ModelArtifacts, CandidateBundles) live natively in Foundry Platform Resources.
 */
export const V3_SOURCES = {
  // 1. Market Core (7)
  Underlying: { domain: 'Market', cadenceMinutes: 60, unknownPatch: {} },
  SettlementUnit: { domain: 'Market', cadenceMinutes: 60, unknownPatch: {} },
  TransferCorridor: { domain: 'Market', cadenceMinutes: 2, unknownPatch: { status: 'paused' } },
  Instrument: { domain: 'Market', cadenceMinutes: 15, unknownPatch: { status: 'unknown' } },
  ExecutionVenue: { domain: 'Market', cadenceMinutes: 15, unknownPatch: { status: 'unknown' } },
  Market: { domain: 'Market', cadenceMinutes: 15, unknownPatch: { status: 'unknown' } },
  MarketRegime: { domain: 'Market', cadenceMinutes: 2, unknownPatch: {} },

  // 2. Opportunity & Route Core (2)
  Opportunity: { domain: 'Opportunity', cadenceMinutes: 2, unknownPatch: {} },
  OpportunityLeg: { domain: 'Opportunity', cadenceMinutes: 2, unknownPatch: {} },

  // 3. Playbook & Mandate Mirrors (3 — ExecutionReceipt & governance transitions also writable via controlled Actions)
  PlaybookProgram: { domain: 'Strategy', cadenceMinutes: 5, unknownPatch: {} },
  TradingMandate: { domain: 'Strategy', cadenceMinutes: 1, unknownPatch: { observedState: 'unknown', syncDriftStatus: 'heartbeat_lost' } },
  ExecutionReceipt: { domain: 'Strategy', cadenceMinutes: 1, unknownPatch: {} },

  // 4. Isolated Margin, Multi-Leg PositionGroup & Microstructure Telemetry (6)
  Portfolio: { domain: 'Trading', cadenceMinutes: 2, unknownPatch: {} },
  MarginAccount: { domain: 'Trading', cadenceMinutes: 1, unknownPatch: { status: 'unknown', reconciliationStatus: 'unknown' } },
  Balance: { domain: 'Trading', cadenceMinutes: 1, unknownPatch: { reconciliationStatus: 'unknown' } },
  PositionGroup: { domain: 'Trading', cadenceMinutes: 1, unknownPatch: {} },
  Position: { domain: 'Trading', cadenceMinutes: 1, unknownPatch: { reconciliationStatus: 'unknown' } },
  ExecutionTelemetry: { domain: 'Trading', cadenceMinutes: 2, unknownPatch: {} },

  // 5. Risk Policy Mirror (1 — OperationalReview is strictly governance/Automate owned)
  RiskPolicy: { domain: 'Risk', cadenceMinutes: 15, unknownPatch: {} },

  // 6. Research Splits, Evaluations & Decision Observations (3)
  ValidationSplit: { domain: 'Research', cadenceMinutes: 60, unknownPatch: {} },
  EvaluationReport: { domain: 'Research', cadenceMinutes: 30, unknownPatch: {} },
  DecisionObservation: { domain: 'Research', cadenceMinutes: 15, unknownPatch: {} },

  // 7. Operations: Relevant Exchange API Compatibility & Announcements (2)
  VenueApiSurface: { domain: 'Operations', cadenceMinutes: 15, unknownPatch: { driftStatus: 'unknown' } },
  VenueApiChangeNotice: { domain: 'Operations', cadenceMinutes: 15, unknownPatch: {} },
};

export const V3_SOURCE_TYPES = Object.keys(V3_SOURCES);

/** Single-writer namespace guards preventing governance vs read-only pipeline key collisions. */
export const GOVERNANCE_RESERVED_KEY_RE = /^(?:gov|claim|v1|auto-review|auto-risk|auto-recon|dec):/i;
export const SOURCE_MIRROR_KEY_RE = /^(?:src|sync|ledger|rollup|mirror):/i;

/** External TimeSeries sync channels bridging high-frequency telemetry to Foundry native TimeSeries. */
export const V3_TIMESERIES_SYNCS = [
  { sync: 'market-mid-price', objectType: 'Market', property: 'priceSeriesRef', unit: 'quote_price', valueKind: 'numeric' },
  { sync: 'market-funding-rate-bps-per-hour', objectType: 'Market', property: 'fundingSeriesRef', unit: 'bps_per_hour', valueKind: 'numeric' },
  { sync: 'mandate-net-bps', objectType: 'TradingMandate', property: 'netBpsSeriesRef', unit: 'bps', valueKind: 'numeric' },
  { sync: 'portfolio-equity-usd', objectType: 'Portfolio', property: 'equitySeriesRef', unit: 'base_asset', valueKind: 'numeric' },
];

/** Verified Reachable Compute Fabric registered into Foundry Native `compute_endpoints` (zero fake placeholder URLs). */
export const V3_MULTI_CLOUD_ENDPOINTS = [
  {
    name: 'gcp-monday-funding-scorer',
    provider: 'gcp',
    region: 'asia-northeast1',
    tier: 'control_and_scoring_compute',
    kind: 'optimizer',
    executionMode: 'sync',
    endpointUrl: 'http://127.0.0.1:4795/v1/score',
    healthUrl: 'http://127.0.0.1:4795/health',
    boundFunctions: ['CompileMandateToRustBundle', 'AggregatePortfolioRiskSurface'],
    description: 'GCP 东京本机只读跨所资金费率成本与压力评分计算模块（仅允许已通过真实 HTTP 探活的可达端点注册）',
  },
];

/** Declarative Foundry Data Health Checks conforming to `registerDataHealthCheckSchema`. */
export const V3_DATA_HEALTH_CHECKS = [
  {
    name: 'TradingMandateHeartbeatFreshness',
    kind: 'freshness',
    target: { kind: 'object_type', objectType: 'TradingMandate' },
    config: { maxStalenessSeconds: 120 },
    description: '监测前线 Rust 驻场作战令心跳与观测态是否在 120 秒（2 分钟）内保持新鲜，超时即判定失联',
  },
  {
    name: 'MarketRegimeFreshness',
    kind: 'freshness',
    target: { kind: 'object_type', objectType: 'MarketRegime' },
    config: { maxStalenessSeconds: 300 },
    description: '监测市场与链上池子的体制与截面定价快照是否在 5 分钟内保持新鲜',
  },
  {
    name: 'ExecutionTelemetryFreshness',
    kind: 'freshness',
    target: { kind: 'object_type', objectType: 'ExecutionTelemetry' },
    config: { maxStalenessSeconds: 300 },
    description: '监测前线 Rust 驻场作战令回传的 Markout 与执行质量遥测是否在 5 分钟内持续更新',
  },
  {
    name: 'MarginAccountReconciliationIntegrity',
    kind: 'quarantine_spike',
    target: { kind: 'datasource', datasource: 'MarginAccountSource' },
    config: { criticalThreshold: 1 },
    description: '监测保证金账户与链上钱包投影完整性，异常隔离行 >= 1 立即触发告警',
  },
  {
    name: 'VenueApiSurfaceWatchFreshness',
    kind: 'freshness',
    target: { kind: 'object_type', objectType: 'VenueApiSurface' },
    config: { maxStalenessSeconds: 3600 },
    description: '监测 Polymarket / Binance / Bybit 外部接口依赖面巡检是否在 60 分钟内保持新鲜，避免漏检破坏性 API 公告',
  },
];
