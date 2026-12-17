// Single source of truth for MondayV3 (v3.1.0) read-only DataSource projections,
// Multi-Cloud ComputeEndpoint catalog specs, Pipeline Sync Schedules, Data Health Checks,
// and external TimeSeries sync definitions.

export const V3_DOMAINS = ['Market', 'Opportunity', 'Strategy', 'Trading', 'Risk', 'Research'];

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

/** Multi-Cloud Compute Fabric registered into Foundry Native `compute_endpoints`. */
export const V3_MULTI_CLOUD_ENDPOINTS = [
  {
    name: 'gcp-tyo-control-plane',
    provider: 'gcp',
    region: 'asia-northeast1',
    tier: 'control_and_sealed_holdout',
    kind: 'optimizer',
    executionMode: 'sync',
    endpointUrl: 'https://asia-northeast1-aiplatform.googleapis.com/v1/monday-control-plane-gcp',
    boundFunctions: ['CompileMandateToRustBundle', 'AggregatePortfolioRiskSurface'],
    description: 'GCP 东京控制中枢（Foundry + Apollo Hub + SEALED_HOLDOUT 隔离盲测核验节点）',
  },
  {
    name: 'aliyun-tyo-ecs-edge',
    provider: 'alibabacloud_ecs',
    region: 'ap-northeast-1',
    tier: 'low_latency_rust_edge',
    kind: 'optimizer',
    executionMode: 'sync',
    endpointUrl: 'https://ecs.ap-northeast-1.aliyuncs.com/v1/bybit-paper-tyo',
    boundFunctions: ['InspectMandateReadiness'],
    description: '阿里云东京前端低延迟 ECS（驻场运行纯 Rust BSC MEV Searcher、17 市场采集与 Bybit 纸面引擎）',
  },
  {
    name: 'aliyun-ack-cpu-spot',
    provider: 'alibabacloud_ack',
    region: 'ap-northeast-1',
    tier: 'batch_backtest_cpu_spot',
    kind: 'gpu_compute',
    executionMode: 'async_callback',
    endpointUrl: 'https://cs.ap-northeast-1.aliyuncs.com/v1/ack-cpu-spot',
    boundFunctions: [],
    description: '阿里云 ACK CPU Spot 弹性集群（workload=backtest 大规模 Walk-Forward 回测与成本敏感性扫描）',
  },
  {
    name: 'google-colab-gpu-lab',
    provider: 'google_colab',
    region: 'ephemeral_global',
    tier: 'ephemeral_gpu_high_mem_lab',
    kind: 'gpu_compute',
    executionMode: 'async_callback',
    endpointUrl: 'https://colab.research.google.com/v1/monday-gpu-lab',
    boundFunctions: [],
    description: 'Google Colab 按需 GPU(T4/L4/A100)/大内存实验沙箱（仅投递脱敏训练集，零密钥、零 Holdout 接触）',
  },
  {
    name: 'aws-tyo-us-edge-slot',
    provider: 'aws_ec2',
    region: 'ap-northeast-1_us-east-1',
    tier: 'low_latency_rust_edge_reserved',
    kind: 'ml_model',
    executionMode: 'sync',
    endpointUrl: 'https://ec2.ap-northeast-1.amazonaws.com/v1/monday-edge-slot',
    boundFunctions: [],
    description: 'AWS 东京/美东前端低延迟 ECS 预留接入槽（贴近日本撮合引擎与美东 Polymarket/Kalshi/Coinbase）',
  },
];

/** Declarative Foundry Data Health Checks registered for critical trading/ledger pipelines. */
export const V3_DATA_HEALTH_CHECKS = [
  {
    name: 'TradingMandateHeartbeatFreshness',
    objectType: 'TradingMandate',
    kind: 'freshness',
    maxAgeSeconds: 120,
    severity: 'high',
    description: '监测前线 Rust 驻场作战令心跳与观测态是否在 120 秒（2 分钟）内保持新鲜，超时即判定失联',
  },
  {
    name: 'MarketRegimeFreshness',
    objectType: 'MarketRegime',
    kind: 'freshness',
    maxAgeSeconds: 300,
    severity: 'medium',
    description: '监测 17 市场与链上池子的体制与截面定价快照是否在 5 分钟内保持新鲜',
  },
  {
    name: 'ExecutionTelemetryFreshness',
    objectType: 'ExecutionTelemetry',
    kind: 'freshness',
    maxAgeSeconds: 300,
    severity: 'medium',
    description: '监测前线 Rust 驻场作战令回传的 Markout 与执行质量遥测是否在 5 分钟内持续更新',
  },
  {
    name: 'MarginAccountReconciliationIntegrity',
    objectType: 'MarginAccount',
    kind: 'row_count_non_negative',
    severity: 'high',
    description: '监测隔离保证金池与链上钱包投影完整性，异常行自动隔离不拖垮账本域',
  },
];
