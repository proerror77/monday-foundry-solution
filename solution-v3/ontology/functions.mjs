// MondayV3 (v3.1.0) FunctionTypes:
// 1. Declarative DataFusion `ontology_sql` analytics Functions (version 2.0.0, quoted identifiers)
// 2. Brain -> Rust Compiler (`CompileMandateToRustBundle`), Multi-Paradigm Risk Aggregator (`AggregatePortfolioRiskSurface`),
//    Interface diagnostics, Counterfactual Stress, and DecisionPolicy Functions
// 3. Submission Guards (re-evaluated under write lock)
// 4. Atomic Governance Edit Functions (zero hot-path order execution, zero external I/O)
import { V3_DOMAINS } from '../resources/sources.mjs';

const FN_VER = '2.0.0';
const empty = { type: 'object', additionalProperties: false, properties: {} };
const key = { type: 'string', pattern: '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$' };
const sha256 = { type: 'string', pattern: '^[a-f0-9]{64}$' };
const instant = { type: 'string', format: 'date-time' };
const text = { type: 'string', minLength: 1, maxLength: 4000 };
const objRef = (type) => ({
  type: 'object',
  required: ['type', 'id'],
  additionalProperties: false,
  properties: {
    type: type ? { type: 'string', enum: Array.isArray(type) ? type : [type] } : { type: 'string', minLength: 1, maxLength: 80 },
    id: { type: 'string', minLength: 1, maxLength: 200 },
  },
});

const sqlRowsReturn = {
  type: 'object',
  properties: {
    columns: { type: 'array', items: { type: 'object' } },
    rows: { type: 'array', items: { type: 'object' } },
  },
};

export const SQL_FUNCTIONS = [
  {
    apiName: 'QueryObservableFeed',
    version: FN_VER,
    description: '跨类型查询所有实现 Observable 接口的截面观测记录（按物理发生时间倒序）',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { interfaceTypes: ['Observable'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "eventAt", "knownAt", "sourceSystem" FROM "Observable" ORDER BY "eventAt" DESC',
      maxRows: 200,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'observation' },
  },
  {
    apiName: 'QueryEvidenceLineage',
    version: FN_VER,
    description: '跨全本体查询所有实现 EvidenceBacked 接口的不可变 SHA-256 证据链记录',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { interfaceTypes: ['EvidenceBacked'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "evidenceDigest", "sourceSystem", "knownAt" FROM "EvidenceBacked" ORDER BY "knownAt" DESC',
      maxRows: 200,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'provenance' },
  },
  {
    apiName: 'QueryUnreconciledLedgerItems',
    version: FN_VER,
    description: '跨保证金池、载体余额与原子头寸审计所有尚未完成对账（非 reconciled）的账本项',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { interfaceTypes: ['Reconcilable'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "reconciliationStatus", "asOf", "nativeSource" FROM "Reconcilable" WHERE "reconciliationStatus" != \'reconciled\' ORDER BY "asOf" DESC',
      maxRows: 200,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'reconciliation' },
  },
  {
    apiName: 'QueryExecutionSurfaces',
    version: FN_VER,
    description: '跨 CEX、DEX 与预测市场统一查询所有实现 ExecutionSurface 接口的场所与市场时间体制',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { interfaceTypes: ['ExecutionSurface'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "timeRegime", "status" FROM "ExecutionSurface"',
      maxRows: 200,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'market' },
  },
  {
    apiName: 'QueryProcessTransitions',
    version: FN_VER,
    description: '跨所有业务状态机查询已提交的 ProcessLog 状态跃迁流水',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { interfaceTypes: ['ProcessLog'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "processId", "property", "oldState", "newState", "actor", "action", "timestamp" FROM "ProcessLog" ORDER BY "timestamp" DESC',
      maxRows: 200,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'machinery' },
  },
  {
    apiName: 'QueryActiveMandates',
    version: FN_VER,
    description: '查询所有前线活跃驻场作战令（Shadow 侦察 / Paper 纸面 / LiveGuarded 受控实盘）及其端点绑定',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { objectTypes: ['TradingMandate'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "mandateId", "title", "environment", "state", "desiredState", "observedState", "programRef", "computeEndpointResourceId", "configDigest" FROM "TradingMandate" WHERE "desiredState" = \'active\'',
      maxRows: 100,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'trading' },
  },
  {
    apiName: 'QueryOpportunityCostAudit',
    version: FN_VER,
    description: '审计全范式候选交易机会的毛边际、预计全摩擦成本、成本覆盖完整度与拒绝原因',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { objectTypes: ['Opportunity'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "opportunityId", "title", "opportunityFamily", "estimatedEdgeBps", "estimatedCostBps", "costCoverage", "executable", "detectedAt" FROM "Opportunity" WHERE "executable" = false ORDER BY "detectedAt" DESC',
      maxRows: 200,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'opportunity' },
  },
  {
    apiName: 'QueryCrossVenueFundingSurface',
    version: FN_VER,
    description: '跨交易所按统一小时化资金费率（bps/h）与真实结算周期（1h/2h/4h/8h）排序查询全市场永续合约费率截面',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { objectTypes: ['MarketRegime'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "regimeId", "marketRef", "fundingRateBpsPerHour", "fundingIntervalHours", "fundingAprPct", "nextFundingAt", "spreadBps", "eventAt" FROM "MarketRegime" WHERE "fundingRateBpsPerHour" IS NOT NULL ORDER BY "fundingRateBpsPerHour" DESC',
      maxRows: 200,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'market' },
  },
  {
    apiName: 'QueryOpenVenueApiChanges',
    version: '2.1.0',
    description: '查询 Operations 域中尚未闭环处置的相关交易所 API 变更与破坏性公告（含 impactScope，按官方发布时间倒序）',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { objectTypes: ['VenueApiChangeNotice'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "noticeId", "title", "venueRef", "surfaceRef", "impactScope", "noticeKind", "severity", "mitigationStatus", "publishedAt", "effectiveAt", "sourceUrl" FROM "VenueApiChangeNotice" WHERE "mitigationStatus" NOT IN (\'mitigated\', \'not_applicable\', \'verified\') ORDER BY "publishedAt" DESC',
      maxRows: 200,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'operations' },
  },
];

export const EMBED_TEXT_LOCAL_DEFINITION = {
  apiName: 'embedTextLocal',
  version: '1.0.0',
  description: '纯本地零出网确定性 64 维中英文词元与字符双元组哈希语义向量化函数（满足零外网密钥与受保护对象零出网要求）',
  parameters: {
    type: 'object',
    additionalProperties: false,
    required: ['text'],
    properties: {
      text: { type: 'string', minLength: 1, maxLength: 32_000 },
    },
  },
  returns: {
    type: 'array',
    items: { type: 'number' },
  },
  typeClasses: [{ kind: 'function-kind', name: 'local-embedding' }],
  renderHints: { category: 'semantic' },
};

export const ANALYTICS_AND_DECISION_FUNCTIONS = [
  EMBED_TEXT_LOCAL_DEFINITION,
  {
    apiName: 'ReadV3DomainSource',
    description: '通过 Foundry 原生数据连接与管道喂入只读业务投影的源函数',
    parameters: empty,
    returns: { type: 'object' },
  },
  {
    apiName: 'CompileMandateToRustBundle',
    description: 'Ontology 大脑 -> Rust 编译器函数：沿图谱读取 TradingMandate、PlaybookProgram、各 Market 精确 Tick/Lot、各 ExecutionVenue 接口能力、TransferCorridor 通断与 RiskPolicy，自动校验接口兼容性并编译生成驱动 Rust 4 大执行原语的运行包规格',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['mandate'],
      properties: { mandate: objRef('TradingMandate') },
    },
    returns: { type: 'object' },
    dependencies: {
      objectTypes: ['TradingMandate', 'PlaybookProgram', 'Market', 'Instrument', 'ExecutionVenue', 'VenueApiSurface', 'VenueApiChangeNotice', 'SettlementUnit', 'TransferCorridor', 'MarginAccount', 'RiskPolicy', 'EvaluationReport', 'OperationalReview'],
    },
    typeClasses: [{ kind: 'function-kind', name: 'brain-rust-compiler' }],
  },
  {
    apiName: 'InspectVenueApiImpact',
    description: '沿图谱按 impactScope 精准计算指定交易场所相关公告与接口漂移的影响半径（受影响活跃市场、精准匹配的驻场作战令、隔离保证金池及未闭环复核单）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['venue'],
      properties: { venue: objRef('ExecutionVenue') },
    },
    returns: { type: 'object' },
    dependencies: {
      objectTypes: ['ExecutionVenue', 'VenueApiSurface', 'VenueApiChangeNotice', 'Market', 'Instrument', 'PlaybookProgram', 'TradingMandate', 'MarginAccount', 'OperationalReview'],
    },
    typeClasses: [{ kind: 'function-kind', name: 'venue-api-impact' }],
  },
  {
    apiName: 'AggregatePortfolioRiskSurface',
    description: '跨趋势、套利、HFT、链上 MEV、期权合成与预测市场聚合组合的净 Greeks、单腿/回滚敞口、事件跳变风险、最低隔离保证金缓冲率与库存偏斜（支持 Scenario 沙箱求值）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['portfolio'],
      properties: { portfolio: objRef('Portfolio') },
    },
    returns: { type: 'object' },
    dependencies: {
      interfaceTypes: ['RiskBearing', 'Reconcilable'],
      objectTypes: ['Portfolio', 'MarginAccount', 'PositionGroup', 'Position', 'Balance', 'RiskPolicy'],
    },
    typeClasses: [{ kind: 'function-kind', name: 'risk-aggregation' }],
  },
  {
    apiName: 'InspectMandateReadiness',
    description: '核验前线驻场作战令的门禁就绪状态（风控契约、盲测报告、保证金账户对账一致性、无阻塞复核单及宿主机回执）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['mandate'],
      properties: { mandate: objRef('TradingMandate') },
    },
    returns: {
      type: 'object',
      required: ['mandateId', 'state', 'desiredState', 'observedState', 'riskPolicyValid', 'ledgerReconciled', 'blockingReviewCount', 'hasSealedEvaluation', 'hasExternalReceipt', 'liveEligible', 'governanceOnly'],
      properties: {
        mandateId: { type: 'string' },
        state: { type: 'string' },
        desiredState: { type: 'string' },
        observedState: { type: 'string' },
        riskPolicyValid: { type: 'boolean' },
        ledgerReconciled: { type: 'boolean' },
        blockingReviewCount: { type: 'integer' },
        blockingVenueApiNoticeCount: { type: 'integer' },
        hasSealedEvaluation: { type: 'boolean' },
        hasExternalReceipt: { type: 'boolean' },
        liveEligible: { type: 'boolean' },
        governanceOnly: { type: 'boolean', enum: [true] },
      },
    },
    dependencies: { objectTypes: ['TradingMandate', 'PlaybookProgram', 'Market', 'Instrument', 'RiskPolicy', 'MarginAccount', 'ExecutionVenue', 'VenueApiSurface', 'VenueApiChangeNotice', 'EvaluationReport', 'ExecutionReceipt', 'OperationalReview'] },
    typeClasses: [{ kind: 'function-kind', name: 'readiness-inspection' }],
  },
  {
    apiName: 'InspectObservableFreshness',
    description: '多态检查所有 Observable 实现对象的时效性与断流过期情况',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['asOf', 'maxAgeSeconds'],
      properties: {
        asOf: instant,
        maxAgeSeconds: { type: 'integer', minimum: 1, maximum: 86_400 * 30 },
      },
    },
    returns: { type: 'object' },
    dependencies: { interfaceTypes: ['Observable'] },
    typeClasses: [{ kind: 'function-kind', name: 'interface-analytics' }],
  },
  {
    apiName: 'InspectEvidenceLineage',
    description: '多态检索指定 SHA-256 证据摘要在全本体中的血缘归属',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['digest'],
      properties: { digest: sha256 },
    },
    returns: { type: 'object' },
    dependencies: { interfaceTypes: ['EvidenceBacked'] },
    typeClasses: [{ kind: 'function-kind', name: 'interface-analytics' }],
  },
  {
    apiName: 'InspectProcessBottlenecks',
    description: '跨 5 大业务状态机聚合跃迁分布与异常滞留节点',
    parameters: empty,
    returns: { type: 'object' },
    dependencies: { interfaceTypes: ['ProcessLog'] },
    typeClasses: [{ kind: 'function-kind', name: 'interface-analytics' }],
  },
  {
    apiName: 'InspectHoldoutWindow',
    description: '检查指定研究课题下目标时间区间是否与已冻结的盲测集（holdout / sealed_holdout）发生重叠',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['study', 'rangeFrom', 'rangeTo'],
      properties: { study: objRef('Study'), rangeFrom: instant, rangeTo: instant },
    },
    returns: { type: 'object' },
    dependencies: { objectTypes: ['Study', 'ValidationSplit'] },
    typeClasses: [{ kind: 'function-kind', name: 'holdout-inspection' }],
  },
  {
    apiName: 'SimulateOpportunitySensitivity',
    description: '对任意候选交易机会做摩擦成本倍数放大与额外滑点压力反事实试算',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['opportunity', 'costMultiplier'],
      properties: {
        opportunity: objRef('Opportunity'),
        costMultiplier: { type: 'number', exclusiveMinimum: 0, maximum: 100 },
        extraSlippageBps: { type: 'number', minimum: 0, maximum: 10_000 },
      },
    },
    returns: { type: 'object' },
    dependencies: { objectTypes: ['Opportunity', 'OpportunityLeg'] },
    typeClasses: [{ kind: 'function-kind', name: 'counterfactual-analytics' }],
  },
  {
    apiName: 'ScanCrossVenueFundingOpportunities',
    description: '跨多交易所（1h/2h/4h/8h 不同结算周期统一小时化换算）实时扫描同标的永续合约资金费率套利机会，扣除往返双边手续费、不利建仓基差与滑点并输出回本小时数与结算钟点对齐度（支持 Scenario 推演）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        asOf: instant,
        holdingHours: { type: 'number', minimum: 1, maximum: 720 },
        minNetEdge24hBps: { type: 'number', minimum: -10_000, maximum: 10_000 },
        minVolume24hUsd: { type: 'number', minimum: 0 },
        feeMode: { type: 'string', enum: ['taker', 'maker'] },
        extraSlippageBps: { type: 'number', minimum: 0, maximum: 1_000 },
        maxAgeSeconds: { type: 'integer', minimum: 60, maximum: 86_400 },
        limit: { type: 'integer', minimum: 1, maximum: 100 },
      },
    },
    returns: { type: 'object' },
    dependencies: { objectTypes: ['MarketRegime', 'Market', 'ExecutionVenue', 'Instrument', 'Underlying'] },
    typeClasses: [{ kind: 'function-kind', name: 'cross-venue-funding-scanner' }],
  },
  {
    apiName: 'ValidateFundingArbTriage',
    description: '跨所资金费率套利会诊工作流的确定性校验函数：校验净收益、成本完整度、双腿完整度、关联充提通道通断与分诊结论一致性（支持 Scenario 沙箱与 AI Evolve 试跑校验）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['opportunity'],
      properties: {
        opportunity: objRef('Opportunity'),
      },
    },
    returns: { type: 'object' },
    dependencies: { objectTypes: ['Opportunity', 'OpportunityLeg', 'Market', 'SettlementUnit', 'TransferCorridor', 'OperationalReview'] },
    typeClasses: [{ kind: 'function-kind', name: 'workflow-validation' }],
  },
  {
    apiName: 'MatchTradingDecision',
    description: '原生 DecisionPolicy 匹配函数：将审阅中的 Scenario 自动归类到派发晋升、组合风控或投研决策记忆桶',
    parameters: {
      type: 'object',
      properties: {
        policy: { type: 'string' },
        owner: { type: 'string' },
        reviewer: { type: 'string' },
        review: { type: 'object' },
      },
    },
    returns: { type: 'object' },
    dependencies: { interfaceTypes: ['DecisionRecord'] },
    typeClasses: [{ kind: 'function-kind', name: 'decision-policy-match' }],
  },
  {
    apiName: 'EvaluateTradingDecisionOutcome',
    description: '原生 DecisionPolicy 事后评估函数：比对四眼审批预期阈值与前线实测 DecisionObservation 指标',
    parameters: {
      type: 'object',
      properties: {
        decision: { type: 'object' },
        observation: { type: 'object' },
      },
    },
    returns: { type: 'object' },
    dependencies: { interfaceTypes: ['DecisionRecord', 'DecisionOutcomeObservation'] },
    typeClasses: [{ kind: 'function-kind', name: 'decision-policy-eval' }],
  },
];

export const GUARD_FUNCTIONS = [
  {
    apiName: 'CanOpenOperationalReview',
    description: '校验多态 Reviewable 目标存在且工单 ID 属于治理可写命名空间',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['reviewId', 'target'],
      properties: { reviewId: key, target: objRef() },
    },
    returns: { type: 'boolean' },
    dependencies: { interfaceTypes: ['Reviewable'] },
    typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
  },
  {
    apiName: 'ProgramAddressesActiveDirectives',
    description: '强制要求每个新登记的 PlaybookProgram 必须显式遵守所有生效中的无标记 LearningDirective',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['addressedDirectiveRefs'],
      properties: {
        addressedDirectiveRefs: { type: 'array', items: key },
      },
    },
    returns: { type: 'boolean' },
    dependencies: { objectTypes: ['LearningDirective'] },
    typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
  },
  {
    apiName: 'MandateApprovalIsEligible',
    description: '强制四眼分离与门禁校验：审批人不得与发起人相同、作战令无未决异常工单、且关联保证金账户无账实 mismatch',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['mandate'],
      properties: { mandate: objRef('TradingMandate') },
    },
    returns: { type: 'boolean' },
    dependencies: { objectTypes: ['TradingMandate', 'RiskPolicy', 'MarginAccount', 'ExecutionVenue', 'VenueApiSurface', 'VenueApiChangeNotice', 'OperationalReview'] },
    typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
  },
  {
    apiName: 'VenueApiNoticeTriageIsValid',
    description: '校验场所接口变更分诊请求：目标公告必须存在，且标记为 mitigated 或 verified 时必须附带非空 PR/Commit 修复引用',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['notice', 'mitigationStatus'],
      properties: {
        notice: objRef('VenueApiChangeNotice'),
        mitigationStatus: {
          type: 'string',
          enum: ['acknowledged', 'action_required', 'mitigated', 'not_applicable', 'verified'],
        },
        remediationRef: { type: 'string', minLength: 1, maxLength: 200 },
      },
    },
    returns: { type: 'boolean' },
    dependencies: { objectTypes: ['VenueApiChangeNotice'] },
    typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
  },
  {
    apiName: 'ExecutionReceiptIsVerified',
    description: '校验宿主机回执携带合法外部执行器前缀与 64 位 SHA-256 载荷摘要',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['receiptId', 'operationId', 'payloadDigest'],
      properties: {
        receiptId: key,
        operationId: text,
        payloadDigest: sha256,
      },
    },
    returns: { type: 'boolean' },
    dependencies: { objectTypes: ['ExecutionReceipt'] },
    typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
  },
  {
    apiName: 'DecisionOutcomeIsVerifiable',
    description: '校验 DecisionObservation 与待核验 DecisionLog 精确绑定',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['decision', 'observation'],
      properties: {
        decision: objRef(),
        observation: objRef(),
      },
    },
    returns: { type: 'boolean' },
    dependencies: { interfaceTypes: ['DecisionRecord', 'DecisionOutcomeObservation'] },
    typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
  },
];

export const EDIT_FUNCTIONS = [
  {
    apiName: 'RelateV3DomainRecords',
    description: '幂等补齐业务域或指定类型的外键关联。提供 objectIds 时，objectTypes 须指定一个类型，每批处理 1 至 32 个对象。此时可用 relationNames 指定关联名，additionsOnly 只补缺失关联，遇到冲突的单值关联则取消整批。',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['domain'],
      properties: {
        domain: { type: 'string', enum: V3_DOMAINS },
        objectTypes: { type: 'array', items: { type: 'string', minLength: 1, maxLength: 80 }, minItems: 1, uniqueItems: true },
        objectIds: { type: 'array', items: key, minItems: 1, maxItems: 32, uniqueItems: true },
        relationNames: { type: 'array', items: { type: 'string', minLength: 1, maxLength: 80 }, minItems: 1, maxItems: 32, uniqueItems: true },
        additionsOnly: { type: 'boolean' },
      },
    },
    returns: { type: 'object' },
    edits: true,
  },
  {
    apiName: 'OpenOperationalReview',
    description: '在任意 Reviewable 业务对象上幂等创建并关联异常复核工单',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['reviewId', 'target', 'reason'],
      properties: {
        reviewId: key,
        target: objRef(),
        reason: text,
        recommendations: text,
      },
    },
    returns: objRef('OperationalReview'),
    edits: true,
    dependencies: { interfaceTypes: ['Reviewable'], objectTypes: ['OperationalReview'] },
  },
  {
    apiName: 'AdvanceOperationalReview',
    description: '推进异常复核工单状态机（pending_review -> acknowledged / investigating / mitigated / resolved / dismissed / hard_blocked）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['review', 'toStatus'],
      properties: {
        review: objRef('OperationalReview'),
        toStatus: { type: 'string', enum: ['acknowledged', 'investigating', 'mitigated', 'resolved', 'dismissed', 'hard_blocked'] },
        recommendations: text,
      },
    },
    returns: objRef('OperationalReview'),
    edits: true,
  },
  {
    apiName: 'AdvanceStudyState',
    description: '推进研究课题在多云训练与评审生命周期中的状态',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['study', 'toState'],
      properties: {
        study: objRef('Study'),
        toState: {
          type: 'string',
          enum: ['Planning', 'AwaitingPlanApproval', 'Executing', 'RunningOnCloud', 'AwaitingEvidence', 'Reviewing', 'Concluded', 'Stopped', 'Blocked'],
        },
      },
    },
    returns: objRef('Study'),
    edits: true,
  },
  {
    apiName: 'RegisterPlaybookProgram',
    description: '登记遵守全部生效教训的可执行剧本程序（绑定 Rust 4 大执行原语之一）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['programId', 'title', 'archetype', 'paradigm', 'objective', 'codeDigest', 'legFailurePolicy', 'addressedDirectiveRefs'],
      properties: {
        programId: key,
        title: text,
        archetype: { type: 'string', enum: ['TargetExposure', 'ContinuousQuoting', 'SynchronizedMultiLeg', 'AtomicOnchain'] },
        paradigm: { type: 'string', enum: ['trend_alpha', 'cross_arb_carry', 'hft_microstructure', 'onchain_mev', 'prediction_parity', 'risk_rebalance'] },
        objective: text,
        codeDigest: sha256,
        factorAstJson: text,
        modelArtifactResourceId: text,
        toxicityGuardMode: { type: 'string', enum: ['off', 'pull_quotes', 'widen_spread', 'halt_mandate'] },
        legFailurePolicy: { type: 'string', enum: ['atomic_revert', 'ioc_unwind_immediately', 'passive_flatten', 'halt_and_alert'] },
        maxLegUnhedgedMs: { type: 'integer', minimum: 0 },
        targetUnderlyingRefs: { type: 'array', items: key },
        addressedDirectiveRefs: { type: 'array', items: key },
      },
    },
    returns: objRef('PlaybookProgram'),
    edits: true,
  },
  {
    apiName: 'CreateTradingMandate',
    description: '创建前线 ECS 驻场作战令（默认仅允许 Draft / ShadowProbing / PaperSimulating 非真钱档位）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['mandateId', 'title', 'program', 'portfolio', 'riskPolicy', 'computeEndpointResourceId', 'environment', 'capitalAsset', 'capitalAmount', 'configDigest'],
      properties: {
        mandateId: key,
        title: text,
        program: objRef('PlaybookProgram'),
        portfolio: objRef('Portfolio'),
        riskPolicy: objRef('RiskPolicy'),
        computeEndpointResourceId: text,
        environment: { type: 'string', enum: ['shadow', 'paper'] },
        initialState: { type: 'string', enum: ['Draft', 'ShadowProbing', 'PaperSimulating'] },
        capitalAsset: text,
        capitalAmount: text,
        configDigest: sha256,
        targetMarketRefs: { type: 'array', items: key },
        marginAccountRefs: { type: 'array', items: key },
      },
    },
    returns: objRef('TradingMandate'),
    edits: true,
  },
  {
    apiName: 'UpdateOpportunityCostAssumption',
    description: '在 Scenario 沙箱内更新交易机会的摩擦成本拆解与覆盖度以做反事实对比',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['opportunity', 'expectedRevision', 'venueFeeBps', 'networkFeeBps', 'slippageBps', 'totalCostBps', 'coverage'],
      properties: {
        opportunity: objRef('Opportunity'),
        expectedRevision: { type: 'integer', minimum: 1 },
        venueFeeBps: { type: 'number', minimum: 0 },
        networkFeeBps: { type: 'number', minimum: 0 },
        slippageBps: { type: 'number', minimum: 0 },
        totalCostBps: { type: 'number' },
        coverage: { type: 'string', enum: ['complete', 'partial', 'unknown'] },
      },
    },
    returns: objRef('Opportunity'),
    edits: true,
    dependencies: { objectTypes: ['Opportunity'] },
  },
  {
    apiName: 'RecordOpportunityTriage',
    description: '更新候选交易机会的风险分诊状态与拒绝原因（强制维持 executable=false）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['opportunity', 'riskState', 'rejectionReason'],
      properties: {
        opportunity: objRef('Opportunity'),
        riskState: { type: 'string', enum: ['bounded', 'partial_cost_unverified', 'rule_basis_exposed', 'rejected'] },
        rejectionReason: {
          type: 'string',
          enum: ['none', 'no_gross_edge', 'cost_exceeds_edge', 'thin_liquidity', 'stale_quote', 'rule_basis_mismatch'],
        },
        triageNotes: { type: 'string', minLength: 1, maxLength: 990 },
      },
    },
    returns: objRef('Opportunity'),
    edits: true,
    dependencies: { objectTypes: ['Opportunity'] },
  },
  {
    apiName: 'RecordVenueApiNoticeTriage',
    description: '登记场所外部接口变更公告的分诊状态、修复 PR/Commit 引用与运维核查备注（保持上游公告证据不可变）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['notice', 'mitigationStatus'],
      properties: {
        notice: objRef('VenueApiChangeNotice'),
        mitigationStatus: {
          type: 'string',
          enum: ['acknowledged', 'action_required', 'mitigated', 'not_applicable', 'verified'],
        },
        remediationRef: { type: 'string', minLength: 1, maxLength: 200 },
        triageNotes: { type: 'string', minLength: 1, maxLength: 2000 },
      },
    },
    returns: objRef('VenueApiChangeNotice'),
    edits: true,
    dependencies: { objectTypes: ['VenueApiChangeNotice'] },
  },
  {
    apiName: 'RecordExecutionReceipt',
    description: '登记前线宿主机验签执行回执（ExecutionReceipt）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['receiptId', 'title', 'operationId', 'externalId', 'providerRef', 'status', 'sequence', 'observedAt', 'payloadDigest', 'verifiedSource'],
      properties: {
        receiptId: key,
        title: text,
        operationId: text,
        externalId: text,
        providerRef: text,
        computeEndpointResourceId: text,
        status: text,
        sequence: { type: 'integer', minimum: 0 },
        observedAt: instant,
        payloadDigest: sha256,
        verifiedSource: text,
      },
    },
    returns: objRef('ExecutionReceipt'),
    edits: true,
  },
  {
    apiName: 'ApproveMandate',
    description: '独立四眼审批通过驻场作战令，将其推进至 Authorized',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['mandate'],
      properties: { mandate: objRef('TradingMandate') },
    },
    returns: objRef('TradingMandate'),
    edits: true,
  },
  {
    apiName: 'TransitionTradingMandate',
    description: '受控切换前线驻场作战令的期望态或观测态（含体制/毒流挂起与宿主机回执确认）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['mandate', 'toState'],
      properties: {
        mandate: objRef('TradingMandate'),
        toState: {
          type: 'string',
          enum: [
            'ShadowProbing', 'PaperSimulating', 'AwaitingApproval', 'Activating', 'LiveGuarded',
            'PausedByRegimeOrRisk', 'SuspensionRequested', 'Suspended', 'RetirementRequested', 'Retired', 'ActivationFailed',
          ],
        },
        receipt: objRef('ExecutionReceipt'),
      },
    },
    returns: objRef('TradingMandate'),
    edits: true,
  },
  ...[
    ['ActivateMandate', '下达激活期望态（Activating），由前线 Rust 守护进程拉取执行', {}],
    ['RecordMandateActivated', '根据宿主机验签回执确认作战令进入 LiveGuarded 运行态', { receipt: objRef('ExecutionReceipt') }],
    ['RecordMandateActivationFailed', '根据宿主机回执记录激活失败（ActivationFailed）', { receipt: objRef('ExecutionReceipt') }],
    ['RequestSuspendMandate', '下达暂停期望态（SuspensionRequested）让前线 Rust 撤单停火', {}],
    ['RecordMandateSuspended', '根据宿主机回执确认前线已停火（Suspended）', { receipt: objRef('ExecutionReceipt') }],
    ['RequestRetireMandate', '下达退役期望态（RetirementRequested）', {}],
    ['RecordMandateRetired', '根据宿主机回执确认作战令已退役（Retired）', { receipt: objRef('ExecutionReceipt') }],
  ].map(([apiName, description, extra]) => ({
    apiName,
    description,
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['mandate', ...Object.keys(extra)],
      properties: { mandate: objRef('TradingMandate'), ...extra },
    },
    returns: objRef('TradingMandate'),
    edits: true,
  })),
  {
    apiName: 'AdvancePositionGroup',
    description: '推进多腿协同头寸包的平衡/失衡/补保证金/平仓生命周期状态',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['positionGroup', 'toState'],
      properties: {
        positionGroup: objRef('PositionGroup'),
        toState: { type: 'string', enum: ['BalancedActive', 'LegImbalanced', 'RebalancingMargin', 'Unwinding', 'Closed'] },
      },
    },
    returns: objRef('PositionGroup'),
    edits: true,
  },
  {
    apiName: 'ConfirmTradingDecisionOutcome',
    description: '绑定独立事后观测（DecisionObservation）与经验总结，完成四眼审批决策闭环核验',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['decision', 'revision', 'observation', 'assessment', 'lesson', 'appliesWhen'],
      properties: {
        decision: objRef(),
        revision: { type: 'integer', minimum: 1 },
        observation: objRef(),
        assessment: { type: 'string', enum: ['supported', 'refuted', 'insufficient'] },
        lesson: { type: 'string' },
        appliesWhen: { type: 'string' },
      },
    },
    returns: objRef('DecisionLog'),
    edits: true,
    dependencies: { interfaceTypes: ['DecisionRecord', 'DecisionOutcomeObservation'], objectTypes: ['DecisionLog', 'DecisionObservation'] },
  },
];

export const V3_FUNCTIONS = [
  ...SQL_FUNCTIONS,
  ...ANALYTICS_AND_DECISION_FUNCTIONS,
  ...GUARD_FUNCTIONS,
  ...EDIT_FUNCTIONS,
];
