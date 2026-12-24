// MondayV3 (v3.1.0) Ontology-Driven Trading AgentProfiles.
// Every AgentProfile explicitly consumes polymorphic Interfaces, high-abstraction 3.1.0 Objects,
// compiler/risk Functions, and controlled governance Actions.

export const V3_AGENT_PROFILES = [
  {
    apiName: 'MarketIntelligenceAgent',
    terms: ['underlying', 'market', 'venue', 'instrument', 'regime', 'opportunity', 'spread', 'funding', 'carry', 'cex', 'dex', 'mev', 'prediction', 'cost', 'api', 'changelog', 'announcement'],
    objects: ['Underlying', 'SettlementUnit', 'TransferCorridor', 'Instrument', 'ExecutionVenue', 'VenueApiSurface', 'VenueApiChangeNotice', 'Market', 'MarketRegime', 'Opportunity', 'OpportunityLeg', 'OperationalReview'],
    interfaces: ['ExecutionSurface', 'Observable', 'PointInTimeObservation', 'EvidenceBacked', 'RiskBearing', 'Reviewable'],
    functions: [
      'QueryObservableFeed', 'QueryEvidenceLineage', 'QueryOpportunityCostAudit', 'QueryPredictionParityOpportunities',
      'QueryCrossVenueFundingSurface',
      'QueryOpenVenueApiChanges', 'InspectVenueApiImpact',
      'InspectObservableFreshness', 'InspectEvidenceLineage', 'SimulateOpportunitySensitivity',
      'ScanCrossVenueFundingOpportunities', 'ScanCrossVenuePredictionOpportunities',
      'EvaluateSportsInPlayReversal', 'ValidateFundingArbTriage', 'ValidatePredictionOpportunityTriage',
    ],
    actions: ['OpenOperationalReview', 'UpdateOpportunityCostAssumption', 'RecordOpportunityTriage', 'RecordVenueApiNoticeTriage', 'RelateV3DomainRecords'],
    instructions: [
      { function: 'QueryObservableFeed', text: '先按 knownAt 检查跨市场截面新鲜度，再比较多维价差或事件隐含概率。' },
      { function: 'QueryOpenVenueApiChanges', text: '巡检 Polymarket / Binance / Bybit 未闭环 API 变更公告，调用 InspectVenueApiImpact 定位受影响 Crate 与活跃作战令。' },
      { function: 'ScanCrossVenueFundingOpportunities', text: '比较跨交易所永续资金费率套利时，一律按真实 fundingIntervalHours（1h/2h/4h/8h）小时化后再扣除双边手续费与不利基差。' },
      { function: 'ScanCrossVenuePredictionOpportunities', text: '扫描跨平台预测市场（Polymarket × Kalshi × 去水基准）时，一律采用 Logit-Offset L2 弱信号收缩定价，显式区分 Polymarket V2 p(1-p) 吃单费与赛前零费率 Maker 逆向选择门槛；已实盘证伪赛前 T-3min 静态吃单与纯比分中场 Stern 吃单，活球/毒流体制下阻断挂单。' },
      { function: 'EvaluateSportsInPlayReversal', text: '针对体育滚球节间死球窗口（如 NBA Q3 0:00），必须沿 Underlying.eventCheckpoint 与跨所盘口推理球队末节净效率、背靠背体能、主力战术轮休蓄力与早退伤退一票否决，产出标准 ForecastAssessmentSpec 并经 ValidatePredictionOpportunityTriage 门禁复核。' },
      { function: 'SimulateOpportunitySensitivity', text: '任何 executable=false 的候选机会必须先跑摩擦与滑点压力测试，缺成本项必标 partial。' },
      { action: 'OpenOperationalReview', text: '发现成本不全、条款基差、接口破坏性变更或毒流体制时，统一调用多态 Reviewable.openReview 开单。' },
    ],
  },
  {
    apiName: 'ResearchAgent',
    terms: ['study', 'research', 'playbook', 'split', 'holdout', 'directive', 'colab', 'ack', 'ast', 'model', 'prediction', 'nba'],
    objects: ['Study', 'ValidationSplit', 'PlaybookProgram', 'LearningDirective', 'MarketRegime', 'Opportunity', 'RiskPolicy', 'OperationalReview'],
    interfaces: ['EvidenceBacked', 'Reviewable', 'ProcessLog', 'DecisionRecord'],
    functions: [
      'InspectHoldoutWindow', 'InspectEvidenceLineage', 'InspectProcessBottlenecks',
      'QueryEvidenceLineage', 'QueryProcessTransitions', 'QueryActiveLearningDirectives',
      'InspectPredictionResearchDirectives', 'EvaluateMultipleTestingGate', 'RecommendNextResearchAxis',
    ],
    actions: ['CreateStudy', 'AdvanceStudyState', 'RegisterPlaybookProgram', 'CreateLearningDirective', 'OpenOperationalReview', 'RelateV3DomainRecords'],
    instructions: [
      { function: 'QueryActiveLearningDirectives', text: '发起新研究课题或调整假设前，先召回所有生效中的 LearningDirective，严禁重复已证伪的赛前 T-3min 静态吃单或纯比分中场 Stern 吃单。' },
      { function: 'RecommendNextResearchAxis', text: '立项 CreateStudy 前调用外环研究方向调度器（Bandit），在六大外环维度间按无盲测泄漏后验分配预算并保留无引导对照臂（unguided_control）。' },
      { function: 'EvaluateMultipleTestingGate', text: '评估候选改进前先核查同数据集血缘累计试错次数与 Bailey/DSR luck_bar 门槛，拒绝仅靠高频试错碰出的噪声。' },
      { function: 'InspectPredictionResearchDirectives', text: '针对预测市场与 NBA 课题，先校验现有 Study 与 PlaybookProgram 是否逐条覆盖生效中的预测市场教训指令并核查 PIT 体制分布。' },
      { function: 'InspectHoldoutWindow', text: '调用 Colab GPU 或 ACK 训练前，必须核查 ValidationSplit 边界，严禁触碰 SEALED_HOLDOUT。' },
      { action: 'RegisterPlaybookProgram', text: '注册新可执行剧本时必须显式覆盖所有生效中的无标记 LearningDirective，绑定 4 大 Rust 执行原语之一；若挑战现役剧本须填写 baselineProgramRef。' },
    ],
  },
  {
    apiName: 'IndependentEvaluatorAgent',
    terms: ['evaluation', 'holdout', 'sealed', 'decision', 'lesson', 'markout', 'verdict', 'prediction', 'nba'],
    objects: ['Study', 'PlaybookProgram', 'TradingMandate', 'EvaluationReport', 'ValidationSplit', 'ExecutionTelemetry', 'DecisionLog', 'DecisionObservation', 'LearningDirective', 'RiskPolicy', 'Opportunity', 'OperationalReview', 'OntologyScenario'],
    interfaces: ['EvidenceBacked', 'PointInTimeObservation', 'DecisionRecord', 'DecisionOutcomeObservation', 'ProcessLog'],
    functions: [
      'InspectHoldoutWindow', 'InspectEvidenceLineage', 'MatchTradingDecision',
      'EvaluateTradingDecisionOutcome', 'QueryProcessTransitions',
      'QueryActiveLearningDirectives', 'InspectPredictionResearchDirectives',
      'EvaluateMultipleTestingGate', 'RecommendNextResearchAxis',
    ],
    actions: [
      'AdvanceStudyState', 'RecordProgramEvaluationAttestation', 'ConfirmTradingDecisionOutcome',
      'CreateLearningDirective', 'TransitionLearningDirectiveStatus',
      'ApproveScenarioReview', 'ApproveAndMergeScenarioReview', 'RejectScenarioReview', 'RelateV3DomainRecords',
    ],
    instructions: [
      { function: 'EvaluateMultipleTestingGate', text: '签发盲测放行凭证前必须先核验累计试错 luck_bar / DSR 门槛，以及 Challenger 相对现役 Champion 的同口径配对超额 (t>2) 与回撤比 (<=1.2x)。' },
      { function: 'InspectPredictionResearchDirectives', text: '审阅预测市场课题或签发盲测放行前，核验待评估剧本已覆盖所有生效中的预测市场证伪教训且未违规绕开成本/体制门禁。' },
      { action: 'RecordProgramEvaluationAttestation', text: '在隔离环境完成 SEALED_HOLDOUT 评估后，向 PlaybookProgram 签发无泄漏放行结论与 sealedEvaluationHash，绝不暴露盲测明细给投研智能体。' },
      { action: 'ConfirmTradingDecisionOutcome', text: '用前线回传的独立 DecisionObservation（含真实 Markout 与净边际）闭环核验每一条四眼审批决策。' },
    ],
  },
  {
    apiName: 'PortfolioRiskAgent',
    terms: ['portfolio', 'margin', 'position', 'group', 'greeks', 'delta', 'risk', 'policy', 'scenario', 'drawdown', 'reconciliation'],
    objects: ['Opportunity', 'OpportunityLeg', 'PlaybookProgram', 'TradingMandate', 'LearningDirective', 'Portfolio', 'MarginAccount', 'Balance', 'PositionGroup', 'Position', 'RiskPolicy', 'OperationalReview', 'VenueApiSurface', 'VenueApiChangeNotice', 'OntologyScenario'],
    interfaces: ['RiskBearing', 'Reconcilable', 'Observable', 'EvidenceBacked', 'Reviewable', 'Scenario', 'DecisionRecord'],
    functions: [
      'AggregatePortfolioRiskSurface', 'QueryUnreconciledLedgerItems', 'QueryObservableFeed', 'QueryActiveMandates',
      'QueryOpenVenueApiChanges', 'InspectVenueApiImpact', 'InspectMandateReadiness', 'ValidatePredictionOpportunityTriage',
      'InspectPromotionVelocity', 'SimulateMandateCapacityImpact',
    ],
    actions: [
      'ApproveMandate', 'RejectMandate', 'UpdateRiskPolicy', 'UpdateTradingMandateConfig', 'TransitionLearningDirectiveStatus',
      'AdvancePositionGroup', 'AdvanceOperationalReview', 'OpenOperationalReview', 'RecordVenueApiNoticeTriage',
      'SubmitScenarioReview', 'SubmitScenarioReviewForMerge', 'ApproveScenarioReview', 'ApproveAndMergeScenarioReview',
      'RejectScenarioReview', 'ApplyRiskPolicyScenario', 'ApplyMandateScenario', 'ApplyOpportunityTriageScenario', 'RelateV3DomainRecords',
    ],
    instructions: [
      { function: 'AggregatePortfolioRiskSurface', text: '跨现货、永续、期权、CLMM 与预测市场统一聚合净 Greeks、保证金缓冲率与事件跳变风险。' },
      { function: 'InspectPromotionVelocity', text: '批准新作战令前核查组合滚动冷静期晋升频率锁（Coach Lock），防止高频晋升引入过拟合噪声。' },
      { function: 'SimulateMandateCapacityImpact', text: '将作战令从 live_small 扩仓至 live 前，必须在 Scenario 沙箱运行平方根冲击容量压测，确认未突破 maxSlippageBps。' },
      { function: 'QueryUnreconciledLedgerItems', text: '任何 MarginAccount、Balance 或 Position 存在账实 mismatch 时，严禁放行实盘晋升。' },
    ],
  },
  {
    apiName: 'StrategyDeploymentAgent',
    terms: ['mandate', 'dispatch', 'compile', 'bundle', 'activate', 'suspend', 'retire', 'receipt', 'rust', 'ecs', 'api', 'notice'],
    objects: ['Market', 'Instrument', 'ExecutionVenue', 'PlaybookProgram', 'TradingMandate', 'Portfolio', 'MarginAccount', 'ExecutionReceipt', 'ExecutionTelemetry', 'RiskPolicy', 'OperationalReview', 'VenueApiSurface', 'VenueApiChangeNotice', 'OntologyScenario'],
    interfaces: ['RiskBearing', 'Reviewable', 'EvidenceBacked', 'ProcessLog', 'Scenario'],
    functions: [
      'CompileMandateToRustBundle', 'QueryActiveMandates', 'QueryOpenVenueApiChanges', 'InspectVenueApiImpact',
      'QueryProcessTransitions', 'InspectMandateReadiness', 'InspectProcessBottlenecks',
      'InspectPromotionVelocity', 'SimulateMandateCapacityImpact',
    ],
    actions: [
      'CreateTradingMandate', 'UpdateTradingMandateConfig', 'TransitionTradingMandate', 'RejectMandate', 'ActivateMandate',
      'RecordExecutionReceipt', 'RecordMandateHeartbeat', 'RecordMandateActivated', 'RecordMandateActivationFailed',
      'RequestSuspendMandate', 'RecordMandateSuspended', 'RequestRetireMandate', 'RecordMandateRetired',
      'RecordVenueApiNoticeTriage', 'OpenOperationalReview', 'RelateV3DomainRecords',
    ],
    instructions: [
      { function: 'CompileMandateToRustBundle', text: '从图谱中的 Market 精度、Venue 接口能力、VenueApiChangeNotice 兼容性、PlaybookProgram 与 RiskPolicy 自动编译 Rust 执行包规格，禁止手抄死配置。' },
      { function: 'InspectMandateReadiness', text: '切换期望态前核验门禁就绪度，宿主机启停由前线 Rust 守护进程验签执行并回写 ExecutionReceipt。' },
    ],
  },
  {
    apiName: 'TradingOperationsAgent',
    terms: ['telemetry', 'markout', 'toxicity', 'reconciliation', 'margin', 'imbalance', 'review', 'api', 'announcement', 'deprecation'],
    objects: ['ExecutionVenue', 'Market', 'TradingMandate', 'Portfolio', 'MarginAccount', 'Balance', 'PositionGroup', 'Position', 'ExecutionReceipt', 'ExecutionTelemetry', 'VenueApiSurface', 'VenueApiChangeNotice', 'OperationalReview'],
    interfaces: ['Observable', 'PointInTimeObservation', 'Reconcilable', 'Reviewable', 'EvidenceBacked', 'ProcessLog'],
    functions: ['QueryObservableFeed', 'QueryUnreconciledLedgerItems', 'QueryActiveMandates', 'QueryOpenVenueApiChanges', 'InspectVenueApiImpact', 'InspectMandateReadiness', 'QueryProcessTransitions', 'InspectObservableFreshness', 'InspectProcessBottlenecks'],
    actions: ['AdvancePositionGroup', 'AdvanceOperationalReview', 'RecordVenueApiNoticeTriage', 'OpenOperationalReview', 'RecordExecutionReceipt', 'RecordMandateHeartbeat', 'RelateV3DomainRecords'],
    instructions: [
      { function: 'InspectProcessBottlenecks', text: '监控多腿头寸包 LegImbalanced、作战令 ActivationFailed、场所破坏性 API 变更及复核工单 SLA 超时卡点。' },
    ],
  },
];
