// Declarative Foundry operational configuration for MondayV3 (v3.1.0):
// - Multi-Cloud ComputeEndpoints catalog
// - Pipeline Sync Schedules & Data Health Checks
// - External TimeSeries Sync bindings
// - Semantic Search auto-indexing
// - True Algebraic Object Sets (`traverse`, `union`, `intersection`, `difference`, `machinery`, `query`)
import { activeRegimeAlertQuery, noOpportunityRejection } from '../automate/rules.mjs';
import { V3_DATA_HEALTH_CHECKS, V3_MULTI_CLOUD_ENDPOINTS, V3_SOURCES, V3_TIMESERIES_SYNCS } from '../resources/sources.mjs';

export function buildV3OperationsSpec() {
  const pipelineSyncSchedules = Object.entries(V3_SOURCES).map(([objectType, cfg]) => ({
    pipeline: `${objectType}Pipeline`,
    source: `${objectType}Source`,
    domain: cfg.domain,
    cronExpression: cfg.cadenceMinutes >= 60 ? '0 * * * *' : `*/${cfg.cadenceMinutes} * * * *`,
    quarantineOnSchemaError: true,
    enabled: true,
  }));

  const semanticSearchIndexes = [
    {
      name: 'LearningDirectiveSummary',
      type: 'LearningDirective',
      property: 'summary',
      embeddingFunction: 'embedTextLocal',
      dimensions: 64,
      autoIndex: true,
      backfill: true,
      rationale: '语义召回过往被证伪的交易假设与跨链/手续费教训（零外网本地向量化）',
    },
    {
      name: 'DecisionLogName',
      type: 'DecisionLog',
      property: 'name',
      embeddingFunction: 'embedTextLocal',
      dimensions: 64,
      autoIndex: true,
      backfill: true,
      rationale: '跨方案语义检索四眼审批闭环决策档案',
    },
    {
      name: 'OperationalReviewAssessment',
      type: 'OperationalReview',
      property: 'assessment',
      embeddingFunction: 'embedTextLocal',
      dimensions: 64,
      autoIndex: true,
      backfill: true,
      rationale: '跨范式检索成本残缺、单腿失衡、毒流、通道暂停与对账异常处置经验',
    },
    {
      name: 'PlaybookProgramObjective',
      type: 'PlaybookProgram',
      property: 'objective',
      embeddingFunction: 'embedTextLocal',
      dimensions: 64,
      autoIndex: true,
      backfill: true,
      rationale: '语义检索适用于特定市场体制的可编译剧本程序',
    },
    {
      name: 'VenueApiChangeNoticeSummary',
      type: 'VenueApiChangeNotice',
      property: 'summary',
      embeddingFunction: 'embedTextLocal',
      dimensions: 64,
      autoIndex: true,
      backfill: true,
      rationale: '语义检索 Polymarket / Binance / Bybit 外部接口变更公告、废弃字段与迁移截止时间',
    },
  ];

  // Curated Chinese Workbench ObjectViews covering all 29 core business objects (zero raw *Ref backing columns)
  const objectViews = [
    // Domain 1: Market (7)
    {
      type: 'Underlying',
      title: '标的资产与事件视图',
      properties: [
        'symbol', 'kind', 'assetClass', 'instrumentCount',
        'eventOutcomeSpace', 'expectedResolutionAt',
      ],
      links: [
        'instruments', 'quotedInstruments', 'settlementUnits', 'programs',
        'mutuallyExclusives', 'exclusivePeers', 'implies', 'impliedByEvents',
      ],
      actions: [],
    },
    {
      type: 'SettlementUnit',
      title: '资产托管载体与跨链拓扑视图',
      properties: [
        'custodyModel', 'decimals', 'bridgeLatencySec', 'chainId', 'contractAddress',
      ],
      links: [
        'underlying', 'custodyVenue', 'outboundCorridors', 'inboundCorridors',
        'baseMarkets', 'quoteMarkets', 'balances',
      ],
      actions: [],
    },
    {
      type: 'TransferCorridor',
      title: '充提与跨链通道实时状态视图',
      properties: [
        'corridorKind', 'status', 'feeUsd', 'etaSeconds', 'minAmountUsd',
        'asOf', 'knownAt', 'sourceSystem', 'evidenceDigest',
      ],
      links: ['fromUnit', 'toUnit', 'reviews'],
      actions: ['OpenOperationalReview'],
    },
    {
      type: 'Instrument',
      title: '标准合约品种条款视图',
      properties: [
        'productKind', 'payoffShape', 'status', 'listedMarketCount',
        'derivativeSpec', 'predictionSpec', 'syntheticFormula',
      ],
      links: [
        'underlying', 'quoteUnderlying', 'markets',
        'parityPeers', 'parityCounterparts', 'componentInstruments', 'compositeParents',
      ],
      actions: [],
    },
    {
      type: 'ExecutionVenue',
      title: '交易场所与接口能力视图',
      properties: [
        'venueCode', 'kind', 'exchangeModel', 'status', 'timeRegime',
        'settlementModel', 'custodyModel', 'rulesVersion', 'capabilities',
        'networkFamily', 'chainId', 'settlementChainId', 'protocolId',
        'slotDurationMs', 'finalityBlocks',
      ],
      links: ['markets', 'custodiedUnits', 'marginAccounts', 'apiSurfaces', 'apiChangeNotices'],
      actions: [],
    },
    {
      type: 'Market',
      title: '交易市场与盘口规格视图',
      properties: [
        'venueSymbol', 'status', 'marketMechanism', 'timeRegime', 'feePpm', 'lastRegimeEventAt', 'lastRegimeState',
        'contractSpec', 'poolId', 'precisionSpec', 'priceSeriesRef', 'fundingSeriesRef', 'spreadBpsAvg5',
      ],
      links: [
        'venue', 'instrument', 'baseUnit', 'quoteUnit', 'lastRegime',
        'mandates', 'positions',
      ],
      actions: [],
    },
    {
      type: 'MarketRegime',
      title: '市场体制与截面定价快照视图',
      properties: [
        'marketRef', 'regimeState', 'midPrice', 'bidPrice', 'askPrice', 'spreadBps',
        'fundingRateBpsPerHour', 'fundingIntervalHours', 'fundingAprPct', 'nextFundingAt',
        'pricingSurface', 'eventAt', 'knownAt', 'sourceSystem', 'evidenceDigest',
      ],
      links: ['latestForMarkets', 'reviews'],
      actions: ['OpenOperationalReview'],
    },

    // Domain 2: Opportunity (2)
    {
      type: 'Opportunity',
      title: '交易机会候选与摩擦成本审计',
      properties: [
        'mandateRef', 'programRef', 'paradigm', 'opportunityFamily', 'horizonKind', 'legCount',
        'principal', 'estimatedEdgeBps', 'estimatedCostBps', 'netEdgeBps',
        'costCoverage', 'forecastAssessment', 'costBreakdown', 'decayWindow', 'riskProfile',
        'riskState', 'rejectionReason', 'triageNotes', 'atomicRequired', 'isBenchmark',
        'executable', 'detectedAt', 'knownAt', 'sourceSystem', 'evidenceDigest',
      ],
      links: ['legs', 'reviews'],
      actions: ['UpdateOpportunityCostAssumption', 'RecordOpportunityTriage', 'OpenOperationalReview'],
    },
    {
      type: 'OpportunityLeg',
      title: '机会执行路径腿明细视图',
      properties: [
        'marketRef', 'legIndex', 'role', 'mechanic', 'side', 'size',
        'entryPrice', 'exitPrice', 'verificationMethod', 'entryAt', 'exitAt',
      ],
      links: ['opportunity'],
      actions: [],
    },

    // Domain 3: Strategy (3)
    {
      type: 'PlaybookProgram',
      title: '策略剧本程序与编译血缘视图',
      properties: [
        'archetype', 'paradigm', 'strategyFamily', 'isBaselineAnchor', 'upstreamHealth', 'mandateCount',
        'objective', 'applicableRegimes', 'executionRules',
        'modelArtifactResourceId', 'factorAstJson', 'strategyConfigJson',
        'codeDigest', 'parameterDigest', 'bundleDigest',
        'sealedEvaluationConclusion', 'sealedEvaluationHash',
        'sealedEvaluationEvidenceDigest', 'sealedEvaluationAttestedBy',
        'sealedEvaluationAttestedAt', 'knownAt',
      ],
      links: [
        'study', 'baselineProgram', 'challengers', 'primaryEvaluation', 'targetUnderlyings', 'addressedDirectives',
        'mandates', 'evaluations', 'reviews',
      ],
      actions: ['RecordProgramEvaluationAttestation', 'OpenOperationalReview'],
    },
    {
      type: 'ExecutionReceipt',
      title: '前线宿主机验签执行回执视图',
      properties: [
        'mandateRef', 'operationId', 'status', 'sequence',
        'providerRef', 'externalId', 'computeEndpointResourceId',
        'observedAt', 'verifiedSource', 'payloadDigest', 'evidenceDigest',
      ],
      links: ['mandates'],
      actions: [],
    },
    {
      type: 'TradingMandate',
      title: '前线驻场作战令总览',
      properties: [
        'environment', 'state', 'desiredState', 'observedState',
        'syncDriftStatus', 'heartbeatAgeSeconds', 'allocatedCapital',
        'computeEndpointResourceId', 'candidateBundleResourceId', 'requestedBy',
        'configDigest', 'observedDigest', 'riskState', 'blockingRegimeCount', 'reviewCount',
        'riskProfile', 'netBpsSeriesRef', 'markout16sAvg5', 'observedAt', 'retiredAt',
      ],
      links: [
        'program', 'portfolio', 'marginAccounts', 'targetMarkets', 'riskPolicy',
        'lastReceipt', 'lastTelemetry', 'positionGroups',
        'decisionLogs', 'decisionObservations', 'reviews',
      ],
      actions: [
        'UpdateTradingMandateConfig', 'ApproveMandate', 'RejectMandate', 'ActivateMandate',
        'RecordMandateHeartbeat', 'RequestSuspendMandate', 'RequestRetireMandate', 'OpenOperationalReview',
      ],
    },

    // Domain 4: Trading (6)
    {
      type: 'Portfolio',
      title: '投资组合净值与风险暴露视图',
      properties: [
        'kind', 'status', 'baseAsset', 'navUsd', 'accountCount',
        'positionGroupCount', 'benchmark', 'riskProfile',
        'equitySeriesRef', 'drawdownMax5',
      ],
      links: ['marginAccounts', 'mandates', 'positionGroups', 'reviews'],
      actions: ['OpenOperationalReview'],
    },
    {
      type: 'MarginAccount',
      title: '保证金账户与账实对账看板',
      properties: [
        'accountMode', 'marginMode', 'status', 'equityUsd',
        'maintenanceMarginUsd', 'marginBufferRatio', 'reconciliationStatus',
        'mismatchCount', 'asOf', 'nativeSource',
      ],
      links: ['portfolio', 'venue', 'balances', 'positions', 'mandates', 'reviews'],
      actions: ['OpenOperationalReview'],
    },
    {
      type: 'Balance',
      title: '资产库存余额与在途核对视图',
      properties: [
        'amount', 'available', 'inFlightTransfer',
        'reconciliationStatus', 'asOf', 'nativeSource',
      ],
      links: ['account', 'settlementUnit', 'reviews'],
      actions: ['OpenOperationalReview'],
    },
    {
      type: 'PositionGroup',
      title: '多腿对冲头寸包风险视图',
      properties: [
        'structureKind', 'state', 'legPositionCount',
        'realizedNetPnl', 'fundingCarryEarned', 'riskProfile',
      ],
      links: ['portfolio', 'mandate', 'positions', 'reviews'],
      actions: ['AdvancePositionGroup', 'OpenOperationalReview'],
    },
    {
      type: 'Position',
      title: '单市场持仓与强平风险视图',
      properties: [
        'side', 'quantity', 'vwapPrice', 'markPrice', 'liquidationPrice',
        'unrealizedPnl', 'realizedPnl', 'riskState', 'riskProfile',
        'reconciliationStatus', 'asOf', 'nativeSource',
      ],
      links: ['account', 'market', 'group', 'reviews'],
      actions: ['OpenOperationalReview'],
    },
    {
      type: 'ExecutionTelemetry',
      title: '执行质量与 0s~16s Markout 遥测视图',
      properties: [
        'mandateRef', 'portfolioRef', 'marketRef',
        'environment', 'windowFrom', 'windowTo',
        'performance', 'markouts', 'pnlAttribution', 'selectivity', 'feedHealth',
        'knownAt', 'sourceSystem', 'evidenceDigest',
      ],
      links: ['latestForMandates', 'decisionObservations'],
      actions: [],
    },

    // Domain 5: Risk (2)
    {
      type: 'RiskPolicy',
      title: '硬风控边界契约视图',
      properties: [
        'version', 'scope', 'authority', 'allowLiveExecution',
        'maxOrderNotionalUsd', 'maxSlippageBps', 'dailyKillSwitchPct', 'minMarginBufferRatio',
        'maxAbsDeltaUsd', 'maxAbsGammaUsd', 'maxSingleLegUnhedgedMs',
        'maxInventorySkewRatio', 'maxEventJumpLossUsd', 'allowCrossOracleBasis',
        'maxPromotionsPerWindow', 'promotionWindowDays',
        'validFrom', 'validUntil',
      ],
      links: ['mandates'],
      actions: ['UpdateRiskPolicy'],
    },
    {
      type: 'OperationalReview',
      title: '异常复核工单处置台',
      properties: [
        'targetType', 'targetId', 'status', 'severity', 'triggerCategory',
        'assessment', 'recommendations', 'openedBy', 'openedAt',
      ],
      links: [
        'mandate', 'program', 'marketRegime', 'corridor', 'opportunity',
        'portfolio', 'marginAccount', 'balance', 'positionGroup', 'position',
        'study', 'historicalDataSource', 'improvementDecision', 'apiSurface', 'apiChangeNotice',
      ],
      actions: ['AdvanceOperationalReview'],
    },

    // Domain 6: Research (7)
    {
      type: 'Study',
      title: '投研课题与多云训练视图',
      properties: [
        'state', 'owner', 'paradigm', 'hypothesisAxis', 'researchAllocationMode',
        'targetMetric', 'targetThreshold', 'problem',
        'periodFrom', 'periodTo', 'datasetFamily', 'inputSnapshotResourceIds', 'trainingRunResourceIds', 'knownAt',
      ],
      links: ['programs', 'splits', 'evaluations', 'addressedDirectives', 'decisionLogs', 'decisionObservations', 'factoryRuns', 'researchRuns', 'researchTrajectories', 'researchEfficiencies', 'improvementDecisions', 'reviews'],
      actions: ['AdvanceStudyState', 'OpenOperationalReview'],
    },
    {
      type: 'HistoricalDataSource',
      title: '历史外部数据源目录与回补血缘视图',
      properties: [
        'sourceSlug', 'providerName', 'status', 'indexUrl', 'docsUrl', 'repositoryUrl',
        'indexSha256', 'changelogRevision', 'datasetFamily',
        'supportedVenues', 'excludedVenues', 'supportedGranularities',
        'supportedSeriesJson', 'partitioningSpecJson',
        'coverageStartUtc', 'coverageEndUtc', 'upstreamUpdatedAt',
        'licenseSpdx', 'attributionTerms', 'knownIssuesJson',
        'backfillReceiptCount', 'backfillReceiptsJson',
        'createdAt', 'knownAt', 'sourceSystem',
      ],
      links: ['reviews'],
      actions: ['RecordHistoricalBackfillReceipt', 'OpenOperationalReview'],
    },
    {
      type: 'ValidationSplit',
      title: '样本切分与盲测隔离视图',
      properties: [
        'role', 'frozen', 'rangeFrom', 'rangeTo', 'datasetFamily', 'rule',
        'inputSnapshotResourceId', 'dataClassification', 'markings',
        'knownAt', 'evidenceDigest',
      ],
      links: ['study', 'evaluations', 'decisionLogs', 'decisionObservations'],
      actions: [],
    },
    {
      type: 'EvaluationReport',
      title: '独立盲测评估报告视图',
      properties: [
        'conclusion', 'evaluatorRole', 'protocolVersion', 'modelArtifactResourceId',
        'restatesReportId', 'restatementBasis', 'reconciliationMethod',
        'metrics', 'costBreakdown', 'predictionMetrics', 'predictionMetricsJson',
        'sealedEvaluationHash', 'evidenceDigest', 'knownAt',
        'dataClassification', 'markings',
      ],
      links: ['study', 'program', 'promotedPrograms', 'split', 'decisionLogs', 'decisionObservations'],
      actions: [],
    },
    {
      type: 'LearningDirective',
      title: '历史教训约束视图',
      properties: [
        'status', 'scope', 'summary', 'falsifiedClaim',
        'recordedBy', 'recordedAt', 'dataClassification', 'markings',
      ],
      links: ['addressingPrograms', 'addressingStudies', 'supersededBy', 'supersedes'],
      actions: ['TransitionLearningDirectiveStatus'],
    },
    {
      type: 'DecisionObservation',
      title: '决策事后实测观测视图',
      properties: [
        'observationDomain', 'decisionId', 'observedAt', 'metrics', 'evidence', 'sourceSystem',
      ],
      links: ['decisions', 'mandate', 'telemetry', 'study', 'evaluationReport', 'split'],
      actions: [],
    },
    {
      type: 'DecisionLog',
      title: '四眼审批决策闭环档案视图',
      properties: [
        'decisionDomain', 'state', 'decisionKind', 'matchKey', 'date', 'release',
        'reviewer', 'approvedAt', 'verifyBy', 'judgment', 'adoptedLesson',
        'outcome', 'scenarioId', 'scenarioRevision', 'snapshot',
      ],
      links: ['study', 'mandate', 'evaluationReport', 'split', 'observation', 'adoptedFrom', 'adoptedBy'],
      actions: ['ConfirmTradingDecisionOutcome'],
    },
    {
      type: 'Factor',
      title: '因子逻辑资产与证伪留痕视图',
      properties: [
        'canonicalSlug', 'family', 'paradigm', 'factorCategory', 'hypothesis',
        'definitionSpecJson', 'canonicalDefinitionDigest', 'status',
        'datasetFamily', 'falsifiedReason', 'statusLedgerJson', 'knownAt', 'createdAt',
      ],
      links: ['latestVersion', 'falsifyingEvaluation', 'falsifyingDirective'],
      actions: ['UpdateFactorStatus'],
    },
    {
      type: 'FactorVersion',
      title: '不可变因子版本与跨模型血缘视图',
      properties: [
        'factorRef', 'version', 'immutabilityDigest', 'lifecycleState', 'expressionKind',
        'splitRef', 'studyRef', 'evaluationReportRefs', 'failureDirectiveRef', 'consumedByProgramRefs',
        'expressionAstJson', 'transformConfigJson', 'horizonMappingJson',
        'datasetFamily', 'codeRepo', 'codeCommitSha', 'codePath',
        'codeDigest', 'paramsDigest', 'featureMatrixRef', 'featureMatrixDigest',
        'knownAt', 'createdAt', 'failureRationale', 'evaluationLedgerJson', 'admissionReviewLedgerJson', 'consumptionLedgerJson',
      ],
      links: ['latestForFactors'],
      actions: ['RecordModelFactorConsumption', 'RecordFactorEvaluation', 'ReviewFactorCandidateAdmission'],
    },
    {
      type: 'ResearchRun',
      title: '研究实验及模拟诊断视图',
      properties: [
        'arm', 'variable', 'state', 'requestedBy', 'approvedBy', 'maxTrials', 'datasetFamily',
        'symbol', 'threshold', 'latencyMs', 'intervalMs', 'formulaDigest', 'requestSha256',
        'engineSha256', 'receiptSha256', 'realizedPnlUsd', 'totalFeesUsd', 'positionQty', 'fillCount', 'knownAt',
      ],
      links: ['study'],
      actions: ['ApproveResearchRun', 'RecordCexReplayResult'],
    },
    {
      type: 'FactorFactoryRun',
      title: '自动化因子工厂批次与多重检验分母视图',
      properties: [
        'trainSplitRef', 'innerDevSplitRef', 'datasetFamily', 'factorFamily',
        'frozenRulesDigest', 'sourceShardDigest', 'stopReason',
        'maxCandidatesGenerated', 'maxInnerDevEvaluations', 'maxCpuSeconds',
        'consumedCpuSeconds',
        'generatedCount', 'pitCoverageRejectedCount', 'exprDedupRejectedCount', 'corrDedupRejectedCount',
        'innerDevEvaluatedCount', 'budgetSkippedCount', 'pendingIndependentReviewCount', 'falsifiedRetainedCount',
        'priorCumulativeTrials', 'newEvaluatedTrials', 'cumulativeTrialsDenominator',
        'candidateLedgerJson', 'baselineContextJson', 'runDigest',
        'knownAt', 'startedAt', 'completedAt',
      ],
      links: ['study'],
      actions: [],
    },
    {
      type: 'ResearcherVersion',
      title: '研究策略双时态版本视图',
      properties: [
        'parentVersionRef', 'family', 'status', 'policySpecJson', 'configDigest',
        'codeCommitSha', 'codeDigest', 'addressedDirectiveRefsJson', 'feedbackLineageJson',
        'knownAt', 'effectiveAt', 'createdAt', 'updatedAt',
      ],
      links: [],
      actions: [],
    },
    {
      type: 'ResearchTrajectory',
      title: '研究执行轨迹与预算漏斗视图',
      properties: [
        'researcherVersionRef', 'factoryRunRef', 'datasetFamily', 'datasetSourceDigest',
        'datasetSourceUri', 'evalSplitRef', 'evalLabelRangeFrom', 'evalLabelRangeTo',
        'evalLabelHorizonHours', 'evalPurgeHours', 'seed', 'trialsPlanned', 'trialsExecuted',
        'validCount', 'falsifiedCount', 'preEvalEliminatedCount', 'repeatedFailureCount',
        'cpuSecondsUsed', 'cpuSecondsCap', 'wallClockSecondsUsed', 'wallClockSecondsCap',
        'stopReason', 'costAccountingJson', 'netReturnBps', 'orthogonalizedIncrementalNetBps',
        'cumulativeTrialsDenominator', 'trajectoryDigest', 'startedAt', 'completedAt', 'knownAt',
      ],
      links: ['study'],
      actions: [],
    },
    {
      type: 'ResearchEfficiency',
      title: '研究效率独立聚合评估视图',
      properties: [
        'researcherVersionRef', 'baselineVersionRef', 'datasetFamily', 'benchmarkId',
        'frozenProtocolDigest', 'trajectoryRefsJson', 'datasetSourceDigest',
        'evalCoverageFrom', 'evalCoverageTo', 'evalLabelHorizonHours', 'evalPurgeHours',
        'seedCount', 'totalTrialsExecuted', 'validYieldPerTrial', 'validYieldPerCpuSec',
        'repeatedFailureRate', 'preEvalWasteRate', 'meanNetReturnBps',
        'meanOrthogonalizedIncrementalNetBps', 'totalCpuSeconds', 'totalWallClockSeconds',
        'cumulativeTrialsDenominator', 'efficiencyDigest', 'evaluatedAt', 'knownAt',
      ],
      links: ['study', 'baselineForDecisions', 'candidateForDecisions'],
      actions: [],
    },
    {
      type: 'ImprovementDecision',
      title: '研究策略改进裁定与零重叠审计视图',
      properties: [
        'family', 'datasetFamily', 'benchmarkId', 'frozenProtocolDigest',
        'baselineVersionRef', 'candidateVersionRef', 'verdict', 'rationale',
        'overlapAuditJson', 'decisionDigest', 'decidedAt', 'knownAt',
      ],
      links: ['study', 'baselineEfficiency', 'candidateEfficiency', 'reviews'],
      actions: ['OpenOperationalReview'],
    },

    // Domain 7: Operations (2)
    {
      type: 'VenueApiSurface',
      title: '交易所接口能力面视图',
      properties: [
        'surfaceKey', 'driftStatus', 'impactScope', 'sourceKind', 'contractVersion',
        'noticeCount', 'sourceUrl', 'consumerServices', 'consumerCrates',
        'lastCheckedAt', 'sourceSystem', 'lastObservedDigest',
      ],
      links: ['venue', 'changeNotices', 'reviews'],
      actions: ['OpenOperationalReview'],
    },
    {
      type: 'VenueApiChangeNotice',
      title: '交易所接口变更公告处置台',
      properties: [
        'noticeKind', 'severity', 'mitigationStatus', 'impactScope', 'effectiveAt',
        'summary', 'sourceUrl', 'remediationRef', 'triageNotes',
        'affectedServices', 'affectedCrates', 'externalNoticeId',
        'publishedAt', 'detectedAt', 'sourceSystem', 'evidenceDigest',
      ],
      links: ['venue', 'surface', 'reviews'],
      actions: ['RecordVenueApiNoticeTriage', 'OpenOperationalReview'],
    },
  ];

  // True Algebraic Object Sets powered by @mdn-foundry/engine `setExpressionSchema`
  const savedObjectSets = [
    {
      name: '在役前线驻场作战令总览动态集 (排除已退役归档历史实例)',
      mode: 'dynamic',
      expression: {
        op: 'difference',
        left: { op: 'query', query: { type: 'TradingMandate' } },
        right: { op: 'query', query: { type: 'TradingMandate', where: { state: 'Retired' } } },
      },
    },
    {
      name: '跨市场盲区差集 (活跃市场 \\ 已派驻作战令覆盖市场)',
      mode: 'dynamic',
      expression: {
        op: 'difference',
        left: { op: 'query', query: { type: 'Market', where: { status: 'trading' } } },
        right: {
          op: 'traverse',
          set: { op: 'query', query: { type: 'TradingMandate', where: { desiredState: 'active' } } },
          path: [{ link: 'targetMarkets' }],
        },
      },
    },
    {
      name: '带病禁晋升作战令交集 (活跃作战令 ∩ 挂有未关闭复核工单对象)',
      mode: 'dynamic',
      expression: {
        op: 'intersection',
        sets: [
          { op: 'query', query: { type: 'TradingMandate', where: { desiredState: 'active' } } },
          {
            op: 'traverse',
            set: {
              op: 'query',
              query: {
                type: 'OperationalReview',
                filter: {
                  op: 'in',
                  property: 'status',
                  values: ['pending_review', 'acknowledged', 'investigating', 'mitigated', 'hard_blocked'],
                },
              },
            },
            path: [{ link: 'mandate' }],
          },
        ],
      },
    },
    {
      name: '异常体制波及作战令多跳传染集 (毒流/拥堵体制 -> 市场 -> 驻场作战令)',
      mode: 'dynamic',
      expression: { op: 'query', query: activeRegimeAlertQuery },
    },
    {
      name: '单腿失衡波及保证金池跨图集 (失衡头寸包 -> 原子头寸 -> 隔离保证金池)',
      mode: 'dynamic',
      expression: {
        op: 'traverse',
        set: { op: 'query', query: { type: 'PositionGroup', where: { state: 'LegImbalanced' } } },
        path: [{ link: 'positions' }, { link: 'account' }],
      },
    },
    {
      name: '全范式风险承载多态聚合集 (RiskBearing 接口)',
      mode: 'dynamic',
      expression: {
        op: 'union',
        sets: [
          // Position maps its reconciliation status to riskState. Reconciliation
          // alone cannot distinguish a live position from a historical flat one.
          { op: 'query', query: { type: 'RiskBearing', filter: {
            op: 'in', property: 'riskState', values: [
              'active', 'frozen', 'margin_warning', 'restricted',
              'Opening', 'BalancedActive', 'LegImbalanced', 'RebalancingMargin', 'Unwinding',
              'ShadowProbing', 'PaperSimulating', 'Authorized', 'Activating', 'LiveGuarded',
              'PausedByRegimeOrRisk', 'SuspensionRequested', 'RetirementRequested', 'ActivationFailed',
            ],
          } } },
          { op: 'query', query: { type: 'MarginAccount', where: { status: 'unknown' } } },
          { op: 'query', query: {
            // Side is optional. Only a reconciled, explicitly flat position
            // can be dropped without concealing unknown exposure or a mismatch.
            type: 'Position', filter: { op: 'any', predicates: [
              { op: 'ne', property: 'side', value: 'flat' },
              { op: 'ne', property: 'reconciliationStatus', value: 'reconciled' },
            ] },
          } },
          { op: 'query', query: {
            type: 'Opportunity', where: { executable: true, isBenchmark: false, riskState: 'bounded' },
            filter: noOpportunityRejection,
          } },
        ],
      },
    },
    {
      name: '跨场所账实不符多态集 (Reconcilable 接口)',
      mode: 'dynamic',
      expression: {
        op: 'query',
        query: { type: 'Reconcilable', where: { reconciliationStatus: 'mismatch' } },
      },
    },
    {
      name: '期望态与观测态漂移或失联作战令动态集 (Desired != Observed / Heartbeat Lost)',
      mode: 'dynamic',
      expression: {
        op: 'union',
        sets: [
          {
            op: 'query',
            query: {
              type: 'TradingMandate',
              filter: {
                op: 'in',
                property: 'syncDriftStatus',
                values: ['state_mismatch', 'digest_mismatch', 'heartbeat_lost'],
              },
            },
          },
          {
            op: 'query',
            query: {
              type: 'TradingMandate',
              where: { desiredState: 'active' },
              filter: {
                op: 'in',
                property: 'observedState',
                values: ['suspended', 'retired', 'unknown'],
              },
            },
          },
          {
            op: 'query',
            query: {
              type: 'TradingMandate',
              where: { desiredState: 'suspended' },
              filter: {
                op: 'in',
                property: 'observedState',
                values: ['active', 'retired', 'unknown'],
              },
            },
          },
          {
            op: 'query',
            query: {
              type: 'TradingMandate',
              where: { desiredState: 'retired' },
              filter: {
                op: 'in',
                property: 'observedState',
                values: ['active', 'suspended', 'unknown'],
              },
            },
          },
        ],
      },
    },
    {
      name: '上游数据或模型失效波及作战令多跳传染集 (上游失效/不达标评估 -> 剧本 -> 驻场作战令)',
      mode: 'dynamic',
      expression: {
        op: 'union',
        sets: [
          {
            op: 'traverse',
            set: {
              op: 'query',
              query: {
                type: 'PlaybookProgram',
                filter: {
                  op: 'in',
                  property: 'upstreamHealth',
                  values: ['model_invalidated', 'data_stale', 'evaluation_failed'],
                },
              },
            },
            path: [{ link: 'mandates' }],
          },
          {
            op: 'traverse',
            set: {
              op: 'query',
              query: { type: 'EvaluationReport', where: { conclusion: 'does_not_meet' } },
            },
            path: [{ link: 'program' }, { link: 'mandates' }],
          },
          {
            op: 'traverse',
            set: {
              op: 'query',
              query: { type: 'EvaluationReport', where: { conclusion: 'does_not_meet' } },
            },
            path: [{ link: 'promotedPrograms' }, { link: 'mandates' }],
          },
        ],
      },
    },
    {
      name: '上游失效波及持仓敞口多跳传染集 (上游失效/不达标评估 -> 剧本 -> 作战令 -> 头寸包 -> 原子头寸)',
      mode: 'dynamic',
      expression: {
        op: 'traverse',
        set: {
          op: 'union',
          sets: [
            {
              op: 'traverse',
              set: {
                op: 'query',
                query: {
                  type: 'PlaybookProgram',
                  filter: {
                    op: 'in',
                    property: 'upstreamHealth',
                    values: ['model_invalidated', 'data_stale', 'evaluation_failed'],
                  },
                },
              },
              path: [{ link: 'mandates' }],
            },
            {
              op: 'traverse',
              set: {
                op: 'query',
                query: { type: 'EvaluationReport', where: { conclusion: 'does_not_meet' } },
              },
              path: [{ link: 'program' }, { link: 'mandates' }],
            },
            {
              op: 'traverse',
              set: {
                op: 'query',
                query: { type: 'EvaluationReport', where: { conclusion: 'does_not_meet' } },
              },
              path: [{ link: 'promotedPrograms' }, { link: 'mandates' }],
            },
          ],
        },
        path: [{ link: 'positionGroups' }, { link: 'positions' }],
      },
    },
    {
      name: '充提或跨链通道暂停波及市场与作战令多跳集 (暂停通道 -> 结算载体 -> 关联市场 -> 驻场作战令)',
      mode: 'dynamic',
      expression: {
        op: 'union',
        sets: [
          {
            op: 'traverse',
            set: { op: 'query', query: { type: 'TransferCorridor', where: { status: 'paused' } } },
            path: [{ link: 'fromUnit' }, { link: 'quoteMarkets' }, { link: 'mandates' }],
          },
          {
            op: 'traverse',
            set: { op: 'query', query: { type: 'TransferCorridor', where: { status: 'paused' } } },
            path: [{ link: 'toUnit' }, { link: 'quoteMarkets' }, { link: 'mandates' }],
          },
          {
            op: 'traverse',
            set: { op: 'query', query: { type: 'TransferCorridor', where: { status: 'paused' } } },
            path: [{ link: 'fromUnit' }, { link: 'baseMarkets' }, { link: 'mandates' }],
          },
          {
            op: 'traverse',
            set: { op: 'query', query: { type: 'TransferCorridor', where: { status: 'paused' } } },
            path: [{ link: 'toUnit' }, { link: 'baseMarkets' }, { link: 'mandates' }],
          },
        ],
      },
    },
    {
      name: '跨所高净费率套利机会动态集 (Funding Arb Bounded Net > 0)',
      mode: 'dynamic',
      expression: {
        op: 'query',
        query: {
          type: 'Opportunity',
          where: { opportunityFamily: 'funding_arb', riskState: 'bounded' },
          filter: { op: 'gt', property: 'netEdgeBps', value: 0 },
        },
      },
    },
    {
      name: '跨平台预测市场高净边际机会动态集 (Prediction Parity Bounded Net > 0)',
      mode: 'dynamic',
      expression: {
        op: 'query',
        query: {
          type: 'Opportunity',
          where: { paradigm: 'prediction_parity', riskState: 'bounded' },
          filter: { op: 'gt', property: 'netEdgeBps', value: 0 },
        },
      },
    },
    {
      name: '破坏性接口变更波及作战令多跳传染集 (未处置破坏性公告 -> 场所 -> 市场 -> 驻场作战令)',
      mode: 'dynamic',
      expression: {
        op: 'traverse',
        set: {
          op: 'query',
          query: {
            type: 'VenueApiChangeNotice',
            filter: {
              op: 'all',
              predicates: [
                { op: 'in', property: 'severity', values: ['breaking_upcoming', 'breaking_live'] },
                { op: 'in', property: 'mitigationStatus', values: ['open', 'acknowledged', 'action_required'] },
              ],
            },
          },
        },
        path: [{ link: 'venue' }, { link: 'markets' }, { link: 'mandates' }],
      },
    },
    {
      name: '接口漂移或破坏性变更波及保证金池多跳集 (异常接口面/公告 -> 场所 -> 隔离保证金池)',
      mode: 'dynamic',
      expression: {
        op: 'union',
        sets: [
          {
            op: 'traverse',
            set: {
              op: 'query',
              query: {
                type: 'VenueApiSurface',
                filter: { op: 'in', property: 'driftStatus', values: ['schema_drifted', 'probe_failed'] },
              },
            },
            path: [{ link: 'venue' }, { link: 'marginAccounts' }],
          },
          {
            op: 'traverse',
            set: {
              op: 'query',
              query: {
                type: 'VenueApiChangeNotice',
                filter: {
                  op: 'all',
                  predicates: [
                    { op: 'in', property: 'severity', values: ['breaking_upcoming', 'breaking_live'] },
                    { op: 'in', property: 'mitigationStatus', values: ['open', 'acknowledged', 'action_required'] },
                  ],
                },
              },
            },
            path: [{ link: 'venue' }, { link: 'marginAccounts' }],
          },
        ],
      },
    },
  ];

  const editPolicies = [
    {
      type: 'Opportunity',
      policy: 'user_wins',
      propertyPolicies: {
        rejectionReason: 'latest_value',
        riskState: 'latest_value',
        costBreakdown: 'latest_value',
      },
      rationale: 'Keep Opportunity.executable and governance triage user_wins while allowing FundingArbScreeningGraph source stream to refresh rejectionReason, riskState, and costBreakdown via latest_value.',
    },
  ];

  return {
    ontology: 'MondayV3',
    version: '3.20.3',
    multiCloudComputeEndpoints: V3_MULTI_CLOUD_ENDPOINTS,
    pipelineSyncSchedules,
    dataHealthChecks: V3_DATA_HEALTH_CHECKS,
    timeSeriesSyncs: V3_TIMESERIES_SYNCS,
    semanticSearchIndexes,
    objectViews,
    savedObjectSets,
    editPolicies,
  };
}
