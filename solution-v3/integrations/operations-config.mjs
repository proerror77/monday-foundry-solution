// Declarative Foundry operational configuration for MondayV3 (v3.1.0):
// - Multi-Cloud ComputeEndpoints catalog
// - Pipeline Sync Schedules & Data Health Checks
// - External TimeSeries Sync bindings
// - Semantic Search auto-indexing
// - True Algebraic Object Sets (`traverse`, `union`, `intersection`, `difference`, `machinery`, `query`)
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

  // Curated Chinese Workbench ObjectViews matching @mdn-foundry/engine `objectViewSchema`
  const objectViews = [
    {
      type: 'TradingMandate',
      title: '前线驻场作战令总览',
      properties: [
        'mandateId', 'title', 'environment', 'state', 'desiredState', 'observedState',
        'syncDriftStatus', 'heartbeatAgeSeconds', 'configDigest', 'observedDigest',
        'computeEndpointResourceId', 'observedAt', 'markout16sAvg5', 'reviewCount',
      ],
      links: [
        'program', 'portfolio', 'marginAccounts', 'targetMarkets', 'riskPolicy',
        'lastReceipt', 'lastTelemetry', 'positionGroups', 'discoveredOpportunities', 'reviews',
      ],
      actions: [
        'UpdateTradingMandateConfig', 'ApproveMandate', 'RejectMandate', 'ActivateMandate',
        'RecordMandateHeartbeat', 'RequestSuspendMandate', 'RequestRetireMandate', 'OpenOperationalReview',
      ],
    },
    {
      type: 'Market',
      title: '具体市场与流动性池盘口视图',
      properties: [
        'marketId', 'title', 'venueSymbol', 'marketMechanism', 'timeRegime',
        'feePpm', 'status', 'poolId', 'priceSeriesRef', 'fundingSeriesRef', 'spreadBpsAvg5',
      ],
      links: [
        'venue', 'instrument', 'baseUnit', 'quoteUnit', 'regimes',
        'mandates', 'positions', 'opportunityLegs',
      ],
      actions: [],
    },
    {
      type: 'OperationalReview',
      title: '异常拦截与复核工单处置台',
      properties: [
        'reviewId', 'title', 'targetType', 'targetId', 'triggerCategory',
        'severity', 'status', 'assessment', 'recommendations', 'openedBy', 'openedAt',
      ],
      links: [
        'mandate', 'program', 'marketRegime', 'corridor', 'opportunity',
        'marginAccount', 'positionGroup', 'study', 'apiSurface', 'apiChangeNotice',
      ],
      actions: ['AdvanceOperationalReview'],
    },
    {
      type: 'Opportunity',
      title: '全范式交易机会与摩擦成本审计',
      properties: [
        'opportunityId', 'title', 'paradigm', 'opportunityFamily', 'horizonKind',
        'estimatedEdgeBps', 'estimatedCostBps', 'netEdgeBps', 'costCoverage',
        'riskState', 'rejectionReason', 'executable', 'legCount', 'detectedAt',
      ],
      links: ['mandate', 'program', 'legs', 'reviews'],
      actions: ['UpdateOpportunityCostAssumption', 'RecordOpportunityTriage', 'OpenOperationalReview'],
    },
    {
      type: 'PlaybookProgram',
      title: '可执行剧本程序与编译血缘',
      properties: [
        'programId', 'title', 'archetype', 'paradigm', 'upstreamHealth',
        'sealedEvaluationConclusion', 'sealedEvaluationHash', 'sealedEvaluationEvidenceDigest',
        'objective', 'applicableRegimes', 'modelArtifactResourceId', 'codeDigest', 'mandateCount',
      ],
      links: ['targetUnderlyings', 'addressedDirectives', 'mandates', 'evaluations', 'matchedOpportunities', 'reviews'],
      actions: ['RecordProgramEvaluationAttestation', 'OpenOperationalReview'],
    },
    {
      type: 'MarginAccount',
      title: '隔离保证金池与账实对账看板',
      properties: [
        'accountId', 'title', 'accountMode', 'marginMode', 'equityUsd',
        'maintenanceMarginUsd', 'marginBufferRatio', 'reconciliationStatus',
        'mismatchCount', 'status', 'asOf',
      ],
      links: ['portfolio', 'venue', 'balances', 'positions', 'mandates', 'reviews'],
      actions: ['OpenOperationalReview'],
    },
    {
      type: 'PositionGroup',
      title: '多腿协同对冲头寸包风险视图',
      properties: [
        'groupId', 'title', 'structureKind', 'state', 'riskProfile',
        'realizedNetPnl', 'fundingCarryEarned', 'legPositionCount',
      ],
      links: ['portfolio', 'mandate', 'positions', 'reviews'],
      actions: ['AdvancePositionGroup', 'OpenOperationalReview'],
    },
    {
      type: 'TransferCorridor',
      title: '充提与跨链通道实时状态视图',
      properties: [
        'corridorId', 'title', 'corridorKind', 'status', 'feeUsd',
        'etaSeconds', 'minAmountUsd', 'asOf', 'sourceSystem', 'evidenceDigest',
      ],
      links: ['fromUnit', 'toUnit', 'reviews'],
      actions: ['OpenOperationalReview'],
    },
    {
      type: 'VenueApiSurface',
      title: '交易所接口能力面视图（Operations 域）',
      properties: [
        'surfaceId', 'title', 'surfaceKey', 'impactScope', 'sourceKind', 'contractVersion',
        'driftStatus', 'consumerServices', 'lastCheckedAt', 'noticeCount',
      ],
      links: ['venue', 'changeNotices', 'reviews'],
      actions: ['OpenOperationalReview'],
    },
    {
      type: 'VenueApiChangeNotice',
      title: '交易所相关公告与变更处置台（Operations 域）',
      properties: [
        'noticeId', 'title', 'impactScope', 'noticeKind', 'severity', 'mitigationStatus',
        'publishedAt', 'effectiveAt', 'sourceUrl', 'affectedServices', 'remediationRef',
      ],
      links: ['venue', 'surface', 'reviews'],
      actions: ['RecordVenueApiNoticeTriage', 'OpenOperationalReview'],
    },
  ];

  // True Algebraic Object Sets powered by @mdn-foundry/engine `setExpressionSchema`
  const savedObjectSets = [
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
      expression: {
        op: 'traverse',
        set: {
          op: 'query',
          query: {
            type: 'MarketRegime',
            filter: { op: 'in', property: 'regimeState', values: ['toxic_flow_spike', 'chain_congested', 'pre_resolution_jump'] },
          },
        },
        path: [{ link: 'market' }, { link: 'mandates' }],
      },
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
        op: 'query',
        query: { type: 'RiskBearing' },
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
    version: '3.5.9',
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
