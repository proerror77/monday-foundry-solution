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
      objectType: 'LearningDirective',
      fields: ['title', 'scope', 'summary', 'falsifiedClaim'],
      autoIndex: true,
      rationale: '语义召回过往被证伪的交易假设与跨链/手续费教训',
    },
    {
      objectType: 'DecisionLog',
      fields: ['name', 'matchKey'],
      autoIndex: true,
      rationale: '跨方案语义检索四眼审批闭环决策档案',
    },
    {
      objectType: 'OperationalReview',
      fields: ['title', 'assessment', 'recommendations'],
      autoIndex: true,
      rationale: '跨范式检索成本残缺、单腿失衡、毒流与对账异常处置经验',
    },
    {
      objectType: 'PlaybookProgram',
      fields: ['title', 'objective'],
      autoIndex: true,
      rationale: '语义检索适用于特定市场体制的可编译剧本程序',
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
        set: { op: 'query', query: { type: 'MarketRegime', where: { regimeState: 'toxic_flow_spike' } } },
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
  ];

  return {
    ontology: 'MondayV3',
    version: '3.1.1',
    multiCloudComputeEndpoints: V3_MULTI_CLOUD_ENDPOINTS,
    pipelineSyncSchedules,
    dataHealthChecks: V3_DATA_HEALTH_CHECKS,
    timeSeriesSyncs: V3_TIMESERIES_SYNCS,
    semanticSearchIndexes,
    savedObjectSets,
  };
}
