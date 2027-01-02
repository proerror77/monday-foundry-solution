// MondayV3 (v3.1.0) Declarative Automate Rules (All-Chinese actionable operational reviews).
// Exercises native Interface-level rule queries (`Reconcilable`) plus Partial-Cost Opportunity,
// Multi-Leg Imbalance, Toxic-Flow Regime, and Mandate Activation Failure guards.

// Count only the last regime on each target market. Anchor one open incident
// to the exposed mandate, even if many quotes arrive during the same event.
// A still-running mandate with a pending suspension remains protected.
export const activeRegimeAlertQuery = {
  type: 'TradingMandate',
  where: {},
  filter: {
    op: 'all',
    predicates: [
      { op: 'gt', property: 'blockingRegimeCount', value: 0 },
      { op: 'any', predicates: [
        { op: 'eq', property: 'desiredState', value: 'active' },
        { op: 'eq', property: 'observedState', value: 'active' },
      ] },
    ],
  },
};

// Older candidates can omit this optional field. An explicit rejection (for
// example a stale quote) takes precedence even if the risk state still lags.
export const noOpportunityRejection = { op: 'in', property: 'rejectionReason', values: ['none', null] };

export const V3_AUTOMATE_RULES = [
  {
    name: 'ReviewUnreconciledLedgerState',
    description: '接口级规则：跨保证金账户、载体余额与原子头寸实时监测任何账实不符（reconciliationStatus=mismatch）',
    workflow: {
      name: 'ReviewUnreconciledLedgerStateWorkflow',
      description: '发现任何 Reconcilable 账本实体出现交易所或链上对账差异时，自动开出异常拦截工单',
      steps: [
        {
          name: 'OpenMismatchReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:reconciliation-mismatch:' },
            target: { object: true },
            reason: { literal: '账本实体报告场所/链上账实不符（mismatch），在核清差异前禁止相关作战令晋升或追加资金。' },
            recommendations: { literal: '核查 Rust AccountLedgerProjection 序列号、在途跨链划转及交易所最新成交回报。' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewUnreconciledLedgerState',
      query: { type: 'Reconcilable', where: { reconciliationStatus: 'mismatch' } },
      enabled: true,
    },
  },
  {
    name: 'ReviewPartialCostOpportunity',
    description: '对非基准且未被明确拒绝的候选机会开出成本补全复核单，包含尚未分诊的资金费率机会',
    workflow: {
      name: 'ReviewPartialCostOpportunityWorkflow',
      description: '保持 Opportunity 不可变（executable=false），通过多态 Reviewable 接口自动挂载成本核查工单',
      steps: [
        {
          name: 'OpenCostReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:opportunity-partial-cost:' },
            target: { object: true },
            reason: { literal: '该交易机会摩擦成本覆盖度为 partial（尚未计入全部 Builder Tip、回滚损耗或跨链库存再平衡摊销），严禁直接作为实盘依据。' },
            recommendations: { literal: '在 Scenario 沙箱运行 SimulateOpportunitySensitivity 压力测试，补齐完整成本模型后再申请晋升。' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewPartialCostOpportunity',
      query: {
        type: 'Opportunity',
        where: { costCoverage: 'partial', executable: false, isBenchmark: false },
        // Funding candidates can arrive before risk triage, but an explicit
        // rejection reason already rules out opening a cost review.
        filter: { op: 'all', predicates: [
          { op: 'ne', property: 'riskState', value: 'rejected' },
          noOpportunityRejection,
        ] },
      },
      enabled: true,
    },
  },
  {
    name: 'ReviewImbalancedPositionGroup',
    description: '当多腿协同对冲头寸包（PositionGroup）进入单腿失衡状态（LegImbalanced）时立即自动开出高优风控工单',
    workflow: {
      name: 'ReviewImbalancedPositionGroupWorkflow',
      description: '标记多腿套利/期现/期权对冲头寸出现单腿踏空或对冲缺口，督促确认自救平仓结果',
      steps: [
        {
          name: 'OpenLegImbalanceReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:position-group-imbalanced:' },
            target: { object: true },
            reason: { literal: '多腿协同头寸包进入 LegImbalanced（单腿失衡裸露）状态，需立即核验 Rust 毫秒级单腿自救策略是否已完成对冲或平仓。' },
            recommendations: { literal: '检查两侧 MarginAccount 保证金缓冲率与 ExecutionTelemetry 中的 legRecoveryTriggers 指标。' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewImbalancedPositionGroup',
      query: { type: 'PositionGroup', where: { state: 'LegImbalanced' } },
      enabled: true,
    },
  },
  {
    name: 'ReviewToxicFlowRegime',
    description: '仅在期望或实测活跃的作战令所覆盖市场最新体制出现毒流、拥堵或结算前跳变时，按作战令开单',
    workflow: {
      name: 'ReviewToxicFlowRegimeWorkflow',
      description: '记录市场毒流/拥堵/结算前跳变体制异常，提醒核查关联做市、套利或预测作战令是否已自动拉宽点差或挂起',
      steps: [
        {
          name: 'OpenToxicRegimeReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:toxic-flow-regime:' },
            target: { object: true },
            reason: { literal: '市场体制进入阻塞级异常（toxic_flow_spike / chain_congested / pre_resolution_jump），连续挂单或跨所/预测执行面临逆向选择、拥堵回滚或事件跳变风险。' },
            recommendations: { literal: '核查关联 TradingMandate 的 4s/16s Markout 曲线、PlaybookProgram.applicableRegimes 与 toxicityGuardMode 是否已生效保护。' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewToxicFlowRegime',
      query: activeRegimeAlertQuery,
      enabled: true,
    },
  },
  {
    name: 'ReviewFailedMandateActivation',
    description: '当前线驻场作战令激活失败（ActivationFailed）时自动挂载宿主机排障复核工单',
    workflow: {
      name: 'ReviewFailedMandateActivationWorkflow',
      description: '拦截激活失败的驻场作战令，要求核查前端 ECS ExecutionReceipt 与签名包哈希一致性',
      steps: [
        {
          name: 'OpenActivationFailureReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:mandate-activation-failed:' },
            target: { object: true },
            reason: { literal: '前线驻场作战令宿主机激活失败（ActivationFailed），大脑期望态与前线观测态不一致。' },
            recommendations: { literal: '核查前端 ECS ComputeEndpoint 健康度、ExecutionReceipt 回执摘要及 RuntimeBundle 签名有效期。' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewFailedMandateActivation',
      query: { type: 'TradingMandate', where: { state: 'ActivationFailed' } },
      enabled: true,
    },
  },
  {
    name: 'ReviewMandateHeartbeatLost',
    description: '当前线驻场作战令心跳失联（syncDriftStatus=heartbeat_lost，超 120s 无新鲜回报）时在 1–2 分钟内自动开出失联拦截工单',
    workflow: {
      name: 'ReviewMandateHeartbeatLostWorkflow',
      description: '发现前线节点或执行守护进程失联时自动挂起审批并创建失联复核工单',
      steps: [
        {
          name: 'OpenHeartbeatLostReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:mandate-heartbeat-lost:' },
            target: { object: true },
            reason: { literal: '前线驻场作战令心跳超过 120 秒未更新（heartbeat_lost），已自动归入失联异常动态集并阻断晋升。' },
            recommendations: { literal: '立即排查对应阿里云/AWS ECS 节点进程存活、网络连通性与只读导出通道，核清前线真实持仓后再恢复。' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewMandateHeartbeatLost',
      query: { type: 'TradingMandate', where: { syncDriftStatus: 'heartbeat_lost' } },
      enabled: true,
    },
  },
  {
    name: 'ReviewMandateStateOrDigestDrift',
    description: '当大脑期望态与前线观测态或运行摘要持续漂移（state_mismatch / digest_mismatch）时自动开出脑裂拦截工单',
    workflow: {
      name: 'ReviewMandateStateOrDigestDriftWorkflow',
      description: '监测 desiredState != observedState 或 configDigest != observedDigest 脑裂漂移并自动拦截晋升',
      steps: [
        {
          name: 'OpenMandateDriftReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:mandate-drift:' },
            target: { object: true },
            reason: { literal: '大脑期望态与前线观测态或运行配置摘要发生持续漂移（state_mismatch / digest_mismatch），存在脑裂风险。' },
            recommendations: { literal: '比对前线 ExecutionReceipt 摘要与签名 monday.runtime_bundle.v1，核验后执行受控同步或挂起。' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewMandateStateOrDigestDrift',
      query: {
        type: 'TradingMandate',
        where: {},
        filter: { op: 'in', property: 'syncDriftStatus', values: ['state_mismatch', 'digest_mismatch'] },
      },
      enabled: true,
    },
  },
  {
    name: 'ReviewUpstreamProgramInvalidation',
    description: '当上游数据快照、训练模型或盲测评估失效（PlaybookProgram.upstreamHealth != healthy）时自动开单并触发下游作战令级联阻断',
    workflow: {
      name: 'ReviewUpstreamProgramInvalidationWorkflow',
      description: '在失效剧本上创建未关闭复核工单，自动沿图点亮受波及作战令与持仓动态传染集并级联阻断晋升',
      steps: [
        {
          name: 'OpenUpstreamInvalidationReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:upstream-program-invalid:' },
            target: { object: true },
            reason: { literal: '上游数据、训练模型工件或独立评估已失效（upstreamHealth != healthy），下游所有关联作战令与持仓已被纳入动态传染集并阻断晋升。' },
            recommendations: { literal: '检查受波及作战令动态传染集，暂停受影响策略并在完成重新评估与盲测验证前禁止放行。' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewUpstreamProgramInvalidation',
      query: {
        type: 'PlaybookProgram',
        where: {},
        filter: { op: 'in', property: 'upstreamHealth', values: ['model_invalidated', 'data_stale', 'evaluation_failed'] },
      },
      enabled: true,
    },
  },
  {
    name: 'ReviewMarginBufferDrop',
    description: '事件驱动规则（5 秒字段变更监听）：当隔离保证金池进入异常状态（margin_warning / restricted / closed / unknown）或 marginBufferRatio 发生变动时即时开单告警',
    workflow: {
      name: 'ReviewMarginBufferDropWorkflow',
      description: '利用 Foundry 原生 onModified 5 秒字段变更监听捕获保证金安全缓冲跌破阈值或账户受限/关闭状态并挂载复核工单',
      steps: [
        {
          name: 'OpenMarginBufferReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:margin-buffer-drop:' },
            target: { object: true },
            reason: { literal: '隔离保证金池状态进入 margin_warning / restricted / closed / unknown 或安全缓冲倍数发生剧烈变动（5 秒事件监听触发），存在强平或账户受限风险。' },
            recommendations: { literal: '核查对应 MarginAccount 的 status、marginBufferRatio 与关联多腿头寸包，必要时通过 TransferCorridor 补保证金或双腿同步减仓。' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewMarginBufferDrop',
      query: {
        type: 'MarginAccount',
        where: {},
        filter: { op: 'in', property: 'status', values: ['margin_warning', 'restricted', 'closed', 'unknown'] },
      },
      onModified: {
        watch: [{ path: [], properties: ['marginBufferRatio', 'status'] }],
        includeAdded: true,
      },
      enabled: true,
    },
  },
  {
    name: 'ReviewPausedTransferCorridor',
    description: '当交易所充提或跨链桥通道（TransferCorridor）状态变为 paused 时自动开出通道中断复核工单',
    workflow: {
      name: 'ReviewPausedTransferCorridorWorkflow',
      description: '通道暂停会导致跨场所库存无法再平衡，自动挂载复核工单并点亮波及市场与作战令动态集',
      steps: [
        {
          name: 'OpenPausedCorridorReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:transfer-corridor-paused:' },
            target: { object: true },
            reason: { literal: '充提或跨链通道（TransferCorridor）当前已暂停（paused），跨场所库存再平衡与保证金跨池调拨受阻。' },
            recommendations: { literal: '核查受波及市场与作战令多跳动态集，暂停依赖该通道调拨的跨所套利策略直至通道恢复 open。' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewPausedTransferCorridor',
      query: { type: 'TransferCorridor', where: { status: 'paused' } },
      enabled: true,
    },
  },
  {
    name: 'ReviewBreakingVenueApiChange',
    description: '当外部交易场所（Polymarket / Binance / Bybit）发现未处置的破坏性接口变更公告（breaking_upcoming / breaking_live）时自动开出运维适配复核工单',
    workflow: {
      name: 'ReviewBreakingVenueApiChangeWorkflow',
      description: '自动捕获外部场所破坏性 API 变更或退场公告，挂载 OperationalReview 并联动阻断受波及作战令审批',
      steps: [
        {
          name: 'OpenVenueApiChangeReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:venue-api-change:' },
            target: { object: true },
            reason: { literal: '上游交易场所发布破坏性 API 变更、字段移除或强制迁移公告（breaking_upcoming / breaking_live），在完成适配器与采集器修复验证前禁止受波及作战令晋升。' },
            recommendations: { literal: '运行 InspectVenueApiImpact 核查受影响 Rust Crate/服务与活跃作战令，合入适配 PR 后调用 RecordVenueApiNoticeTriage(mitigated/verified) 并关闭复核单。' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewBreakingVenueApiChange',
      query: {
        type: 'VenueApiChangeNotice',
        where: { mitigationStatus: 'open' },
        filter: { op: 'in', property: 'severity', values: ['breaking_upcoming', 'breaking_live'] },
      },
      enabled: true,
    },
  },
  {
    name: 'ReviewVenueApiSurfaceDrift',
    description: '事件驱动规则（5 秒字段变更监听）：当场所外部接口依赖面（OpenAPI/AsyncAPI/Changelog）发生契约结构漂移或探活失败时即时开单告警',
    workflow: {
      name: 'ReviewVenueApiSurfaceDriftWorkflow',
      description: '捕获外部 OpenAPI/AsyncAPI 规范摘要漂移或公告源探活失败，防止静默协议变更导致前线行情/下单异常',
      steps: [
        {
          name: 'OpenVenueApiSurfaceDriftReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:venue-api-surface-drift:' },
            target: { object: true },
            reason: { literal: '场所外部接口依赖面（VenueApiSurface）检测到 OpenAPI/AsyncAPI 规范摘要漂移（schema_drifted）或探活失败（probe_failed）。' },
            recommendations: { literal: '比对最新官方规范与对应 Monday 适配器/采集器字段契约，核验兼容或完成适配并更新基线后再关闭复核单。' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewVenueApiSurfaceDrift',
      query: {
        type: 'VenueApiSurface',
        where: {},
        filter: { op: 'in', property: 'driftStatus', values: ['schema_drifted', 'probe_failed'] },
      },
      onModified: {
        watch: [{ path: [], properties: ['driftStatus', 'lastObservedDigest'] }],
        includeAdded: true,
      },
      enabled: true,
    },
  },
  {
    name: 'ReviewBlockedStudy',
    description: '当投研课题（Study）进入阻塞状态（Blocked）时自动开出 P1 流程收敛复核工单，推动定期清理卡点与更新假设约束',
    workflow: {
      name: 'ReviewBlockedStudyWorkflow',
      description: '在阻塞课题上自动挂载 P1 workflow_convergence 复核工单并纳入研究院开放评审队列',
      steps: [
        {
          name: 'OpenBlockedStudyReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:study-blocked:' },
            target: { object: true },
            reason: { literal: '投研课题进入 Blocked 状态，需核查数据缺口、筛选设计缺陷或未解决假设分叉并决定继续、分叉或终止。' },
            recommendations: { literal: '调用 QueryResearchLabIndex 核对开放 P0/P1 队列与活跃 LearningDirective，补充验收标准或调整分支后回到 Planning 或转 Stopped。' },
            priority: { literal: 'P1' },
            triggerCategory: { literal: 'workflow_convergence' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewBlockedStudy',
      query: { type: 'Study', where: { state: 'Blocked' } },
      enabled: true,
    },
  },
];
