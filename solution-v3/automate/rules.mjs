// MondayV3 (v3.1.0) Declarative Automate Rules (All-Chinese actionable operational reviews).
// Exercises native Interface-level rule queries (`Reconcilable`) plus Partial-Cost Opportunity,
// Multi-Leg Imbalance, Toxic-Flow Regime, and Mandate Activation Failure guards.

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
    description: '当非可执行交易机会（如链上 MEV Shadow 或跨所候选）的摩擦成本覆盖度为 partial 时，自动开出成本补全复核单',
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
      query: { type: 'Opportunity', where: { costCoverage: 'partial', executable: false } },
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
    description: '当市场体制诊断出现高频毒流爆发（toxic_flow_spike）时自动创建体制预警复核单',
    workflow: {
      name: 'ReviewToxicFlowRegimeWorkflow',
      description: '记录市场毒流体制异常，提醒核查关联连续做市或套利作战令是否已自动拉宽点差或挂起',
      steps: [
        {
          name: 'OpenToxicRegimeReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:toxic-flow-regime:' },
            target: { object: true },
            reason: { literal: '市场体制进入高频毒流爆发（toxic_flow_spike），连续挂单面临极高逆向选择被吃风险。' },
            recommendations: { literal: '核查关联 TradingMandate 的 4s/16s Markout 曲线与 toxicityGuardMode 是否已生效保护。' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewToxicFlowRegime',
      query: { type: 'MarketRegime', where: { regimeState: 'toxic_flow_spike' } },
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
];
