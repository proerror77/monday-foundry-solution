// 域 5：全域硬风控与多态异常复核域（2 个精悍对象，砍掉 7 张全 0 空壳风控表）
// RiskPolicy（覆盖 Greeks、单腿最大裸露毫秒数、隔离保证金最低缓冲率与事件跳变上限） + OperationalReview（承接 Automate 自动拦截与状态机闭环）
import {
  domain, entity, field, flag, lifecycle, number, oneOf, ref, sharedField, text, valueField,
} from '../define.mjs';

export const riskDomain = domain(
  'Risk',
  '全域风控与异常复核',
  '跨 6 大交易范式的硬风控边界契约（1:1 映射 Rust DeploymentEnvelope 并在热路径外做治理门禁）及多态异常自动拦截工单',
  [
    entity('RiskPolicy', '全范式硬风控契约', '治理层双时态风控与限额契约（编译进签名包下发给 Rust risk-control 强制执行；热路径硬限额绝不由 Foundry 直接越权改写）', {
      id: 'policyId',
      bitemporal: true,
      version: field('风控策略版本号或配置哈希前缀', text, true),
      scope: field('管控范围（组合级 / 剧本级 / 场所级）', text, true),
      authority: field('实时强制执行引擎（如 rust_hft::risk-control）', text, true),
      maxOrderNotionalUsd: field('单笔订单最大名义金额上限（USD）', number),
      maxSlippageBps: valueField('允许最大成交滑点上限（bps）', 'BasisPoints'),
      maxAbsDeltaUsd: field('允许最大净方向性 Delta 敞口绝对值（USD）', number),
      maxAbsGammaUsd: field('允许最大曲率 Gamma 敞口绝对值（USD）', number),
      maxSingleLegUnhedgedMs: field('多腿协同交易允许单腿未对冲裸露的最大毫秒数（超时 Rust 立即触发自救平仓）', number),
      minMarginBufferRatio: field('任一隔离保证金池允许的最低安全缓冲倍数', number),
      maxInventorySkewRatio: field('跨 CEX 与链上钱包允许的最大库存偏斜比例 [0..1]', number),
      maxEventJumpLossUsd: field('预测市场单一事件极端裁决允许的最大跳变亏损（USD）', number),
      allowCrossOracleBasis: field('是否允许跨不同裁决预言机（如 UMA vs Kalshi）建立对冲头寸', flag),
      dailyKillSwitchPct: valueField('日内回撤硬熔断停机线（%）', 'Percentage'),
      allowLiveExecution: field('是否放行真钱实盘执行（未过全部门禁前严格锁死为 false）', flag),
      validFrom: valueField('生效起始时间', 'UtcTimestamp'),
      validUntil: valueField('失效截止时间', 'UtcTimestamp'),
    }),

    entity('OperationalReview', '异常拦截与复核工单', '由 Automate 规则或风控人员通过 Reviewable 多态接口创建的统一异常复核与晋升拦截工单（带 Machinery 状态机与 SLA 计时）', {
      id: 'reviewId',
      objectScope: null,
      targetType: field('被复核的具体业务对象类型', oneOf(
        'MarketRegime', 'TransferCorridor', 'Opportunity', 'PlaybookProgram', 'TradingMandate', 'Portfolio', 'MarginAccount',
        'Balance', 'PositionGroup', 'Position', 'Study',
      ), true),
      targetId: valueField('被复核对象的业务主键', 'EntityKey', true),
      marketRegimeRef: ref('MarketRegime', 'reviews', '关联异常市场体制', 'OperationalReviewMarketRegime'),
      corridorRef: ref('TransferCorridor', 'reviews', '关联充提/跨链通道暂停复核', 'OperationalReviewTransferCorridor'),
      opportunityRef: ref('Opportunity', 'reviews', '关联成本不全或待核查交易机会', 'OperationalReviewOpportunity'),
      programRef: ref('PlaybookProgram', 'reviews', '关联上游数据/模型失效的可执行剧本', 'OperationalReviewPlaybookProgram'),
      mandateRef: ref('TradingMandate', 'reviews', '关联被挂起、漂移或失联的驻场作战令', 'OperationalReviewMandate'),
      portfolioRef: ref('Portfolio', 'reviews', '关联投资组合', 'OperationalReviewPortfolio'),
      marginAccountRef: ref('MarginAccount', 'reviews', '关联保证金缓冲不足或账实不符账户', 'OperationalReviewMarginAccount'),
      balanceRef: ref('Balance', 'reviews', '关联账实不符载体余额', 'OperationalReviewBalance'),
      positionGroupRef: ref('PositionGroup', 'reviews', '关联单腿失衡头寸包', 'OperationalReviewPositionGroup'),
      positionRef: ref('Position', 'reviews', '关联异常原子持仓', 'OperationalReviewPosition'),
      studyRef: ref('Study', 'reviews', '关联投研课题复核', 'OperationalReviewStudy'),
      triggerCategory: field('触发异常分类', oneOf(
        'partial_cost', 'leg_imbalance', 'margin_low', 'negative_markout_toxicity',
        'regime_mismatch', 'ledger_mismatch', 'oracle_rule_dispute', 'activation_failure',
        'heartbeat_lost', 'state_or_digest_drift', 'upstream_invalidation', 'transfer_corridor_paused', 'manual',
      )),
      severity: field('严重等级', oneOf('low', 'medium', 'high', 'critical')),
      status: lifecycle('复核工单处置状态机', [
        'pending_review',
        'acknowledged',
        'investigating',
        'mitigated',
        'resolved',
        'dismissed',
        'hard_blocked',
      ]),
      assessment: field('异常触发原因与核查结论说明', text, true),
      recommendations: field('后续处置与修正建议', text),
      openedBy: field('开单主体或 Automate 规则名', text, true),
      openedAt: sharedField('eventAt', true),
    }),
  ],
);
