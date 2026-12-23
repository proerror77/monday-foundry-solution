// 域 5：全域硬风控与多态异常复核域（2 个精悍对象）
// RiskPolicy（覆盖 Greeks、单腿最大裸露毫秒数、隔离保证金最低缓冲率与事件跳变上限） + OperationalReview（承接 Automate 自动拦截与状态机闭环）
import {
  domain, entity, field, flag, lifecycle, number, oneOf, ref, sharedField, text, ui, valueField,
} from '../define.mjs';

export const riskDomain = domain(
  'Risk',
  '硬风控与异常复核',
  '跨 6 大交易范式的硬风控边界契约（1:1 映射 Rust DeploymentEnvelope 并在热路径外做治理门禁）及多态异常自动拦截工单',
  [
    entity('RiskPolicy', '硬风控契约', '治理层双时态风控与限额契约（编译进签名包下发给 Rust risk-control 强制执行；热路径硬限额绝不由 Foundry 直接越权改写）', {
      id: 'policyId',
      bitemporal: true,
      version: field('风控策略版本号或配置哈希前缀', text, true, ui('契约版本号', '管控范围与实盘门禁', { prominent: true })),
      scope: field('管控范围（组合级 / 剧本级 / 场所级）', text, true, ui('管控作用范围', '管控范围与实盘门禁')),
      authority: field('实时强制执行引擎（如 rust_hft::risk-control）', text, true, ui('强制执行引擎', '管控范围与实盘门禁')),
      allowLiveExecution: field('是否放行真钱实盘执行（未过全部门禁前严格锁死为 false）', flag, false, ui('允许真钱实盘', '管控范围与实盘门禁', { prominent: true })),
      maxOrderNotionalUsd: field('单笔订单最大名义金额上限（USD）', number, false, ui('单笔最大名义额 (USD)', '通用交易限额')),
      maxSlippageBps: valueField('允许最大成交滑点上限（bps）', 'BasisPoints', false, ui('最大允许滑点 (bps)', '通用交易限额')),
      dailyKillSwitchPct: valueField('日内回撤硬熔断停机线（%）', 'Percentage', false, ui('日内硬熔断回撤线 (%)', '通用交易限额')),
      minMarginBufferRatio: field('任一隔离保证金池允许的最低安全缓冲倍数', number, false, ui('最低保证金安全缓冲倍数', '通用交易限额')),
      maxAbsDeltaUsd: field('允许最大净方向性 Delta 敞口绝对值（USD）', number, false, ui('最大净 Delta 敞口 (USD)', '多腿与范式专项限额')),
      maxAbsGammaUsd: field('允许最大曲率 Gamma 敞口绝对值（USD）', number, false, ui('最大净 Gamma 敞口 (USD)', '多腿与范式专项限额')),
      maxSingleLegUnhedgedMs: field('多腿协同交易允许单腿未对冲裸露的最大毫秒数（超时 Rust 立即触发自救平仓）', number, false, ui('单腿最大裸露时长 (ms)', '多腿与范式专项限额')),
      maxInventorySkewRatio: field('跨 CEX 与链上钱包允许的最大库存偏斜比例 [0..1]', number, false, ui('最大跨池库存偏斜率', '多腿与范式专项限额')),
      maxEventJumpLossUsd: field('预测市场单一事件极端裁决允许的最大跳变亏损（USD）', number, false, ui('单事件极端跳变亏损上限 (USD)', '多腿与范式专项限额')),
      allowCrossOracleBasis: field('是否允许跨不同裁决预言机（如 UMA vs Kalshi）建立对冲头寸', flag, false, ui('允许跨预言机基差对冲', '多腿与范式专项限额')),
      validFrom: valueField('生效起始时间', 'UtcTimestamp', false, ui('生效起始时间', '有效期限')),
      validUntil: valueField('失效截止时间', 'UtcTimestamp', false, ui('失效截止时间', '有效期限')),
    }),

    entity('OperationalReview', '异常复核工单', '由 Automate 规则或风控人员通过 Reviewable 多态接口创建的统一异常复核与晋升拦截工单（带 Machinery 状态机与 SLA 计时）', {
      id: 'reviewId',
      targetType: field('被复核的具体业务对象类型', oneOf(
        'VenueApiSurface', 'VenueApiChangeNotice',
        'MarketRegime', 'TransferCorridor', 'Opportunity', 'PlaybookProgram', 'TradingMandate', 'Portfolio', 'MarginAccount',
        'Balance', 'PositionGroup', 'Position', 'Study',
      ), true, ui('复核目标类型', '复核对象与状态')),
      targetId: valueField('被复核对象的业务主键', 'EntityKey', true, ui('被复核目标对象', '复核对象与状态', {
        polymorphicTargetTypeField: 'targetType',
        prominent: true,
      })),
      status: lifecycle('复核工单处置状态机', [
        'pending_review',
        'acknowledged',
        'investigating',
        'mitigated',
        'resolved',
        'dismissed',
        'hard_blocked',
      ], ui('处置状态', '复核对象与状态', { prominent: true })),
      severity: field('严重等级', oneOf('low', 'medium', 'high', 'critical'), false, ui('严重等级', '复核对象与状态', { prominent: true })),
      triggerCategory: field('触发异常分类', oneOf(
        'partial_cost', 'leg_imbalance', 'margin_low', 'negative_markout_toxicity',
        'regime_mismatch', 'ledger_mismatch', 'oracle_rule_dispute', 'activation_failure',
        'heartbeat_lost', 'state_or_digest_drift', 'upstream_invalidation', 'transfer_corridor_paused',
        'venue_api_change', 'venue_api_surface_drift', 'manual',
      ), false, ui('异常触发分类', '复核对象与状态')),
      assessment: field('异常触发原因与核查结论说明', text, true, ui('核查原因与结论', '核查与处置建议')),
      recommendations: field('后续处置与修正建议', text, false, ui('修正与处置建议', '核查与处置建议')),
      openedBy: field('开单主体或 Automate 规则名', text, true, ui('开单主体/规则', '时间与审计')),
      openedAt: sharedField('eventAt', true, ui('开单时间', '时间与审计')),
      apiSurfaceRef: ref('VenueApiSurface', 'reviews', '关联场所接口依赖面漂移复核', 'OperationalReviewVenueApiSurface', ui('关联接口能力面', '关联关系')),
      apiChangeNoticeRef: ref('VenueApiChangeNotice', 'reviews', '关联场所破坏性接口变更公告复核', 'OperationalReviewVenueApiChangeNotice', ui('关联接口变更公告', '关联关系')),
      marketRegimeRef: ref('MarketRegime', 'reviews', '关联异常市场体制', 'OperationalReviewMarketRegime', ui('关联市场体制快照', '关联关系')),
      corridorRef: ref('TransferCorridor', 'reviews', '关联充提/跨链通道暂停复核', 'OperationalReviewTransferCorridor', ui('关联充提/跨链通道', '关联关系')),
      opportunityRef: ref('Opportunity', 'reviews', '关联成本不全或待核查交易机会', 'OperationalReviewOpportunity', ui('关联交易机会', '关联关系')),
      programRef: ref('PlaybookProgram', 'reviews', '关联上游数据/模型失效的策略剧本', 'OperationalReviewPlaybookProgram', ui('关联策略剧本', '关联关系')),
      mandateRef: ref('TradingMandate', 'reviews', '关联被挂起、漂移或失联的驻场作战令', 'OperationalReviewMandate', ui('关联驻场作战令', '关联关系')),
      portfolioRef: ref('Portfolio', 'reviews', '关联投资组合', 'OperationalReviewPortfolio', ui('关联投资组合', '关联关系')),
      marginAccountRef: ref('MarginAccount', 'reviews', '关联保证金缓冲不足或账实不符账户', 'OperationalReviewMarginAccount', ui('关联保证金账户', '关联关系')),
      balanceRef: ref('Balance', 'reviews', '关联账实不符载体余额', 'OperationalReviewBalance', ui('关联资产库存余额', '关联关系')),
      positionGroupRef: ref('PositionGroup', 'reviews', '关联单腿失衡头寸包', 'OperationalReviewPositionGroup', ui('关联多腿头寸包', '关联关系')),
      positionRef: ref('Position', 'reviews', '关联异常单市场持仓', 'OperationalReviewPosition', ui('关联单市场持仓', '关联关系')),
      studyRef: ref('Study', 'reviews', '关联投研课题复核', 'OperationalReviewStudy', ui('关联投研课题', '关联关系')),
    }),
  ],
);
