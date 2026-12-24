// 域 2：交易机会与执行路径域（2 个精简高抽象对象，零 1:1 冗余表）
// 统一覆盖趋势 Alpha、跨所/期现套利、HFT 微观失衡、链上 MEV、期权平价、预测市场概率套利与风控再平衡
import {
  count, derivedField, domain, entity, field, flag, number, oneOf, ref, reqRef,
  sharedField, structField, text, ui, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

export const opportunityDomain = domain(
  'Opportunity',
  '交易机会与路径',
  '跨趋势、套利、HFT、链上 MEV、期权合成与预测市场的统一候选状态转移机会、全口径摩擦拆解、衰减统计及多机制交易路径腿',
  [
    entity('Opportunity', '交易机会候选', '带时效衰减窗口与不可变证据的候选多腿状态转移方案（支持 6 大交易范式；研究与扫描态恒为 executable=false）', {
      id: 'opportunityId',
      mandateRef: ref('TradingMandate', 'discoveredOpportunities', '发现或归属的前线驻场作战令', 'OpportunityMandate', ui('归属作战令', '关联关系')),
      programRef: ref('PlaybookProgram', 'matchedOpportunities', '命中的策略剧本程序', 'OpportunityProgram', ui('命中策略剧本', '关联关系')),
      paradigm: field('高阶交易范式分类', oneOf(
        'trend_alpha', 'cross_arb_carry', 'hft_microstructure', 'onchain_mev', 'prediction_parity', 'risk_rebalance',
      ), false, ui('交易范式', '核心分类')),
      opportunityFamily: field('具体机会与套利子族', oneOf(
        'cex_cex', 'cex_dex', 'dex_dex', 'cash_and_carry', 'funding_arb', 'option_parity',
        'prediction_arb', 'liquidation', 'backrun', 'directional_alpha', 'market_making', 'risk_hedge', 'other',
      ), true, ui('机会子族', '核心分类', { prominent: true })),
      horizonKind: field('机会有效期量级（决定微秒级 Rust 执行或慢速调度）', oneOf(
        'sub_second', 'single_block', 'intraday', 'multi_day', 'until_resolution',
      ), false, ui('持仓/衰减周期量级', '核心分类')),
      legCount: derivedField(
        '组成该机会路径的执行腿数量',
        count,
        { op: 'linked', path: [{ link: 'legs' }], aggregate: 'count' },
        ui('执行路径腿数', '核心分类'),
      ),
      principal: structField('测算参考本金规模', 'MoneyAmount', true, ui('测算本金规模', '收益与摩擦核算')),
      estimatedEdgeBps: valueField('扣除摩擦前的预期毛边际（bps）', 'BasisPoints', true, ui('预期毛边际 (bps)', '收益与摩擦核算')),
      estimatedCostBps: valueField('全口径预计摩擦总成本（bps）', 'BasisPoints', true, ui('预计总摩擦成本 (bps)', '收益与摩擦核算')),
      netEdgeBps: derivedField(
        '引擎自动派生的预期净收益边际（estimatedEdgeBps - estimatedCostBps）',
        number,
        {
          op: 'subtract',
          left: { op: 'property', property: 'estimatedEdgeBps' },
          right: { op: 'property', property: 'estimatedCostBps' },
        },
        ui('预期净边际 (bps)', '收益与摩擦核算', { prominent: true }),
      ),
      costCoverage: field('摩擦成本模型完整度（缺 Builder Tip / 再平衡摊销等必标 partial）', oneOf('complete', 'partial', 'unknown'), true, ui('成本核算完整度', '收益与摩擦核算')),
      forecastAssessment: structField(
        '跨品类领域推理引擎产出的标准预测评估契约（后验概率、不确定度、静止安全窗许可、突发冲击一票否决、模型产物摘要与因果推理摘要）',
        'ForecastAssessmentSpec',
        false,
        ui('标准预测评估契约', '收益与摩擦核算', { visibleWhenField: 'paradigm', visibleWhenIn: 'prediction_parity' }),
      ),
      costBreakdown: structField('手续费、链上 Gas/Tip、滑点、资金费与跨链再平衡摊销拆解', 'ExecutionCostBreakdown', true, ui('全口径摩擦成本拆解', '成本与风险明细')),
      decayWindow: structField('前线实测机会存活区块数、毫秒数与关闭原因', 'DecayWindowSpec', false, ui('机会存活衰减统计', '成本与风险明细')),
      riskProfile: structField('执行该机会引入或消除的多维风险向量（Greeks / 单腿 / 事件跳变）', 'RiskVectorSpec', false, ui('多维风险敞口向量', '成本与风险明细')),
      riskState: field('机会风险评估状态', oneOf('bounded', 'partial_cost_unverified', 'rule_basis_exposed', 'rejected'), false, ui('风险评估结论', '风控与门禁', { prominent: true })),
      rejectionReason: field('未达放行阈值时的拒绝原因', oneOf(
        'none', 'no_gross_edge', 'cost_exceeds_edge', 'thin_liquidity', 'stale_quote', 'rule_basis_mismatch',
      ), false, ui('门禁拦截原因', '风控与门禁')),
      triageNotes: field('人工或风控分诊备注（遵循 user_wins 策略持久保留，不被后续行情流覆盖）', text, false, ui('人工分诊备注', '风控与门禁')),
      atomicRequired: field('是否要求同区块原子全成全败（链上 Bundle / CTF 铸造适用）', flag, false, ui('要求同块原子成交', '风控与门禁')),
      isBenchmark: field('是否为基准对照样本（而非过阈值触发信号）', flag, true, ui('基准对照样本', '风控与门禁')),
      executable: sharedField('executable', true, ui('直连实盘权限', '风控与门禁')),
      detectedAt: sharedField('eventAt', true, ui('机会捕获时间', '时间与证据', { prominent: true })),
      knownAt: sharedField('knownAt', true, ui('系统获知时间', '时间与证据')),
      sourceSystem: sharedField('sourceSystem', false, ui('权威数据源', '时间与证据')),
      evidenceDigest: sharedField('evidenceDigest', true, ui('证据 SHA-256', '时间与证据')),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'evidenceDigest',
            sourceSystem: 'sourceSystem',
            knownAt: 'knownAt',
          },
          links: {},
          actions: {},
        },
        RiskBearing: {
          properties: { riskState: 'riskState' },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('OpportunityLeg', '机会执行路径腿', '构成机会有向路由的单步动作（同时支持订单簿挂吃单、CLMM 池交换、预测市场 CTF 铸造/合并/赎回及跨场所划转）', {
      id: 'legId',
      opportunityRef: reqRef('Opportunity', 'legs', '所属交易机会', 'OpportunityLegOpportunity', ui('所属交易机会', '关联关系')),
      marketRef: reqRef('Market', 'opportunityLegs', '执行该腿的具体市场或链上池子', 'OpportunityLegMarket', ui('执行市场盘口', '关联关系')),
      legIndex: field('路径执行序号（从 0 开始）', count, true, ui('步骤序号', '路径动作', { prominent: true })),
      role: field('多腿协同角色（主动触发腿 / 对冲吃单腿 / 原子步骤）', oneOf('trigger_maker', 'hedge_taker', 'atomic_step'), false, ui('协同角色', '路径动作')),
      mechanic: field('执行物理机制', oneOf(
        'clob_order', 'clmm_swap', 'ctf_split', 'ctf_merge', 'ctf_redeem', 'atomic_bundle_step', 'cross_venue_transfer',
      ), false, ui('执行机制', '路径动作')),
      side: field('交易方向', oneOf('buy', 'sell', 'swap', 'mint', 'merge'), true, ui('交易方向', '路径动作', { prominent: true })),
      size: structField('该腿交易数量与资产单位', 'MoneyAmount', true, ui('委托规模', '报价与核验')),
      entryPrice: valueField('观测或仿真成交价格', 'DecimalString', true, ui('入场价格', '报价与核验')),
      exitPrice: valueField('平仓或结算价格（往返仿真适用）', 'DecimalString', false, ui('平仓/结算价格', '报价与核验')),
      verificationMethod: field('报价精度核验层级', oneOf('top_of_book', 'depth_vwap', 'clmm_exact', 'quoter_v2_pinned'), false, ui('报价核验深度', '报价与核验')),
      entryAt: sharedField('eventAt', true, ui('入场采样时刻', '时间与证据')),
      exitAt: valueField('关闭或结算时间', 'UtcTimestamp', false, ui('平仓/结算时刻', '时间与证据')),
    }),
  ],
);
