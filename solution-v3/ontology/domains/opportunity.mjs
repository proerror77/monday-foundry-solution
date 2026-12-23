// 域 2：全范式机会图谱与多机制路径域（2 个精简高抽象对象，零 1:1 冗余表）
// 统一覆盖趋势 Alpha、跨所/期现套利、HFT 微观失衡、链上 MEV、期权平价、预测市场概率套利与风控再平衡
import {
  count, derivedField, domain, entity, field, flag, number, oneOf, ref, reqRef,
  sharedField, structField, text, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

export const opportunityDomain = domain(
  'Opportunity',
  '机会图谱与路径',
  '跨趋势、套利、HFT、链上 MEV、期权合成与预测市场的统一候选状态转移机会、全口径摩擦拆解、衰减统计及多机制交易路径腿',
  [
    entity('Opportunity', '全范式交易机会', '带时效衰减窗口与不可变证据的候选多腿状态转移方案（支持 6 大交易范式；研究与扫描态恒为 executable=false）', {
      id: 'opportunityId',
      mandateRef: ref('TradingMandate', 'discoveredOpportunities', '发现或归属的前线驻场作战令', 'OpportunityMandate'),
      programRef: ref('PlaybookProgram', 'matchedOpportunities', '命中的可执行剧本程序', 'OpportunityProgram'),
      paradigm: field('高阶交易范式分类', oneOf(
        'trend_alpha', 'cross_arb_carry', 'hft_microstructure', 'onchain_mev', 'prediction_parity', 'risk_rebalance',
      )),
      opportunityFamily: field('具体机会与套利子族', oneOf(
        'cex_cex', 'cex_dex', 'dex_dex', 'cash_and_carry', 'funding_arb', 'option_parity',
        'prediction_arb', 'liquidation', 'backrun', 'directional_alpha', 'market_making', 'risk_hedge', 'other',
      ), true),
      horizonKind: field('机会有效期量级（决定微秒级 Rust 执行或慢速调度）', oneOf(
        'sub_second', 'single_block', 'intraday', 'multi_day', 'until_resolution',
      )),
      atomicRequired: field('是否要求同区块原子全成全败（链上 Bundle / CTF 铸造适用）', flag),
      isBenchmark: field('是否为基准对照样本（而非过阈值触发信号）', flag, true),
      detectedAt: sharedField('eventAt', true),
      knownAt: sharedField('knownAt', true),
      evidenceDigest: sharedField('evidenceDigest', true),
      sourceSystem: sharedField('sourceSystem', false),
      principal: structField('测算参考本金规模', 'MoneyAmount', true),
      estimatedEdgeBps: valueField('扣除摩擦前的预期毛边际（bps）', 'BasisPoints', true),
      estimatedCostBps: valueField('全口径预计摩擦总成本（bps）', 'BasisPoints', true),
      costCoverage: field('摩擦成本模型完整度（缺 Builder Tip / 再平衡摊销等必标 partial）', oneOf('complete', 'partial', 'unknown'), true),
      costBreakdown: structField('手续费、链上 Gas/Tip、滑点、资金费与跨链再平衡摊销拆解', 'ExecutionCostBreakdown', true),
      decayWindow: structField('前线实测机会存活区块数、毫秒数与关闭原因', 'DecayWindowSpec'),
      riskProfile: structField('执行该机会引入或消除的多维风险向量（Greeks / 单腿 / 事件跳变）', 'RiskVectorSpec'),
      riskState: field('机会风险评估状态', oneOf('bounded', 'partial_cost_unverified', 'rule_basis_exposed', 'rejected')),
      rejectionReason: field('未达放行阈值时的拒绝原因', oneOf(
        'none', 'no_gross_edge', 'cost_exceeds_edge', 'thin_liquidity', 'stale_quote', 'rule_basis_mismatch',
      )),
      triageNotes: field('人工或风控分诊备注（遵循 user_wins 策略持久保留，不被后续行情流覆盖）', text),
      executable: sharedField('executable', true),
      netEdgeBps: derivedField(
        '引擎自动派生的预期净收益边际（estimatedEdgeBps - estimatedCostBps）',
        number,
        {
          op: 'subtract',
          left: { op: 'property', property: 'estimatedEdgeBps' },
          right: { op: 'property', property: 'estimatedCostBps' },
        },
      ),
      legCount: derivedField(
        '组成该机会路径的执行腿数量',
        count,
        { op: 'linked', path: [{ link: 'legs' }], aggregate: 'count' },
      ),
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

    entity('OpportunityLeg', '多机制机会路径腿', '构成机会有向路由的单步动作（同时支持订单簿挂吃单、CLMM 池交换、预测市场 CTF 铸造/合并/赎回及跨场所划转）', {
      id: 'legId',
      opportunityRef: reqRef('Opportunity', 'legs', '所属交易机会', 'OpportunityLegOpportunity'),
      marketRef: reqRef('Market', 'opportunityLegs', '执行该腿的具体市场或链上池子', 'OpportunityLegMarket'),
      legIndex: field('路径执行序号（从 0 开始）', count, true),
      mechanic: field('执行物理机制', oneOf(
        'clob_order', 'clmm_swap', 'ctf_split', 'ctf_merge', 'ctf_redeem', 'atomic_bundle_step', 'cross_venue_transfer',
      )),
      role: field('多腿协同角色（主动触发腿 / 对冲吃单腿 / 原子步骤）', oneOf('trigger_maker', 'hedge_taker', 'atomic_step')),
      side: field('交易方向', oneOf('buy', 'sell', 'swap', 'mint', 'merge'), true),
      entryPrice: valueField('观测或仿真成交价格', 'DecimalString', true),
      exitPrice: valueField('平仓或结算价格（往返仿真适用）', 'DecimalString'),
      size: structField('该腿交易数量与资产单位', 'MoneyAmount', true),
      verificationMethod: field('报价精度核验层级', oneOf('top_of_book', 'depth_vwap', 'clmm_exact', 'quoter_v2_pinned')),
      entryAt: sharedField('eventAt', true),
      exitAt: valueField('关闭或结算时间', 'UtcTimestamp'),
    }),
  ],
);
