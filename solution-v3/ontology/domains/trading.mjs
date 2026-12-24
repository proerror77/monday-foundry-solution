// 域 4：保证金账户、多腿头寸与执行遥测域（6 个核心对象）
// 彻底剥离服务器进程对象（移归 Foundry ComputeEndpoint 资源），聚焦真实交易的组合风险、隔离保证金池、多腿协同保护头寸包与 0s~16s Markout 遥测反馈
import { timeSeriesJsonSchema } from '@mdn-foundry/engine/packages/ontology/time-series.js';
import {
  count, derivedField, domain, entity, field, history, inlineTimeSeries, lifecycle, number,
  oneOf, ref, reqRef, sharedField, structField, text, timeSeriesRef, ui, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

export const tradingDomain = domain(
  'Trading',
  '保证金、头寸与遥测',
  '只读精确账本投影：顶层组合、保证金账户/链上钱包、资产库存余额、多腿协同对冲头寸包、单市场持仓及 Rust 微秒级 Markout/五维盈亏归因遥测',
  [
    entity('Portfolio', '投资组合', '顶层资产组合，汇聚跨场所净值曲线与全范式多维风险暴露面（Greeks / 事件跳变 / 最大回撤）', {
      id: 'portfolioId',
      kind: field('组合运行性质', oneOf('live', 'simulated', 'paper', 'shadow'), true, ui('组合性质', '组合概况', { prominent: true })),
      status: field('组合状态', oneOf('active', 'frozen', 'closed'), true, ui('组合状态', '组合概况', { prominent: true })),
      baseAsset: valueField('记账本位币（如 USDT、USD）', 'AssetCode', true, ui('记账本位币', '组合概况')),
      navUsd: field('当前组合净值（USD 等值）', number, false, ui('当前净值 (USD)', '组合概况', { prominent: true })),
      accountCount: derivedField(
        '下辖保证金账户与链上钱包数量',
        count,
        { op: 'linked', path: [{ link: 'marginAccounts' }], aggregate: 'count' },
        ui('下辖资金账户数', '组合概况'),
      ),
      positionGroupCount: derivedField(
        '组合下辖多腿协同头寸包数量',
        count,
        { op: 'linked', path: [{ link: 'positionGroups' }], aggregate: 'count' },
        ui('多腿头寸包数', '组合概况'),
      ),
      benchmark: field('业绩比较基准说明', text, false, ui('业绩比较基准', '组合概况')),
      riskProfile: structField('跨全品种与多腿冲抵后的组合净风险向量', 'RiskVectorSpec', false, ui('组合净风险敞口', '风险与净值曲线')),
      equitySeriesRef: timeSeriesRef('绑定 Foundry 原生组合净值时序曲线', ui('组合净值时序曲线', '风险与净值曲线')),
      drawdownPctSeries: inlineTimeSeries('近期组合回撤百分比采样时序', ui('回撤采样时序 (%)', '风险与净值曲线')),
      drawdownMax5: derivedField(
        '5 窗口滚动最大回撤百分比',
        timeSeriesJsonSchema,
        { op: 'timeseries', property: 'drawdownPctSeries', aggregate: 'max', window: { size: 5, step: 1 } },
        ui('5 窗口滚动最大回撤 (%)', '风险与净值曲线'),
      ),
      interfaces: {
        RiskBearing: { properties: { riskState: 'status' }, links: {}, actions: {} },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('MarginAccount', '保证金账户与钱包', '真实资金与爆仓强平的物理隔离边界（各 CEX 保证金账户或各公链自托管钱包；盈利与保证金不可跨池自动互通，零密钥存储）', {
      id: 'accountId',
      portfolioRef: reqRef('Portfolio', 'marginAccounts', '所属投资组合', 'MarginAccountPortfolio', ui('所属投资组合', '关联关系')),
      venueRef: reqRef('ExecutionVenue', 'marginAccounts', '开户交易场所或所属公链协议', 'MarginAccountVenue', ui('所属交易场所', '关联关系')),
      accountMode: field('账户资金权限模式（对齐 rust_hft AccountModeV1）', oneOf(
        'PAPER_ONLY_ZERO_REAL_MONEY', 'SHADOW', 'LIVE_SMALL', 'LIVE',
      ), true, ui('资金权限模式', '账户概况', { prominent: true })),
      marginMode: field('保证金与质押体制', oneOf(
        'self_custody_wallet', 'spot_cash', 'isolated_margin', 'cross_margin', 'portfolio_margin',
      ), true, ui('保证金体制', '账户概况')),
      status: field('账户可用状态', oneOf('active', 'margin_warning', 'restricted', 'closed', 'unknown'), true, ui('账户状态', '账户概况', { prominent: true })),
      equityUsd: field('该保证金池当前净权益（USD）', number, false, ui('账户净权益 (USD)', '权益与强平缓冲', { prominent: true })),
      maintenanceMarginUsd: field('维持保证金占用（USD）', number, false, ui('维持保证金 (USD)', '权益与强平缓冲', {
        visibleWhenField: 'marginMode',
        visibleWhenNotIn: 'self_custody_wallet,spot_cash',
      })),
      marginBufferRatio: field('距离强平线的安全缓冲倍数（低于阈值需紧急跨所补保证金或双腿同步减仓）', number, false, ui('强平安全缓冲倍数', '权益与强平缓冲', {
        visibleWhenField: 'marginMode',
        visibleWhenNotIn: 'self_custody_wallet,spot_cash',
      })),
      reconciliationStatus: sharedField('reconciliationStatus', true, ui('账实对账状态', '账本与对账', { prominent: true })),
      mismatchCount: field('账实对账差异项数', count, false, ui('对账差异项数', '账本与对账')),
      asOf: sharedField('eventAt', true, ui('快照核对时间', '时间与证据')),
      nativeSource: sharedField('sourceSystem', true, ui('权威账本来源', '时间与证据')),
      interfaces: {
        RiskBearing: { properties: { riskState: 'status' }, links: {}, actions: {} },
        Reconcilable: {
          properties: {
            reconciliationStatus: 'reconciliationStatus',
            asOf: 'asOf',
            nativeSource: 'nativeSource',
          },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('Balance', '资产库存余额', '具体保证金账户或链上钱包中某一资产托管载体（SettlementUnit）的精确余额与跨链在途库存（用于识别 CEX vs DEX 库存偏斜）', {
      id: 'balanceId',
      accountRef: ref('MarginAccount', 'balances', '所属保证金账户或链上钱包', 'BalanceMarginAccount', ui('所属资金账户', '关联关系')),
      settlementUnitRef: ref('SettlementUnit', 'balances', '对应的资产托管载体', 'BalanceSettlementUnit', ui('资产托管载体', '关联关系')),
      amount: structField('精确总余额', 'MoneyAmount', true, ui('总余额', '库存明细', { prominent: true })),
      available: structField('精确可用未冻结余额', 'MoneyAmount', false, ui('可用未冻结余额', '库存明细')),
      inFlightTransfer: structField('跨所充提或跨链桥在途金额', 'MoneyAmount', false, ui('跨所/跨链在途金额', '库存明细')),
      reconciliationStatus: sharedField('reconciliationStatus', true, ui('账实对账状态', '账本与对账', { prominent: true })),
      asOf: sharedField('eventAt', true, ui('余额采样时间', '时间与证据')),
      nativeSource: sharedField('sourceSystem', true, ui('权威账本来源', '时间与证据')),
      interfaces: {
        Reconcilable: {
          properties: {
            reconciliationStatus: 'reconciliationStatus',
            asOf: 'asOf',
            nativeSource: 'nativeSource',
          },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('PositionGroup', '多腿对冲头寸包', '将期现 Carry、跨所套利、期权 Delta 对冲组合、跨平台预测对冲或同一趋势波段的多条单边头寸绑定为一个生死协同整体，防止误砍保护腿', {
      id: 'groupId',
      portfolioRef: reqRef('Portfolio', 'positionGroups', '所属投资组合', 'PositionGroupPortfolio', ui('所属投资组合', '关联关系')),
      mandateRef: ref('TradingMandate', 'positionGroups', '创建并管理该头寸包的驻场作战令', 'PositionGroupMandate', ui('归属驻场作战令', '关联关系')),
      structureKind: field('头寸组合结构类型', oneOf(
        'directional_wave', 'cash_and_carry', 'cross_venue_arb', 'option_spread_delta_hedged', 'prediction_arb_pair', 'clmm_lp_hedged',
      ), true, ui('组合对冲结构', '协同状态')),
      state: lifecycle('多腿头寸包协同生命周期（一旦发生单腿成交另一腿卡死即进入 LegImbalanced 告警）', [
        'Opening',
        'BalancedActive',
        'LegImbalanced',
        'RebalancingMargin',
        'Unwinding',
        'Closed',
      ], ui('协同生命周期', '协同状态', { prominent: true })),
      legPositionCount: derivedField(
        '归属该协同头寸包的单市场持仓腿数',
        count,
        { op: 'linked', path: [{ link: 'positions' }], aggregate: 'count' },
        ui('持仓子腿数', '协同状态'),
      ),
      realizedNetPnl: structField('该头寸包累计已实现净盈亏', 'MoneyAmount', false, ui('累计已实现净盈亏', '盈亏与净风险')),
      fundingCarryEarned: structField('累计已收取或支付的资金费/Theta 收益', 'MoneyAmount', false, ui('累计资金费/Carry 收益', '盈亏与净风险')),
      riskProfile: structField('多腿内部对冲冲抵后的净残余风险向量（如净 Delta 是否接近 0）', 'RiskVectorSpec', false, ui('冲抵后净残余风险', '盈亏与净风险')),
      interfaces: {
        RiskBearing: { properties: { riskState: 'state' }, links: {}, actions: {} },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('Position', '单市场持仓', '从 Rust AccountLedger 投影的单个具体市场精确十进制持仓与单腿风险（统一挂钩 Market 与所属 PositionGroup）', {
      id: 'positionId',
      accountRef: ref('MarginAccount', 'positions', '所在保证金账户或链上钱包', 'PositionMarginAccount', ui('所在资金账户', '关联关系')),
      marketRef: ref('Market', 'positions', '持仓所在的具体市场或流动性池', 'PositionMarket', ui('持仓交易市场', '关联关系')),
      groupRef: ref('PositionGroup', 'positions', '归属的多腿对冲头寸包（保护腿关联）', 'PositionParentGroup', ui('所属多腿头寸包', '关联关系')),
      side: field('持仓方向', oneOf('long', 'short', 'lp_range', 'flat'), false, ui('持仓方向', '持仓核心', { prominent: true })),
      quantity: valueField('精确有符号十进制持仓数量', 'SignedDecimalString', true, ui('持仓数量', '持仓核心', { prominent: true })),
      vwapPrice: valueField('精确持仓均价', 'DecimalString', true, ui('开仓均价 (VWAP)', '持仓核心')),
      markPrice: valueField('当前标记价格或公允价', 'DecimalString', false, ui('当前标记价', '持仓核心')),
      liquidationPrice: valueField('单账户预估强平价格', 'DecimalString', false, ui('预估强平价', '持仓核心')),
      unrealizedPnl: structField('未实现浮动盈亏', 'MoneyAmount', false, ui('未实现浮动盈亏', '盈亏与单腿风险')),
      realizedPnl: structField('已实现盈亏', 'MoneyAmount', false, ui('累计已实现盈亏', '盈亏与单腿风险')),
      riskState: field('单腿风险状态', text, false, ui('单腿风险状态', '盈亏与单腿风险')),
      riskProfile: structField('该单腿头寸的原始 Greeks 与事件赔付敞口', 'RiskVectorSpec', false, ui('单腿风险敞口', '盈亏与单腿风险')),
      reconciliationStatus: sharedField('reconciliationStatus', true, ui('账实对账状态', '账本与对账', { prominent: true })),
      asOf: sharedField('eventAt', true, ui('持仓更新时间', '时间与证据')),
      nativeSource: sharedField('sourceSystem', true, ui('权威账本来源', '时间与证据')),
      interfaces: {
        RiskBearing: { properties: { riskState: 'reconciliationStatus' }, links: {}, actions: {} },
        Reconcilable: {
          properties: {
            reconciliationStatus: 'reconciliationStatus',
            asOf: 'asOf',
            nativeSource: 'nativeSource',
          },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('ExecutionTelemetry', '执行质量遥测', 'Rust 前线按时间窗汇总回传的高频微观神经反馈：0s~16s 逆向选择 Markout、单腿自救计数、链上回滚/重组及五维盈亏归因（采用无外扩历史外键，不随时间拉爆常驻对象关系边）', {
      id: 'telemetryId',
      mandateRef: { ...history('TradingMandate', '产生该遥测的前线驻场作战令 ID（history 标量外键，不建常驻对象扇出边；最新遥测指针由 TradingMandateLastTelemetry 维护）', 'ExecutionTelemetryMandate', ui('所属驻场作战令', '关联锚点')), required: true },
      portfolioRef: history('Portfolio', '关联投资组合 ID（history 标量外键，不建常驻对象扇出边）', 'ExecutionTelemetryPortfolio', ui('关联投资组合', '关联锚点')),
      marketRef: history('Market', '关联重点市场 ID（history 标量外键，不建常驻对象扇出边）', 'ExecutionTelemetryMarket', ui('关联交易市场', '关联锚点')),
      environment: field('运行环境档位', oneOf('shadow', 'paper', 'live_small', 'live'), true, ui('运行环境档位', '观测窗口', { prominent: true })),
      windowFrom: sharedField('windowFrom', true, ui('统计窗口起点', '观测窗口')),
      windowTo: sharedField('windowTo', true, ui('统计窗口终点', '观测窗口', { prominent: true })),
      performance: structField('窗口期净收益、胜率、回撤与点差指标', 'PerformanceMetrics', true, ui('窗口绩效指标', '执行绩效与归因')),
      markouts: structField('成交后 [0,1,2,4,8,16] 秒微价格逆向选择曲线（判断毒流收割的金标准）', 'MarkoutProfile', false, ui('0s~16s 逆向选择 Markout', '执行绩效与归因', {
        visibleWhenField: 'environment',
        visibleWhenNotIn: 'shadow',
      })),
      selectivity: structField('挂吃单成交选择性、撤单竞态、单腿自救与 Bundle 回滚计数', 'SelectivityStats', false, ui('信号与成交选择性统计', '微观行为与门禁')),
      feedHealth: structField('行情门禁断流、OMS 拒单与链上重组统计', 'FeedHealthSummary', false, ui('行情健康与拒单统计', '微观行为与门禁')),
      pnlAttribution: structField('五维盈亏归因（Delta / Gamma / Vega / 资金费Carry / 价差捕获 − 全摩擦成本）', 'PnlAttributionSpec', false, ui('五维盈亏归因拆解', '执行绩效与归因')),
      knownAt: sharedField('knownAt', true, ui('系统获知时间', '时间与证据')),
      sourceSystem: sharedField('sourceSystem', true, ui('遥测上报源', '时间与证据')),
      evidenceDigest: sharedField('evidenceDigest', true, ui('证据 SHA-256', '时间与证据')),
      interfaces: {
        PointInTimeObservation: {
          properties: {
            eventAt: 'windowTo',
            knownAt: 'knownAt',
            evidenceDigest: 'evidenceDigest',
            sourceSystem: 'sourceSystem',
          },
          links: {},
          actions: {},
        },
      },
    }),
  ],
);
