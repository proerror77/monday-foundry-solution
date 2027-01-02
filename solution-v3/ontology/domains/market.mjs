// 域 1：标的、合约品种与交易市场域（7 个核心对象，严格保持纯粹市场语义）
// Underlying -> SettlementUnit <-> TransferCorridor + Instrument(递归合成与平价关系，无交易所耦合) + ExecutionVenue(物理接口能力) + Market -> MarketRegime
import { timeSeriesJsonSchema } from '@mdn-foundry/engine/packages/ontology/time-series.js';
import {
  count, derivedField, domain, entity, field, history, inlineTimeSeries, list, number, oneOf,
  ref, refs, reqRef, sharedField, structField, text, timeSeriesRef, ui, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

const regimeStates = oneOf(
  'normal', 'trending', 'mean_reverting', 'toxic_flow_spike', 'chain_congested', 'pre_resolution_jump', 'illiquid',
);

export const marketDomain = domain(
  'Market',
  '标的、合约与交易市场',
  '统一抽象标的资产与现实事件、资产托管载体、去场所化的标准合约品种、交易场所接口能力、具体交易盘口/流动性池与实时市场体制',
  [
    entity('Underlying', '标的资产与事件', '一切收益与风险的底层经济锚点：既涵盖不可再分的加密/法币资产与宏观指数（如 PEPE、ETH、USD），也涵盖预测市场的现实世界事件命题', {
      id: 'underlyingId',
      symbol: valueField('标准代号（如 PEPE、ETH、BTC、USDT、FOMC-202612；严禁带 1000x/k 合约乘数前缀）', 'AssetCode', true, ui('资产/事件代号', '核心属性', { prominent: true })),
      kind: field('标的类别', oneOf('crypto_asset', 'fiat', 'macro_index', 'tokenized_security', 'world_event'), true, ui('标的类别', '核心属性')),
      assetClass: field('资产大类（对齐 rust_hft AssetClass）', oneOf(
        'crypto', 'tokenized_security', 'equity', 'etf', 'pre_ipo', 'rwa', 'prediction_market', 'fiat',
      ), true, ui('资产大类', '核心属性')),
      instrumentCount: derivedField(
        '挂载在该标的下的标准合约品种数量',
        count,
        { op: 'linked', path: [{ link: 'instruments' }], aggregate: 'count' },
        ui('关联合约品种数', '核心属性'),
      ),
      eventOutcomeSpace: field(
        '事件结果空间列表（预测市场专属，如 YES/NO 或多候选人互斥集合）',
        list({ type: 'string', minLength: 1, maxLength: 120 }),
        false,
        ui('事件结果空间', '预测事件条款', { visibleWhenField: 'kind', visibleWhenIn: 'world_event' }),
      ),
      expectedResolutionAt: valueField(
        '事件预计揭晓时间（预测市场专属）',
        'UtcTimestamp',
        false,
        ui('预计揭晓时间', '预测事件条款', { visibleWhenField: 'kind', visibleWhenIn: 'world_event' }),
      ),
      eventCheckpoint: structField(
        '现实世界事件实时观测切片与静止安全窗状态（支持体育滚球节间死球、气象集合发报窗、分县计票批次与博弈议程节点）',
        'EventCheckpointSpec',
        false,
        ui('事件观测与安全窗切片', '预测事件条款', { visibleWhenField: 'kind', visibleWhenIn: 'world_event' }),
      ),
      mutuallyExclusiveRefs: refs('Underlying', 'exclusivePeers', '互斥事件约束边（概率之和受 <= 1 无套利约束）', 'UnderlyingMutuallyExclusive', ui('互斥事件', '关联关系')),
      impliesRefs: refs('Underlying', 'impliedByEvents', '条件蕴含事件边（子事件概率 <= 父事件概率）', 'UnderlyingImplies', ui('条件蕴含事件', '关联关系')),
    }),

    entity('SettlementUnit', '资产托管载体', '资产在特定中心化托管账本或特定公链合约上的物理存在形态（决定双边库存能否直接交割冲抵或必须经充提/跨链再平衡；衍生品不派生虚拟标的载体）', {
      id: 'unitId',
      underlyingRef: reqRef('Underlying', 'settlementUnits', '对应的底层标的资产', 'SettlementUnitUnderlying', ui('底层标的', '关联关系')),
      custodyVenueRef: ref('ExecutionVenue', 'custodiedUnits', '托管交易所（CEX 内部账本载体适用）', 'SettlementUnitCustodyVenue', ui('托管场所', '关联关系')),
      custodyModel: field('托管与存在形态', oneOf('cex_ledger', 'native_coin', 'erc20_spl', 'bridged_token', 'ctf_conditional_token'), true, ui('托管形态', '载体属性')),
      decimals: field('最小原子单位小数位数', { ...count, maximum: 36 }, false, ui('精度小数位', '载体属性')),
      bridgeLatencySec: field('跨所充提或跨链桥平均到账秒数（用于计算库存再平衡在途风险）', count, false, ui('平均跨链/充提耗时 (秒)', '载体属性')),
      chainId: valueField('所属公链标识（链上载体适用，如 eip155:56）', 'ChainId', false, ui('所属公链 ID', '链上合约参数', {
        visibleWhenField: 'custodyModel',
        visibleWhenNotIn: 'cex_ledger',
      })),
      contractAddress: valueField('链上代币合约地址或原生标识', 'EntityKey', false, ui('代币合约地址', '链上合约参数', {
        visibleWhenField: 'custodyModel',
        visibleWhenNotIn: 'cex_ledger',
      })),
    }),

    entity('TransferCorridor', '充提与跨链通道', '连接两个资产托管载体（SettlementUnit）的交易所充提或跨链桥通道（实时通断、费率与在途时延直接决定跨场所套利与保证金紧急补血可行性）', {
      id: 'corridorId',
      fromUnitRef: reqRef('SettlementUnit', 'outboundCorridors', '起始资产托管载体', 'TransferCorridorFromUnit', ui('起始托管载体', '关联关系')),
      toUnitRef: reqRef('SettlementUnit', 'inboundCorridors', '目标资产托管载体', 'TransferCorridorToUnit', ui('目标托管载体', '关联关系')),
      corridorKind: field('通道物理类型', oneOf(
        'cex_deposit', 'cex_withdrawal', 'canonical_bridge', 'third_party_bridge', 'internal_transfer',
      ), true, ui('通道类型', '通道状态与成本')),
      status: field('通道实时通断状态', oneOf('open', 'congested', 'paused', 'unknown'), true, ui('通断状态', '通道状态与成本', { prominent: true })),
      feeUsd: field('单次划转预估固定/Gas成本（USD）', number, false, ui('单次固定费用 (USD)', '通道状态与成本')),
      etaSeconds: field('单次划转预估到账秒数', count, false, ui('预计到账耗时 (秒)', '通道状态与成本')),
      minAmountUsd: field('通道最小允许划转金额（USD）', number, false, ui('最小划转额 (USD)', '通道状态与成本')),
      asOf: sharedField('eventAt', true, ui('状态采样时间', '时间与证据', { prominent: true })),
      knownAt: sharedField('knownAt', true, ui('系统获知时间', '时间与证据')),
      sourceSystem: sharedField('sourceSystem', true, ui('权威数据源', '时间与证据')),
      evidenceDigest: sharedField('evidenceDigest', true, ui('证据 SHA-256', '时间与证据')),
      interfaces: {
        PointInTimeObservation: {
          properties: {
            eventAt: 'asOf',
            knownAt: 'knownAt',
            evidenceDigest: 'evidenceDigest',
            sourceSystem: 'sourceSystem',
          },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('Instrument', '标准合约品种', '彻底去场所化的标准金融或事件合约品种（现货、永续、交割、期权、预测结果合约及递归合成组合；1000PEPE 等报价乘数写入 derivativeSpec.contractMultiplier 并锚定真实标的 PEPE）', {
      id: 'instrumentId',
      bitemporal: true,
      underlyingRef: ref('Underlying', 'instruments', '主标的资产或现实事件', 'InstrumentUnderlying', ui('主标的', '关联关系')),
      quoteUnderlyingRef: ref('Underlying', 'quotedInstruments', '计价标的资产', 'InstrumentQuoteUnderlying', ui('计价资产', '关联关系')),
      componentInstrumentRefs: refs('Instrument', 'compositeParents', '合成资产或结构化组合的成分子合约腿（递归组合）', 'InstrumentComponent', ui('合成成分子合约', '关联关系')),
      parityPeerRefs: refs('Instrument', 'parityCounterparts', '无套利平价或跨平台同命题等价合约关联', 'InstrumentParity', ui('跨所等价/平价品种', '关联关系')),
      productKind: field('合约产品类型', oneOf(
        'spot', 'perpetual', 'future', 'option', 'event_contract', 'prediction_outcome', 'synthetic_composite', 'tokenized_security', 'other',
      ), true, ui('产品类型', '核心条款', { prominent: true })),
      payoffShape: field('收益曲线与结算机制形态', oneOf('linear', 'convex_option', 'binary_event', 'synthetic_basket', 'clmm_range'), false, ui('收益结构', '核心条款')),
      status: field('品种全局状态', oneOf('trading', 'halted', 'delisted', 'settled', 'unknown'), true, ui('交易状态', '核心条款', { prominent: true })),
      listedMarketCount: derivedField(
        '全网挂牌交易该标准品种的具体市场/盘口数量（1 对 N 跨所收敛）',
        count,
        { op: 'linked', path: [{ link: 'markets' }], aggregate: 'count' },
        ui('挂牌交易所市场数', '核心条款'),
      ),
      derivativeSpec: structField('衍生品与期权条款（乘数、结算币种、行权价、资金费周期、到期日）', 'DerivativeSpec', false, ui('衍生品合约条款', '衍生品条款', {
        visibleWhenField: 'productKind',
        visibleWhenIn: 'perpetual,future,option',
      })),
      predictionSpec: structField('预测市场裁决预言机、条款摘要与跨平台条款基差风险', 'PredictionSpec', false, ui('预测事件裁决条款', '预测事件条款', {
        visibleWhenField: 'productKind',
        visibleWhenIn: 'event_contract,prediction_outcome',
      })),
      syntheticFormula: field('合成资产权重与复制公式说明（如 +1 ETH/USDT 现货 -1 ETH/USDT 永续）', text, false, ui('合成复制公式', '合成组合配方', {
        visibleWhenField: 'productKind',
        visibleWhenIn: 'synthetic_composite',
      })),
    }),

    entity('ExecutionVenue', '交易场所', '统一的中心化交易所、链上 DEX 协议部署或预测市场平台，内聚编译 Rust 执行包所需的物理接口能力与链终局参数', {
      id: 'venueId',
      bitemporal: true,
      venueCode: sharedField('venueCode', true, ui('场所代号', '核心信息', { prominent: true })),
      kind: field('场所大类', oneOf('exchange', 'broker', 'chain', 'prediction_clob'), true, ui('场所大类', '核心信息')),
      exchangeModel: field('撮合与运营模式', oneOf('cex', 'dex', 'hybrid'), true, ui('运营架构', '核心信息')),
      status: field('场所运行状态', oneOf('active', 'restricted', 'closed', 'unknown'), true, ui('运行状态', '核心信息', { prominent: true })),
      timeRegime: field('时间体制（连续毫秒订单簿 vs 离散区块 Slot）', oneOf('continuous_clob', 'discrete_block', 'hybrid'), false, ui('撮合时间体制', '执行与托管机制')),
      settlementModel: field('交割结算模型', oneOf('internal_ledger', 'on_chain', 'clearing', 'hybrid'), false, ui('交割结算方式', '执行与托管机制')),
      custodyModel: field('资产托管方式', oneOf('custodial', 'self_custody', 'smart_contract', 'hybrid'), false, ui('资产托管方式', '执行与托管机制')),
      rulesVersion: field('接口规则摘要版本', text, false, ui('规则摘要版本', '执行与托管机制')),
      capabilities: structField('物理下单/改单/批量/原子Bundle/CTF铸造接口能力矩阵', 'VenueCapabilitySpec', false, ui('物理接口能力矩阵', '接口能力')),
      networkFamily: field('公链虚拟机体系（链上场所适用）', oneOf('evm', 'solana', 'move', 'other'), false, ui('虚拟机体系', '链上网络参数', {
        visibleWhenField: 'exchangeModel',
        visibleWhenIn: 'dex,hybrid',
      })),
      chainId: valueField('执行公链 ID（如 eip155:56）', 'ChainId', false, ui('执行公链 ID', '链上网络参数', {
        visibleWhenField: 'exchangeModel',
        visibleWhenIn: 'dex,hybrid',
      })),
      settlementChainId: valueField('结算公链 ID', 'ChainId', false, ui('结算公链 ID', '链上网络参数', {
        visibleWhenField: 'exchangeModel',
        visibleWhenIn: 'dex,hybrid',
      })),
      protocolId: valueField('链上协议部署标识（如 pancakeswap_v3、uniswap_v3）', 'EntityKey', false, ui('链上协议标识', '链上网络参数', {
        visibleWhenField: 'exchangeModel',
        visibleWhenIn: 'dex,hybrid',
      })),
      slotDurationMs: field('区块出块周期毫秒数（如 BSC 为 750ms）', count, false, ui('出块周期 (ms)', '链上网络参数', {
        visibleWhenField: 'exchangeModel',
        visibleWhenIn: 'dex,hybrid',
      })),
      finalityBlocks: field('安全终局确认区块数', count, false, ui('终局确认区块数', '链上网络参数', {
        visibleWhenField: 'exchangeModel',
        visibleWhenIn: 'dex,hybrid',
      })),
      interfaces: {
        ExecutionSurface: {
          properties: { timeRegime: 'timeRegime', status: 'status' },
          links: {},
          actions: {},
        },
      },
    }),

    entity('Market', '交易市场与盘口', '某标准合约品种在某交易场所上的具体挂牌盘口、CLMM 流动性池或事件订单簿（多对一收敛回同一个标准 Instrument）', {
      id: 'marketId',
      bitemporal: true,
      venueRef: reqRef('ExecutionVenue', 'markets', '所属交易场所', 'MarketVenue', ui('交易场所', '关联关系')),
      instrumentRef: reqRef('Instrument', 'markets', '对应的标准合约品种', 'MarketInstrument', ui('标准合约品种', '关联关系')),
      baseUnitRef: ref('SettlementUnit', 'baseMarkets', '基础资产实际托管载体', 'MarketBaseSettlementUnit', ui('基础资产载体', '关联关系')),
      quoteUnitRef: ref('SettlementUnit', 'quoteMarkets', '计价资产实际托管载体', 'MarketQuoteSettlementUnit', ui('计价结算载体', '关联关系')),
      lastRegimeRef: ref('MarketRegime', 'latestForMarkets', '按事件时间选取的最新市场体制快照，历史快照通过 marketRef 检索', 'MarketLastRegime', ui('最新市场体制', '关联关系')),
      // A source key may be reused. Its current payload cannot prove the time
      // or state of a previously accepted observation after a late delivery.
      lastRegimeEventAt: valueField('最新已确认市场体制的事件时间', 'UtcTimestamp', false, ui('最新体制事件时间', '时间与证据')),
      lastRegimeState: field('最新已确认市场体制状态，晚到快照不得覆盖', regimeStates, false, ui('最新体制状态', '体制与盘口截面')),
      venueSymbol: field('场所原生交易对代号（如 1000PEPEUSDT、ETH-USDT-SWAP、WBNB/USDT-100ppm）', text, false, ui('交易所原生代号', '盘口信息', { prominent: true })),
      status: field('市场可交易状态', oneOf('trading', 'halted', 'delisted', 'unknown'), false, ui('盘口状态', '盘口信息', { prominent: true })),
      marketMechanism: field('交易与定价微观机制', oneOf('order_book', 'clmm', 'cpmm', 'amm', 'ctf_clob', 'hybrid', 'rfq', 'other'), false, ui('微观撮合机制', '盘口信息')),
      timeRegime: field('市场时间体制', oneOf('continuous_clob', 'discrete_block', 'hybrid'), false, ui('时间体制', '盘口信息')),
      feePpm: field('池子费率或基础吃单费率（百万分比 ppm，100 ppm = 1 bp）', { ...count, maximum: 1_000_000 }, false, ui('基础费率 (ppm)', '盘口信息')),
      poolId: valueField('链上流动性池合约地址或条件盘口 ID', 'EntityKey', false, ui('流动性池/条件盘口 ID', '链上与池参数', {
        visibleWhenField: 'marketMechanism',
        visibleWhenIn: 'clmm,cpmm,amm,ctf_clob',
      })),
      precisionSpec: structField('精确 Tick/Lot 步长、最小名义额与预测价格上下界', 'MarketPrecisionSpec', false, ui('精度与最小下单规格', '交易精度')),
      contractSpec: structField(
        '该交易所盘口的微观合约条款（报价乘数如 1x/1000x、实际结算币种 USDT/USDC、保证金线性度与单所资金费周期 1h/4h/8h）',
        'MarketContractSpec',
        false,
        ui('盘口合约微观条款', '盘口合约条款'),
      ),
      priceSeriesRef: timeSeriesRef('绑定 Foundry 原生高分辨率中间价/成交价时序曲线', ui('中间价时序曲线', '行情时序')),
      fundingSeriesRef: timeSeriesRef('绑定 Foundry 原生小时化资金费率时序曲线（bps/h，跨 1h/2h/4h/8h 交易所统一换算）', ui('小时化资金费时序', '行情时序')),
      spreadBpsSeries: inlineTimeSeries('近期盘口或池子有效点差采样时序（bps）', ui('有效点差采样时序 (bps)', '行情时序')),
      spreadBpsAvg5: derivedField(
        '引擎原生计算的 5 窗口滚动平均点差（bps）',
        timeSeriesJsonSchema,
        { op: 'timeseries', property: 'spreadBpsSeries', aggregate: 'avg', window: { size: 5, step: 1 } },
        ui('5 窗口滚动均点差 (bps)', '行情时序'),
      ),
      interfaces: {
        ExecutionSurface: {
          properties: { timeRegime: 'timeRegime', status: 'status' },
          links: {},
          actions: {},
        },
      },
    }),

    entity('MarketRegime', '市场体制快照', '大脑对各市场的实时物理体制诊断（趋势/均值回归/高频毒流/链拥堵/临近裁决）及多维定价面锚点，用于动态调度前线作战令', {
      id: 'regimeId',
      marketRef: { ...history('Market', '被诊断的具体市场或流动性池', 'MarketRegimeMarket', ui('所属市场盘口', '关联锚点')), required: true },
      regimeState: field('当前市场物理体制分类', regimeStates, true, ui('当前市场体制', '体制与盘口截面', { prominent: true })),
      midPrice: valueField('截面精确中间价或池子现价', 'DecimalString', false, ui('中间价', '体制与盘口截面')),
      bidPrice: valueField('买一价', 'DecimalString', false, ui('买一价 (Bid)', '体制与盘口截面')),
      askPrice: valueField('卖一价', 'DecimalString', false, ui('卖一价 (Ask)', '体制与盘口截面')),
      spreadBps: valueField('当期盘口点差（bps）', 'BasisPoints', false, ui('盘口点差 (bps)', '体制与盘口截面')),
      fundingRateBpsPerHour: valueField('统一小时化永续资金费率（bps/h = 单期费率 / 真实结算周期小时数）', 'BasisPoints', false, ui('小时化资金费率 (bps/h)', '永续资金费截面')),
      fundingIntervalHours: field('该合约当前实时资金费结算周期（小时，如 1/2/4/8）', { type: 'number', exclusiveMinimum: 0, maximum: 24 }, false, ui('资金费结算周期 (h)', '永续资金费截面')),
      fundingAprPct: valueField('按当前小时化资金费率换算的年化费率（%）', 'Percentage', false, ui('年化资金费率 (%)', '永续资金费截面')),
      nextFundingAt: valueField('下一次资金费率结算 UTC 精确时刻', 'UtcTimestamp', false, ui('下次资金费结算时刻', '永续资金费截面')),
      pricingSurface: structField('衍生品波动率曲面、多周期资金费率、基差、流动性、链上 Gas、CLMM 与事件概率和', 'PricingSurfaceSpec', false, ui('多维截面定价面', '定价曲面明细')),
      eventAt: sharedField('eventAt', true, ui('行情发生时间', '时间与证据', { prominent: true })),
      knownAt: sharedField('knownAt', true, ui('系统获知时间', '时间与证据')),
      sourceSystem: sharedField('sourceSystem', true, ui('权威数据源', '时间与证据')),
      evidenceDigest: sharedField('evidenceDigest', true, ui('证据 SHA-256', '时间与证据')),
      nativeEventId: field('原始区块哈希或撮合序列定位符', text, false, ui('原始序列/区块定位符', '时间与证据')),
      interfaces: {
        PointInTimeObservation: {
          properties: {
            eventAt: 'eventAt',
            knownAt: 'knownAt',
            evidenceDigest: 'evidenceDigest',
            sourceSystem: 'sourceSystem',
          },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),
  ],
);
