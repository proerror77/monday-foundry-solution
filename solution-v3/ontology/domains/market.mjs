// 域 1：标的原语、逻辑约束图与市场物理域（9 个核心对象）
// Underlying -> SettlementUnit <-> TransferCorridor + Instrument(递归合成与平价关系，无交易所耦合) + ExecutionVenue(物理接口能力) <-> VenueApiSurface <-> VenueApiChangeNotice + Market -> MarketRegime
import { timeSeriesJsonSchema } from '@mdn-foundry/engine/packages/ontology/time-series.js';
import {
  count, derivedField, domain, entity, field, inlineTimeSeries, list, number, oneOf,
  ref, refs, reqRef, sharedField, shortText, structField, text, timeSeriesRef, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

export const marketDomain = domain(
  'Market',
  '市场原语与约束图',
  '统一抽象资产与现实事件原语、结算托管载体、去场所化的收益/合成合约、场所物理接口能力、具体市场/流动性池与实时市场体制',
  [
    entity('Underlying', '底层标的原语', '一切收益与风险的底层锚点：既涵盖加密/法币资产与宏观指数，也涵盖预测市场的现实世界事件命题及事件间互斥/蕴含逻辑树', {
      id: 'underlyingId',
      symbol: valueField('标准代号（如 ETH、BTC、USDT、FOMC-202612）', 'AssetCode', true),
      kind: field('标的原语类别', oneOf('crypto_asset', 'fiat', 'macro_index', 'tokenized_security', 'world_event'), true),
      assetClass: field('资产大类（对齐 rust_hft AssetClass）', oneOf(
        'crypto', 'tokenized_security', 'equity', 'etf', 'pre_ipo', 'rwa', 'prediction_market', 'fiat',
      ), true),
      eventOutcomeSpace: field('事件结果空间列表（预测市场专属，如 YES/NO 或多候选人互斥集合）', list({ type: 'string', minLength: 1, maxLength: 120 })),
      expectedResolutionAt: valueField('事件预计揭晓时间（预测市场专属）', 'UtcTimestamp'),
      mutuallyExclusiveRefs: refs('Underlying', 'exclusivePeers', '互斥事件约束边（概率之和受 <= 1 无套利约束）', 'UnderlyingMutuallyExclusive'),
      impliesRefs: refs('Underlying', 'impliedByEvents', '条件蕴含事件边（子事件概率 <= 父事件概率）', 'UnderlyingImplies'),
      instrumentCount: derivedField(
        '挂载在该标的原语下的收益与合成合约数量',
        count,
        { op: 'linked', path: [{ link: 'instruments' }], aggregate: 'count' },
      ),
    }),

    entity('SettlementUnit', '结算与托管载体', '资产在特定中心化托管账本或特定公链合约上的物理存在形态（决定双边库存能否直接交割冲抵或必须经充提/跨链再平衡）', {
      id: 'unitId',
      underlyingRef: reqRef('Underlying', 'settlementUnits', '对应的底层经济标的原语', 'SettlementUnitUnderlying'),
      custodyVenueRef: ref('ExecutionVenue', 'custodiedUnits', '托管交易所（CEX 内部账本载体适用）', 'SettlementUnitCustodyVenue'),
      custodyModel: field('托管与存在形态', oneOf('cex_ledger', 'native_coin', 'erc20_spl', 'bridged_token', 'ctf_conditional_token'), true),
      chainId: valueField('所属公链标识（链上载体适用，如 eip155:56）', 'ChainId'),
      contractAddress: valueField('链上代币合约地址或原生标识', 'EntityKey'),
      decimals: field('最小原子单位小数位数', { ...count, maximum: 36 }),
      bridgeLatencySec: field('跨所充提或跨链桥平均到账秒数（用于计算库存再平衡在途风险）', count),
    }),

    entity('TransferCorridor', '充提与跨链通道', '连接两个物理结算载体（SettlementUnit）的交易所充提或跨链桥通道（实时通断、费率与在途时延直接决定跨场所套利与保证金紧急补血可行性）', {
      id: 'corridorId',
      fromUnitRef: reqRef('SettlementUnit', 'outboundCorridors', '起始结算与托管载体', 'TransferCorridorFromUnit'),
      toUnitRef: reqRef('SettlementUnit', 'inboundCorridors', '目标结算与托管载体', 'TransferCorridorToUnit'),
      corridorKind: field('通道物理类型', oneOf(
        'cex_deposit', 'cex_withdrawal', 'canonical_bridge', 'third_party_bridge', 'internal_transfer',
      ), true),
      status: field('通道实时通断状态', oneOf('open', 'congested', 'paused', 'unknown'), true),
      feeUsd: field('单次划转预估固定/Gas成本（USD）', number),
      etaSeconds: field('单次划转预估到账秒数', count),
      minAmountUsd: field('通道最小允许划转金额（USD）', number),
      asOf: sharedField('eventAt', true),
      knownAt: sharedField('knownAt', true),
      sourceSystem: sharedField('sourceSystem', true),
      evidenceDigest: sharedField('evidenceDigest', true),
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

    entity('Instrument', '收益合约与合成配方', '彻底去场所化的标准金融或事件收益合约（现货、永续、期权、预测结果合约，以及通过递归组合边构成的期现 Carry / 期权平价合成资产）', {
      id: 'instrumentId',
      bitemporal: true,
      underlyingRef: ref('Underlying', 'instruments', '主标的资产或现实事件原语', 'InstrumentUnderlying'),
      quoteUnderlyingRef: ref('Underlying', 'quotedInstruments', '计价标的资产原语', 'InstrumentQuoteUnderlying'),
      componentInstrumentRefs: refs('Instrument', 'compositeParents', '合成资产或结构化组合的成分子合约腿（递归组合）', 'InstrumentComponent'),
      parityPeerRefs: refs('Instrument', 'parityCounterparts', '无套利平价或跨平台同命题等价合约关联', 'InstrumentParity'),
      productKind: field('合约产品类型', oneOf(
        'spot', 'perpetual', 'future', 'option', 'event_contract', 'prediction_outcome', 'synthetic_composite', 'tokenized_security', 'other',
      ), true),
      payoffShape: field('收益曲线与结算机制形态', oneOf('linear', 'convex_option', 'binary_event', 'synthetic_basket', 'clmm_range')),
      syntheticFormula: field('合成资产权重与复制公式说明（如 +1 ETH/USDT 现货 -1 ETH/USDT 永续）', text),
      derivativeSpec: structField('衍生品与期权条款（乘数、行权价、看涨/看跌、资金费周期、到期日）', 'DerivativeSpec'),
      predictionSpec: structField('预测市场裁决预言机、条款摘要与跨平台条款基差风险', 'PredictionSpec'),
      status: field('品种全局状态', oneOf('trading', 'halted', 'delisted', 'settled', 'unknown'), true),
      listedMarketCount: derivedField(
        '全网挂牌交易该标准品种的具体市场/流动性池数量（1 对 N 跨所收敛）',
        count,
        { op: 'linked', path: [{ link: 'markets' }], aggregate: 'count' },
      ),
    }),

    entity('ExecutionVenue', '交易场所与接口能力', '统一的中心化交易所、链上 DEX 协议部署或预测市场平台，内聚编译 Rust 执行包所需的物理接口能力与链终局参数', {
      id: 'venueId',
      bitemporal: true,
      venueCode: sharedField('venueCode', true),
      kind: field('场所大类', oneOf('exchange', 'broker', 'chain', 'prediction_clob'), true),
      exchangeModel: field('撮合与运营模式', oneOf('cex', 'dex', 'hybrid'), true),
      timeRegime: field('时间体制（连续毫秒订单簿 vs 离散区块 Slot）', oneOf('continuous_clob', 'discrete_block', 'hybrid')),
      capabilities: structField('物理下单/改单/批量/原子Bundle/CTF铸造接口能力矩阵', 'VenueCapabilitySpec'),
      networkFamily: field('公链虚拟机体系（链上场所适用）', oneOf('evm', 'solana', 'move', 'other')),
      chainId: valueField('执行公链 ID（如 eip155:56）', 'ChainId'),
      settlementChainId: valueField('结算公链 ID', 'ChainId'),
      protocolId: valueField('链上协议部署标识（如 pancakeswap_v3、uniswap_v3）', 'EntityKey'),
      slotDurationMs: field('区块出块周期毫秒数（如 BSC 为 750ms）', count),
      finalityBlocks: field('安全终局确认区块数', count),
      settlementModel: field('交割结算模型', oneOf('internal_ledger', 'on_chain', 'clearing', 'hybrid')),
      custodyModel: field('资产托管方式', oneOf('custodial', 'self_custody', 'smart_contract', 'hybrid')),
      rulesVersion: field('接口规则摘要版本', text),
      status: field('场所运行状态', oneOf('active', 'restricted', 'closed', 'unknown'), true),
      interfaces: {
        ExecutionSurface: {
          properties: { timeRegime: 'timeRegime', status: 'status' },
          links: {},
          actions: {},
        },
      },
    }),

    entity('VenueApiSurface', '场所接口依赖面', '交易场所暴露且被 Monday 适配器或采集器依赖的外部 REST/WS/SDK/公告契约面（常驻实体，用于追踪协议漂移与受影响模块映射）', {
      id: 'surfaceId',
      bitemporal: true,
      venueRef: reqRef('ExecutionVenue', 'apiSurfaces', '所属交易场所', 'VenueApiSurfaceVenue'),
      surfaceKey: valueField('场所内标准接口面标识（如 predictions-changelog、data-api-v2-openapi、spot-api-changelog、v5-api-changelog）', 'EntityKey', true),
      sourceKind: field('权威监控源类型', oneOf(
        'changelog_md', 'openapi_json', 'asyncapi_json', 'announcement_api', 'github_releases', 'github_changelog',
      ), true),
      sourceUrl: field('权威公开文档、规范或公告接口地址', text, true),
      contractVersion: field('当前已适配协议或 SDK 版本标识', shortText),
      consumerCrates: field('依赖该接口面的 Monday Rust Crate 列表', list(shortText)),
      consumerServices: field('依赖该接口面的前线采集或执行服务列表', list(shortText)),
      driftStatus: field('接口契约漂移与探活状态', oneOf(
        'current', 'notice_detected', 'breaking_pending', 'schema_drifted', 'probe_failed', 'unknown',
      ), true),
      lastObservedDigest: sharedField('evidenceDigest', true),
      lastCheckedAt: sharedField('knownAt', true),
      sourceSystem: sharedField('sourceSystem', true),
      noticeCount: derivedField(
        '挂载在该接口依赖面上的变更与公告数量',
        count,
        { op: 'linked', path: [{ link: 'changeNotices' }], aggregate: 'count' },
      ),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'lastObservedDigest',
            sourceSystem: 'sourceSystem',
            knownAt: 'lastCheckedAt',
          },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('VenueApiChangeNotice', '场所接口变更与公告', '从官方公告 API、变更日志、OpenAPI/AsyncAPI 规范或 SDK Release 采集的不可伪造外部变更事实（触发运维复核工单与下游作战令阻断）', {
      id: 'noticeId',
      venueRef: reqRef('ExecutionVenue', 'apiChangeNotices', '发布变更公告的交易场所', 'VenueApiChangeNoticeVenue'),
      surfaceRef: reqRef('VenueApiSurface', 'changeNotices', '受影响的场所外部接口依赖面', 'VenueApiChangeNoticeSurface'),
      externalNoticeId: valueField('上游公告或变更条目的稳定外部标识', 'EntityKey', true),
      noticeKind: field('变更与公告类别', oneOf(
        'api_breaking', 'api_update', 'schema_drift', 'sdk_release', 'delisting', 'maintenance_upgrade',
      ), true),
      severity: field('对 Monday 接口兼容性的破坏等级', oneOf(
        'info', 'minor', 'breaking_upcoming', 'breaking_live',
      ), true),
      mitigationStatus: field('工程与运维适配闭环处置状态', oneOf(
        'open', 'acknowledged', 'action_required', 'mitigated', 'not_applicable', 'verified',
      ), true),
      publishedAt: sharedField('eventAt', true),
      detectedAt: sharedField('knownAt', true),
      effectiveAt: valueField('公告声明的强制切换、下线或生效 UTC 时间（若已披露）', 'UtcTimestamp'),
      sourceUrl: field('官方公告、变更日志或规范原始链接', text, true),
      evidenceDigest: sharedField('evidenceDigest', true),
      sourceSystem: sharedField('sourceSystem', true),
      summary: field('变更摘要与受影响接口字段说明', text, true),
      affectedCrates: field('按依赖面与关键词命中的受影响 Rust Crate 列表', list(shortText)),
      affectedServices: field('按依赖面与关键词命中的受影响采集或执行服务列表', list(shortText)),
      remediationRef: field('完成适配或验证的 PR / Commit / 工单引用', shortText),
      triageNotes: field('工程与运维分诊核查说明', text),
      interfaces: {
        PointInTimeObservation: {
          properties: {
            eventAt: 'publishedAt',
            knownAt: 'detectedAt',
            evidenceDigest: 'evidenceDigest',
            sourceSystem: 'sourceSystem',
          },
          links: {},
          actions: {},
        },
        RiskBearing: { properties: { riskState: 'mitigationStatus' }, links: {}, actions: {} },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('Market', '具体市场与流动性池', '某标准品种在某交易场所上的具体挂牌盘口、CLMM 流动性池或事件订单簿（多对一收敛回同一个标准 Instrument）', {
      id: 'marketId',
      bitemporal: true,
      venueRef: reqRef('ExecutionVenue', 'markets', '所属交易场所', 'MarketVenue'),
      instrumentRef: reqRef('Instrument', 'markets', '对应的去场所化标准合约品种', 'MarketInstrument'),
      baseUnitRef: ref('SettlementUnit', 'baseMarkets', '基础资产实际结算载体', 'MarketBaseSettlementUnit'),
      quoteUnitRef: ref('SettlementUnit', 'quoteMarkets', '计价资产实际结算载体', 'MarketQuoteSettlementUnit'),
      venueSymbol: field('场所原生交易对代号（如 ETHUSDT、ETH-USDT-SWAP、WBNB/USDT-100ppm）', text),
      marketMechanism: field('交易与定价微观机制', oneOf('order_book', 'clmm', 'cpmm', 'amm', 'ctf_clob', 'hybrid', 'rfq', 'other')),
      timeRegime: field('市场时间体制', oneOf('continuous_clob', 'discrete_block', 'hybrid')),
      poolId: valueField('链上流动性池合约地址或条件盘口 ID', 'EntityKey'),
      feePpm: field('池子费率或基础吃单费率（百万分比 ppm，100 ppm = 1 bp）', { ...count, maximum: 1_000_000 }),
      precisionSpec: structField('精确 Tick/Lot 步长、最小名义额与预测价格上下界', 'MarketPrecisionSpec'),
      status: field('市场可交易状态', oneOf('trading', 'halted', 'delisted', 'unknown')),
      priceSeriesRef: timeSeriesRef('绑定 Foundry 原生高分辨率中间价/成交价时序曲线'),
      fundingSeriesRef: timeSeriesRef('绑定 Foundry 原生小时化资金费率时序曲线（bps/h，跨 1h/2h/4h/8h 交易所统一换算）'),
      spreadBpsSeries: inlineTimeSeries('近期盘口或池子有效点差采样时序（bps）'),
      spreadBpsAvg5: derivedField(
        '引擎原生计算的 5 窗口滚动平均点差（bps）',
        timeSeriesJsonSchema,
        { op: 'timeseries', property: 'spreadBpsSeries', aggregate: 'avg', window: { size: 5, step: 1 } },
      ),
      interfaces: {
        ExecutionSurface: {
          properties: { timeRegime: 'timeRegime', status: 'status' },
          links: {},
          actions: {},
        },
      },
    }),

    entity('MarketRegime', '市场体制与截面定价面', '大脑对各市场的实时物理体制诊断（趋势/均值回归/高频毒流/链拥堵/临近裁决）及多维定价面锚点，用于动态调度前线作战令', {
      id: 'regimeId',
      marketRef: reqRef('Market', 'regimes', '被诊断的具体市场或流动性池', 'MarketRegimeMarket'),
      eventAt: sharedField('eventAt', true),
      knownAt: sharedField('knownAt', true),
      evidenceDigest: sharedField('evidenceDigest', true),
      sourceSystem: sharedField('sourceSystem', true),
      regimeState: field('当前市场物理体制分类', oneOf(
        'normal', 'trending', 'mean_reverting', 'toxic_flow_spike', 'chain_congested', 'pre_resolution_jump', 'illiquid',
      ), true),
      midPrice: valueField('截面精确中间价或池子现价', 'DecimalString'),
      bidPrice: valueField('买一价', 'DecimalString'),
      askPrice: valueField('卖一价', 'DecimalString'),
      spreadBps: valueField('当期盘口点差（bps）', 'BasisPoints'),
      fundingRateBpsPerHour: valueField('统一小时化永续资金费率（bps/h = 单期费率 / 真实结算周期小时数）', 'BasisPoints'),
      fundingIntervalHours: field('该合约当前实时资金费结算周期（小时，如 1/2/4/8）', { type: 'number', exclusiveMinimum: 0, maximum: 24 }),
      fundingAprPct: valueField('按当前小时化资金费率换算的年化费率（%）', 'Percentage'),
      nextFundingAt: valueField('下一次资金费率结算 UTC 精确时刻', 'UtcTimestamp'),
      pricingSurface: structField('衍生品波动率曲面、多周期资金费率、基差、流动性、链上 Gas、CLMM 与事件概率和', 'PricingSurfaceSpec'),
      nativeEventId: field('原始区块哈希或撮合序列定位符', text),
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
