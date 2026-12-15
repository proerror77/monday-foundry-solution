# MondayV2 如何描述 CEX 与 DEX 交易

先回答“在哪里、交易什么、如何成交、何时知道”，再讨论交易动机。
[Trading](../../solution-v2/ontology/trading/index.mjs) 记录交易事实。
[Strategy](../../solution-v2/ontology/strategy/index.mjs) 描述策略分类。
两个领域沿用 [基金架构](p1.md) 的身份、数据源和权限。

## 从一笔成交向上追溯

| 问题 | 读取路径 | CEX | DEX |
| --- | --- | --- | --- |
| 在哪交易 | Instrument.venueRef → ExecutionVenue | 交易所 | 某条链上的协议部署 |
| 交易什么 | Instrument | 现货对或衍生品合约 | 池、订单簿市场或衍生品合约 |
| 如何撮合 | Instrument.marketMechanism | 可为订单簿 | 可为 AMM、订单簿或混合机制 |
| 谁下单 | Order.accountRef → TradingAccount | 有凭证的账户引用 | 有凭证的钱包或合约账户引用 |
| 发生了什么 | Fill.orderRef → Order | 委托可能分多次成交 | 一笔交易可能经过多个池 |
| 如何复核 | Order、Fill 各自的 ledgerRef | 原生订单与成交记录 | 链、交易、区块与事件位置 |

先从 Fill 找 Order，再用 Order.instrumentRef 读取 Instrument。账户和标的按历史键查询，
不把所有历史订单挂在长期对象上。已有 Fill 与 Order 的关系只覆盖该订单的成交。

ExecutionVenue.kind 的 exchange 表示交易场所，exchangeModel 区分 cex 与 dex。
链本身可用 kind=chain 表示。协议在不同链上的部署使用不同 venueId。
用 chainId 和 protocolId 区分部署，再用 poolId 区分池。不要用交易对符号合并不同池。
productKind 独立于撮合机制。永续合约的成交不能当作现货资产到账。

## 如何解释成交与结算

- Order 的委托数量与限价描述请求。Fill.execution 保存实际成交数量和价格，Fill.settlement 保存实际资产收付。合约张数须按该标的规则版本解释。
- 部分成交后撤单，保留已发生的 Fill。撤单只终止剩余委托。
- 区分链上收录、执行结果和最终性。回滚执行可能支付 Gas，却没有成功的兑换。
- 重组后保留原区块证据。按查询时点检查所属区块，避免把孤块和重新收录的结果相加。
- 多跳兑换按事件位置和池区分各跳。中间资产进出相抵，路由总额与各跳不能重复入账。
- 以资产标识、整数最小单位和精度解释金额。不同链的同名代币、原生资产和包装资产分别核对。
- 按原账本的扣费范围核对 executionCosts。整笔交易的 Gas 只计一次，已含在兑换净额中的费用不再扣除。
- 缺失信息保留未知。没有成本记录不能推断零成本。事件发生时间与证据可用时间分开，回看时只使用当时已知的版本。

## 跨市场案例怎样判断

若链上兑换成功，CEX 对冲只部分成交后撤单，分别保留两张 Order 和各自的 Fill。
通过 mevLeg 的分组键查找相关订单，按实际资产流量核对敞口。
同组只说明交易间存在关联判断，不能证明原子成交、完全对冲或盈利。
若仅看到链上交易，保留对冲未知，不补造 CEX 订单。若账本之间存在差异，沿用 ReconciliationCase。

Strategy.mevFamily 描述策略类别。searcherAttribution 记录身份判断的来源、依据和可知时间。
地址、交易发送者、路由合约和实际控制者可能不同。相邻排序本身不能证明某人运行某策略。
即便交易事实可核验，跨市场关联和身份仍可能只是推断。

## 权威来源与边界

场所和标的来自场所元数据，订单与成交来自原生账本，策略来自策略登记源。
沿用 [Domain Sources](../../solution-v2/resources/domains.mjs) 的各自写入方。
Trading 读者核对成交和结算，Strategy 读者查看分类。跨域读取沿用各域权限。
新增属性可选，旧记录仍有效。本页的核对规则供读者解释事实，字段校验不替代跨记录对账。

## 2.2.0 的共同契约

| 维度 | 对象与字段 | 判断依据 |
| --- | --- | --- |
| 交易入口 | ExecutionVenue.exchangeModel、protocolId、deploymentVersion | 按部署区分，同一协议可有多个网络 |
| 托管与结算 | custodyModel、settlementModel、chainId、settlementChainId | 独立记录执行网络与结算网络。缺少证据时留空 |
| 可用操作 | ExecutionVenue.capabilityRefs → ResourceCapability | 能力登记、当前可用性和操作授权分别核对 |
| 报价与单位 | Instrument.pricingModel、assetRepresentations | 核对链、合约、精度和包装形式后才能换算 |
| 衍生品 | derivativeSpec | 区分标的、结算资产、乘数、收益结构、资金费间隔和到期日 |
| 事件合约 | predictionSpec | 按场所、事件、市场和结果定位。核对裁决来源、规则摘要、截止时间和状态 |

例如，两个 ETH 永续合约即使采用同一报价单位，也可能以不同资产结算。
两个预测市场即使标题相同，也可能在不同时间停止交易，或采用不同的裁决来源。
没有规则等价证据时，不把它们合并为同一个结果。

[公开市场接收](market-reception.md) 保留采样时点的证据，不创建基金账户的 Order 或 Fill。
RegisterExecutionVenue 登记部署，RegisterStrategy 可声明 mevFamily。
ReviewFailedMarketCoverage 匹配公开样本的失败报告。
ReviewMarketCoverage 复核报告与 DatasetVersion 的摘要，再按摘要生成一条待处理的 OperationalReview。
重复扫描复用同一记录。完整研究窗口须另行取证。
