# 关系

## 交易系统（0.2.0，从 Bybit 开始）

```mermaid
flowchart LR
  AssetClass -->|system| TradingSystem
  Venue -->|assetClasses| AssetClass
  Instrument -->|venue| Venue
  Instrument -->|assetClass| AssetClass
  TradingAccount -->|venue| Venue
  Position -->|account| TradingAccount
  Position -->|instrument| Instrument
  Position -->|run| StrategyRun
  StrategyRun -->|strategy| Strategy
  StrategyRun -->|host| Host
  StrategyRun -->|account| TradingAccount
  TableReading -->|system| TradingSystem
```

每条箭头都是一个键：左边那一行用一列写出右边那一行的编号。改了键，关系就跟着变；没有键，就没有关系。
停掉的运行保留记录，退出关系，也不再说明主机现在在跑什么。

| 对象 | 事实源 | 写入方 | 读取方 |
| --- | --- | --- | --- |
| TradingSystem、AssetClass、Venue | 你 | trading-reader，装 `.local/trading` 里的表 | `trading`、工作台 |
| Instrument | 交易所的公开品种接口 | 同上 | 同上 |
| Strategy | Monday 仓库里的策略代码 | 同上 | 同上 |
| Host | 云厂商；心跳来自主机自己 | 同上 | 同上 |
| TradingAccount、Position | 交易所的账户接口 | 同上 | 同上 |
| StrategyRun | 主机上跑着的程序 | 同上 | 同上 |
| TableReading | 这里 | trading-reader，装表之前声明，装完才算读过 | 装表的守卫、`TradingSafety` |

`TradingSafety` 从这些表算出总和与安全。真钱和测试钱分开加。

| 说法 | 意思 | 结论 |
| --- | --- | --- |
| unexplained | 部位说不出来自哪个运行，或不知道是哪个账户的 | 不安全 |
| unattended | 部位的运行没心跳、停了，或主机断线 | 不安全 |
| misplaced | 只准模拟的运行有真仓，或部位不在它该用的账户里 | 不安全 |
| unread、oldTable | 账户最近读不到；账户、主机、运行、部位的表太久没读。总和只能算“至少” | 不安全 |
| changed | 一张表的行数，和最后一次读到的对不上 | 不安全 |
| idle、late | 运行没在跑但没有部位；心跳迟到 | 要留意 |
| noAccount、noRun、unseen | 交易所没登记真钱账户；主机开着但不知道在跑什么；主机不知道是死是活 | 要留意 |
| moving、noEquity | 读了三次都刚好在装表；账户的权益没读到 | 要留意 |
| dangling | 指到没登记的东西 | 要留意 |

事实不会因为指到没登记的东西就被拒绝，它照样计入总和。写坏的行会让整份不装；比账上更早的、来自未来的都不装。
两次装表重叠时，后来的算数，先来的停下；先来的已经送出去的一批仍可能落账，`changed` 会说出来，下一次装表就改正。

没读到的权益不算 0：一个都没读到就是“不知道”，读到一部分就是“已知的”。

一个真钱账户都没登记时，结论是“不知道”，不会是“安全”。15 秒算迟到、60 秒算没心跳、30 秒没读到算读不到，都是暂定值。

## 研究（0.1.0）

```mermaid
flowchart LR
  Market -->|months| MarketMonth
  Dataset -->|market| Market
  Study -->|datasets| Dataset
  Study -->|hypotheses| Hypothesis
  Study -->|evidence| Evidence
  Study -->|buildsOn / supersedes| Study
  Exposure -->|study| Study
  Exposure -->|months| MarketMonth
  HoldoutClaim -->|study| Study
  HoldoutClaim -->|months| MarketMonth
  HoldoutClaim -->|scoredBy| Exposure
  HoldoutClaim -->|contradictedBy| Exposure
  Finding -->|exposure| Exposure
  Finding -->|hypothesis| Hypothesis
  Finding -->|costModel| CostModel
```

```mermaid
stateDiagram-v2
  direction LR
  [*] --> accepted: 声明未动过，占住每一天
  accepted --> scored: 自己把每一天打完分
  accepted --> withdrawn: 没看就放弃
  accepted --> broken: 打完分之前被看过
  accepted --> disputed: 发现声明之前就被看过
  scored --> broken: 发现声明之后、打分之前被看过
  scored --> disputed: 发现声明之前就被看过
  [*] --> disputed: 补登已发表但不成立的声明
```

不管是谁看的，自己看的也算。失效的声明会放开它还占着的日子。

| 对象 | 事实源 | 写入方 | 读取方 |
| --- | --- | --- | --- |
| Market、Hypothesis、CostModel | 这里 | operator、study-runner | 研究者、工作台 |
| MarketMonth | 这里 | 引擎，随 Exposure 和 HoldoutClaim 一起提交 | 每次声明和查看前的守卫 |
| Study、Exposure、HoldoutClaim、Finding | 这里 | study-runner 提前声明；operator 补登 | `window`、`tried`、工作台 |
| Dataset、Evidence | Monday 仓库和研究缓存，按 SHA-256 引用 | 同上 | 复核者 |

## 待收录

每一行补齐写入方和读取方之后才进定义。

| 领域 | 对象 | 唯一事实源 | 还缺什么 |
| --- | --- | --- | --- |
| 研究账本 | Campaign、Candidate、EvaluationRecord、PromotionRecord、ApprovalGrant、DeploymentEnvelope | Monday 的 DuckDB 账本 | Rust 侧导出 Parquet，只读投影 |
| 采集 | CollectionStream、RawSegment、DataCompletenessReport | OSS 归档和完整性检查的输出 | 推送通道，以及一个读它的告警 |
| 发布 | ServiceUnit、ReleaseUnit、GateVerdict、RolloutTransition | 每次 cutover 的回执 | 采集监控现在暂停，恢复后再接 |
| 市场 | Market 属于哪个 Venue | 这里 | 研究和交易第一次要一起问的时候 |
| 交易所 | 品种的精度和费率 | 交易所接口 | 必须带生效时间，否则会用今天的费率算过去 |
| 交易系统 | 出入金、订单、成交、密钥、限额、告警、策略版本 | 交易所账户接口、主机、你 | 先让 Bybit 的账户、运行和部位读得到 |
| 运行时 | SentinelAlert、AttributionEvent | hft-live 的本地签名日志 | 运行时还没有上线 |
