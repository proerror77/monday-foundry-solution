# 关系

## 已收录（0.2.0）

### 研究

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

### 云和主机

```mermaid
flowchart LR
  Host -->|account| CloudAccount
  OpenPort -->|account| CloudAccount
  Storage -->|account| CloudAccount
  OpenPort -->|hosts| Host
  Storage -->|hosts| Host
```

```mermaid
stateDiagram-v2
  direction LR
  [*] --> 存在: 云上列出来了
  存在 --> missing: 不再列出，没有人的删除记录
  存在 --> deleted: 不再列出，审计里有人删了它
  missing --> deleted: 后来找到删除记录
  missing --> 存在: 又列出来了
  [*] --> deleted: 两次读取之间建了又删，只有审计知道
  [*] --> missing: 同上，但没有删除记录
```

“存在”有三种：`running`、`stopped`、`changing`。`missing` 和 `deleted` 的主机保留记录，退出关系。

| 对象 | 事实源 | 写入方 | 读取方 |
| --- | --- | --- | --- |
| CloudAccount、Host、OpenPort、Storage | 云厂商的列表接口 | `cloud-reader`，一次读取一个动作 | `hosts`、工作台 |
| Host 的创建人、删除人和时间 | 云厂商的操作审计 | 同上 | 同上 |

## 待收录

每一行补齐写入方和读取方之后才进定义。

| 领域 | 对象 | 唯一事实源 | 还缺什么 |
| --- | --- | --- | --- |
| 研究账本 | Campaign、Candidate、EvaluationRecord、PromotionRecord、ApprovalGrant、DeploymentEnvelope | Monday 的 DuckDB 账本 | Rust 侧导出 Parquet，只读投影 |
| 采集 | CollectionStream、RawSegment、DataCompletenessReport | OSS 归档和完整性检查的输出 | 推送通道，以及一个读它的告警 |
| 主机上的程序 | Program | 主机本身 | 读取主机的许可 |
| 发布 | ReleaseUnit、GateVerdict、RolloutTransition | 每次 cutover 的回执 | 采集监控现在暂停，恢复后再接 |
| 研究用的临时主机 | 哪次研究用了哪台 Host | 研究运行的记录 | 研究场景 |
| 交易所 | InstrumentSpec、FeeSchedule | 交易所接口 | 必须带生效时间，否则会用今天的费率算过去 |
| 运行时 | RuntimeInstance、TradingAccount、PositionState、SentinelAlert、AttributionEvent | hft-live 的本地签名日志 | 运行时还没有上线 |
