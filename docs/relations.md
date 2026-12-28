# 关系

## 已收录（0.1.0）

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
| HistoricalDataSource（MondayV3 Research 域） | 上游官方历史数据索引（如 `data.alphapilot.tech/index.json` SHA-256、`DATA_KNOWN_ISSUES.zh-CN.md`、`DATA_CHANGELOG.md`）与受控按需回补分区 SHA-256 血缘凭证 | `operator`（目录登记 `RegisterHistoricalDataSource` 单一写入方）；`research-agent`、`operator`（回补血缘 `RecordHistoricalBackfillReceipt`） | `research-agent`、`independent-evaluator`、`operator`（`QueryHistoricalDataSources`） |
| ResearcherVersion（MondayV3 Research 域，bitemporal） | 受治理的研究策略版本与双时态状态历史（由 Foundry 引擎原生 `edit_history` 维护，无内嵌历史数组，`parentVersionRef` 为标量 `history` 键零反向扇出） | `independent-evaluator`、`operator`（`RegisterResearcherVersion`、`RecordImprovementDecision`） | `research-agent`、`independent-evaluator`、`operator`（`ResolveActiveResearcherVersion`、`QueryResearcherImprovementStatus`） |
| ResearchTrajectory（MondayV3 Research 域） | 冻结等预算下的单种子研究执行轨迹（预算上限、漏斗守恒、`pre_all_costs` 成本账本与标签覆盖窗口） | `research-agent`、`operator`（`RecordResearchTrajectory`） | `research-agent`、`independent-evaluator`、`operator`（`QueryResearcherImprovementStatus`） |
| ResearchEfficiency（MondayV3 Research 域） | 由引用轨迹确定性重算聚合的独立研究效率评估成绩单 | `independent-evaluator`、`operator`（`RecordResearchEfficiency`） | `research-agent`、`independent-evaluator`、`operator`（`QueryResearcherImprovementStatus`） |
| ImprovementDecision（MondayV3 Research 域） | 独立四眼研究策略采纳/拒绝/回滚裁定与零重叠反未来知识审计证明 | `independent-evaluator`、`operator`（`RecordImprovementDecision`） | `research-agent`、`independent-evaluator`、`operator`（`QueryResearcherImprovementStatus`） |

## 待收录

每一行补齐写入方和读取方之后才进定义。

| 领域 | 对象 | 唯一事实源 | 还缺什么 |
| --- | --- | --- | --- |
| 研究账本 | Campaign、Candidate、EvaluationRecord、PromotionRecord、ApprovalGrant、DeploymentEnvelope | Monday 的 DuckDB 账本 | Rust 侧导出 Parquet，只读投影 |
| 采集 | CollectionStream、RawSegment、DataCompletenessReport | OSS 归档和完整性检查的输出 | 推送通道，以及一个读它的告警 |
| 主机与发布 | CloudHost、ServiceUnit、ReleaseUnit、GateVerdict、RolloutTransition | 云厂商与每次 cutover 的回执 | 采集监控现在暂停，恢复后再接 |
| 交易所 | InstrumentSpec、FeeSchedule | 交易所接口 | 必须带生效时间，否则会用今天的费率算过去 |
| 运行时 | RuntimeInstance、TradingAccount、PositionState、SentinelAlert、AttributionEvent | hft-live 的本地签名日志 | 运行时还没有上线 |

## 研究实验的归属

`ResearchRunStudy` 将每个 `ResearchRun` 固定到一个 `Study`。每个课题最多拥有经预算批准的 32 项实验。
实验原始依据为已冻结的请求和 Rust 离线回执。唯一写入路径为实验治理 Action。
研究员申请实验，独立操作员审批，受控工作进程登记结果。研究员通过 `CompareResearchRuns` 比较同一基线的单变量变化。
算力任务、重试、环境配置和日志留在 Foundry 原生资源与离线工作进程。
