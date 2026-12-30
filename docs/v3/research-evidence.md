# 研究证据复核

研究员和 ResearchAgent 可以从单个业务编号开始复核。以下查询都使用当前调用者的权限。
它们不改写历史记录，不生成评估凭证，也不授权交易。

## 受管会话如何复盘？

[单步配置](../../research-pipeline/configs/study-review.mjs)只生成 MDN-Agents 草稿。优先复用站点已有的同范围配置。
使用站点核准的研究员连接、团队、环境、模型和 `/mcp/agent-core` 地址。不得借用巡检或管理员身份。
用 `studyReviewDrafts({ teamId, environmentId, provider, model, endpoint, server })` 检查连接回读。
`agent` 是 Agent 草稿。独立发布后，将其实际记录传给 `workflow(current)` 生成手动工作流草稿。
启用前核对实际 AgentVersion、只读角色、工具和 TaskGrant。配置不授予权限。

问题放在 `input_payload.question`。按标题定位后重读原课题，直接核查其保护边界。避免用全量索引回答单个课题的问题。
等待时保留原 WorkflowRun 和会话。由受管 Worker 消费已有的 `tool.result`，不得重建任务。
核查模型输入中的原始引用和版本，再回读原会话的最终回答。模拟模型只能验证传递过程。

## 当时的课题进展到哪一步？

用 `QueryResearchLabIndex({ asOf, includeTerminal: true })` 读取指定时刻已知的课题版本、复核记录和研究证据。
省略 `asOf` 查询当前进展。场景内不支持历史查询。历史记录仍受当前权限和保护边界约束。

只有范围明确匹配课题数据家族或研究范式的有效教训才计入 `missingActiveDirectiveIds`。
其他教训供人工核对。边界未核实时，缺项为空也不能证明没有约束。
`readyForPlanReview` 仅提示可以审阅计划。执行前还须核对当前 `InspectCexReplay({ runId })`、独立审批和主机许可。

## 下一轮有可优先验证的方向吗？

按原课题的 `datasetFamily`、`paradigm` 和证据时点调用 `RecommendNextResearchAxis`。
只有合规的训练或内部开发反馈可以计分。缺少边界（`boundary_unavailable`）时，先核实边界。
没有评分反馈（`no_scored_feedback`）或引导得分并列（`tied_scores`）时，保留诊断，暂停自动选题。
以上情况均返回空排名和空推荐。不得更换数据家族、调整种子或按名称打破平局。
预先约定的无引导对照只用于满足对照比例。任何推荐均不授权实验。

## 已核验的决策还能用于下一轮研究吗？

调用 `InspectResearchDecision({decisionId})`。

- `recordedState` 保留历史状态。`approvalRelease` 是审批时的发布摘要，缺失时省略。它不能证明事后核验使用的规则版本。
- 查询沿 `DecisionLog.observationRef` 读取观测，核对反向的 `decisionId`，再调用 `EvaluateResearchDecisionOutcome`。
- `currentVerified` 表示当前观测与评估证据通过核验。有效的负面证据可以得到 `refuted`。
- `feedbackEligible` 还要求当前时点的研究反馈白名单包含同一决策和观测。这里只判断证据资格，不表示下一轮已采纳。

`recordedAssessment` 与 `assessment` 分别给出已可见的原始结论与当前复算结论。
当二者冲突时，`assessment_conflict` 会阻止关联决策及其报告独立计分。
历史记录保持原样。知识检索和研究反馈都先校验用途与时点，再隔离冲突。

历史状态可能是 `verified`，但 Paper 盈亏无法证明研究假设。
此时两个布尔值均为假，原因是 `unlinked_paper_or_trading_pnl_rejected`。

## 这份报告支持什么用途？

调用 `InspectEvaluationReport({reportId})`。先看 `kind` 与 `declaredRole`，再核对 `feedbackEligible` 和 `reason`。

| kind | 判断依据 | 允许用于研究反馈 |
| --- | --- | --- |
| train / inner_dev | 同一课题下可读、已冻结的对应切分 | 还需通过当前时点的数据边界、成本、重述和反馈筛选 |
| validation | 同一课题的冻结验证切分 | 否。无法单凭该角色区分滚动验证与独立选择 |
| diagnostic | 已知 NBA 冲击摘要协议，无切分 | 否 |
| sealed_attestation | 公开声明含独立评估角色、策略引用和封存摘要，无切分 | 否。查询不打开封存数据，也不验证签名 |
| unclassified | 证据不可读、不完整或冲突 | 否 |

角色只反映报告声明。缺失和受限记录统一返回 `unavailable`。查询不输出指标、评估正文或盲测行。
反馈检索和研究推荐省略 `asOf` 时，使用查询开始时的系统时间。未来的核验结果不能参与当前评分或隔离报告。
做历史时点的研究检索时，使用 `ListEligibleResearchFeedback({asOf})`。

## 可执行验收

```sh
node --test --test-name-pattern='P0 Research Feedback Closed Loop|Historical verification survives|Evaluation purpose never' solution-v3/tests/handlers-and-runtime-v3.test.mjs
npm run test:e2e
```

第一步覆盖历史 Paper、无效关联、受限记录和合规的内部开发证据。
第二步在隔离引擎里以研究员身份复核 Funding R1，并检查研究员与操作员都无法通过该查询读出封存报告。
