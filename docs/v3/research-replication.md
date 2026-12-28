# 一条研究教训是否经得起下一时段复验

从首期实验组的 `ResearchRun.runId` 调用 `InspectResearchReplication({runId})`。
函数沿课题和实验关系返回四个实验的身份、分组、状态、采纳的教训和变化项。
它只评估这次配对中的净盈亏增量。结果不授权交易、晋升或自动调整研究预算。

## 事前冻结

1. 从 `ListEligibleResearchDirectives` 选择一条有效教训。其 scope 必须等于数据集家族。教训须在首期课题登记时已知，且记录时间不晚于首期窗口起点。
   当前回放每期最多 24 小时，结束时间不得晚于 `2026-08-31T00:00:00Z`。找不到教训记录之后的两个合规历史窗口时，不可复验。不得倒填时间。
2. 创建两个课题。首期为根课题，复验课题用 `parentStudyRef` 指向首期。两者的 `addressedDirectiveRefs` 均须包含这条教训。
3. 两期固定同一研究范式、假设轴和预算。两期均须设置 `targetMetric="paired_net_lift_usd"`、`targetThreshold=0`，合成测试也遵守此规则。
   创建课题时设置 `budgetCapJson` 为 `{"maxTrials":2,"replication":"historical"}`。测试时用 `synthetic`。创建后不可添加、删除或改换复验模式。
4. 使用等长、独立冻结的未标记 train 或 inner_dev 切分。复验窗口至少晚于首期结束 24 小时。两期使用不同的行情摘要。沿用现有保护边界。
   课题和切分的 `knownAt` 使用各自实际登记时间，均不得晚于实验申请。
5. 按[回放流程](cex-replay.md)取得课题审批。同一发起人在各课题先申请 unguided_control 基线，再申请 guided 变体。两期均只修改同一个参数，保持原值和新值一致。
6. 四个实验均为 requested 时，发起人执行 `FreezeResearchReplication({run, directiveId, replicationStudyId})`。run 是首期 guided 实验的对象引用。
7. 复核四份请求、教训和变更理由。独立操作员分别执行 `ApproveResearchRun`。冻结前禁止审批，因此预演也不能抢先计算。

四个实验共享不可替换的方案摘要。每组包含一次基线和一次变体，使用相同引擎、行情、资金、成本与订单约束。两期只允许时段、切分、行情摘要和课题身份不同。
这两个课题从研究评分与知识召回中排除。发生失败时保留原始回执，不能换一条成功记录补位。

## 读取与核验

- `adopted` 表示已冻结并且教训及方案仍通过复核。仅在计划中引用教训不够。
- `consumed` 要求四份完成回执绑定各自的参数，原始回执摘要互异，每对行情轨迹相同。
  两期不得复用带时间戳的行情轨迹或订单、成交轨迹。不同期间可以得到相同的期末账本状态。
- 未成交或期末仍持仓时返回 inconclusive。净增量等于实验组减对照组的 realizedPnlUsd。账本已扣费。
- 测试数据始终只返回诊断结果。历史数据必须由独立评估员另行核验。评估员不能兼任申请人、审批人、课题负责人或登记的教训作者。
- 评估员核实真实输入、预算、时间隔离、历史使用记录、请求和原始回执，并验证四个摘要。将独立审计材料存入不可变证据库。
- 评估员执行 `AttestResearchReplication({run, receiptDigest, auditDigest})`。receiptDigest 是查询返回的组合摘要，auditDigest 指向外部审计材料。证据不全时不得签认。

两期增量均严格为正才返回 supported。任何一期未改善则返回 refuted。两种结果均不能证明绝对盈利或全局研究能力提升。
函数检查可见切分、当前权威边界和认证主体的签认。它无法自行证明全平台从未使用过该时段，也不会读取外部审计材料或封存数据。

运行 `node --test solution-v3/tests/replication.test.mjs` 验证合成正反例。
隔离引擎测试覆盖真实角色的权限分离、事前冻结和合成结果拒绝。
