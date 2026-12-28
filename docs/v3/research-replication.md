# 一条研究教训是否经得起下一时段复验

从首期实验组的 `ResearchRun.runId` 调用 `InspectResearchReplication({runId})`。
函数沿课题和实验关系返回四个实验的身份、分组、状态、采纳的教训和变化项。
它只评估这次配对中的净盈亏增量。结果不授权交易、晋升或自动调整研究预算。

## 历史复验与合成测试

1. 从 `ListEligibleResearchDirectives` 选择一条有效教训。其 scope 必须等于数据集家族。教训须在首期课题登记时已知，且记录时间不晚于首期窗口起点。
   历史回放每期最多 24 小时，结束时间不得晚于 `2026-08-31T00:00:00Z`。找不到教训记录之后的两个合规历史窗口时，不可复验。不得倒填时间。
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

## 前向复验

使用 `3.19.0` 的 `forward` 模式，从未来两个时段收集独立证据。它沿用课题、实验和既有反馈禁令。
`monday.cex_replay.forward_request.v1` 的字段与历史请求相同，起点不得早于 `2027-01-02T00:00:00Z`。
两种请求不能混用。原历史上限和所有受保护时段保持不变。

1. 先用 `CreateLearningDirective` 登记真实教训。两个 CEX 家族均由服务端补记 `registeredBy` 和 `registeredAt`。
   保留原作者和原记录时间。两组信息均须在首期课题登记时已知。历史教训缺少服务端登记信息时不能用于前向复验。
2. 创建根课题和复验子课题，均设 `budgetCapJson` 为 `{"maxTrials":2,"replication":"forward"}`。
   沿用上述教训引用、假设轴、零门槛和等长要求。每期最多 24 小时，间隔至少 24 小时。
   两期对同家族已用时段、其他预注册时段和保护窗均保留至少 24 小时间隔。更严的保护要求仍生效。
   两个课题均经独立审批进入 `Executing`。课题和新切分均省略 `knownAt`，由服务端记录。
3. 首期开始前，由同一研究员执行 `PrecommitForwardReplication`，同时冻结两个课题。
   传入首期 `study` 引用、`replicationStudyId`、`directiveId`、`engineSha256`、`selectionDigest`、
   `controlJson`、`guidedJson`、`replicationSplitId` 和共享的 `splitRole`。
   两份参数使用首期的完整紧凑请求，唯独省略未来的 `tapeSha256`。
   两组只可改变 `latencyMs`、`intervalMs`、`threshold` 或 `formula` 中的一项。
   复验期只替换课题、时间与切分身份。两个切分编号必须不同。
   `selectionDigest` 指向已归档的确定性选样规则，包含来源、时间边界、缺口处理和行情文件生成方法。
   服务端将两课题方案、教训、参数、规则、研究员和冻结时间绑定到 `forwardDigest`。不可重选或改写。
4. 每期结束后，原发起人按选样规则生成行情，登记预定的冻结切分。两份摘要必须不同。
   只接受无标记、无隔间、PUBLIC 或 INTERNAL 的 train 或 inner_dev 数据。
   两期均结束且两份证据就绪后，原发起人按上述顺序申请四个实验，执行 `FreezeResearchReplication`。
   `replicationDigest` 同时绑定前向方案和四份实际请求。
5. 独立评估员核对选样规则、源文件、完整性、时间、历史使用记录及四份请求，单独归档输入审计证据。
   离线许可签署方独立保管密钥，按请求出具四份许可。评估员核对每份许可与请求、引擎、配对摘要和输入审计摘要的绑定。
   在首次实验审批前执行一次 `VerifyForwardReplicationInputs({run, replicationDigest, auditDigest, permits})`。
   `run` 指向首期 guided 实验，`permits` 逐项给出 `{runId, permitSha256}`，文件摘要须互异。
   评估员不得兼任课题负责人、申请人、教训作者、登记人或实验审批人。
6. 操作员逐项批准。前向 worker 必须使用原发起人的认证身份，包括提交失败和原样重试。
   `InspectCexReplay` 核验通过后才向就绪或终态实验返回 `replicationDigest`、`forwardAuditDigest` 和 `forwardPermitSha256`。
   离线主机负责验签。结果 JSON 必须回传该实验的 `forwardPermitSha256`，Action 顶层参数不变。
   审批、领取、回写和最终核验均重查两期证据、有效边界投影及四份绑定。失效后不得以旧许可放行。
7. 可由同一独立评估员复核结果。须用另一份审计材料执行下述签认，汇总回执同时绑定输入复核和四份结果。
   不可用方案、输入审计、许可、行情、请求、程序、轨迹或回执的现有摘要代替结果审计。提交和读取都检查这一点。

## 读取与核验

- `adopted` 表示已冻结并且教训及方案仍通过复核。仅在计划中引用教训不够。
- `consumed` 要求四份完成回执绑定各自的参数，原始回执摘要互异，每对行情轨迹相同。
  两期不得复用带时间戳的行情轨迹或订单、成交轨迹。不同期间可以得到相同的期末账本状态。
- 未成交或期末仍持仓时返回 inconclusive。净增量等于实验组减对照组的 realizedPnlUsd。账本已扣费。
- 合成模式始终只返回诊断结果。历史和前向数据必须由独立评估员另行核验。评估员不能兼任申请人、审批人、课题负责人或登记的教训作者。
- 评估员核实真实输入、预算、时间隔离、历史使用记录、请求和原始回执，并验证四个摘要。将独立审计材料存入不可变证据库。
- 评估员执行 `AttestResearchReplication({run, receiptDigest, auditDigest})`。receiptDigest 是查询返回的组合摘要，auditDigest 指向外部审计材料。证据不全时不得签认。

两期增量均严格为正才返回 supported。任何一期未改善则返回 refuted。两种结果均不能证明绝对盈利或全局研究能力提升。
函数检查可见切分、当前权威边界和认证主体的签认。它无法自行证明全平台从未使用过该时段，也不会读取外部审计材料或封存数据。

运行 `node --test solution-v3/tests/{replication,forward-replication}.test.mjs` 验证合成正反例。
只有单元测试使用模拟时钟。隔离引擎测试使用真实时钟，覆盖未来方案冻结、角色隔离和过早取样拒绝。
测试不构成真实行情、签名、执行或业绩证据。
