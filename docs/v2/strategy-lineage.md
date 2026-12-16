# MondayV2 策略证据查询

用同一条只读查询核对正在运行的定义、仓库候选定义和当前身份可见的策略版本。
查询使用 Foundry 的原生对象和 Model Registry 服务。它不会创建对象、训练模型、启动试验或批准部署。

## 读取授权范围内的证据

在仓库根目录配置统一 Foundry 端点和已获授权的令牌文件。查询固定使用 monday 组织的 MondayV2。

```sh
FOUNDRY_URL="$endpoint" FOUNDRY_TOKEN_FILE="$operator_token_file" \
  node scripts/strategy-lineage.mjs
```

输出包含内部研究、模型身份和绩效摘要。请仅保存在受控目录。输入身份需要读取完整定义、
[研究与试验涉及的对象](../../solution-v2/integrations/research-path.mjs)、Strategy、DatasetVersion 和模型登记服务。
不授予新权限。接口拒绝访问、分页身份冲突或定义摘要在读取期间变化都会中止查询。
查询前后还会核对统一端点的 `/health?strict=1`。
`runtime` 单列活动发布、运行时和绑定状态。即使定义相同，运行时切换也会中止查询。
多次读取没有数据库快照隔离。不存在可见匹配项时，不能推断原始证据已丢失。

## 可选的模型字节核验

在命令后加 `--local-files "$evidence_map"`。文件是由操作者维护的私有 JSON 对象。
每个键是策略登记的完整小写 SHA-256。值包含 `kind` 和本地 `path`，建议使用规范绝对路径。

- `file` 逐字节计算单个文件的摘要。归档文件保持原样。
- `manifest` 先比对清单的摘要，再校验其中 `study_id` 和 `files`。
  每个同目录成员都有文件名、`sha256` 和 `size_bytes`。
- 未提供文件时显示 `unchecked`。登记服务返回的 URI 不会被用来打开文件。
  字节一致只能证明文件身份，不能证明某个运行进程实际加载了它。

## 解释输出

1. `definitions` 分别给出实际定义与候选定义的版本、引擎摘要、对象、关系、函数、动作、接口、来源和 Agent 声明。
   声明差异不能证明具体用户已有权限。部署前还要核对角色、标记、历史引用、实现包和回滚条件。
2. `model.registry` 用模型摘要查找可见制品，核对组织、Ontology、训练任务标识、模型名和版本。
   只有成功的训练和唯一的 DatasetVersion 哈希匹配才返回 `matched`。这不证明训练数据的逐行使用情况。
3. `planDatasets` 单独显示研究计划声明的数据。`studyContext` 标记清单或训练元数据中的研究是否可见、是否与当前证据路径相连。
   `sharedProposalWith` 列出引用同一提案的其他版本。研究假设、共享提案、训练证据和试验批准分别核对。
4. 沿 `research.trials` 核对试验环境、时间、来源、成本及每条绩效观察。查看 `windowIssues` 核对超出试验时间的记录和同源同窗的多条摘要。相交或累计窗口禁止直接相加。
   `validations` 是策略版本上的验证记录，试验须有明确引用才可归到对应验证。查看 `gaps` 核对缺失或类型错误。
   查询不从自由文本计算验收结论，`not_evaluated` 不表示通过。封存报告只提供追溯元数据。
5. `coverage` 按可见记录计算五条引用路径的分子、分母与缺口。它检查引用键，
   不对存储中的物理 Link 或历史记录完整性作出保证。

## 核对 Shadow 重启和并行策略臂

同一次 Shadow 试验可以同时比较多个策略臂。进程重启会改变采样起点，累计账本可能跨越多次启动。
同一时刻的不同策略臂应分别核对。查询不合计这些结果，也不从观测顺序选择最终收益。

原始 `TrialDeployment` 和 `PerformanceObservation` 保持不变。追加的 `TrialReport` 使用
`src:trial-report:r25-arm-v1:` 加摘要作为标识，`summary` 保存紧凑 JSON，格式为
`monday.shadow_arm_reconciliation.v1`。普通文字复盘不用于划分策略臂。

- 查询核对报告摘要、试验、版本、模型摘要和共同证据摘要。每条可见观测必须恰好归入一个策略臂。
  核对观测内容摘要、标题中的完整臂名、进程起点、采样结束时间和已平仓数量。
- `shadowReconciliation.status = matched` 时，`arms` 按臂列出观测 ID、运行 ID 和账本摘要。
  `ledgerStart` 是这组观测中最早核实的进程起点。它无法证明连续运行或试验已获批准。
  `originalWindowIssues` 保留按原试验窗口检查的所有疑点。`windowIssues` 仍会报告同一策略臂的同窗冲突和超出试验终点的观测。
- 缺项、重复认领或摘要不符时，`unresolved` 保留原窗口检查结果。检查仅覆盖当前身份可见的观测。
  查询无法凭摘要独立重放交易账本。版本上的模型摘要不能证明每个策略臂实际运行了该模型，`modelUse` 保持 `unverified`。
  当前只核对同一批冻结的历史样本。新增观测后覆盖不全会返回 unresolved，保留旧报告。
