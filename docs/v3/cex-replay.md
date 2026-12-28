# MondayV3 合约离线回测

`Study` 定义假设、验收条件和预算。`ResearchRun` 表示该课题下有独立身份和审批的一次参数实验。
每次实验最多登记一份终态回执。重试共享实验身份，计算任务、重试队列与日志由平台管理。
`ResearchAgent` 通过 `Study.researchRuns` 导航，或用 `CompareResearchRuns` 比较实验。
`FactorFactoryRun` 仍然负责因子批量筛选和累计检验次数。
离线工作进程单独运行已固定摘要的 Rust 二进制程序，负责验证行情文件和程序原始字节。
本体不接收可执行路径、命令、URL 或原始行情。

## 历史回测操作顺序

前向复验需在观察前冻结两期方案。请先按[前向复验](research-replication.md#前向复验)的顺序操作。

1. 用 `CreateStudy` 建立课题。选择 Bybit 线性合约的 `monday.bybit_l2_ofp.v1`，
   或 Binance USD-M 的 `monday.binance_usdm_l2.v1`。后者不能沿用 OI 数据边界。
2. 核实该家族已有完整且有效的 `RegisterProtectedWindowBoundary` 投影。
   用 `RegisterValidationSplit` 登记与课题同一段 UTC 时间的冻结 `train` 或 `inner_dev` 切分。
   只使用无标记的 PUBLIC 或 INTERNAL 数据。把行情文件 SHA-256 存入 `evidenceDigest`。
3. 用 `UpdateStudyPlan` 声明可证伪假设、验收标准和 `budgetCapJson.maxTrials`。次数上限为 1 至 32 的整数。
   通过 `AdvanceStudyState` 进入 `AwaitingPlanApproval`，由独立审批人批准进入 `Executing`。
4. 由研究员提交 `RequestCexReplay({study, arm, variable, requestJson, engineSha256})`。
   `study` 为 `{type:"Study", id:studyId}`。返回 `run` 为 `{type:"ResearchRun", id:"gov:run:" + requestSha256}`。
   首次提交 `variable=baseline`，`arm` 取 `unguided_control` 或 `manual`。
   后续实验可选 `guided`，仅修改基线的 `latencyMs`、`intervalMs`、`threshold` 或 `formula` 之一。
   将 `variable` 设为该字段名。每次申请占一次预算，包含失败。原文重试不重复计数。
5. 独立操作员核对实验对象、所属课题及原始摘要，执行 `ApproveResearchRun({run, requestSha256, engineSha256})`。
   课题负责人和实验申请人不能批准该实验。审批互不继承。
6. 工作进程调用 `InspectCexReplay({runId})`。只有 `ready` 可以执行。
   `pending` 表示等待审批，`blocked` 表示不可用。若未完成实验的课题修订号变化，实验将停止放行。
   课题与冻结切分的 `knownAt` 必须有效，且不得晚于服务端记录的实验申请时间。审批和读回均使用该时间核查。
   领取和登记均重新核验冻结切分、行情摘要、污染窗口、至少八小时隔离期与 P0 或硬阻断评审。
7. 用 `RecordCexReplayResult({run, requestSha256, engineSha256, receiptJson})` 登记结果。
   只在 `Executing` 时接受回执。重新读取并核对回执原文和 `receiptSha256`。
   终态 `completed` 和 `failed` 都禁止再次执行。相同阶段的原文重试不增加实验修订号。
   后续申请按冻结的 `planDigest` 核对终态实验。课题状态往返或 Git、报告信息更新不会重置预算。
   执行计划、程序、切分或证据不匹配时拒绝新实验。

## 验收问题

同一课题中，延迟从 10 增加到 25 毫秒后，是否获得独立审批，模拟费用有何变化？
用 `CompareResearchRuns({studyId})` 找到基线和变更组，对照 `latencyMs`、`status` 和 `totalFeesUsd`。
沿 `runId` 复核 `requestedBy`、`approvedBy`、请求与回执摘要。失败的实验不提供费用数据。
这些数值只能支持技术诊断。独立样本效果需要独立评估证据。

## 升级约束

升级前须确认旧版 `Study.cexReplayStatus=requested` 没有未结任务。旧字段只读保留供审计。
含旧回放字段的课题不接收新实验。工作进程升级后以实验 ID 领取请求。

## 运行并核对证据

在 Monday 仓库的已审核版本构建离线示例。只使用操作员已核准的本地程序和独立核验过的程序摘要。

```sh
cargo build --manifest-path rust_hft/Cargo.toml --locked -p hft-runtime \
  --no-default-features --features deterministic-replay,strategy-formula \
  --example monday-cex-replay
```

在本仓库运行一次工作进程。凭证文件由操作员管理。请使用受信任的 HTTPS 地址或隔离测试环境的回环地址。

```sh
node research-pipeline/v3-rsi/cex-replay-worker.mjs \
  --run-id "$RUN_ID" --engine "$ABSOLUTE_ENGINE_PATH" --engine-sha256 "$ENGINE_SHA256" \
  --tape "$TAPE_PATH" --evidence-dir "$EVIDENCE_DIR" \
  --foundry-url "$FOUNDRY_URL" --token-file "$FOUNDRY_TOKEN_FILE"
```

工作进程核对摘要后再次检查审批。历史回测只给子进程传入请求和行情文件。
在 `$EVIDENCE_DIR/<requestSha256>/` 保留 `request.json`、成功时的 `host-receipt.json` 和 `result.json`。
对原始回执计算 SHA-256 时保留末尾换行。工作进程重试会比对本地文件、原始回执投影和远端记录。
只有三方核对成功且状态为 `completed` 时，命令才以 0 退出。目录残缺时先查明中断原因，保留已有证据。
授权研究主体也能直接登记技术声明。单独的远端状态无法证明程序确实执行过。

## 前向复验的独立许可

使用 `monday.cex_replay.forward_request.v1` 前，按[复验规范](research-replication.md)事前冻结方案。
首期不得早于 2027-01-02 00:00 UTC。两期结束后才可核验实际输入。所有保护窗与隔离期继续生效。
独立评估员核对四个实验的请求、程序、行情和审计证据。每个实验各有一份离线许可。
用 `VerifyForwardReplicationInputs` 登记四份许可的原始文件摘要，再由独立操作员逐项审批。

前向请求使用可读取 `/proc/self/exe` 的 Linux 离线主机，确保核对正在运行的程序。历史回测不受此限制。
构建离线程序前，受信任的构建方须通过 `MONDAY_CEX_FORWARD_PUBLIC_KEY_HEX` 固定独立签发方的 Ed25519 公钥。
编译后再核对程序摘要。未配置可信公钥的程序不能处理前向请求。运行时参数不能替换公钥。
签发私钥保留在独立签发方。不要向工作进程或本体提供私钥。

前向请求在上述命令中必须加上 `--forward-permit "$FORWARD_PERMIT_PATH"`。程序接口使用 `forwardPermit`。
历史请求禁止携带此参数。许可为最多 4096 字节的 UTF-8 JSON 对象，只含以下六个字符串字段。

| 字段 | 核对内容 |
| --- | --- |
| `schema` | `monday.cex_replay.forward_permit.v1` |
| `requestSha256` | 原始请求摘要 |
| `engineSha256` | 受信任的离线程序摘要 |
| `replicationDigest` | 已冻结的四份请求对应的复验方案摘要 |
| `auditDigest` | `InspectCexReplay.forwardAuditDigest` 所指的输入核验材料摘要 |
| `signatureHex` | Ed25519 签名，编码为 128 个小写十六进制字符 |

四个摘要各为 64 个小写十六进制字符。签名消息按表中前五项的顺序拼接字段值。
每项后附一个 LF，包括最后一项。消息使用 ASCII 字节。许可文件的 SHA-256 则覆盖全部原始字节，包括空白和签名。

工作进程按 `InspectCexReplay.forwardPermitSha256` 校验许可文件，将原文保存为证据目录下的 `forward-permit.json`。
它将只读副本作为第三个参数交给 Rust 程序。Rust 程序在读取行情前验证签名。
原始成功回执必须回显 `forwardPermitSha256`。成功和失败的 `receiptJson` 都携带该摘要。
重试须提供原许可。工作进程还会核对保留的许可副本。许可或审批不一致时停止。

## 支持范围

每次只处理一个合约的一条深度订阅。使用带交易所时间和接收时间的 Monday NDJSON 或单成员 gzip。
文件和解压后的内容各不超过 64 MiB，最多十万帧和十万个事件。五档因子要求双边始终各有五档。
使用接收时钟。按原生静默期限拒绝超过 30 秒的接收间隔或委托延迟。
技术回放没有资金费率和额外冲击成本。已实现盈亏已扣手续费。期末可有持仓，现金余额不能代替净值。
该入口尚不支持 OI、跨所信号或多品种组合。不能用它复现含这些输入的历史策略收益。

## 字节约定

请求与回执使用紧凑的可打印 ASCII JSON。对字符串原始字节计算 SHA-256，保留键顺序。
请求上限 16 KiB，回执上限 4 KiB。拒绝多余字段、重复键和非规范数字。
[校验器](../../solution-v3/handlers/cex-replay.mjs) 定义完整字段和数值范围。
[合成示例](../../solution-v3/tests/cex-replay-fixture.mjs) 展示两种回执。

`monday.cex_replay.request.v1` 使用左闭右开区间 `[fromUs,toUs)`，
单位为微秒，端点对齐毫秒。单次至多一天，结束时间不得晚于 2026-08-31 00:00 UTC。
`tapeSha256` 必须匹配切分。公式仅接受可由 Rust 快照求值器执行的有界 `FactorAst`。
价格、数量与资金使用十进制字符串。单笔名义金额上限不得超过初始模拟资金。

`monday.cex_replay.result.v1` 记录模拟账本数值、事件计数和原始回执与轨迹摘要。
失败时仅允许 `host_failed`、`timeout` 或 `invalid_receipt`，不能携带指标或错误原文。
回执只证明已登记的技术结果。它不验证策略收益，不生成 `EvaluationReport`，
不推进课题状态，不触发策略晋升或交易。只读检查不会锁定任务，同一实验应由单个受控工作进程消费。

## 在登记回执前预演

给上面的工作进程命令加上 `--dry-run`。仍须使用同一审批、程序摘要、行情摘要和证据目录。前向请求仍须提供许可。
工作进程在执行前后复核授权。它运行完整的本地模拟，返回 `status: preview` 和 `preview.state`。
它不会调用登记 Action。预演结束时清理临时文件和本次创建的空目录。
终态仍需核对原始证据，禁止重跑。已占用的请求目录会阻止预演，包括上次中断留下的目录。
预演消耗计算资源。只有获准再次计算时才可正式执行。
