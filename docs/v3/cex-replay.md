# MondayV3 合约离线回测

一个 `Study` 对应一份不可替换的请求和一份终态回执。研究员通过
`ResearchAgent` 发现两个 Action 和一个只读 Function。Ontology 只校验并登记证据。
离线工作进程单独运行已固定摘要的 Rust 二进制程序，负责验证行情文件和程序原始字节。
本体不接收可执行路径、命令、URL 或原始行情。

## 操作顺序

1. 用 `CreateStudy` 建立课题。选择 Bybit 线性合约的 `monday.bybit_l2_ofp.v1`，
   或 Binance USD-M 的 `monday.binance_usdm_l2.v1`。后者不能沿用 OI 数据边界。
2. 核实该家族已有完整且有效的 `RegisterProtectedWindowBoundary` 投影。
   用 `RegisterValidationSplit` 登记与课题同一段 UTC 时间的冻结 `train` 或 `inner_dev` 切分。
   只使用无标记的 PUBLIC 或 INTERNAL 数据。把行情文件 SHA-256 存入 `evidenceDigest`。
3. 在 `Proposed` 或 `Planning` 阶段提交 `RequestCexReplay({study, requestJson, engineSha256})`。
   `study` 为 `{type:"Study",id:studyId}`。登记后，修改参数需要新课题。
4. 按原有 `AdvanceStudyState` 流程进入 `AwaitingPlanApproval`。
   由独立授权主体批准进入 `Executing`。不能由课题负责人或登记请求的认证主体自批。
5. 工作进程调用 `InspectCexReplay({studyId})`。只有 `ready` 可以执行。
   `none` 表示无请求，`pending` 等待审批，`blocked` 表示当前不可用。
   检查时重新核对切分修订号、行情摘要、课题与切分时间、污染窗口和至少八小时隔离期。
   获批后新增的未关闭 P0 或 `hard_blocked` 评审会阻止领取和登记。
6. 用 `RecordCexReplayResult({study, requestSha256, engineSha256, receiptJson})` 登记结果。
   只在 `Executing` 时接受回执。重新读取并核对回执原文和 `receiptSha256`。
   终态 `completed` 和 `failed` 都禁止再次执行。相同阶段的原文重试不增加课题修订号。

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
  --study-id "$STUDY_ID" --engine "$ABSOLUTE_ENGINE_PATH" --engine-sha256 "$ENGINE_SHA256" \
  --tape "$TAPE_PATH" --evidence-dir "$EVIDENCE_DIR" \
  --foundry-url "$FOUNDRY_URL" --token-file "$FOUNDRY_TOKEN_FILE"
```

工作进程核对摘要后再次检查审批。它只给子进程传入请求和行情文件。
在 `$EVIDENCE_DIR/<requestSha256>/` 保留 `request.json`、成功时的 `host-receipt.json` 和 `result.json`。
对原始回执计算 SHA-256 时保留末尾换行。工作进程重试会比对本地文件、原始回执投影和远端记录。
只有三方核对成功且状态为 `completed` 时，命令才以 0 退出。目录残缺时先查明中断原因，保留已有证据。
授权研究主体也能直接登记技术声明。单独的远端状态无法证明程序确实执行过。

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
不推进课题状态，不触发策略晋升或交易。只读检查不会锁定任务，同一课题应由单个受控工作进程消费。

## 在登记回执前预演

给上面的工作进程命令加上 `--dry-run`。仍须使用同一审批、程序摘要、行情摘要和证据目录。
工作进程在执行前后复核授权。它运行完整的本地模拟，返回 `status: preview` 和 `preview.state`。
它不会调用登记 Action。预演结束时清理临时文件和本次创建的空目录。
终态仍需核对原始证据，禁止重跑。已占用的请求目录会阻止预演，包括上次中断留下的目录。
预演消耗计算资源。只有获准再次计算时才可正式执行。
