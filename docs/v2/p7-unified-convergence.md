# V2 P7：统一 MDN Foundry `SolutionPackage` 收敛、3310/3312 下线与 RSI 治理增强

本文档定义 `MondayV2` 作为纯 `SolutionPackage` 收敛安装至统一 MDN Foundry 平台（按独立 Monday Organization 与 Ontology 命名空间执行 RLS 隔离）的迁移、校验、适配器切换、MDN-Apollo 升级与旧单机栈（`monday-foundry-local:3310`、`monday-foundry-v2:3312`）下线流程，同时说明 P7 新增的 RSI 治理门禁与只读 Aliyun 发现适配器。

---

## 1. 架构收敛原则

1. **纯 SolutionPackage，零单机运行时复制**：本仓库仅维护 Monday 的领域本体定义、纯治理逻辑（`implementation.mjs`）、最小权限策略（`roles.json`）、声明式 Automate 规则（`automate.json`）以及工作站只读适配器。统一 MDN Foundry 运行时不再依赖各仓库自带的 `vendor/mdn-foundry/*.tgz`。
2. **严格 RLS 命名空间隔离**：`MondayV2` 通过引擎原生 `install_solution_package`（MCP 工具名 `ontology_install_solution_package`）安装于独立 Organization（默认 `org:monday`）与独立 Ontology 命名空间（默认 `MondayV2`），与同实例下其他组织/本体完全隔离。
3. **本地 Compose 与 vendored `.tgz` 降级为测试夹具**：`compose.yaml`、`scripts/local.mjs`、`scripts/environment.mjs` 与 `vendor/mdn-foundry/mdn-foundry-engine-0.16.1.tgz` **仅保留为 CI/本地 E2E 测试夹具（test-harness only）**，不再承载生产或长期本地运行实例。
4. **§7.3 纯治理气隙不变**：`solution-v2/implementation.mjs` 保持零外部导入、零网络/Webhook 副作用、零写入 `Order`/`Fill`/`Position`/`Balance`/`RiskLimit`。

---

## 2. 统一安装与验证 CLI（`npm run install:unified`）

`scripts/install-unified-foundry.mjs` 读取 `solution-v2/package/` 下的 5 个构建产物（`manifest.json`、`mondayv2.package.json`、`implementation.mjs`、`roles.json`、`automate.json`），校验字节级 SHA-256，使用引擎 `packageSolution` 封装为不可变 `mdn-solution-package-v1`，并生成兼容 MDN-Apollo 发布追踪的确定性 SHA-256 清单（`format: 'mdn-apollo-solution-release-v1'`，`runtimeVendorTgzRequired: false`）。

### 2.1 离线干跑与清单校验（零远端变更）

```sh
npm run build && npm run verify:vendor && npm run build -- --check
npm run -s install:unified -- \
  --foundry-url https://foundry.example.internal \
  --org monday \
  --ontology MondayV2 \
  --dry-run \
  --out /tmp/monday-v2-release-manifest.json
```

### 2.2 首次安装与幂等重跑

```sh
export FOUNDRY_URL="https://foundry.example.internal"
export FOUNDRY_ORG="monday"
export FOUNDRY_ONTOLOGY="MondayV2"
export FOUNDRY_TOKEN_FILE="$HOME/.config/monday/foundry-operator.token"

# 1. 创建/复用 org:monday，调用 install_solution_package，幂等下发 Automate 规则并执行回读校验
npm run -s install:unified -- --out /tmp/monday-v2-installed.json

# 2. 纯只读回读核验（校验 packageDigest、solutionConfigDigest、live raw_definition 摘要、owner=org:monday 隔离与 Automate 规则）
npm run -s install:unified -- --verify-only
```

---

## 3. 备份优先的 3310 / 3312 无损迁移与 SHA-256 对账流程

> **硬性前提**：在执行任何迁移或下线动作前，**严禁删除** `~/.monday-foundry/backups/` 中的任何备份文件；操作期间严禁在未确认回读一致前修改或销毁 live `3310`/`3312` 数据卷。

### 3.1 步骤 1：对现网 3310（V1）与 3312（V2）执行强制备份

```sh
# 备份 V1 (3310)
npm run local -- backup
# 备份 V2 (3312)（若运行中）
MONDAY_PROJECT=monday-foundry-v2 MONDAY_PORT=3312 npm run local -- backup
```

核对备份输出中的 `.dump` 文件路径与 SHA-256 校验和，并保留归档。

### 3.2 步骤 2：导出 V1 账本并生成确定性 V2 迁移计划

```sh
npm run -s migrate:v1 -- export \
  --v1-project monday-foundry-local --v1-port 3310 \
  --backup \
  --out /tmp/v1-export.json

npm run -s migrate:v1 -- plan \
  --in /tmp/v1-export.json \
  --out /tmp/v1-to-v2-plan.json
```

记录输出中的 `manifestDigest` 与 `planDigest`。

### 3.3 步骤 3：在统一 MDN Foundry 安装 `MondayV2` 并导入账本

```sh
# 1. 安装 MondayV2 SolutionPackage 并校验
npm run -s install:unified -- \
  --foundry-url "$FOUNDRY_URL" --org monday --ontology MondayV2 \
  --token-file "$FOUNDRY_TOKEN_FILE" \
  --out /tmp/monday-v2-unified-receipt.json

# 2. 迁移干跑（比对目标统一 Foundry 中的差量，零写入）
npm run -s migrate:v1 -- dry-run \
  --in /tmp/v1-export.json \
  --foundry-url "$FOUNDRY_URL" --org monday --ontology MondayV2 \
  --token-file "$FOUNDRY_TOKEN_FILE"

# 3. 幂等执行迁移写入
npm run -s migrate:v1 -- apply \
  --in /tmp/v1-export.json \
  --foundry-url "$FOUNDRY_URL" --org monday --ontology MondayV2 \
  --token-file "$FOUNDRY_TOKEN_FILE"
```

### 3.4 步骤 4：SHA-256 Parity 与安全标记隔离全量校验

```sh
# 1. 校验 100% 对象计数、SHA-256 摘要、关系、Machinery StudyStateLog 与安全标记隔离
npm run -s migrate:v1 -- verify \
  --in /tmp/v1-export.json \
  --foundry-url "$FOUNDRY_URL" --org monday --ontology MondayV2 \
  --token-file "$FOUNDRY_TOKEN_FILE" \
  --research-token-file "$HOME/.config/monday/foundry-research.token" \
  --evaluator-token-file "$HOME/.config/monday/foundry-evaluator.token" \
  --check-isolation

# 2. 校验统一 Foundry 安装包回读一致
npm run -s install:unified -- --verify-only \
  --foundry-url "$FOUNDRY_URL" --org monday --ontology MondayV2 \
  --token-file "$FOUNDRY_TOKEN_FILE"

# 3. 幂等写入 2026-12-06 RSI LearningDirectives（验证重复执行 created=[]）
npm run -s seed:rsi-directives -- \
  --foundry-url "$FOUNDRY_URL" --org monday --ontology MondayV2 \
  --token-file "$FOUNDRY_TOKEN_FILE"
```

所有检查项 `ok: true` 且 `manifestDigest`、`packageDigest`、`solutionConfigDigest` 与本地构建产物 100% 一致后，方可进入适配器切换。

---

## 4. 工作站与宿主机外部适配器参数化切换

P7 已将全部外部工作站/宿主机 CLI 统一参数化，共享同一套目标环境变量与参数（同时保持对本地测试夹具 `--env-project`/`--port` 100% 向后兼容）：

| 参数 | 环境变量 | 说明 |
| --- | --- | --- |
| `--foundry-url <url>` | `FOUNDRY_URL` | 统一 MDN Foundry HTTP 基地址 |
| `--org <id>` | `FOUNDRY_ORG` | RLS 隔离组织命名空间（默认 `monday`） |
| `--ontology <id>` | `FOUNDRY_ONTOLOGY` | 目标本体命名空间（默认 `MondayV2`） |
| `--token-file <path>` | `FOUNDRY_TOKEN_FILE` | Bearer JWT 令牌文件路径（或 `FOUNDRY_TOKEN`） |
| `--inventory-url <dsn>` | `FOUNDRY_INVENTORY_DATABASE_URL` | 统一 `inventory` Postgres 的 `inventory_writer` 连接串 |
| `--inventory-secret-ref <id>` | `FOUNDRY_INVENTORY_SECRET_REF` | Foundry 侧读取只读 `inventory_reader` 的密封密钥引用 |

涉及的全部 6 个工作站 CLI：
- `npm run discover`（`scripts/discover.mjs` — GCP + Colab + Aliyun 只读发现）
- `npm run sync:domains`（`scripts/sync-domains.mjs` — 7 业务域只读同步）
- `npm run ontology:v2`（`scripts/ontology-v2.mjs` — V2 封存窗口检查/申领/暴露声明/查询）
- `npm run colab:compute`（`scripts/colab-compute.mjs` — §4.6 沙箱算力与回执上报）
- `npm run migrate:v1`（`scripts/migrate-v1.mjs` — V1→V2 导出/迁移/验证）
- `npm run seed:rsi-directives`（`scripts/seed-rsi-directives.mjs` — RSI 教训指令幂等种子）

---

## 5. MDN-Apollo 升级流（零运行时 vendored `.tgz`）

当 `MondayV2` 本体定义、治理代码（`implementation.mjs`）、权限（`roles.json`）或 Automate 规则（`automate.json`）更新并重新运行 `npm run build` 后：

1. **生成新版本发布清单并提交 D2 候选升级**：
   ```sh
   npm run -s install:unified -- --mode upgrade --out /tmp/monday-v2-upgrade.json
   ```
   因为 `solutionConfigDigest` 已变化，安装器自动调用原生 `prepare_solution_upgrade`（而非覆盖现网），在统一 Foundry 中创建 `state: 'upgrade_prepared'` 的升级记录与对应 `CandidateBundle`（返回 `bundleDigest`）。
2. **执行 MDN-Apollo / D2 门禁评估**：
   对目标 `bundleDigest` 执行静态检查 / 回归评估并通过 `record_bundle_evaluation` 记录不可变评估证明（如 `policy: 'monday_v2_static_check'`，`evaluatorKind: 'static_check'`）。
3. **原子激活升级**：
   在所有必需策略通过后，由发布操作员调用原生 `activate_solution_upgrade`（`{ installationId }`），原子切换活动 release 并将旧安装记录置为 `superseded`。
4. **回读确认**：
   再次运行 `npm run -s install:unified -- --verify-only` 验证新 `packageDigest` 与 `solutionConfigDigest` 一致。

---

## 6. 旧单机栈（`monday-foundry-local:3310` 与 `monday-foundry-v2:3312`）下线规程

仅在完成第 3、4 节全量核验且业务工作站已切换至统一 MDN Foundry 观察满一个完整交易/研究周期后，按以下顺序执行下线：

1. **静默写入方并取最终归档备份**：
   ```sh
   npm run local -- backup
   MONDAY_PROJECT=monday-foundry-v2 MONDAY_PORT=3312 npm run local -- backup
   ```
   确认 `~/.monday-foundry/backups/` 中两份最终 `.dump` 均通过校验且只读归档，**绝不删除任何备份文件**。
2. **停止单机运行时容器（保留卷直至冷备观察期满）**：
   ```sh
   npm run local -- down
   MONDAY_PROJECT=monday-foundry-v2 MONDAY_PORT=3312 npm run local -- down
   ```
   验证 `127.0.0.1:3310` 与 `127.0.0.1:3312` 不再监听，且统一 MDN Foundry 实例及全部工作站 CLI 运行正常。
3. **冷备观察期结束后清理旧单机容器/卷**（仍永久保留 `~/.monday-foundry/backups/` 中的 `.dump` 文件）：
   仅在操作员明确签字批准后，归档 `.local/monday-foundry-local` 与 `.local/monday-foundry-v2` 中的密钥元数据并移除旧单机 Docker 卷。
4. **测试夹具定位**：此后 `compose.yaml` 与 `vendor/mdn-foundry/mdn-foundry-engine-0.16.1.tgz` 仅由 `npm run test:e2e` 使用（独立 `monday-foundry-*-e2e` 临时项目，测试结束自动清理）。

---

## 7. P7 RSI 治理与 Aliyun 只读发现增量摘要

- **Research 域 `LearningDirective`**：记录已被证伪的假设与强制约束（`active` / `superseded` / `archived`），通过 `RecordLearningDirective` 与 `SupersedeLearningDirective`（最小权限：`research-agent` 可记录但不可废止/归档指令，`independent-evaluator` 与 `operator` 可记录与废止）。
- **`PlanAddressesActiveDirectives`（`SubmitResearchPlan` 门禁）**：若存在任意 `status === 'active'` 的 `LearningDirective`，提交 `ResearchPlanVersion` 必须显式列出全部活跃指令 ID（`addressedDirectiveRefs`）并提供非空合规说明（`directiveComplianceRationale`），否则 fail-closed 拒绝（409）；无活跃指令时保持兼容。
- **`ZeroFitEvidenceExists`（`AuthorizeComputeLease` 门禁）**：在授权任何沙箱 `ComputeLease` 前，关联 `Study` 必须已挂载至少一条带有效 SHA-256 摘要的零拟合/预计算基线 `Evidence`（如 `kind: 'zero_fit_baseline'` / `'pre_compute_baseline'`），否则 fail-closed 拒绝（409）。
- **`seed:rsi-directives`**：幂等写入 2026-12-06 证伪的 VIP0 10s / 1–3m taker 策略约束指令。
- **`solution-v2/integrations/aliyun.mjs`**：零 Shell（纯 `execFile` 白名单）只读阿里云 ECS 发现适配器，严格白名单仅允许 `bybit-100usd-paper-tokyo`，在查询参数、解析过滤与后置断言三层强制拒绝 `eigos-tokyo-mvp`，并经共享 `redact.mjs` 彻底剥离/脱敏公网与私网 IPv4/IPv6、AccessKeyId 与凭据。
