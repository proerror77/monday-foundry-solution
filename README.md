# Monday Foundry Solution (`MondayV3`)

Monday 的统一领域本体（**`MondayV3`**，安装于统一 MDN Foundry 平台）。存储、双时态历史、行级安全标记、Machinery 状态机、Scenario 四眼审批、Automate 规则和工作台均由 MDN Foundry 提供，本仓库不重复实现。

**V1（`Monday`）与 V2（`MondayV2`）已退役**，本仓库收敛为单一 `MondayV3`（`solution-v3/`）发布流，共享工作站客户端与安装原语沉淀在 `lib/`。

它不交易，也不持有实盘权限。毫秒级热路径、硬风控、离线 Ed25519 签名、`AccountLedger` 与执行器留在 `proerror77/monday`。

## 架构边界（双仓库 + 统一 MDN Foundry + §7.3 气隙）

Monday 按延迟敏感度将系统严格拆分为两个独立仓库，中间仅通过冷气隙契约桥接（热路径零 Foundry 依赖）：

- **本仓库（`proerror77/monday-foundry-solution` · 延迟不敏感控制面）**：承载安装于统一 MDN Foundry（`http://127.0.0.1:4780`，`--org monday --ontology MondayV3`）的 `MondayV3` 领域本体与治理逻辑（7 大业务域：`Market`、`Opportunity`、`Strategy`、`Trading`、`Risk`、`Research`、`Operations`）、共享基础设施库（`lib/`）以及离线投研流水线（`research-pipeline/`，含 `v3-rsi/`、`polymarket/`、`polymarket-rs/`）。
- **执行仓库（`proerror77/monday` · 延迟敏感热路径）**：纯 Rust `rust_hft` 负责毫秒级行情与特征、冻结模型推理（`shared/model-runtime`、`hft-strategy-gbdt-wick`）与进程内硬风控（`risk-control/risk`、`oms-core`、`portfolio-core`），经 `tools/foundry-seam` 与本仓库冷对接。

入口文档：
- 架构与 §7.3 边界总览：[ARCHITECTURE.md](ARCHITECTURE.md)
- `MondayV3` 本体架构与 MDN-Apollo 发布规程：[docs/v3/architecture.md](docs/v3/architecture.md)
- 冷气隙契约与 Rust 对齐规范：[contracts/README.md](contracts/README.md)
- 投研流水线与分析引擎：[research-pipeline/README.md](research-pipeline/README.md)
- 术语表与关系约定：[GLOSSARY.md](GLOSSARY.md)、[docs/relations.md](docs/relations.md)

## 构建、安装与验证

需要 Docker 和 Node 22.13 以上。

```bash
npm ci
npm run verify:vendor        # 校验锁定引擎源码提交与字节摘要
npm run build -- --check     # 构建并校验 solution-v3/package/ 产物一致性
npm test                     # 运行全部 MondayV3 与 research-pipeline 单元测试
npm run test:e2e             # 在一次性隔离 Docker 环境中跑 MondayV3 端到端测试
```

发布与安装 `MondayV3`：

```bash
# 打包内容寻址的 MDN-Apollo v0.7.0 发布归档
npm run pack:apollo:v3

# 安装/升级或只读回读校验统一 MDN Foundry 上的 MondayV3
npm run -s install:v3 -- --verify-only

# 本地一次性隔离测试栈（默认 solution-v3/package，仅作测试夹具）
npm run local -- up
npm run local -- down
```

## 常用运维与投研脚本

```bash
npm run -s watch:venue-apis -- --dry-run          # 巡检 Polymarket / Binance / Bybit 接口公告与 Schema 漂移
npm run -s sync:polymarket-ontology -- --dry-run  # 同步 Polymarket 历史数据源、边界与教训指令至 MondayV3
npm run -s seed:nba-oag                           # 登记 NBA OAG 投研课题
npm run -s sync:nba-shock-oag                     # 同步 NBA 赛前跳变 OAG 观测
```

## 备份（本地测试环境）

```bash
npm run local -- backup                # 备份本地账本并当场验证可恢复
npm run local -- restore <文件.dump>   # 用备份替换账本；被替换的先自动备份
```

备份放在 `~/.monday-foundry/backups/`（可用 `MONDAY_BACKUP_DIR` 修改）。升级定义和 `reset` 前自动备份。

## 安全与可见性

- 本仓库为公开仓库，`main` 受保护，所有变更必须经 PR 且通过 `test`、`e2e` 与 `polymarket-rs` CI 门禁。
- 严禁提交密钥、Token、公网/私网 IP 或未公开/封存盲测明细；本地密钥仅存放于不进 git 的 `.local/` 或 `~/.config/monday/`（`0600`）。
- `vendor/` 里的引擎包按源码提交与字节摘要锁定，见 [scripts/verify-vendor.mjs](scripts/verify-vendor.mjs)。
