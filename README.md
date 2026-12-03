# Monday Foundry Solution

Monday 的 Ontology：对象、对象之间的关系，以及少数几个能建立关系的动作。它安装在
MDN Foundry 上。存储、历史、权限、流程分析和工作台都由
Foundry 提供，这里不重复实现。

一个场景一个场景地加。已有两个：**研究**（谁看过什么、结论是什么）和**云和主机**（Monday 跑在哪里）。

它不交易，也不持有权限。热路径、风控、签名、holdout 执行、campaign 入口和 DuckDB 账本都留在 Monday。

## 起步

需要 Docker 和 Node 22.13 以上。

```bash
npm ci
npm run local -- up                    # 启动隔离环境
npm run -s ontology -- import          # 导入 12 月两份已合并的真实研究
npm run -s ontology -- window binance-usdm 2026-11-01 2026-11-30
```

工作台在 <http://127.0.0.1:3310/workbench/>。点“连接账户”，粘贴
`npm run -s local -- token operator` 的输出（一小时有效），再把作用域切到 `Monday (admin)`。

停止用 `npm run local -- down`，数据保留。`npm run local -- reset --yes` 先备份，再删除本环境的数据库和密钥。

## 备份

```bash
npm run local -- backup                # 备份整个账本，并当场证明它能恢复
npm run local -- restore <文件.dump>   # 用备份替换账本；被替换的先自动备份
```

备份放在 `~/.monday-foundry/backups/`（可用 `MONDAY_BACKUP_DIR` 改），只有你能读。导出和内容摘要取自同一个
数据库快照，然后恢复到一个没有网络的临时数据库里逐表比对，一致才算数。升级定义和 `reset` 之前会自动备份。

备份和账本在同一台机器上。要防磁盘损坏，把这个目录再复制到别处。

## 研究时怎么用

看数据之前先问，被拒绝就不要看。每个命令被拒绝时退出码为 1。

```bash
npm run -s ontology -- study my-study "问题是什么"
npm run -s ontology -- window binance-usdm 2026-12-01 2026-12-31                     # 谁看过
npm run -s ontology -- claim  my-study my-holdout binance-usdm 2026-12-01 2026-12-31 # 先占住
npm run -s ontology -- look   my-study my-dev   binance-usdm 2026-10-01 2026-10-31 development
npm run -s ontology -- look   my-study my-score binance-usdm 2026-12-01 2026-12-31 holdout_scored
npm run -s ontology -- tried  long-liquidation-cascade-short                         # 试过什么、结果如何
```

规则只有三条：

1. 声明可以被拒绝，事实不会。已经发生的查看用 `ImportExposure` 补登，它会让受影响的声明变成 `disputed` 或 `broken`。
2. 一个 Study 占住的日子，别的 Study 不能看，它自己也只能用于打分。
3. 带标记的结果只有持有标记的人能看到，从它得出的结论必须保留标记。

## 云和主机

先在 `.local/clouds.json` 写要读哪些账号。这个文件不进 git：

```json
[
  { "provider": "gcp", "project": "你的项目" },
  { "provider": "aliyun", "profile": "default", "auditRegions": ["ap-northeast-1"] }
]
```

```bash
npm run -s ontology -- read-clouds     # 看一遍云上现在有什么，记下变化
npm run -s ontology -- hosts           # 哪个云、哪台主机、开了什么、什么已经没了
```

- 用本机已登录的 `gcloud` 和 `aliyun`，只能问固定的几种列表和查询。别的命令在代码里就被拒绝。
- 一次读取要么完整，要么不记。有一问没有回答，这个账号就保持原样。
- 关系只说现在有什么。已经没有的主机、端口和存储保留记录，退出关系。
- 不记录主机地址。只有你和 `cloud-reader` 看得到；跑研究的身份和 Agent 看不到。

术语见 [GLOSSARY.md](GLOSSARY.md)，关系图见 [docs/relations.md](docs/relations.md)，取舍见 [docs/design.md](docs/design.md)。

## 四种身份

| 身份 | 能做什么 | 看得到 | 标记 |
| --- | --- | --- | --- |
| `operator` | 你。补登事实、记录争议、管理成员、建模 | 全部 | 全部 |
| `study-runner` | 跑研究。只能提前声明，不能补登历史 | 研究 | 全部 |
| `research-agent` | 生成候选。只读，不写 | 研究 | 无 |
| `cloud-reader` | 记录云上的读取，别的都不能做 | 云和主机 | 无 |

在 [access/roles.json](access/roles.json) 里改，`npm run local -- up` 生效。

## 隔离了什么

| 边界 | 做法 |
| --- | --- |
| 端口 | 只有 `edge` 发布一个端口，只绑 `127.0.0.1` |
| 网络 | 数据库和引擎在没有出口的内部网络里，连不到外网和宿主机 |
| 容器 | 非 root、只读根文件系统、去掉全部 capability、有内存和进程上限 |
| 密钥 | 每个环境随机生成，放 `.local/`（不进 git），以文件挂载，不进环境变量 |
| 签名私钥 | 只在宿主机上，容器里只有公钥 |
| 数据库 | 运行时角色不能改定义、授权、策略和回执，受行级安全约束 |
| 定义 | 烤进镜像，容器只认它构建时的那一份 |
| 其他项目 | 独立的项目名、网络、卷和端口；测试再用另一套 |

## 改定义

改 `src/`，然后：

```bash
npm run build && npm test
npm run local -- up      # 原地升级，已有记录保留
```

## 验证

```bash
npm test            # 定义、守卫、真实研究的字节和数字
npm run test:e2e    # 在一次性环境里跑全部行为和隔离
```

`npm test` 会用旁边的 `../monday`（或 `MONDAY_REPO`）核对报告的 SHA-256 和引用的数字，没有就跳过。
CI 用公开的 Monday 仓库核对，不跳过。

## 这个仓库是公开的

- 只提交报告已经合并的研究。还没公开的放 `evidence/local/`，它不进 git，`import` 会一并导入本机。
- 真实的主机、账号和地址只留在本机账本和 `.local/`。测试会拒绝提交它们。
- `main` 受保护：只能经 PR 合并，`test` 和 `e2e` 必须通过。
- `vendor/` 里的引擎包按它自己的 `LICENSE` 授权。

## 引擎版本

`0.14.0` 这个版本号对应过两份不同的包，所以这里按源码提交和字节摘要锁定，见
[scripts/verify-vendor.mjs](scripts/verify-vendor.mjs)。升级时替换 `vendor/`，同时改 pin、`package.json` 和 lock。

## 已知限制

- 只是本机环境：没有 TLS，身份由本机密钥签发，备份也在本机。
- 没有启用 Rust 查询内核和 WASM 函数宿主，走 PostgreSQL 参考路径。
- 暴露按市场和 UTC 日计，不分标的。这是保守的：任何标的看过的日子，对整个市场都算看过。
- 云上只读虚拟机、磁盘、桶和放行规则。不读容器集群和函数。端口不减拒绝规则，也不知道主机上有没有程序在听。
  有没有公网地址：GCP 看 IPv4 和 IPv6，阿里云只看 IPv4。
- 谁建的、谁删的来自操作审计：GCP 留 400 天；阿里云留 90 天，只查 `auditRegions` 里的地域。到期自动释放的主机没有删除人，记作 `missing`。
- 主机上跑什么程序还没有记录。`read-clouds` 要自己运行，还没有定时。
- 标记只管经过这里的结果。Agent 仍能直接读 Monday 仓库里的报告。
