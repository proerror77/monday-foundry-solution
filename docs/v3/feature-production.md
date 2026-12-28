# 因子生产契约

用 `QueryFactorAssets({ asOf, factorVersionId })` 查询某个版本在指定时间可用的输入、标签和消费者。
用 `QueryModelFactorLineage({ asOf, modelArtifactId })` 从模型反查同一契约。
两个入口都先执行标记、时点和保护窗口检查。过往未声明的版本显示 `productionContractStatus: unknown`。

`RegisterFactorVersion` 接受 `horizonMappingJson.productionContract`。新版本必须声明
`monday.feature_production.v1`。修改契约需要新版本。保留原始历史。
登记时将列名、事件时钟、可用时间依据、缺失值处理、精度、标签周期、价格与成本口径、
隔离间隔和可选对照报告摘要投影到 FactorVersion 属性。调用方不能独立覆盖这些属性。

[R28 列契约](../../research-pipeline/v3-rsi/r28-production-contract.v1.json) 由 JS 适配器、
Python 工厂和登记校验器共用。原始因子按 `Factor.definitionSpecJson.inputs` 顺序读取 float64，
将非有限原始结果置零，生成 float32 标准分。时间映射保留回看窗口、目标周期和隔离间隔。
4、12、24 小时标签按收盘价计算，扣除期间结算的资金费，截断至 ±2000 基点后减去横截面均值。
交易费与滑点另行评估。标签价格不保证可成交。

R28 分片的事件时间是小时线开盘时刻，可用时间是开盘后一小时。分片声明需提供摘要、
末根开盘时间及可用时间。可用时间不能晚于切分终点或版本获知时刻。
无时钟证据时标记 `unknown`，不得据此声称已验证采集时延。
逐行时钟验证由分片导出器负责。本体只存声明和摘要。

`paramsDigest` 覆盖规范化的 `{ transformConfig, horizonMapping }`，两个对象和摘要都进入版本身份。
可选 `parityEvidence` 包含 `rustBuildSha256` 和 `comparisonSha256`。查询只标示
`evidence_attached` 或 `unknown`。附件不会授予实盘权限，也不证明 Rust 与离线结果一致。
