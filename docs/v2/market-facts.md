# MondayV2 2.5.0 候选版的市场事实

先问市场发生了什么，再问哪次搜索发现了什么。即使没有策略运行，公开成交也可以单独成为
`MarketObservation`。一条双池报价路径可以产生一个研究候选。只有原生账户账本能证明基金的
[订单与成交](trading.md)。

## 谁提供事实，谁使用事实

[接收器](../../solution-v2/integrations/market-facts.mjs) 生成部分 Trading 清单。
下表的写入方是 [Trading 数据管道](../../solution-v2/resources/domains.mjs) 的名称。
每条管道通过只读连接读取自己的来源，按主键投影。表中读者说明谁使用该记录及其用途。

| [对象](../../solution-v2/ontology/trading/facts.mjs) | 权威来源 | 唯一写入管道 | 读者 |
|---|---|---|---|
| Asset | 标的的原生资产标识 | domain.Asset | 交易运营人员核对资产身份 |
| BlockchainNetwork | 市场接收器的网络登记 | domain.BlockchainNetwork | 交易运营人员核对执行网络 |
| AssetRepresentation | 场所单位、代币合约或 mint | domain.AssetRepresentation | 候选校验器核对两段报价的单位 |
| ProtocolDeployment | 网络与协议部署标识 | domain.ProtocolDeployment | 候选校验器核对工厂与网络 |
| Market | 场所、标的与已确认的池信息 | domain.Market | 交易运营人员定位报价所属市场 |
| MarketObservation | 公开市场快照或逐段报价回执 | domain.MarketObservation | CompareCandidateGas 核对报价 |
| SearchRun | 路线扫描导出或模拟账本检查点 | domain.SearchRun | 研究人员按路线复算淘汰原因，按策略区分模拟批次 |
| OpportunityCandidate | 同一区块的双池路线报价及成本估算 | domain.OpportunityCandidate | ReviewOpportunityCandidate 发起成本复核 |
| StrategyRunMetrics | 按冻结策略重放的模拟账本 | domain.StrategyRunMetrics | 交易运营人员分别核对策略与基准结果 |

## 怎样核对一次搜索

一次扫描会读取多个网络。一次网络读取会尝试多条路线。每条有完整报价的路线生成一条
`SearchRun` 和两条 `MarketObservation`，用同一 `evidenceDigest` 核对。
按输入资产和报价方向区分两段。搜索记录数不能直接当作扫描次数或独立机会数。

| 证据 | 在 Ontology 中保留什么 | 后续处理 |
|---|---|---|
| 网络读取失败或过期 | 只在本次导出覆盖统计中记一次未知 | 不生成报价、淘汰记录或候选 |
| 池费后价差小于等于零 | 搜索记录的 `rejectionReason = no_pool_edge` 与两段报价 | 可复算原始价差 |
| 池费后价差为正，扣估算 Gas 后小于等于零 | `rejectionReason = gas_exceeds_edge` 与两段报价 | 可核对 Gas 成本 |
| 扣估算 Gas 后为正 | 原有候选对象及其搜索和报价关系 | 仅进入成本复核 |

淘汰记录必须同时保存原因、判定时间、Gas 用量估计、Gas 单价和扣除后的有符号余量。
这些记录没有候选，不触发候选复核。正余量路线的成本仍从候选读取。
按 `strategyId` 和 `policyDigest` 区分模拟检查点。没有淘汰原因本身不能证明存在候选。
历史正余量记录和模拟检查点保持原有内容和身份。

## 怎样读一条候选

1. 从 `OpportunityCandidate.runRef` 找到搜索记录。沿 `firstObservationRef` 和
   `secondObservationRef` 取得两段报价。三条记录与候选应有相同的 `evidenceDigest`。
2. 按观测的 `marketRef` 查 `Market`，再沿 `instrumentRef`、`venueRef` 和 `deploymentRef` 核对标的、场所和部署。
   观测按历史键归属市场，市场不持有全部历史观测的反向 Link。
3. 核对两段报价来自相同区块、同一部署的不同池。前段输出与后段输入须有相同的资产表示和最小单位数量。
   用整数字符串记录数量。池费和报价中的价格冲击已经计入输出。
4. 用 `returnWethWei - principalWethWei - gasUnitsEstimate × gasPriceWei` 复算余量。
   该估算按 ETH 与 WETH 等值计费。余量为正仍须核对路由开销、收录成本、融资、状态变化及适用的 L1 数据费。

`Observable` 让 `MarketObservation` 和原有 `MarketState` 共同提供 `eventAt`。
回看市场观测时还要看 `knownAt`。事件发生时，搜索程序可能尚未取得证据。
无事件的采样窗口可以保留市场身份，不补造零价成交。

- CEX 的余额和合约按场所区分。数量按 `sizeUnit` 解释，合约张数不能直接当作 ETH 数量。
- DEX 的池按网络、部署和池标识区分。同名代币不证明跨链等价、可赎回或可即时结算。
- 预测合约沿 `Instrument.predictionSpec` 核对结果和裁决条款。标题相同不能证明两份合约可互相对冲。
- 候选接收器只处理支持的 Uniswap V3 WETH/USDC 同链双池往返。其他公开市场观测不能据此认定为 MEV。

## 用真实证据预览

从仓库根目录运行。完整扫描适合核对覆盖率。逐行从同一扫描账本导出
`[sequence, observation.latest]`，按原序号升序排列。

```sh
node scripts/market-facts.mjs --dry-run \
  --snapshot "$snapshot_dir" \
  --scans "$scan_jsonl" \
  --paper "$journal_dir"
```

- `--snapshot` 指向[公开市场快照](market-reception.md)目录，包含索引、Trading 和 Data 清单及原始证据文件。
- `--scans` 要求原序号连续、时间递增。每次都应包含扫描器登记的所有网络。
  每个可用网络都要包含两种本金和两个池方向的四条路线。重复、缺失或与原始金额不符时拒绝整批。
  `coverage.observedNetworks` 与 `unknownNetworks` 统计网络读取次数，`reasons` 按路线统计判定原因。
  覆盖范围限于输入区间，不能证明区间以外的采集连续性。只有未知读取且没有其他输入时，返回覆盖统计和零条记录，省略清单。
- 只核对选定路线时，用 `--routes` 代替 `--scans`。原来的 `--candidates` 只接受正余量候选。
  两种逐路线输入均不报告扫描覆盖率，均不能与 `--scans` 合用。每行是一个数组 `[sequence, scan, network, route]`。
  从[扫描账本](../../solution-v2/integrations/opportunity-monitor.mjs)取原序号和 `observation.latest`。
  从 `latest.networks` 选取已观测的网络，再从该网络的 `routes` 选取一条完整路线。
  `scan` 保留 `latest` 除 `networks` 外的字段，`network` 保留该网络除 `routes` 外的字段。
  `route` 保留原路线全部字段。保留完整回执摘要和时间。格式、摘要和金额校验无法独立证明 RPC 来源或区块最终性。
- `--paper` 指向包含 `paper.sqlite` 的完整模拟账本目录。分别核对 `signals`、`roundTrips`、`netUsdt`
  与 `benchmarkRoundTrips`、`benchmarkNetUsdt`。基准往返不生成候选。另查未结算、未成交及仍在等待的模拟。

命令输出 `counts`、`records` 总数和 `manifest`。清单始终为 `complete: false`，缺席的市场保留原状态。
命令只读，不写入 Foundry。正式接入须保留同批引用，先投影搜索记录和两段报价，再投影候选。

## 比较假设与复核

[只读函数](../../solution-v2/implementation.mjs) `CompareCandidateGas` 接受候选对象引用 `candidate`
和正整数字符串 `assumedGasPriceWei`。固定原始报价和 Gas 用量，只改变 Gas 单价。
比较 `baselineResidualWei` 与 `hypotheticalResidualWei` 可以判断余量是否变号。
这个计算不创建或合并 Foundry Scenario，也不模拟区块收录或真实成交。

[规则](../../solution-v2/automate/rules.mjs) `ReviewPartialCandidateCosts` 匹配
`costCoverage = partial` 且 `executable = false` 的候选。工作流调用 `ReviewOpportunityCandidate`，
复核原始证据并计算 Gas 单价翻倍的结果。相同证据摘要复用同一条 `pending_review` 记录。
沿 `OperationalReviewCandidate` 可返回候选。复核不授予下单、签名、调限或部署权限。

2.3 的 `PaperSession`、`SearcherStrategy` 和 `TradingOpportunity` 保留原有检查点语义。
读取旧样本先查 `benchmark`，不要把检查点数量当作独立机会数。
`ReviewPaperSessionEvidence` 只匹配终态场次。新建的场次复核通过 `OperationalReviewPaperSession` 指回检查点。
旧复核可按原摘要核对，不回填历史。窗口通过验证也不能证明策略盈利。
