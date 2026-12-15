# Public market snapshots

Choose any subset of the markets below. The default remains Coinbase and Ethereum.

| Selector | Market | Source identity |
| --- | --- | --- |
| `coinbase` | Coinbase Exchange ETH-USD | Public product and trade ID |
| `ethereum` | Uniswap V3 WETH/USDC 0.05% | Ethereum mainnet, factory and pool |
| `bsc` | PancakeSwap V2 WBNB/USDT | BNB Smart Chain mainnet, factory and pair |
| `solana` | Orca Whirlpool WSOL/USDC | Solana mainnet, program and pool |
| `base`, `arbitrum`, `optimism`, `polygon` | Uniswap V3 WETH/USDC 0.05% | Base, Arbitrum One, OP Mainnet and Polygon PoS. Verify each factory, pool and token order. |
| `binance`, `bybit`, `bitget`, `okx` | Centralized ETH perpetuals | Native contract and public trade |
| `aster`, `hyperliquid`, `lighter` | Decentralized ETH perpetuals | Native market and public trade |
| `polymarket` | Outcome token | Data API v2 trade and Gamma market metadata |
| `kalshi` | Binary market | Public trade and market ticker. Exclude combinations. |

A Polymarket transaction and token locate the observation. They may cover several fills.
Keep the reported side separate from verified taker direction.
Compare outcome definitions and resolution rules before comparing event prices.
For perpetuals, keep quote and settlement units separate. Verify contract size before comparing quantities.
Polygon PoS has its own network identity. Do not infer finality from an Ethereum rollup.

The receiver reads public endpoints on demand. It needs no account, wallet or API key.
Use a fresh directory under an existing evidence store for every run.

```sh
node scripts/receive-market.mjs --out "$snapshot" --markets coinbase,ethereum,bsc,solana
node scripts/receive-market.mjs --verify "$snapshot"
npm run -s sync:domains -- --domain Trading --domain Data --manifest-dir "$snapshot" --require-index --dry-run
```

Keep the entire directory together. Verify again after copying.
The last command checks the indexed manifests without writing to inventory or Foundry.
Both domains declare partial coverage. Missing records keep their prior state.
Use the existing authorized domain sync and lineage checks for ingestion.

| Domain | Objects | Evidence |
| --- | --- | --- |
| Trading | ExecutionVenue, Instrument | Exchange product rules, EVM factory lookups and Solana pool identity |
| Data | DataSource, Dataset, DatasetVersion | Public event samples and their source receipts |

DatasetVersion.hash identifies the exact bytes of a sibling JSON file.
Its lineage names the file, instrument and event. The event file includes response digests, request details and local observation times.
The index covers the two manifests. The receiver's verify command also checks the referenced files.
These hashes detect changes relative to a trusted index. They do not authenticate the publisher.

The [Coinbase trade feed](https://docs.cdp.coinbase.com/api-reference/exchange-api/rest-api/products/get-product-trades) reports the maker side.
The Ethereum reader asks PublicNode for the last 32 finalized blocks and retains the latest matching
[Uniswap V3 Swap](https://github.com/Uniswap/v3-core/blob/main/contracts/interfaces/pool/IUniswapV3PoolEvents.sol).
It checks the block hash and transaction index against the same RPC service.
A quiet window has no swap or event coverage. RPC errors abort capture.
The BSC reader verifies the pair through the PancakeSwap V2 factory. It subtracts each token’s output from its input.
The Ethereum reader uses signed event amounts directly. Both retain integer strings in pool units.
Never equate wrapped assets across chains by ticker alone.
Event time describes the public trade or block. The snapshot's asOf records when the last supporting response arrived.

These samples establish neither continuous coverage nor ownership of any trade.
The receiver produces no Order, Fill, Searcher attribution, holdout claim or trading action.

Solana uses a separate RPC reader. It verifies mainnet genesis, the Whirlpool owner and the two token mints.
It requests finalized signatures and checks successful transactions up to the observed slot.
Only a matching Orca Traded event inside a successful invocation counts.
A signature alone can represent a router that never swapped. A bounded scan can end without a matching event.
For Solana, the event locator combines the transaction signature and the transaction log index.
For EVM chains, it combines the transaction hash and the block log index.

## Apply a verified capture to the original MondayV2 installation

Use a trusted capture directory. Keep each capture and its index together.
Inspect the plan before applying it.

By default, `sync-market.mjs` and `sync-paper.mjs` require `inventory-reader`.
For a split installation, set `MONDAY_READER_PROFILE=monday-split` for both commands.
This pins ExecutionVenue, Instrument and the ten paper sources to `monday-inventory-reader`.
DataSource, Dataset and DatasetVersion still use `inventory-reader`.
An unknown profile or an existing reader mismatch stops the import before writes.

```sh
node scripts/sync-market.mjs --manifest-dir "$snapshot"
```

Supply the existing operator token file and inventory writer DSN through the configured
environment. Keep credentials out of command arguments, receipts and source files.
Set `FOUNDRY_URL`, `FOUNDRY_TOKEN_FILE` and `FOUNDRY_INVENTORY_DATABASE_URL` for the same installation.

```sh
node scripts/sync-market.mjs --manifest-dir "$snapshot" --apply
```

| Operation | What to check |
| --- | --- |
| RegisterExecutionVenue | A chain has its own stable identity and unknown operational status. Registration grants no trading authority. |
| Data Connections and Pipelines | Read back ExecutionVenue, Instrument, DataSource, Dataset and DatasetVersion against source evidence. |
| RelateDomainRecords | Follow Instrument to its exchange and Dataset to its source. |
| RegisterDataQualityReport | Check the report against its snapshot. Partial samples fail the continuous coverage requirement. |

A successful capture can have a failing coverage report. A single trade cannot certify a full research window.
The report does not accept a preparation request or grant holdout access.
Source records retain chain, protocol, pool and asset identities. An older installation can only project fields in its active definition.
Check reported omissions before using a field. Rerun the source pipelines after the new definition activates.

Version 2.0 omits productKind. Version 2.1 has a restricted productKind that excludes event_contract.
If inventory contains event contracts, keep those pipelines off 2.1 and validate the direct upgrade to 2.2.
Gamma endDate does not establish a trading cutoff. Kalshi reports close_time separately.

## Continuous observations and pool comparisons

Use Node 22.13 or later. Assign a dedicated directory to one receiver.

```sh
node scripts/stream-market.mjs --out "$stream" --interval-ms 15000
node scripts/observe-opportunities.mjs --once
```

Each public source polls independently. The interval starts after a request finishes.
Check status.json for the heartbeat, gaps and each market's last success.
A quiet window carries no trade. On source errors, the last capture remains available and may be stale.
Use receive-market.mjs --verify on the latest capture directory before ingestion.
The receiver stops at its storage limit. Archive the captures and start a fresh directory before that limit.
Polling cannot certify complete order flow. These captures grant no research admission.

The comparison reads two Uniswap V3 pools at one canonical block per network.
Each route starts and ends in WETH. Keep amounts in token units and deduct pool fees only once.
The result includes an estimated gas charge. Additional data fees, competition and inclusion remain uncertain.
An unknown result does not establish absence of an opportunity. A candidate requires independent cost and execution checks.

If the first launch stops before status.json exists, retain that directory for inspection and start in a fresh directory.
Keep separate directories for snapshots, socket events and route observations.

```sh
node scripts/stream-sockets.mjs --out "$events"
node scripts/observe-opportunities.mjs --out "$scans" --interval-ms 30000
```

The socket cache rotates up to 16 files of 16 MiB. Inspect individual feed timestamps after reconnects.
An EVM head is provisional. It does not prove a pool traded. Aggregated trades retain their source semantics.
The route monitor keeps 4096 scans and cumulative counters. Unknown counts measure unavailable network scans.
Candidate and rejection counts measure individual routes. Count repeated observations separately from distinct opportunities.
