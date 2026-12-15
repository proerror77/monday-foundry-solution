# Public market snapshots

Capture one Coinbase Exchange ETH-USD trade and sample the Uniswap V3 WETH/USDC 0.05% pool on Ethereum.
The receiver reads public endpoints on demand. It needs no account, wallet or API key.
Use a fresh directory under an existing evidence store for every run.

```sh
node scripts/receive-market.mjs --out "$snapshot"
node scripts/receive-market.mjs --verify "$snapshot"
npm run -s sync:domains -- --domain Trading --domain Data --manifest-dir "$snapshot" --require-index --dry-run
```

Keep the entire directory together. Verify again after copying.
The last command checks the indexed manifests without writing to inventory or Foundry.
Both domains declare partial coverage. Missing records keep their prior state.
Use the existing authorized domain sync and lineage checks for ingestion.

| Domain | Objects | Evidence |
| --- | --- | --- |
| Trading | ExecutionVenue, Instrument | Coinbase product rules and the Ethereum factory's pool lookup at a finalized block |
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
USDC and WETH deltas use signed integer strings in pool units.
Event time describes the public trade or block. The snapshot's asOf records when the last supporting response arrived.

These samples establish neither continuous coverage nor ownership of any trade.
The receiver produces no Order, Fill, Searcher attribution, holdout claim or trading action.
