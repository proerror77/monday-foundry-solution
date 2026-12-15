# ETH public book paper monitor

Use Node 22.13 or later. Start one supervised writer with a dedicated persistent directory.
Keep its system clock synchronized. Never provide trading credentials.

```sh
node scripts/paper-market.mjs --out /path/to/run
node scripts/paper-market.mjs --verify /path/to/run
```

Use `--once` with `--out` for one scan in a separate smoke directory.
The only network calls are public GETs. The monitor has no order, wallet or execution client.
It reads [Binance USD-M depth](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Order-Book)
and [Bybit linear and spot depth](https://bybit-exchange.github.io/docs/v5/market/orderbook) for ETHUSDT.

## Frozen assumptions

- Poll every 15 seconds. Skip missed polls. Stop on a stalled request, then let supervision restart.
- Reject crossed, missing or malformed books. Use Binance T and Bybit cts for source time.
  Reject age over 5 seconds, future skew over 500 ms at receipt, and inter-book skew over 2.5 seconds.
- Cross-perp compares the two linear perpetuals in both directions. Cash-and-carry buys Bybit spot and sells its linear perpetual.
- Size each leg at 0.01 ETH. Require displayed size at each fill. Assume 6 bp per perpetual fill,
  10 bp per spot fill and 1 bp adverse slippage per fill. These are fixed model assumptions.
- A signal requires over 1 bp after estimated round-trip costs, assuming convergence and reserving half of each spread for exit.
  This threshold screens hypotheses. No future price enters a decision.
- Use the next observed book to open and the following book to unwind at the opposite side.
  A missing or thin leg, a delay over 25 seconds or an hourly boundary invalidates that stage.
  Record an unfilled entry or an unresolved exit. Never close at an invented price.
- Limit each strategy to one pending simulation. With no qualifying signal, sample a separate benchmark at most every five minutes.
  Net USDT uses both actual observed book sides and four modeled fills. Benchmark results stay separate.
  This model excludes queue priority, financing, collateral and real execution. It avoids hourly funding boundaries.

## Verification

The first jointly fresh scan starts a fixed 24-hour window. Terminal status requires a later scan at or after the deadline.
Coverage counts distinct nearest 15-second slots with three fresh books. Depth governs fills separately.
Acceptance requires at least 95% coverage, at most 120 seconds between valid observations including the terminal boundary,
a completed benchmark for each strategy and no outstanding positions or unresolved signal exits.
A rejected or unprofitable run remains in the journal. Benchmark outcomes do not establish tradability.
A successful verify command only means the evidence replayed. Check both `terminal` and `accepted`.

SQLite stores append-only input records, a run ID and a digest of both monitor modules.
The hash chain binds sequence and raw public replies. The writer checks its previous status anchor on restart.
Archive independent checkpoints and preserve the exact code revision. The chain alone cannot authenticate a rewritten history.
Use SQLite online backup to copy `paper.sqlite` into an empty folder. Run `--verify` there.
Verification replays inputs without using status, network or a trading account.
The report freezes the first completed window. The writer continues subsequent windows in `status.json`.
The journal stops near 1 GiB. Archive and verify before rotating to a new directory. No automatic deletion.
