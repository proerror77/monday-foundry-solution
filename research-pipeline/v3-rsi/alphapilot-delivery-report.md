# AlphaPilot Historical Data Source Integration, `MondayV3` Registration & Governed On-Demand Backfill — Delivery Report

## 1. Branch, Base & Complete Isolation from PR #151 / Item #212
- **Repository:** `proerror77/monday-foundry-solution`
- **Branch:** `feat/v3-alphapilot-historical-source-backfill` (pushed ONLY to `origin`; **NO PR created, NO merge, NO live deploy, NO live `MondayV3` mutations**)
- **Exact Base (`origin/main` & `git merge-base origin/main HEAD`):** `848598a996ccd7b863bbca06b51c13620575d12f`
- **Isolation Proof:** Fresh isolated worktree branched directly from `origin/main` (`848598a9`). Zero touches to PR #151 (`feat/v3-p2-r28-factor-assets`). Zero raw downloaded market files (`.parquet`, `.csv`, `.zip`, `.npz`, `.gz`) or `__pycache__` committed to git.
- **Rebuilt `MondayV3` Package Digests (`solution-v3/package/manifest.json`):**
  - `definitionDigest`: `efc17dcbaac51f6f01c4927235c0269bed3a96a74fbb2f9f174d538d09f9d55c`
  - `implementation.mjs` SHA-256: `fdc18efed766470b444d692214d07d890257a30baa29d5463c134199d0ee618e` (`0` external imports, `0` external network/file I/O, `0` unbounded relations)

---

## 2. Primary-Source Fact Audit (AlphaPilot Official Index, Docs & Repository)

All primary sources were fetched and audited read-only into `/tmp` (outside git):

| Primary Source | Exact URL | Audited Fact |
| --- | --- | --- |
| Official Index | `https://data.alphapilot.tech/index.json` | Fetched `2026-12-26T03:54:40.481Z`; `3,988,291` bytes; SHA-256 `1e18e8ddfa34ab42b69e54af46bfda0520421c2cd6e0ebf9fbdfac66536cb377` (earlier audit snapshot `2026-12-26T03:22:38Z` SHA-256 `6e723643a831265905ed0dc9e3b839babbf0d213a097fe92d5dbd1039668ff3e`) |
| Official Data Page | `https://www.alphapilot.tech/data` | Documents CDN static Parquet distribution (`https://data.alphapilot.tech/{series_or_table}/{period}.parquet`) |
| Official Repository | `https://github.com/AlphaPilotHQ/apilot` | License: **`Apache-2.0`** (`LICENSE`); audited `DATA_KNOWN_ISSUES.zh-CN.md`, `DATA_CHANGELOG.md` (latest revision `2026-12-26`), `SOURCE_ERRORS.zh-CN.md`, and `docs/reference.md` |

### Verified Index Inventory & Schema
- **24 `series`:**
  - Crypto venue-specific: `kline/1h/binance` (684 coins, 169 delisted, monthly `2020-01..2026-12`), `funding/1h/binance` (684 coins, 169 delisted, monthly `2020-01..2026-12`), `kline/1d/binance` (684 coins, yearly `2020..2026`), `kline/1h/hyperliquid` (222 coins, 58 delisted, monthly `2025-03..2026-12`), `funding/1h/hyperliquid` (235 coins, 58 delisted, monthly `2023-05..2026-12`), `kline/1h/hyperliquid-spot` (333 coins, monthly `2025-03..2026-12`), `kline/1d/hyperliquid` (222 coins, yearly `2025..2026`), `kline/1d/xyz` (46 coins, yearly `2025..2026`).
  - Crypto composite: `kline/1h/crypto`, `kline/1d/crypto`, `funding/1h/crypto`, `oi/1h/crypto`, `spot/1h/crypto`, `fundamentals/1d/crypto`.
  - US / CN equity & macro: `kline/1d/us`, `kline/1h/us`, `kline/1d/cn`, `index/1d/cn`, `margin/1d/cn`, `fundamentals/1d/us`, `fundamentals/1d/cn`, `events/1d/us`, `macro/1d/us`, `treasury/1d/us`.
- **21 `tables`:** `ciks/us`, `dividends/cn`, `dividends/us`, `earnings/cn`, `earnings/us`, `financials/cn`, `financials/us`, `index_members/cn`, `index_members/us`, `insider/us`, `metrics_ttm/cn`, `metrics_ttm/us`, `popularity/cn`, `profile/cn`, `profile/us`, `share_classes/us`, `shares/cn`, `shares/us`, `splits/cn`, `splits/us`, `st/cn`.
- **Explicit Bybit Absence Proof:** Case-insensitive search across the entire `3,988,291`-byte `index.json` yields **`0` occurrences of `"bybit"`** (`bybitPresentInOfficialIndex: false`). Cross-market substitution (`binance`, `hyperliquid`, or composite `crypto` in place of `bybit`) is hard-blocked fail-closed (`unsupported_venue_no_cross_market_substitution`) with `0` HTTP requests.
- **Checksum Note:** Upstream `index.json` does not publish per-Parquet SHA-256 checksums; partition SHA-256 is computed deterministically upon download and pinned in `MondayV3` backfill provenance receipts (`partitionSha256`) alongside `indexSha256` and `changelogRevision`.

### Structured Known Issues & Caveats (`DATA_KNOWN_ISSUES.zh-CN.md` + `DATA_CHANGELOG.md`)
1. `APILOT-ABSENT-BYBIT` (`high`): Official `index.json` contains zero Bybit markets; `venue=bybit` must fail closed with `0` HTTP requests and zero cross-market substitution.
2. `APILOT-BINANCE-PERP-SYNTHESIS-AND-5X-LEVERAGE` (`warning`): Per `DATA_CHANGELOG.md` (`2026-12-25`) and `DATA_KNOWN_ISSUES.zh-CN.md`, Binance perp max leverage is uniformly recorded as `5x` in `index.json` (login-gated endpoint; 1 contract is actually `3x`); `kline/1d/binance` is synthesized from `1h`, and prices share composite perp pricing converted to contract units while delisting times, leverage, and constituent pools follow Binance's own口径. Must only fill missing research slots without overwriting Monday's authoritative self-collected bars.
3. `APILOT-FUNDING-SETTLEMENT-SPARSE-TIMESTAMPS` (`caveat`): `funding/1h/binance` physically emits rows only at actual funding settlement hours (e.g., 93 rows at `00:00/08:00/16:00` UTC in `2026-07.parquet` with `interval_hours = 8`), whereas `funding/1h/hyperliquid` settles hourly (`funding_rate` + `premium`). Consumers must respect `interval_hours`.
4. `APILOT-NAIVE-UTC-BAR-OPEN-TIMESTAMPS` (`info`): `datetime` in kline/funding Parquet is `timestamp[us]` timezone-naive UTC bar-open; PIT tables (`index`, `treasury`, `fundamentals`) store availability time in `datetime` and observation date in `trade_date` / `end_date`.
5. `APILOT-DELISTED-AND-MULTIPLIER-SYMBOLS` (`caveat`): Coins use canonical base tickers including contract multiplier prefixes (`1000PEPE`, `1000BONK`) and per-series `delisted` maps (169 on Binance, 58 on Hyperliquid). Symbol resolution strips only matching quote suffixes (`BTCUSDT -> BTC`) and never guesses across venues.
6. `APILOT-US-CN-EQUITY-SURVIVORSHIP-AND-SPLITS` (`caveat`): US equity raw klines are unadjusted and attached to latest tickers (16 historical index constituents missing, no post-delisting OTC return); CN suspended days emit no daily bar and SZSE volume includes post-close fixed-price trades.

---

## 3. Live `MondayV3` Read-Only Published-Endpoint Pre-Check (`monday-control-plane-gcp`)
- **Target Checked (Strictly Read-Only, `0` Mutations, `0` Sealed Reads):** `http://127.0.0.1:4780/health` and `/opt/monday-foundry/solutions/current/package/mondayv3.package.json` on `monday-control-plane-gcp`.
- **Live Status:** `status: "ok"`, `ontologyId: "MondayV3"`, `version: "3.10.0"`, `ontologyRelease: "ee88fbf7c12fcd3e2aa2ce73ee61c3b63efcd673cfc58c10b8484b25731c28f9"`, `definitionDigest: "42f706b4323d6e7123b2d4f789b54cdfe6198878d4f7e31b97892912e4bf5b7c"` (34 `objectTypes`, 37 `actionTypes`).
- **`liveRegistrationPrecheck.supportedByPublishedEndpoint`:** **`false`**
- **Exact Reason:** Live `MondayV3` (`42f706b4...`) predates `HistoricalDataSource`, `RegisterHistoricalDataSource`, `RecordHistoricalBackfillReceipt`, `QueryHistoricalDataSources`, and `RegisterProtectedWindowBoundary`. Existing `VenueApiSurface` in `Operations` is source-mirrored (`VenueApiSurfaceSource`) with no registration action, models single-exchange live REST/WS compatibility specs rather than multi-series historical Parquet catalogs, and is RBAC-isolated from `research-agent`. Rolling out this branch's `MondayV3` schema/package is required before live registration.
- **Live Protected Windows Verified:** Earliest Monday protected window begins **`2026-09-01T00:00:00.000Z`** (`R28` blind OOS `2026-09-01..2026-12-01`, `R8/R10` val/test `2026-09-02..2026-12-01`, `R31` Oct/Nov/Dec fold/sealed windows, `funding_lake` Dec sealed holdouts), enforced with `>= 86,400s` (`24h`) purge margin across all 20 active protected windows.
- **Proposed Post-Rollout Registration Payload:** Recorded verbatim (unexecuted, `executedAgainstLive: false`) under `liveRegistrationPrecheck.proposedPostRolloutRegistration` in `research-pipeline/v3-rsi/alphapilot-real-backfill-proof.json` for `Mike-1-1` verification.

---

## 4. `MondayV3` Historical Data Source Catalog, Ownership Matrix & P0/P1 Guards

### Governed Object & Ownership Matrix
- **Object Type:** `HistoricalDataSource` (`Research` domain, primary key `sourceId`, `bitemporal: true`, `classificationProperty: 'markings'`, implements `EvidenceBacked` & `Reviewable`, **zero unbounded relations**; raw market rows/blobs are never stored in Ontology).

| Object Type | Primary Key | Registered ID (AlphaPilot) | Single Catalog Writer | Backfill Receipt Writers | Authorized Readers | Denied Principals (`403`) |
| --- | --- | --- | --- | --- | --- | --- |
| `HistoricalDataSource` | `sourceId` | `gov:hist-src:alphapilot` | `operator` (`RegisterHistoricalDataSource`) | `research-agent`, `operator` (`RecordHistoricalBackfillReceipt`) | `research-agent`, `independent-evaluator`, `operator` (`QueryHistoricalDataSources`) | `market-intelligence-agent`, `trading-operations-agent`, unauthenticated/other roles |

### Enforced Guards & Query Invariants
- **`CanRegisterHistoricalDataSource` / `RegisterHistoricalDataSource`:**
  - Single-writer `operator` RBAC in both `solution-v3/policies/roles.json` and `solution-v3/handlers/guards.mjs` (`research-agent` rejected `403`).
  - Validates HTTPS `indexUrl`/`docsUrl`/`repositoryUrl`, 64-hex `indexSha256`, ISO-8601 UTC `coverageStartUtc <= coverageEndUtc`, `knownAt`/`createdAt`, disjoint `supportedVenues` vs `excludedVenues` (`bybit` explicitly excluded), `supportedSeriesJson`, `partitioningSpecJson` (`crossMarketSubstitutionAllowed === false`), and non-empty `knownIssuesJson`.
  - Uses `UNMARKED_SQL_FILTER_GUARD` single-PK lookup (`0` marked-row scans -> zero MAC taint on unmarked writes) and replay-idempotent digest checking (`0` redundant mutations on identical replay).
- **`CanRecordHistoricalBackfillReceipt` / `RecordHistoricalBackfillReceipt`:**
  - Validates active unexpired `ProtectedWindowBoundary` projection for the source's `datasetFamily` (`monday.alphapilot_historical.v1`) against current wall-clock time (`expired`/`revoked`/`missing` -> fail closed `409`).
  - Enforces **whole-partition `[partitionStartUtc, partitionEndUtc]` non-overlap** with every active protected window (`[windowStartUtc - purgeGapSeconds, windowEndUtc + purgeGapSeconds]`), rejects `excludedVenues` (`bybit`) and unindexed series/periods, requires `preservedAuthoritativeCount === conflictCount`, and stores bounded provenance receipts (capped at 50, replay-idempotent by `receiptId` + `receiptDigest`).
- **`QueryHistoricalDataSources`:**
  - Mandatory explicit PIT `asOf` (rejects `undefined`, `null`, `""`, or malformed timestamps), filters strictly on unmarked rows (`UNMARKED_SQL_FILTER_GUARD`) with `knownAt <= asOf`, supports filtering by `sourceId`, `sourceSlug`, `status`, `venue`, `symbol`, `granularity`, `seriesKind`, and guarantees raw JSON bit-for-bit invariance across principals and under restricted/future row injections.

---

## 5. Real Compliant Monthly Partition (`2026-07`) Isolated Docker `MondayV3` E2E Proof

Full machine-readable proof artifact: `research-pipeline/v3-rsi/alphapilot-real-backfill-proof.json` (generated by `research-pipeline/v3-rsi/alphapilot-real-backfill-driver.mjs` against isolated Docker `MondayV3`, with all raw Parquet downloads staged in `/tmp` and deleted upon completion).

### Real Partition & Before/After Backfill Metrics (`simulatedGap: true`)
- **Selected Real Partition:** `kline/1h/binance` period **`2026-07`** (`[2026-07-01T00:00:00.000Z, 2026-08-01T00:00:00.000Z)` — full **31-day margin** prior to earliest Monday protected window `2026-09-01T00:00:00.000Z`).
- **`sourceUri`:** `https://data.alphapilot.tech/kline/1h/binance/2026-07.parquet` (`13,731,013` bytes)
- **`partitionSha256`:** `3c082ee435e89fc293d5f4a48759f9877cb87162c2b0b857363adaa4674b864b`
- **`indexSha256` / `changelogRevision`:** `1e18e8ddfa34ab42b69e54af46bfda0520421c2cd6e0ebf9fbdfac66536cb377` / `2026-12-26`
- **Simulated Gap & Authoritative Conflict Setup (`simulatedGap: true`):**
  - Slice `[2026-07-10T00:00:00.000Z, 2026-07-11T00:00:00.000Z)` (`BTCUSDT`, `1h`, 24 expected slots) seeded from real July 2026 bars with **8 bars removed** (`[2026-07-10T06:00:00.000Z .. 2026-07-10T14:00:00.000Z)`) and **1 authoritative anchor bar** at `2026-07-10T02:00:00.000Z` shifted by `+0.50 USDT` (`63935.5` vs upstream `63935.0`).
- **Before Backfill:** `presentAuthoritativeSlots = 16`, `missingSlotCount = 8`, `detectedGaps = [{ startUtc: "2026-07-10T06:00:00.000Z", endUtc: "2026-07-10T14:00:00.000Z", missingSlots: 8 }]`.
- **After Backfill (Run #1):**
  - `httpRequestsSent = 1`, `filledSlotCount = 8`, `mergedSeriesLength = 24`, `remainingGaps = []`, `quarantinedAnomalyCount = 0`.
  - **Authoritative Conflict Preserved Untouched:** `conflictCount = 1`, `preservedAuthoritativeCount = 1`; bar `2026-07-10T02:00:00.000Z` kept `close = 63935.5` (upstream `63935.0` logged as conflict and never overwritten).
  - **`stagedOutputSha256`:** `9766bf716632df72ccbaf03901034c5eb1d93f3b52c412a38f70d44f3e0be715`
  - **`MondayV3` Provenance Receipt ID:** `gov:bf-rcpt:alphapilot:binance:btc:1h:2026-07:4d46afbe2961` (`receiptDigest: 720f87797bd334e01c6c66d09641b0785fd41f669afc2279fae78caae2d24532`, ontology revision = `2`).
- **Idempotent Re-Run (Run #2 & Already-Filled No-Op Run #3):**
  - Run #2 with identical simulated gap + warm `/tmp` staging cache: `httpRequestsSent = 0`, identical `stagedOutputSha256`, zero duplicate rows, **zero ontology revision drift (`revision: 2 -> 2`)**.
  - Run #3 against the already-filled 24-bar series: `detectedGaps = []`, `httpRequestsSent = 0`, `noop = true`.

### Zero-Request Negative Proofs (`httpRequestsSent === 0`)
| Negative Test Case | Outcome | Error Code | `httpRequestsSent` |
| --- | --- | --- | --- |
| `venue = "bybit"` (`BTCUSDT`, `1h`, `2026-07`) | Rejected fail-closed (zero fallback to Binance/Hyperliquid/crypto) | `unsupported_venue_no_cross_market_substitution` | **`0`** |
| `2026-08` monthly partition (end touches `2026-09-01T00:00:00Z` inside `24h` purge gap) | Rejected fail-closed before download | `partition_overlaps_protected_window` | **`0`** |
| `2026-09` monthly partition (overlaps R28/R8/R10 protected OOS/val) | Rejected fail-closed before download | `partition_overlaps_protected_window` | **`0`** |
| `2026-11` monthly partition (overlaps R31/R28/R8 protected OOS) | Rejected fail-closed before download | `partition_overlaps_protected_window` | **`0`** |
| `2026-12` monthly partition (overlaps sealed December holdout) | Rejected fail-closed before download | `partition_overlaps_protected_window` | **`0`** |
| `2026` yearly `1d` bundle (`2026-03` gap inside mixed `2026.parquet` spanning Sep-Dec) | Rejected fail-closed (mixed bundle refused) | `partition_overlaps_protected_window` | **`0`** |
| `2019-03` unknown pre-listing period | Rejected fail-closed | `partition_period_absent_from_official_index` | **`0`** |
| Missing / expired `ProtectedWindowBoundary` projection | Rejected fail-closed (`409` in `MondayV3` guard & `boundary_projection_expired` in Python gate) | `boundary_projection_expired` | **`0`** |

---

## 6. Automated Verification Suites & Reproducible Commands

All automated checks run 100% offline-deterministically without live external internet:

| Suite | Command | Exact Verified Output |
| --- | --- | --- |
| Package Build & Stale Check | `npm run build && npm run build -- --check` | Exit `0` (`0` stale artifacts; `definitionDigest: efc17dcbaac51f6f01c4927235c0269bed3a96a74fbb2f9f174d538d09f9d55c`, `implementation.mjs` SHA-256 `fdc18efed766470b444d692214d07d890257a30baa29d5463c134199d0ee618e`, `0` external imports / `0` external I/O) |
| Full Node Unit Suite | `PYTHONDONTWRITEBYTECODE=1 npm test` | Exit `0` (`tests 501, pass 498, skipped 3, fail 0`) |
| Offline Python Unit Suite | `PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s research-pipeline/v3-rsi -p 'test_*.py' -v` | Exit `0` (`Ran 16 tests in 0.665s — OK`, `0` `__pycache__`) |
| Isolated Docker `MondayV3` E2E | `PYTHONDONTWRITEBYTECODE=1 node --test solution-v3/tests/v3-runtime.e2e.mjs` | Exit `0` (`tests 8, pass 8, fail 0`) |
| Live Real `2026-07` Partition Proof | `PYTHONDONTWRITEBYTECODE=1 node research-pipeline/v3-rsi/alphapilot-real-backfill-driver.mjs` | Exit `0` (wrote `research-pipeline/v3-rsi/alphapilot-real-backfill-proof.json`, `/tmp` raw Parquet & throwaway Compose stack cleaned up) |

```bash
# 1. Rebuild & verify zero stale package artifacts / zero external imports or I/O in implementation.mjs
npm run build && npm run build -- --check

# 2. Full Node unit test suite (V1/V2/V3 definitions, guards, edits, queries, MAC zero-taint, PIT asOf, RBAC)
PYTHONDONTWRITEBYTECODE=1 npm test

# 3. Offline Python unit tests (gap detection, Bybit 0-HTTP block, protected/mixed/unknown partition 0-HTTP block,
#    duplicate & OHLC anomaly quarantine, authoritative conflict preservation, idempotency, repo-path guard)
PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s research-pipeline/v3-rsi -p 'test_*.py' -v

# 4. Isolated Docker MondayV3 runtime E2E suite (including offline AlphaPilot synthetic-fixture contract E2E)
PYTHONDONTWRITEBYTECODE=1 node --test solution-v3/tests/v3-runtime.e2e.mjs

# 5. (Optional live network proof) Re-run live AlphaPilot 2026-07 monthly partition Docker E2E proof
PYTHONDONTWRITEBYTECODE=1 node research-pipeline/v3-rsi/alphapilot-real-backfill-driver.mjs
```

---

## 7. Residual Limitations & Honest Boundaries
1. **Bybit Historical Gaps Remain Out-of-Scope for AlphaPilot:** Because AlphaPilot's official `index.json` has zero Bybit series (`bybitPresentInOfficialIndex: false`) and cross-market substitution is strictly forbidden, any Bybit historical gap must continue to be sourced from Monday's native Bybit collector (`funding_lake` / `market_data_lake`), never from AlphaPilot.
2. **Whole-Partition Purge Rejection for `2026-08` Monthly & `2026` Yearly Files:** Because `kline/1h/*` is partitioned monthly and `2026-08.parquet` spans `[2026-08-01T00:00:00Z, 2026-09-01T00:00:00Z)` (0s distance to `2026-09-01T00:00:00Z`, inside the `24h` purge margin), and `kline/1d/*` is partitioned yearly (`2026.parquet` mixes Jan–Aug with protected Sep–Dec), the whole-partition pre-download gate refuses both `2026-08` monthly and `2026` yearly files with `0` HTTP requests. Monthly partitions `<= 2026-07` (`>= 31` days clear of `2026-09-01T00:00:00Z`) are eligible.
3. **Live `MondayV3` Rollout Pending Owner / `Mike-1-1` Gate:** No live schema deploy or live write was executed against `monday-control-plane-gcp`; live registration requires rolling out this branch's `MondayV3` package first and then executing the proposed `RegisterHistoricalDataSource` + `RegisterProtectedWindowBoundary` actions under `operator` governance.
