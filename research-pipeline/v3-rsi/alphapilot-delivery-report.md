# AlphaPilot Historical Data Source Integration, `MondayV3` Registration & Governed On-Demand Backfill — Delivery Report

## 1. Branch, Mainline Sync (`origin/main @ 74a4bcc8`) & Conflict Resolution Summary
- **Repository:** `proerror77/monday-foundry-solution`
- **Branch:** `feat/v3-alphapilot-historical-source-backfill` (pushed ONLY to `origin`; **NO PR created, NO merge, NO live deploy, NO live `MondayV3` mutations**)
- **Exact Synced Base (`origin/main` & `git merge-base origin/main HEAD`):** `74a4bcc828783828c45742e7006460b67a7caeaa` (incorporating PR #151 P2 factor assets `7bc21e0b`, NBA shock PRs #153 `f0f9e92` / #154 `6430ad1` / #155 `aca117c`, and PR #156 `MondayV3 3.11.0` version bump `74a4bcc`)
- **Merge & Isolation Proof:** Cleanly merged `origin/main @ 74a4bcc828783828c45742e7006460b67a7caeaa` preserving 100% of NBA shock (`InspectPreGameShockOpportunities`, `research-pipeline/paper_engine/nba_shock_oag_sync.mjs` per-type `RelateV3DomainRecords`, `scripts/sync-nba-shock-oag.mjs`, `tests/nba-shock-oag-sync.test.mjs`), 100% of `MondayV3 3.11.0` P0–P2 (`Factor`, `FactorVersion`, all P0/P1/P2 handlers/guards/queries/tests), and 100% of AlphaPilot (`HistoricalDataSource`, all Round-1 & Round-2 fixes) with `0` remaining conflicts (`git merge-tree --write-tree origin/main HEAD` exits `0`). Zero raw downloaded market files (`.parquet`, `.csv`, `.zip`, `.npz`, `.gz`, `.pt`) or `__pycache__` committed to git.
- **Rebuilt `MondayV3 3.11.0` Package Digests & Counts (`solution-v3/package/manifest.json`):**
  - `definitionDigest`: `10c20b193942d68c6bb24a612d17a4b90d41de8fcb5c4539ad3b47ffd77b2241`
  - `implementation.mjs` SHA-256: `13e941d6456957d9fa491b4565eaa05742d1ad3d410b25538bb9d31dfc808a5e` (`0` external imports, `0` external network/file I/O, `0` unbounded relations)
  - Counts: `37` `objectTypes`, `87` bounded `linkTypes`, `115` `functionTypes` (including both `InspectPreGameShockOpportunities` and `QueryHistoricalDataSources`), `46` `actionTypes`, `31` `objectViews`

---

## 2. Primary-Source Fact Audit (AlphaPilot Official Index, Docs & Repository)

All primary sources were fetched and audited read-only into `/tmp` (outside git):

| Primary Source | Exact URL | Audited Fact |
| --- | --- | --- |
| Official Index | `https://data.alphapilot.tech/index.json` | Fetched `2026-12-26T15:16:48.934Z`; `3,988,291` bytes; SHA-256 `3ddc237347a5dc2c3e5188e085381ec12be78ff0d8f65fd8e2d8a3dd91278d9d` |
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
- **Object Type:** `HistoricalDataSource` (`Research` domain, primary key `sourceId`, `bitemporal: true`, governance-unmarked while all guards/queries filter marked `ValidationSplit` rows strictly via `UNMARKED_SQL_FILTER_GUARD`, append-only PIT `catalogHistoryJson`, implements `EvidenceBacked` & `Reviewable`, **zero unbounded relations**; raw market rows/blobs are never stored in Ontology).

| Object Type | Primary Key | Registered ID (AlphaPilot) | Single Catalog Writer | Backfill Receipt Writers | Authorized Readers | Denied Principals (`403`) |
| --- | --- | --- | --- | --- | --- | --- |
| `HistoricalDataSource` | `sourceId` | `gov:hist-src:alphapilot` | `operator` (`RegisterHistoricalDataSource`) | `research-agent`, `operator` (`RecordHistoricalBackfillReceipt`) | `research-agent`, `independent-evaluator`, `operator` (`QueryHistoricalDataSources`) | `market-intelligence-agent`, `trading-operations-agent`, `portfolio-risk-agent`, `strategy-deployment-agent`, unauthenticated/other roles |

### Enforced Guards & Query Invariants
- **`CanRegisterHistoricalDataSource` / `RegisterHistoricalDataSource`:**
  - Single-writer `operator` RBAC in both `solution-v3/policies/roles.json` and `solution-v3/handlers/guards.mjs` (rejecting omitted `principal`, arbitrary 64-hex `principal.role`, and non-operator principals `403`).
  - Validates HTTPS `indexUrl`/`docsUrl`/`repositoryUrl`, 64-hex `indexSha256`, causal ISO-8601 UTC `coverageStartUtc <= coverageEndUtc <= knownAt`, `createdAt <= knownAt` (zero slack), `upstreamUpdatedAt <= knownAt`, per-series `coverageEndUtc <= knownAt` & `syncedUntilUtc <= knownAt`, strict monotonic `knownAt > existing.knownAt` on non-identical updates (with append-only `catalogHistoryJson` preserving all prior PIT snapshots), disjoint `supportedVenues` vs `excludedVenues` (`bybit` explicitly excluded), closed JSON key allowlists + byte/depth/array bounds across `supportedSeriesJson` (`<= 65536`), `partitioningSpecJson` (`<= 16384`, `crossMarketSubstitutionAllowed === false`, `forbidMixedProtectedBundle === true`), and `knownIssuesJson` (`<= 65536`).
  - Uses `UNMARKED_SQL_FILTER_GUARD` (`0` marked-row scans -> zero MAC taint on unmarked writes) and replay-idempotent digest checking (`0` redundant mutations on identical replay).
- **`CanRecordHistoricalBackfillReceipt` / `RecordHistoricalBackfillReceipt`:**
  - Enforces wall-clock HEAD safety kill-switches (`sp.status === 'active'`, HEAD `supportedVenues` / `!excludedVenues`) AND resolves the verified governing catalog snapshot across `sp.catalogHistoryJson` matching `indexSha256` with `matchedSnap.status === 'active'` (`P1-R2-2`: routine daily catalog refreshes `H1 -> H2` do not break historical-`asOf` backfills stamped with active `H1`, while quarantined or unknown/forged `indexSha256` digests fail closed `409`).
  - Validates active unexpired `ProtectedWindowBoundary` projections (unioning multiple projections and enforcing rotation/stale-shadowing integrity) for the source's `datasetFamily` (`monday.alphapilot_historical.v1`) against current wall-clock time (`expired`/`corrupted`/`missing` -> fail closed `409`).
  - Strictly binds `partitionUnit` (`'month'` vs `'year'`, rejecting `'none'`), `matchedSeries.periods.includes(partitionPeriod)`, exact template-derived `sourceUri === expectedUri`, causal `recordedAt >= max(partitionEndUtc, gapEndUtc, matchedSnap.createdAt, matchedSnap.knownAt)`, canonicalized base coin `symbol`, in-partition `conflictTimestampsJson`, and closed `{ startUtc, endUtc, missingSlots }` `remainingGapsJson` inside `[gapStartUtc, gapEndUtc]`.
  - Includes normalized `recordedAt` and canonical `symbol` inside `receiptDigest`, rejects conflicting same-`receiptId` replays in the guard with **`409`** (never `500`), returns `200` no-op with `0` revision drift on exact replay, and enforces a hard fail-closed capacity bound (`MAX_BACKFILL_RECEIPTS = 64` -> `409`, zero silent eviction of historical receipts).
- **`QueryHistoricalDataSources`:**
  - Enforces least-privilege reader RBAC (`operator`, `research-agent`, `independent-evaluator` ONLY; `market-intelligence-agent`, `trading-operations-agent`, `portfolio-risk-agent`, and `strategy-deployment-agent` receive `403`).
  - Mandatory explicit PIT `asOf` (rejects `undefined`, `null`, `""`, or malformed timestamps), reconstructs source metadata and `status` (`active` / `quarantined` / `deprecated`) strictly from the latest snapshot in `catalogHistoryJson` with `knownAt <= asOf`, enforces exhaustive symbol membership only when complete `symbols` is present (preserving `USD`-suffixed coins like `FEUSD`/`FDUSD` and compound perp symbols like `BTCUSDT-PERP`/`BTC_USDT`), and guarantees raw JSON bit-for-bit invariance across principals and under restricted/future injections.

---

## 5. Real Compliant Monthly Partition (`2026-07`) Isolated Docker `MondayV3` E2E Proof

Full machine-readable proof artifact: `research-pipeline/v3-rsi/alphapilot-real-backfill-proof.json` (generated by `research-pipeline/v3-rsi/alphapilot-real-backfill-driver.mjs` against isolated Docker `MondayV3`, with all raw Parquet downloads staged in `/tmp` and deleted upon completion).

### Real Partition & Before/After Backfill Metrics (`simulatedGap: true`)
- **Selected Real Partition:** `kline/1h/binance` period **`2026-07`** (`[2026-07-01T00:00:00.000Z, 2026-08-01T00:00:00.000Z)` — full **31-day margin** prior to earliest Monday protected window `2026-09-01T00:00:00.000Z`).
- **`sourceUri`:** `https://data.alphapilot.tech/kline/1h/binance/2026-07.parquet` (`13,731,013` bytes)
- **`partitionSha256`:** `3c082ee435e89fc293d5f4a48759f9877cb87162c2b0b857363adaa4674b864b`
- **`indexSha256` / `changelogRevision`:** `3ddc237347a5dc2c3e5188e085381ec12be78ff0d8f65fd8e2d8a3dd91278d9d` / `2026-12-26`
- **Simulated Gap & Authoritative Conflict Setup (`simulatedGap: true`):**
  - Slice `[2026-07-10T00:00:00.000Z, 2026-07-11T00:00:00.000Z)` (`BTCUSDT`, `1h`, 24 expected slots) seeded from real July 2026 bars with **8 bars removed** (`[2026-07-10T06:00:00.000Z .. 2026-07-10T14:00:00.000Z)`) and **1 authoritative anchor bar** at `2026-07-10T02:00:00.000Z` shifted by `+0.50 USDT` (`63935.5` vs upstream `63935.0`).
- **Before Backfill:** `presentAuthoritativeSlots = 16`, `missingSlotCount = 8`, `detectedGaps = [{ startUtc: "2026-07-10T06:00:00.000Z", endUtc: "2026-07-10T14:00:00.000Z", missingSlots: 8 }]`.
- **After Backfill (Run #1):**
  - `httpRequestsSent = 1`, `filledSlotCount = 8`, `mergedSeriesLength = 24`, `remainingGaps = []`, `quarantinedAnomalyCount = 0`.
  - **Authoritative Conflict Preserved Untouched:** `conflictCount = 1`, `preservedAuthoritativeCount = 1`; bar `2026-07-10T02:00:00.000Z` kept `close = 63935.5` (upstream `63935.0` logged as conflict and never overwritten).
  - **`stagedOutputSha256`:** `9766bf716632df72ccbaf03901034c5eb1d93f3b52c412a38f70d44f3e0be715`
  - **`MondayV3` Provenance Receipt ID:** `gov:bf-rcpt:alphapilot:binance:btc:1h:2026-07:4d46afbe2961` (`receiptDigest: e0fd73f9696767763a83489cdb404523c53ba4cdfc6de597ac5d1b1ed6cf23c2`, ontology revision = `2`).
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
| Package Build & Stale Check | `npm run build && npm run build -- --check` | Exit `0` (`0` stale artifacts; `definitionDigest: 10c20b193942d68c6bb24a612d17a4b90d41de8fcb5c4539ad3b47ffd77b2241`, `implementation.mjs` SHA-256 `13e941d6456957d9fa491b4565eaa05742d1ad3d410b25538bb9d31dfc808a5e`, `37` `objectTypes`, `87` `linkTypes`, `115` `functionTypes`, `46` `actionTypes`, `31` `objectViews`, `0` external imports / `0` external I/O) |
| Full Node Unit Suite | `PYTHONDONTWRITEBYTECODE=1 npm test` | Exit `0` (`tests 508, pass 505, skipped 3, fail 0`) |
| NBA Shock OAG Non-Regression | `PYTHONDONTWRITEBYTECODE=1 node --test tests/nba-shock-oag-sync.test.mjs` | Exit `0` (`tests 2, pass 2, fail 0`) |
| Offline Python Unit Suite | `PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s research-pipeline/v3-rsi -p 'test_*.py' -v` | Exit `0` (`Ran 42 tests — OK`, `0` `__pycache__`) |
| Funding Restatement Dry-Run | `node research-pipeline/v3-rsi/restate_funding_v35_reports.mjs --dry-run` | Exit `0` |
| Isolated Docker `MondayV3` E2E | `PYTHONDONTWRITEBYTECODE=1 node --test solution-v3/tests/v3-runtime.e2e.mjs` | Exit `0` (`tests 9, pass 9, fail 0`) |
| Live Real `2026-07` Partition Proof | `PYTHONDONTWRITEBYTECODE=1 node research-pipeline/v3-rsi/alphapilot-real-backfill-driver.mjs` | Exit `0` (wrote `research-pipeline/v3-rsi/alphapilot-real-backfill-proof.json` with complete official `symbols` in `proposedPostRolloutRegistration`, `/tmp` raw Parquet & throwaway Compose stack cleaned up) |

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

---

## 8. Round-1 Adversarial Review Remediation Summary (`2 P0 + 5 P1 + 3 P2`)

| Finding | Fix Summary | Executable Regression Coverage |
| --- | --- | --- |
| **`P0-1`** | Added append-only PIT `catalogHistoryJson` on `HistoricalDataSource`; enforced `createdAt <= knownAt`, `upstreamUpdatedAt <= knownAt`, `coverageEndUtc <= knownAt`, per-series `coverageEndUtc/syncedUntilUtc <= knownAt`, and strict `knownAt > existing.knownAt` on non-identical updates; `QueryHistoricalDataSources` reconstructs source state & `status` strictly at `asOf`. | Unit (`handlers-and-runtime-v3.test.mjs`) & Live Docker (`v3-runtime.e2e.mjs`) Subcases 1/2/3 (`409` on backdated/same-ts update; `asOf = T_REG` retains `H1` & `active` after `T_UPD` refresh and `T_DEP` deprecation). |
| **`P0-2`** | Paginated ALL unmarked `ValidationSplit` `boundary_projection` rows in `consumeHistoricalSeriesWithBackfill`, validated via `resolveDatasetBoundaryProjection` in JS first, and passed all projections to `alphapilot_backfill.py` (`resolve_protected_window_boundary_projections`) to enforce the full union & rotation rules before any HTTP request. | Python (`test_alphapilot_backfill.py`) & Live Docker (`v3-runtime.e2e.mjs`): 2nd active boundary protecting `2026-07` blocks with `httpRequestsSent === 0`; older expired + newer rotated active succeeds; newer expired shadowing fails closed (`0` HTTP). |
| **`P1-1`** | Bound `partitionUnit` (`month` vs `year`, rejecting `none`), `matchedSeries.periods.includes(period)`, exact template `sourceUri === expectedUri`, `recordedAt >= max(partitionEndUtc, gapEndUtc, source.createdAt)`, in-partition `conflictTimestampsJson`, and closed in-gap `remainingGapsJson` in `CanRecordHistoricalBackfillReceipt`. | Unit & Live Docker: all 3 forged receipts (`2026-12.parquet` URI, fake `2026-07` on yearly `kline/1d/binance`, backdated `2020-01-01` + Dec `remainingGaps`) rejected `409`. |
| **`P1-2`** | Included normalized `recordedAt` in `receiptDigest` and moved replay-conflict + `MAX_BACKFILL_RECEIPTS = 64` capacity check into `CanRecordHistoricalBackfillReceipt` (`409`, never `500`, zero silent eviction). | Unit & Live Docker: mutated `filledSlotCount` or `recordedAt` -> `409`; exact replay -> `200` with `0` revision bump; 65th distinct receipt -> `409` leaving receipt #1 intact at early `asOf`. |
| **`P1-3`** | Emitted complete official `symbols` lists (`684` Binance coins, `34,321` chars `< 64 KB`) in `proposedPostRolloutRegistration.proposedPayload`; enforced exhaustive symbol filtering only when `symbols` is present; fixed `FEUSD`/`FDUSD`/`BTCUSDT-PERP`/`BTC_USDT` normalization. | Python, Unit, & Live Driver: `LINKUSDT`, `ADAUSDT`, `FEUSD` (`hyperliquid-spot`), `FDUSD`, `BTCUSDT-PERP`, `BTC_USDT`, `1000PEPEUSDT` all resolve cleanly. |
| **`P1-4`** | Enforced documented reader RBAC (`operator`, `research-agent`, `independent-evaluator`) in `QueryHistoricalDataSources` (`403` for `portfolio-risk-agent` & `strategy-deployment-agent`); removed omitted-`principal` and 64-hex `principal.role` bypasses in both write guards. | Unit & Live Docker: all 4 unauthorized reader roles get `403`; omitted `principal` and arbitrary 64-hex `principal.role` return `false`. |
| **`P1-5`** | Enforced `crossMarketSubstitutionAllowed === false`, string byte caps (`65536`/`16384`), closed key allowlists, forbidden raw-data key scan, and depth/array bounds in `CanRegisterHistoricalDataSource`; pre-filtered null Parquet `datetime`s to raise `BackfillGateError("all_null_parquet_datetimes")`. | Unit (`crossMarketSubstitutionAllowed: true` & inline `bars`/`rows` rejected) & Python (`test_p1_5_all_null_datetime_parquet_fails_closed_without_value_error`). |
| **`P2-1..3`** | Rebased cleanly onto `origin/main @ 7bc21e0b3766dfabad87dff95f0656f561433ba7` (`37` `objectTypes`, `87` `linkTypes`, `31` `objectViews`); aligned report/catalog constants; added sparse `8h` settlement interval support to `detect_gaps` for `funding/1h/binance`. | `git merge-base origin/main HEAD == 7bc21e0b...`; `test_p2_3_sparse_8h_binance_funding_backfills_cleanly_with_zero_fake_hourly_gaps` (`0` fake hourly gaps). |

---

## 9. Round-2 Adversarial Review Remediation Summary (`2 P1 + 2 P2`)

| Finding | Fix Summary | Executable Regression Coverage |
| --- | --- | --- |
| **`P1-R2-1`** | Added wall-clock HEAD `HistoricalDataSource` status & venue kill-switch check in `consumeHistoricalSeriesWithBackfill` strictly BEFORE spawning `alphapilot_backfill.py` (preserving 100% bit-for-bit PIT raw JSON invariance on `QueryHistoricalDataSources`), failing closed with `errorCode: 'inactive_or_quarantined_historical_data_source'`, `httpRequestsSent: 0`, and `rawFileWritten: false` whenever HEAD is quarantined/deprecated or the venue is revoked. | Live Docker (`v3-runtime.e2e.mjs`): quarantine at `T_QUAR`, backfill at historical `asOf = T_UPD` fails closed with `httpRequestsSent === 0` and `0` staging files written, while `QueryHistoricalDataSources(asOf = T_UPD)` raw JSON remains 100% bit-for-bit invariant. |
| **`P1-R2-2`** | Updated `CanRecordHistoricalBackfillReceipt` and `edits.RecordHistoricalBackfillReceipt` to enforce wall-clock HEAD `status === 'active'` + HEAD venue support while resolving the governing active snapshot across `sp.catalogHistoryJson` for `indexSha256` (`matchedSnap.status === 'active'`), validating `supportedSeriesJson`, `urlTemplate`, `changelogRevision`, and causal `recordedAt` against `matchedSnap`. | Unit (`handlers-and-runtime-v3.test.mjs`) & Live Docker (`v3-runtime.e2e.mjs`): after `H1 -> H2` refresh at `T_UPD`, historical `asOf = T_AFTER` backfill downloads & commits receipt with `H1` (`HTTP 200`), while forged `H_fake` and quarantined-snapshot digests reject `409`. |
| **`P2-R2-1`** | Canonicalized receipt `symbol` consistently across `CanRecordHistoricalBackfillReceipt`, `edits.RecordHistoricalBackfillReceipt` (`receiptDigest` synchronized 100%), and `QueryHistoricalDataSources` receipt filtering (`resolveCanonicalCoinHistQuery`). | Unit & Live Docker: direct receipt with `symbol: 'BTCUSDT'` replays idempotently as `'BTC'` (`0` revision bump) and returns identically under `QueryHistoricalDataSources({ symbol: 'BTC' })` and `{ symbol: 'BTCUSDT' }`. |
| **`P2-R2-2`** | Updated `consumeHistoricalSeriesWithBackfill` (and E2E fixture setup) to resolve `process.env.ALPHAPILOT_PYTHON_BIN \|\| process.env.PYTHON_BIN \|\| 'python3'` instead of hardcoding `'python3'`. | Exercised in offline unit & live Docker `v3-runtime.e2e.mjs` backfill execution. |

---

## 10. Mainline Sync (`origin/main @ 74a4bcc8`) Conflict Resolution Details

Merged `origin/main @ 74a4bcc828783828c45742e7006460b67a7caeaa` (PRs #153 `f0f9e92`, #154 `6430ad1`, #155 `aca117c`, and #156 `74a4bcc` `MondayV3 3.11.0` version bump) into `feat/v3-alphapilot-historical-source-backfill @ 84ba0c00b70b054f527b51e3ab7f713127eb31eb`:

| File | Merge Status | Manual Resolution & Verification |
| --- | --- | --- |
| `solution-v3/handlers/queries.mjs` | Conflict (`UU`) | Additive tail merge: retained full `QueryHistoricalDataSources` handler (including Round-1 & Round-2 RBAC, PIT `catalogHistoryJson` reconstruction, and receipt symbol canonicalization) followed by full `InspectPreGameShockOpportunities` handler from `origin/main`. |
| `solution-v3/ontology/agents.mjs` | Conflict (`UU`) | Additive `ResearchAgent.functions` merge: retained both `'InspectPreGameShockOpportunities'` (plus its instruction and `MarketIntelligenceAgent` / `IndependentEvaluatorAgent` bindings) and `'QueryHistoricalDataSources'`. |
| `solution-v3/package/implementation.mjs`, `manifest.json`, `mondayv3.package.json` | Generated (`UU`) | Regenerated deterministically from merged `solution-v3/` (`3.11.0`) sources via `npm run build && npm run build -- --check` (`definitionDigest: 10c20b193942d68c6bb24a612d17a4b90d41de8fcb5c4539ad3b47ffd77b2241`, `implementation.mjs` SHA-256 `13e941d6456957d9fa491b4565eaa05742d1ad3d410b25538bb9d31dfc808a5e`, `115` `functionTypes`). |
| `solution-v3/ontology/index.mjs`, `solution-v3/integrations/operations-config.mjs`, `solution-v3/integrations/venue-api-watch.mjs`, `solution-v3/tests/apollo-v3.test.mjs`, `solution-v3/tests/v3-runtime.e2e.mjs` | Auto-merged (`M`, PR #156) | Verified `3.10.0` -> `3.11.0` version bump merged cleanly with zero source conflicts. |
| `solution-v3/ontology/functions.mjs`, `solution-v3/tests/ontology-v3.test.mjs`, `package.json` | Auto-merged (`M`) | Manually inspected line-by-line: confirmed both `QueryHistoricalDataSources` and `InspectPreGameShockOpportunities` schemas, tests, and `sync:nba-shock-oag` script are preserved intact alongside `research-pipeline/paper_engine/nba_shock_oag_sync.mjs` (#155 per-type `RelateV3DomainRecords`), `scripts/sync-nba-shock-oag.mjs`, and `tests/nba-shock-oag-sync.test.mjs`. |

---

## 11. Round-3 Coordinator Review Remediation Summary (`3` Security Hardening Fixes)

| Finding | Fix Summary | Executable Regression Coverage |
| --- | --- | --- |
| **Fix #1: Fail-Closed Boundary Pagination** | Added configurable `maxBoundaryPages` (default `1000`, positive integer) and strict pagination completeness/cursor validation in `consumeHistoricalSeriesWithBackfill`, failing closed before spawning Python (`errorCode: 'incomplete_boundary_projection_pagination'`, `httpRequestsSent: 0`, `rawFileWritten: false`) on null/malformed pages, non-array `items`, non-string/empty `nextCursor`, repeated/cyclic cursors, or `maxBoundaryPages` exhaustion while `nextCursor` remains set. | Unit (`handlers-and-runtime-v3.test.mjs` step 14a–14c): truncated page cap (`maxBoundaryPages: 2`), cyclic cursor (`c1 -> c1`), malformed non-array/null pages, and invalid `maxBoundaryPages: 0` all fail closed with `httpRequestsSent === 0`. |
| **Fix #2: Zero-Redirect HTTPS Fetcher** | Replaced default `urlopen` in `alphapilot_backfill.py:default_https_fetcher` with `urllib.request.build_opener(_NoRedirectHandler())`, refusing all `301`/`302`/`303`/`307`/`308` redirects BEFORE issuing any request to `Location` and BEFORE reading any body (`BackfillGateError("http_redirect_refused")`), and verifying `200 <= status < 300` + exact URL match. | Python (`test_round3_fix2_http_redirects_301_302_303_307_308_refused_with_zero_target_hits`): local ephemeral `http.server` testing `301`/`302`/`303`/`307`/`308` redirects to mixed `2026.parquet` and sealed `2026-12.parquet` confirms `http_redirect_refused`, `0` target hits, and `0` staged bytes. |
| **Fix #3: Non-Downgradeable `24h` (`86,400s`) Purge Floor** | Enforced immutable `ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS = 86400` across `alphapilot_backfill.py`, `alphapilot-catalog.mjs`, `guards.mjs`, and `edits.mjs`: rejects caller `purge_gap_seconds` / `purge_margin_seconds` `< 86400` (`purge_margin_below_minimum_floor`, `0` HTTP; `409` in `CanRecordHistoricalBackfillReceipt`), requires `minPurgeGapSeconds >= 86400` in `CanRegisterHistoricalDataSource`, and floors every `ProtectedWindowBoundary` window's purge buffer to `max(86400, window.purgeGapSeconds)` in both Python and `CanRecordHistoricalBackfillReceipt`. | Python (`test_round3_fix3_*`), Unit (`handlers-and-runtime-v3.test.mjs` steps 13 & 14d), & Live Docker (`v3-runtime.e2e.mjs` step 9e): caller `< 86400` rejected (`0` HTTP / `409`); boundary window with `purgeGapSeconds: 0` or `3600` at `+12h` rejects partition (`0` HTTP / `409`); compliant `>= 24h` clear partition succeeds (`200`). |
