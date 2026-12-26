# MondayV3 P2 Delivery Report — R28 Factor Assets & Lineage

- **Repository:** `proerror77/monday-foundry-solution`
- **Base Commit (`main`):** `848598a996ccd7b863bbca06b51c13620575d12f`
- **Working Branch:** `feat/v3-p2-r28-factor-assets` (pushed ONLY to branch; NO PR thread resolution, NO PR comment, NO merge, NO production mutation)
- **Ontology Release:** `MondayV3` (`3.10.0`, definition digest `1238c866c278abe4e8649dc47ce521851b2eda843966d010ab64200213d7b73e`, implementation SHA-256 `3637913a6954cdb408c458ed808400ffc166c7e606be789c97b478cc656ff89a`, **0 external imports / 0 external I/O**, 36 objectTypes, 86 bounded linkTypes)
- **Machine-Verifiable Artifacts:**
  - Audited R28 Inventory: `research-pipeline/v3-rsi/r28-factor-inventory.json`
  - Isolated Docker E2E Contract Fixture Proof & Pre-Authorization Compliance Blocker Report (`syntheticIsolatedContractFixtures`): `research-pipeline/v3-rsi/p2-r28-factor-assets-proof.json`
  - Item #212 Real Source-Isolated Non-Sealed Local-CPU & Isolated Docker `MondayV3` Proof (`isSyntheticContractFixture: false`): `research-pipeline/v3-rsi/p2-r28-real-cpu-proof.json`

---

## 1. Empirically Audited R28 Inventory (Code-Verified)

Audited directly from `research-pipeline/pipeline_worker_r28_xs_dl_foundry.py` (pre-P2 SHA-256 `a72b3c6711246b9b1455de00eb986dcafdbe6936534a4fee673de8df3b49f844`, post-PR#151-fixes SHA-256 `82dc6cc51631d159d6f12bcfebb45f2406d4835623bd814f345806dd51514a00`), `research-pipeline/lib/weak_signal_optimizer.py` (`R28_CANONICAL_FEATURE_NAMES_52`), and `research-pipeline/ablation_r28_af_runner.py`.

### 1.1 Exact Counts & Horizon Mapping

| Dimension | Audited Value (Exact Code) |
| --- | --- |
| Dataset Family | `monday.bybit_1h_oi_funding_183d.v1` (`gs://monday-oi-research-2026/rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz`, SHA-256 `955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03`) |
| Data Window / Sealed Boundary | `2026-06-01T00:00:00Z .. 2026-12-01T00:00:00Z` (strictly `< 2026-12-08T00:00:00Z` sealed holdout; 36 Bybit linear perpetual symbols, `BTCUSDT` at index 0) |
| Bar Interval | `1h` (`NHOUR = 4392`) |
| Raw Logical Factors | **26** (`N_RAW_FEATS = 26`) |
| Transform Families | **2** (`cs_robust_z` cross-sectional median/1.4826×MAD clip `[-4, 4]` -> indices `0..25`; `ts_rolling_z_168h` causal 168h per-symbol rolling z-score std-floor `1e-4` clip `[-4, 4]` -> indices `26..51`) |
| Derived Tabular Features | **52** (`tab_52 = concat([cs_z_26, ts_z_26])`, verified 1:1 against `R28_CANONICAL_FEATURE_NAMES_52`) |
| Feature Lookback Windows | `{1h, 4h, 12h, 24h, 72h, 168h}` (max 168h = 7d; sequence window `SEQ_LEN = 48h`) |
| Target Forward Horizons | **`HORIZONS = (4, 12, 24)` (`["4h", "12h", "24h"]`)** cross-sectional net-of-funding total return (`px_ret - f_paid - mean_cs`, bps) |
| Purge Gap | **`PURGE_HOURS = 24`** (`>= max(HORIZONS)`) across train→val and val→oos |
| Rebalance Cadence Candidates | `{4h, 8h, 12h}` (default stitched fixed cadence `8h`) |
| Walk-Forward Folds | 3 expanding folds (`2026-09`, `2026-10`, `2026-11`; `tr_lo = 168`, 24h purge gaps) |

### 1.2 Complete 26 Raw Logical Factors → 52 Derived Features Table (Definition vs Transform Separated)

| # | Variable | Canonical Slug | Category | Inputs | Lookback | Logical Definition (Raw Factor) | AST Capable | Derived Features (2× = 52) |
| -: | --- | --- | --- | --- | -: | --- | --- | --- |
| 0 | `r1` | `r28_ret_1h` | `price_momentum` | `close` | 1h | `clip(1e4*log(c[t]/c[t-1]), -1000, 1000)` | `rust_factor_ast` | `cs_r28_ret_1h`, `ts_r28_ret_1h` |
| 1 | `r4` | `r28_ret_4h` | `price_momentum` | `close` | 4h | `clip(1e4*log(c[t]/c[t-4]), -1500, 1500)` | `rust_factor_ast` | `cs_r28_ret_4h`, `ts_r28_ret_4h` |
| 2 | `r12` | `r28_ret_12h` | `price_momentum` | `close` | 12h | `clip(1e4*log(c[t]/c[t-12]), -2000, 2000)` | `rust_factor_ast` | `cs_r28_ret_12h`, `ts_r28_ret_12h` |
| 3 | `r24` | `r28_ret_24h` | `price_momentum` | `close` | 24h | `clip(1e4*log(c[t]/c[t-24]), -2500, 2500)` | `rust_factor_ast` | `cs_r28_ret_24h`, `ts_r28_ret_24h` |
| 4 | `r72` | `r28_ret_72h` | `price_momentum` | `close` | 72h | `clip(1e4*log(c[t]/c[t-72]), -3500, 3500)` | `rust_factor_ast` | `cs_r28_ret_72h`, `ts_r28_ret_72h` |
| 5 | `r168` | `r28_ret_168h` | `price_momentum` | `close` | 168h | `clip(1e4*log(c[t]/c[t-168]), -5000, 5000)` | `rust_factor_ast` | `cs_r28_ret_168h`, `ts_r28_ret_168h` |
| 6 | `rel_btc_4` | `r28_rel_btc_4h` | `cross_sectional_macro` | `close`, `close[BTC]` | 4h | `r4 - r4[BTCUSDT]` | `python_panel_transform` | `cs_r28_rel_btc_4h`, `ts_r28_rel_btc_4h` |
| 7 | `rel_btc_24` | `r28_rel_btc_24h` | `cross_sectional_macro` | `close`, `close[BTC]` | 24h | `r24 - r24[BTCUSDT]` | `python_panel_transform` | `cs_r28_rel_btc_24h`, `ts_r28_rel_btc_24h` |
| 8 | `rel_btc_72` | `r28_rel_btc_72h` | `cross_sectional_macro` | `close`, `close[BTC]` | 72h | `r72 - r72[BTCUSDT]` | `python_panel_transform` | `cs_r28_rel_btc_72h`, `ts_r28_rel_btc_72h` |
| 9 | `rv12` | `r28_rv_12h` | `volatility` | `close` | 12h | `sqrt(rolling_mean(r1^2, 12) + 1e-6)` | `python_panel_transform` | `cs_r28_rv_12h`, `ts_r28_rv_12h` |
| 10 | `rv72` | `r28_rv_72h` | `volatility` | `close` | 72h | `sqrt(rolling_mean(r1^2, 72) + 1e-6)` | `python_panel_transform` | `cs_r28_rv_72h`, `ts_r28_rv_72h` |
| 11 | `vol_ratio` | `r28_vol_ratio` | `volatility` | `close` | 72h | `clip(rv12 / max(rv72, 1.0), 0.1, 5.0)` | `python_panel_transform` | `cs_r28_vol_ratio`, `ts_r28_vol_ratio` |
| 12 | `hl_range_4` | `r28_hl_range_4h` | `volatility` | `high`, `low`, `close` | 4h | `clip(1e4*(max4(h)-min4(lo))/max(c,1e-12), 0, 2000)` | `python_panel_transform` | `cs_r28_hl_range_4h`, `ts_r28_hl_range_4h` |
| 13 | `close_pos_24` | `r28_close_pos_24h` | `volatility` | `high`, `low`, `close` | 24h | `where(hi24-lo24>1e-12, 2*(c-lo24)/(hi24-lo24)-1, 0)` | `python_panel_transform` | `cs_r28_close_pos_24h`, `ts_r28_close_pos_24h` |
| 14 | `fund_last_bps` | `r28_fund_last_bps` | `funding_carry` | `funding_last` | 1h | `clip(funding_last * 1e4, -50, 50)` | `rust_factor_ast` | `cs_r28_fund_last_bps`, `ts_r28_fund_last_bps` |
| 15 | `fund_cum_24` | `r28_fund_cum_24h` | `funding_carry` | `funding_bar` | 24h | `clip(rolling_sum(funding_bar*1e4, 24), -150, 150)` | `rust_factor_ast` | `cs_r28_fund_cum_24h`, `ts_r28_fund_cum_24h` |
| 16 | `fund_cum_72` | `r28_fund_cum_72h` | `funding_carry` | `funding_bar` | 72h | `clip(rolling_sum(funding_bar*1e4, 72), -400, 400)` | `rust_factor_ast` | `cs_r28_fund_cum_72h`, `ts_r28_fund_cum_72h` |
| 17 | `prem_bps` | `r28_prem_bps` | `basis_premium` | `premium` | 1h | `clip(premium * 1e4, -150, 150)` | `rust_factor_ast` | `cs_r28_prem_bps`, `ts_r28_prem_bps` |
| 18 | `prem_ma24` | `r28_prem_ma_24h` | `basis_premium` | `premium` | 24h | `rolling_mean(prem_bps, 24)` | `rust_factor_ast` | `cs_r28_prem_ma_24h`, `ts_r28_prem_ma_24h` |
| 19 | `prem_diff24` | `r28_prem_diff_24h` | `basis_premium` | `premium` | 24h | `prem_bps - rolling_mean(prem_bps, 24)` | `rust_factor_ast` | `cs_r28_prem_diff_24h`, `ts_r28_prem_diff_24h` |
| 20 | `oi_r4` | `r28_oi_ret_4h` | `open_interest` | `open_interest` | 4h | `clip(1e4*log(oi[t]/oi[t-4]), -1500, 1500)` | `rust_factor_ast` | `cs_r28_oi_ret_4h`, `ts_r28_oi_ret_4h` |
| 21 | `oi_r24` | `r28_oi_ret_24h` | `open_interest` | `open_interest` | 24h | `clip(1e4*log(oi[t]/oi[t-24]), -2500, 2500)` | `rust_factor_ast` | `cs_r28_oi_ret_24h`, `ts_r28_oi_ret_24h` |
| 22 | `oi_r72` | `r28_oi_ret_72h` | `open_interest` | `open_interest` | 72h | `clip(1e4*log(oi[t]/oi[t-72]), -3500, 3500)` | `rust_factor_ast` | `cs_r28_oi_ret_72h`, `ts_r28_oi_ret_72h` |
| 23 | `oi_x_ret24` | `r28_oi_x_ret_24h` | `open_interest` | `open_interest`, `close` | 24h | `sign(oi_r24)*log1p(|oi_r24|)*sign(r24)*log1p(|r24|)` | `python_panel_transform` | `cs_r28_oi_x_ret_24h`, `ts_r28_oi_x_ret_24h` |
| 24 | `log_tv24` | `r28_log_tv24` | `liquidity_microstructure` | `turnover` | 24h | `log1p(rolling_sum(turnover, 24))` | `python_panel_transform` | `cs_r28_log_tv24`, `ts_r28_log_tv24` |
| 25 | `tv_surge` | `r28_tv_surge` | `liquidity_microstructure` | `turnover` | 72h | `clip(log((mean4(tv)+1)/(mean72(tv)+1)), -4, 4)` | `python_panel_transform` | `cs_r28_tv_surge`, `ts_r28_tv_surge` |

---

## 2. Explicit Ownership Matrix (`MondayV3` Research Domain)

| Object / Action | Authoritative Source | Permitted Writers (`roles.json` + Guards) | Permitted Readers | Denied Writers (Verified) |
| --- | --- | --- | --- | --- |
| `Factor` (`gov:factor:<family>:<slug>`) | Governed Action `RegisterFactor` / `UpdateFactorStatus` | `RegisterFactor`: `research-agent`, `operator`; `UpdateFactorStatus`: `independent-evaluator`, `operator` | `research-agent`, `independent-evaluator`, `operator`, `portfolio-risk-agent`, `strategy-deployment-agent` (Research domain, zero sealed rows) | `trading-operations-agent`, `portfolio-risk-agent`, `market-intelligence-agent`, `strategy-deployment-agent`; `research-agent` denied on `UpdateFactorStatus` |
| `FactorVersion` (`gov:factor-version:<slug>:<ver>`) | Governed Action `RegisterFactorVersion` (strictly immutable content fields) | `RegisterFactorVersion` & `RecordModelFactorConsumption`: `research-agent`, `operator`; `RecordFactorEvaluation`: `independent-evaluator`, `operator` | Same Research-domain readers via `QueryFactorAssets` / `QueryModelFactorLineage` (strict PIT `asOf` + MAC) | `trading-operations-agent`, `portfolio-risk-agent`, `market-intelligence-agent`, `strategy-deployment-agent`; `research-agent` denied on `RecordFactorEvaluation` |

---

## 3. Coordinator Review Fix Round 3 — Workstream A & Workstream B

### 3.1 Workstream A1 — Cryptographic Git-to-Disk Code Provenance (Zero Self-Attestation)
- Eliminated self-attesting `code_commit_sha` / `pinned_sha` / env vars in `research-pipeline/v3-rsi/r28_factor_lineage.py` and `research-pipeline/v3-rsi/r28-factor-adapter.mjs`. Caller/env commits are recorded strictly as untrusted `declaredCodeCommitSha`.
- `codeProvenanceStatus: "verified"` + non-null `codeCommitSha` is emitted **only** when live git cryptographically proves: `git rev-parse --show-toplevel`, regular file strictly inside repo root, exact `trackedRepoRelativePath` match, `git rev-parse --verify <sha>^{commit}` & `HEAD` match, binary `sha256(git cat-file -p <sha>:<relpath>) === codeDigest`, and clean tracked source file + clean git worktree.
- Both Python `verify_r28_execution_manifest` and JS `verifyR28ExecutionManifest` independently re-verify disk + live git whenever a manifest claims `verified` (or `requireVerifiedCodeCommit: true`), rejecting forged claims and never upgrading an `"unverified"` manifest (`verified_files_unverified_commit` when `requireVerifiedCodeCommit: false`).

### 3.2 Workstream A2 — Executed-in-Memory vs Exported-Artifact Arm Separation
- `pipeline_worker_r28_xs_dl_foundry.py`, `r28_factor_lineage.py`, and `r28-factor-adapter.mjs` now explicitly distinguish:
  - `executed` (`true|false`), `artifactsExported` (`true|false`), `exportScope` (`not_executed | executed_in_memory_only | exported_winner_only | exported_arm`), and `eligibleForModelArtifactConsumption` (`true` only for verified exported arms).
  - `executionEvidence.executedArms` (all 6 arms trained/evaluated in memory) vs `executionEvidence.exportedArtifactArms` (only the winning/exported arm(s) with verified materialized files on disk).
- Both Python and JS verifiers reject any `executed_in_memory_only` arm that smuggles artifacts, claims `eligibleForModelArtifactConsumption: true`, or appears in `exportedArtifactArms`.

### 3.3 Workstream A3 — All 6 Mandatory Parity Regression Tests Proven in BOTH Python & JS
1. Valid-format 40-hex nonexistent SHA & real earlier commit SHA with different blob -> `unverified` at emit, rejected when forged as `verified`.
2. Dirty source file (even with `declaredCodeCommitSha = HEAD`) -> `unverified` (`dirty_source_file`, `commit_blob_digest_mismatch`), rejected when forged as `verified`.
3. No git repo (even with 40-hex declared SHA) -> `unverified` (`git_unavailable_or_not_a_repo`), `verified_files_unverified_commit` when optional, rejected when forged as `verified`.
4. Path mismatch (`trackedRepoRelativePath` mismatch) -> `unverified`, rejected when forged as `verified`.
5. Genuine positive (`真实正例`: clean committed tracked file in isolated temp git repo at `HEAD` with exact blob match) -> `codeProvenanceStatus: "verified"`, passes both Python & JS with `requireVerifiedCodeCommit: true`.
6. Executed-in-memory (5 arms) vs exported-winner-only (1 arm, 4 verified files) -> `checkedExecutedArms.length === 6`, `checkedExportedArtifactArms === ["arm1_lgbm_xs_3seed"]`, smuggling rejected by both Python & JS.

### 3.4 Workstream B — Direct Live `MondayV3` Protected Boundaries & Authoritative Evaluator / Raw Collector Read-Only Audit
- **Direct Live `MondayV3` Audit (NOT local `MondayV2`!):** Queried `monday-control-plane-gcp` (`asia-northeast1-b`, loopback `127.0.0.1:4780`, `GET /health` + read-only `POST /ontology/query` on `MondayV3` `ValidationSplit` & `Study`, zero writes, zero `SEALED_HOLDOUT` content rows read):
  - Live `MondayV3` release: `ontologyRelease = ee88fbf7c12fcd3e2aa2ce73ee61c3b63efcd673cfc58c10b8484b25731c28f9`, `definitionDigest = 42f706b4323d6e7123b2d4f789b54cdfe6198878d4f7e31b97892912e4bf5b7c`, `implementationDigest = f0921250e26b69bc33a40a84b0bcb858a958448ffa01731eabcf2f5dc46210e2`.
  - Audited **all 29 live `MondayV3` `ValidationSplit`s** (`20` unmarked visible to `research-agent` + `9` marked `SEALED_HOLDOUT`/`FOLD_VALIDATION` window-metadata-only, `0` published `ProtectedWindowBoundary` projections, `17` `Study` objects with `0` R28 studies).
  - Every live `MondayV3` split currently carries `datasetFamily: null` (globally applicable under fail-closed containment), with protected windows starting at **`2026-09-01T00:00:00.000Z`** (`src:research:split:oi-vol:validation` Sep–Oct, `src:split:r31-val-30d-oct` Oct `FOLD_VALIDATION`, `src:research:split:oi-vol:holdout` Nov holdout, `src:split:r31-oos-30d-nov` Nov `FOLD_VALIDATION`, `src:split:r31-inner-dev-dec1-7` Dec 1–7, `gov:split:dec-2026-sealed-holdout` / `r31` / `r30` Dec 8–31, `funding-outerloop` Dec 22–25).
- **Authoritative Evaluator & Raw Collector Read-Only Catalog Audit:**
  - **Result: `exposesDateSlicedNonSealedR28Bybit1hExport = false`.**
  - Checked `proerror77/monday:rust_hft/research-core/` (legacy offline materializer/DuckDB retired under ADR-0006), `proerror77/monday:rust_hft/tools/collector/src/bin/` (Binance fee/USD-M, Bybit options, Polymarket/NBA only), `proerror77/monday:rust_hft/tools/foundry-seam/src/bin/` (bundle sign/executor/manifest export only), `proerror77/monday:python/xs_multi_alpha/market_data.py` (live public REST client for closed UTC days only), `monday-market-collector-gcp` (`multi_stream_collector` starts `2026-12-01T16:00:00Z`, 100% inside live Dec protected windows), `monday-control-plane-gcp` systemd services (Dec 17+ `funding_lake` backtest worker only; `/var/lib/monday-foundry/` is `0700` Permission denied), and `gs://monday-oi-research-2026/` (only monolithic `bybit_1h_oi_funding_183d_36sym.npz` spanning `2026-06-01..2026-12-01` — **NOT downloaded**).
- **Case B Minimum Required Permissions & Input Specification (Reserving 24h Purge + 24h Max Label Horizon = 48h on Close-Time `availableAt = open_ts + 1h`):**
  - Earliest live `MondayV3` protected window start: `2026-09-01T00:00:00.000Z` (`src:research:split:oi-vol:validation`).
  - Required shard cutoff: **`max_shard_bar_availableAt <= 2026-08-31T00:00:00.000Z`** (`max_shard_bar_open <= 2026-08-30T23:00:00.000Z`, `+ 24h purge <= 2026-09-01T00:00:00.000Z`) and **`max_decision_bar_availableAt <= 2026-08-30T00:00:00.000Z`** (`max_decision_bar_open <= 2026-08-29T23:00:00.000Z`, `+ 24h label + 24h purge <= 2026-09-01T00:00:00.000Z`).
  - Required schema: 36 Bybit perpetuals (`BTCUSDT` at index 0), `1h` bars (`NHOUR = 2184`, `open_ts` `2026-06-01T00:00:00.000Z..2026-08-30T23:00:00.000Z`, `available_at_ms = open_ts + 3,600,000` `2026-06-01T01:00:00.000Z..2026-08-31T00:00:00.000Z`), arrays `open, high, low, close, volume, turnover, open_interest, funding_last, funding_bar, premium`, with verified SHA-256 manifest + `independent-evaluator` publishing a live `ProtectedWindowBoundary` projection for `monday.bybit_1h_oi_funding_183d.v1`.
  - All isolated Docker E2E contract fixtures remain explicitly labeled `syntheticIsolatedContractFixtures` (zero fabricated real market metrics).

---

## 4. PR #151 Codex Review Threads (All 5 Closed with Unit + Live Docker + Offline E2E Proofs)

| Thread | Severity | Root Fix | Verification Proof |
| --- | --- | --- | --- |
| Thread 1 (`PRRT_kwDOWE_xWM7I8e8y`) | **P1** | Extracted `resolve_worker_bundle_spec` & `build_worker_bundle_tar` in `research-pipeline/colab_gpu_aip_adapter.py` packaging `v3-rsi/r28_factor_lineage.py` + `v3-rsi/r28-factor-inventory.json` for `monday_xs_dl_4h_v1` (fail-closed on missing file); guarded optional `lightgbm` import in `pipeline_worker_r28_xs_dl_foundry.py`. | `test_colab_bundle_unpacked_offline_non_repo_e2e` builds real `.tar.gz`, unpacks into fresh non-git temp dir, runs isolated `python3 -I` subprocess calling `export_r28_policy_artifacts`, emits 26 factors / 52 features, `codeProvenanceStatus: "unverified"`, verified `ok: true` (`verified_files_unverified_commit`) in both Python & JS. |
| Thread 2 (`PRRT_kwDOWE_xWM7I8e83`) | **P1** | Removed unbounded `FactorVersionFactor` linkType (`AGENTS.md L33`): converted `FactorVersion.factorRef` to required scalar `history('Factor', ...)` key in `solution-v3/ontology/domains/research.mjs`, removed `FactorVersionFactor` link creation in `edits.mjs`, updated `operations-config.mjs` ObjectViews, and retained O(1) bounded `FactorLatestVersion` (`one`-cardinality). | `ontology-v3.test.mjs` asserts `36` objectTypes, `86` linkTypes, `FactorVersionFactor` absent, `FactorLatestVersion` cardinality `one`, zero `Factor.versions` navigation; unit & live Docker E2E confirm zero `FactorVersionFactor` edges created. |
| Thread 3 (`PRRT_kwDOWE_xWM7I8e81`) | **P2** | Added atomic `replaceSingleLinkEdit` in `solution-v3/handlers/edits.mjs` so `RecordFactorEvaluation(..., updateFactorStatus: true)` and `UpdateFactorStatus` unlink prior single-value `FactorFalsifyingEvaluation` / `FactorFalsifyingDirective` edges before linking the latest one while preserving full history in `Factor.statusLedgerJson`. | Unit + live isolated Docker E2E falsify the same `Factor` twice (including privileged `operator` alongside marked rows): HTTP `200`, zero `Link cardinality exceeded`, latest single-value links updated, `statusLedgerJson` retains both entries, PIT `asOf = T1` returns Report #1, and `research-agent` reads the `operator`-written `Factor` cleanly (zero MAC taint). |
| Thread 4 (`PRRT_kwDOWE_xWM7I8e85`) | **P2** | Exported shared deterministic comparators `compareFactorEvaluationLedgerEntries` and `compareFactorStatusLedgerEntries` in `factor-assets-validator.mjs` used identically in `guards.mjs`, `edits.mjs`, and `queries.mjs`; derived stored `FactorVersion` & `Factor` state strictly from the chronologically latest ledger entry and allowed out-of-order / same-timestamp distinct reports in `CanRecordFactorEvaluation`. | Unit + live isolated Docker E2E prove: Sep 4 `falsified_retained` followed by Sep 2 `evaluated_supported` never regresses stored state while PIT `asOf = Sep 3` returns `evaluated_supported`; same-timestamp `[A, B]` vs `[B, A]` produce identical stored state & query output; out-of-order replay is a strict `200` no-op with 0 revision bump. |
| Thread 5 (`PRRT_kwDOWE_xWM7I8e84`) | **P2** | Fixed `QueryModelFactorLineage` in `solution-v3/handlers/queries.mjs` (`if (studyId && v.studyRef !== studyId && matchingConsumers.length === 0) continue;`) so unscoped versions (`studyRef: null`) never bypass `studyId` filtering when no reverse filter is passed. | Unit + live isolated Docker E2E prove unscoped version with 0 consumers returns `0` matches for `studyId`, unscoped version consumed only by `studyA` returns `0` for `studyB`, and returns exact `1` factor / `1` version / `1` consumer for `studyA`. |
| Final Pre-Merge Polish | **Polish** | Exported shared `compareFactorVersionChronology` (`knownAt -> createdAt -> factorVersionId`) in `factor-assets-validator.mjs`, used identically in `RegisterFactorVersion` (`edits.mjs`) and `QueryFactorAssets` / `QueryModelFactorLineage` (`queries.mjs`) so out-of-order older versions never regress `Factor.latestVersionRef` or `FactorLatestVersion`; calibrated all `sourceLines` in `r28-factor-inventory.json` against live `pipeline_worker_r28_xs_dl_foundry.py` (SHA-256 unchanged at `82dc6cc51631d159d6f12bcfebb45f2406d4835623bd814f345806dd51514a00`). | Unit + live Docker E2E verify newer-first then older, same-timestamp `[vA,vB]` vs `[vB,vA]` direct `Factor` + `FactorLatestVersion` edge + query convergence, idempotent replay with 0 revision bump, and privileged `operator` zero MAC taint; `test_inventory_source_lines_match_live_worker_exact` programmatically verifies every `sourceLines` anchor against live worker bytes. |

---

## 5. Verification Matrix (All Exit Code 0)

| Check | Result |
| --- | --- |
| `npm run build && npm run build -- --check` | **PASS** (0 stale artifacts; `MondayV3 3.10.0`, 36 objectTypes, 86 linkTypes, **0 external imports / 0 external I/O** in `solution-v3/package/implementation.mjs`) |
| `PYTHONDONTWRITEBYTECODE=1 npm test` | **PASS** (**501 pass, 0 fail**, 3 pre-existing skipped; 504 total) |
| `PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s research-pipeline/v3-rsi -p "test_*.py" -v` | **PASS** (**29/29 OK**, 0 failures, 0 `__pycache__`, including offline unpacked Colab bundle non-repo E2E, exact `sourceLines` calibration check, all +1h `availableAt` boundary violation rejections, and honest December timestamp / no-August-backdating tests) |
| `node research-pipeline/v3-rsi/restate_funding_v35_reports.mjs --dry-run` | **PASS** (exit 0) |
| `P2_PROOF_OUT=research-pipeline/v3-rsi/p2-r28-factor-assets-proof.json node --test solution-v3/tests/v3-runtime.e2e.mjs` | **PASS** (**8/8 live isolated Docker E2E tests pass, 0 fail**) |

---

## 6. Item #212 Authorized Non-Sealed R28 Export & Local-CPU Real Cross-Model Proof (`isSyntheticContractFixture: false`)

Under explicit Owner authorization (`item:212`, `e3954`, dispatched via `msg_118b0a0e9285`), a strictly source-isolated non-sealed Bybit 1h shard enforcing **bar close-time `availableAt = open_ts + 1h <= 2026-08-31T00:00:00Z`** (`NHOUR = 2184`, `open_ts <= 2026-08-30T23:00:00Z`) was reconstructed directly from Bybit V5 public REST APIs (ZERO monolithic/mixed `.npz` or sealed holdout reads), uploaded to a brand-new private GCS prefix with full SHA-256 readback verification, consumed on local CPU (ZERO GPU, ZERO paid cloud resources) to run real R28 factor computation, real `pre_all_costs` factor evaluations, and real 2-model-family consumption with **real 24.0h post-label-`availableAt` purges** on every outer and inner split, and ingested into a fresh isolated Docker `MondayV3` container with **honest real December 2026 generation/registration timestamps** and two-stage PIT `asOf` verification. Full machine-verifiable evidence is recorded in `research-pipeline/v3-rsi/p2-r28-real-cpu-proof.json` (strictly distinguished from `syntheticIsolatedContractFixtures` in `p2-r28-factor-assets-proof.json`).

### 6.1 Source-Isolated Non-Sealed GCS Export, Superseded Prefix Record & Readback Verification

| Field | Verified Value |
| --- | --- |
| Live `MondayV3` Re-Verification | `monday-control-plane-gcp` (`127.0.0.1:4780`, read-only metadata query only): 29 `ValidationSplit`s (20 research-visible + 9 marked), 0 `ProtectedWindowBoundary` objects, earliest protected window **`2026-09-01T00:00:00.000Z`** (`src:research:split:oi-vol:validation`) |
| Superseded Prior GCS Prefix (Preserved Untouched) | `gs://monday-oi-research-2026/non-sealed-exports/r28-bybit-1h-20260601-20260831-item212-20261226T025424Z/` (`preservedUntouched: true`, **`nonAcceptanceSupersededByAvailableAtFix: true`** — prior shard included bar `open_ts = 2026-08-31T00:00:00Z` whose close `availableAt = 2026-08-31T01:00:00Z` left only `23.0h` before `2026-09-01T00:00:00Z`; untouched and excluded from acceptance) |
| Active Brand-New Private GCS Prefix | `gs://monday-oi-research-2026/non-sealed-exports/r28-bybit-1h-20260601-20260830t23-avail20260831t00-item212-20261226T034746Z/` (IAM verified private: `publicMembersCount = 0`, uploaded with `--no-clobber`) |
| Exported `.npz` Object | `.../bybit_1h_oi_funding_20260601_20260830t23_avail20260831t00_36sym.npz` (`2,835,776` bytes, SHA-256 `ab8290ad87b251ad3ad3adec840b4511794772938a7376db4c6be8fa9efb3ba1`, readback verified; stores both `timestamps_ms` and `available_at_ms = timestamps_ms + 3,600,000`) |
| Exported Manifest Object | `.../export_manifest.json` (`48,610` bytes, SHA-256 `e4cdc32243733f35988cd4f5fc6d503b53a49333cc8c157e17350dc212d05abe`, readback verified) |
| Server-Side Endpoint Causal Contract | `reconstructed_from_bybit_v5_public_rest_source_isolated` (`isByteCutOfHistorical183dArchive: false`, `monolithic183dArchiveDownloaded: false`): `/v5/market/kline` & `/v5/market/premium-index-price-kline` strictly bounded to `open_ts in [2026-06-01T00:00:00Z, 2026-08-30T23:00:00Z]` (`[1780272000000, 1788130800000]`, `availableAt <= 2026-08-31T00:00:00Z`); `/v5/market/open-interest` (`intervalTime=1h` instantaneous snapshot timestamps) strictly bounded to `[2026-06-01T01:00:00Z, 2026-08-31T00:00:00Z]` (`[1780275600000, 1788134400000]`) aligned to `available_at_ms[i]`; `/v5/market/funding/history` strictly bounded to `[2026-06-01T00:00:00Z, 2026-08-31T00:00:00Z]` mapped causally via half-open `(open_ts[i], available_at_ms[i]]` into `funding_bar[i]` (with `2026-06-01T00:00:00Z` boundary seeding `funding_last[0..]`, `funding_ts <= available_at_ms[i] <= 2026-08-31T00:00:00Z` asserted on every event) |
| Exact Verified UTC Window & Quality | `NHOUR = 2184` (`0..2183`), `open_ts = 2026-06-01T00:00:00Z..2026-08-30T23:00:00Z`, `availableAt = 2026-06-01T01:00:00Z..2026-08-31T00:00:00Z`, `availableAtExceedingCutoffCount = 0`, 36 symbols (`symbols[0] == "BTCUSDT"`), **100.00% coverage** across all 78,624 symbol-hours (`0` missing kline/OI/premium slots, `0` non-finite values, `13,140` fetched settlements = `36` `00:00Z` boundary seeds + `13,104` in-bar settlement bars, `0` leading-zero bars) |

### 6.2 `timeVerificationTable` (`时间核对表` — Market `availableAt` Isolation & Honest December V3 Timestamps)

#### 6.2.1 Market Bar Open-Time, Close-Time `availableAt` & Real 24.0h Post-Label Purge Timeline

| Segment | Index Range (`Bars`) | Bar Open Range (`UTC`) | Bar / Decision `availableAt` Range (`UTC`) | Max `+24h` Label Bar (`open` → `label_availableAt`) | Post-Label `availableAt` Purge Verification |
| --- | --- | --- | --- | --- | --- |
| `shard_grid` | `0..2183` (`2,184`) | `2026-06-01T00:00:00Z .. 2026-08-30T23:00:00Z` | `2026-06-01T01:00:00Z .. 2026-08-31T00:00:00Z` | — | Max observable market `availableAt = 2026-08-31T00:00:00Z` (**`24.0h`** before `2026-09-01T00:00:00Z`) |
| `warmup` | `0..167` (`168`) | `2026-06-01T00:00:00Z .. 2026-06-07T23:00:00Z` | `2026-06-01T01:00:00Z .. 2026-06-08T00:00:00Z` | — | `168h` causal feature lookback warmup |
| `train_outer` | `168..1415` (`1,248`) | `2026-06-08T00:00:00Z .. 2026-07-29T23:00:00Z` | `2026-06-08T01:00:00Z .. 2026-07-30T00:00:00Z` | `idx 1439`: `2026-07-30T23:00:00Z` → **`2026-07-31T00:00:00Z`** | `ValidationSplit.rangeFrom..rangeTo = 2026-06-08T00:00:00.000Z..2026-07-31T00:00:00.000Z` |
| `tcn_inner_tr` | `168..1151` (`984`) | `2026-06-08T00:00:00Z .. 2026-07-18T23:00:00Z` | `2026-06-08T01:00:00Z .. 2026-07-19T00:00:00Z` | `idx 1175`: `2026-07-19T23:00:00Z` → **`2026-07-20T00:00:00Z`** | Inner TCN training slice strictly inside `train` |
| `tcn_internal_24h_purge` | `1176..1199` (`24`) | `2026-07-20T00:00:00Z .. 2026-07-20T23:00:00Z` | `2026-07-20T01:00:00Z .. 2026-07-21T00:00:00Z` | — | `es_first_open (2026-07-21T00:00Z) - tr_max_label_availableAt (2026-07-20T00:00Z) ==` **`24.0h`** (`es_first_avail - tr_max_label_avail == 25.0h`) |
| `tcn_inner_es` | `1200..1415` (`216`) | `2026-07-21T00:00:00Z .. 2026-07-29T23:00:00Z` | `2026-07-21T01:00:00Z .. 2026-07-30T00:00:00Z` | `idx 1439`: `2026-07-30T23:00:00Z` → **`2026-07-31T00:00:00Z`** | Inner TCN early-stop slice strictly inside `train` |
| `arm0b_inner_cv_folds` (3 folds) | `168..407`→`456..775`; `168..727`→`776..1095`; `168..1047`→`1096..1415` | Inside `2026-06-08T00:00Z .. 2026-07-29T23:00Z` | Inside `2026-06-08T01:00Z .. 2026-07-30T00:00Z` | Max label `idx 1439` → `2026-07-31T00:00:00Z` | Index gap `48h` (`24h` label + `24h` purge): every fold enforces `val_first_open - itr_max_label_availableAt ==` **`24.0h`** |
| `train_to_inner_dev_24h_purge` | `1440..1463` (`24`) | `2026-07-31T00:00:00Z .. 2026-07-31T23:00:00Z` | `2026-07-31T01:00:00Z .. 2026-08-01T00:00:00Z` | — | `inner_dev_first_open (2026-08-01T00:00Z) - train_max_label_availableAt (2026-07-31T00:00Z) ==` **`24.0h`** |
| `inner_dev_outer` | `1464..2159` (`696`) | `2026-08-01T00:00:00Z .. 2026-08-29T23:00:00Z` | `2026-08-01T01:00:00Z .. 2026-08-30T00:00:00Z` | `idx 2183`: `2026-08-30T23:00:00Z` → **`2026-08-31T00:00:00Z`** | `ValidationSplit.rangeFrom..rangeTo = 2026-08-01T00:00:00.000Z..2026-08-31T00:00:00.000Z` |
| `inner_dev_to_protected_24h_purge` | — (`24.0h`) | `2026-08-31T00:00:00Z .. 2026-09-01T00:00:00Z` | — | — | `protected_start (2026-09-01T00:00Z) - inner_dev_max_label_availableAt (2026-08-31T00:00Z) ==` **`24.0h`** (`48.0h` from max decision `availableAt`) |
| `earliest_live_protected_window` | `src:research:split:oi-vol:validation` | `2026-09-01T00:00:00.000Z .. 2026-10-31T23:59:59.000Z` | — | — | Zero overlap; zero bytes fetched past `availableAt = 2026-08-31T00:00:00Z` |

#### 6.2.2 Honest December 2026 V3 Object Registration Timestamps & Two-Stage PIT `asOf` Proof (`anyTimestampBackdatedToAugust2026: false`)

| V3 Object / PIT Check | Historical Market Window (`rangeFrom..rangeTo`) | Honest December 2026 Knowledge / Registration UTC Timestamp | Verified Result (`operator` == `research-agent` Bit-for-Bit) |
| --- | --- | --- | --- |
| Stage 2 Local-CPU Run Summary | `2026-06-01T00:00Z..2026-08-30T23:00Z` (`avail <= 08-31T00:00Z`) | `generatedAtUtc = 2026-12-26T04:00:02.621Z` | Clean git commit `285bdf75837a8631e7f9187ea2aa8252299303e7` (`verified` in Python & JS) |
| `ProtectedWindowBoundary` (`gov:boundary:p2-r28-item212-live-v3-windows`) | `2026-09-01T00:00:00.000Z..2026-12-31T23:59:59.000Z` | `boundaryGeneratedAt = 2026-12-26T03:59:24.511Z` | Encodes all live `MondayV3` protected windows (`86,400s` purge) |
| `Study` (`gov:study:p2-r28-item212-real-cpu`) | `periodFrom..periodTo = 2026-06-08T00:00:00.000Z..2026-08-31T00:00:00.000Z` | `knownAt = 2026-12-26T04:00:24.609Z` | Never backdated to August 2026 |
| `ValidationSplit` (`train` / `inner_dev`) | `train: 2026-06-08..2026-07-31T00:00Z`; `inner_dev: 2026-08-01..2026-08-31T00:00Z` | `train.knownAt = 2026-12-26T04:00:24.709Z`; `inner_dev.knownAt = 2026-12-26T04:00:24.809Z` | Historical market `rangeFrom`/`rangeTo` strictly separated from December `knownAt` |
| `Factor` (3) & `FactorVersion` (3) | Bound to `inner_dev` split (`1.0.0-real-item212`) | `Factor.knownAt/createdAt = 2026-12-26T04:00:24.909Z`; `FactorVersion.knownAt/createdAt = 2026-12-26T04:00:25.009Z` | Immutable `immutabilityDigest` anchored to commit `285bdf75...` & shard `ab8290ad...` |
| `EvaluationReport` (3), `LearningDirective` (1), `RecordFactorEvaluation` (3) | `inner_dev` `pre_all_costs` evaluations | `Report.knownAt = 2026-12-26T04:00:25.109Z`; `Directive.recordedAt = 2026-12-26T04:00:25.209Z`; `evaluatedAt = 2026-12-26T04:00:25.309Z` | `2 evaluated_supported` + `1 falsified_retained` |
| `PlaybookProgram` (2) & `RecordModelFactorConsumption` (6) | `arm0_zerofit_xs_ridge` + `arm2_temporal_tcn_3seed` | `Program.knownAt = 2026-12-26T04:00:25.409Z`; `Consumption.recordedAt = 2026-12-26T04:00:25.509Z` | Cross-model consumption of the exact same `FactorVersion`s |
| **PIT Check A (Historical End-of-August)** | — | **`asOf = 2026-08-31T23:59:59.000Z`** | **`0` factors, `0` versions, `0` evaluations, `0` consumers** across all 7 forward & reverse queries (`decemberArtifactsInvisibleAtAugustEnd: true`, 100% raw JSON parity `operator == research-agent`) |
| **PIT Check B (Post-Registration December)** | — | **`asOf = 2026-12-26T04:00:29.232Z`** (`completedAt + 1s`) | **`3` factors, `3` versions (`2` supported, `1` falsified), `6` consumptions across `2` model families (`ridge_fixed_l2`, `temporal_tcn_3seed`)**, 100% raw JSON parity `operator == research-agent` |

### 6.3 Real Local-CPU R28 Factor Computation, Evaluations (`pre_all_costs`), & 2-Model-Family Consumption

- **Cryptographic Code Provenance (Clean Committed Execution Commit `285bdf75837a8631e7f9187ea2aa8252299303e7`):**
  - `codeProvenanceStatus = "verified"` (`codeDigest = verifiedCommitBlobSha256 = 82dc6cc51631d159d6f12bcfebb45f2406d4835623bd814f345806dd51514a00`, `gitDirty = false`, `sourceDirty = false`, `factorLineageManifestDigest = f1fd71dd93e8676f5baa41328a2820545bc755339387125b078ffb042a00ce86`).
  - Verified with `requireVerifiedCodeCommit = true` in **BOTH** Python (`verify_r28_execution_manifest`: `ok: true`, `verificationStatus: "verified"`) and JS (`verifyR28ExecutionManifest`: `ok: true`, `verificationStatus: "verified"`).
- **Materialized Feature Matrices (Outside Git, Verified SHA-256):**
  - `cs_z_26` `(36, 2184, 26)` (`6,284,045` bytes, SHA-256 `3b8e7a9eb1b0ea515912e4587f843771908086effa2f71b6aaf3789f3791cebd`)
  - `ts_z_26` `(36, 2184, 26)` (`7,433,355` bytes, SHA-256 `13c0ec4f5f8bbe9c44c2d42e9c62c269aeba9289c21c7ff047f13ff27083da42`)
  - `tab_52` `(36, 2184, 52)` (`13,768,830` bytes, SHA-256 `795b408010455f8882f0049b435726c7153b264c8732eb4f1131c7696b470d1b`)
- **Real `inner_dev` Factor Evaluations (`pre_all_costs`, `gross - fee - slippage == net` strictly verified on `696` decision bars `idx 1464..2159`, `label_availableAt <= 2026-08-31T00:00:00Z`):**

| Factor | Expression Kind | Train Sign | `inner_dev` RankIC (`4h / 12h / 24h`) | Gross (`bps`) | Fee (`bps`) | Slippage (`bps`) | Net 6bp (`bps`) | Sharpe 6bp | Honest Governed Outcome |
| --- | --- | -: | --- | -: | -: | -: | -: | -: | --- |
| `r28_oi_x_ret_24h` | `python_panel_transform` | `+1` | `+0.00866 / +0.00334 / +0.02858` | `+264.2` | `54.1` | `27.0` | `+183.1` | `+3.490` | `evaluated_supported` |
| `r28_prem_diff_24h` | `rust_factor_ast` | `+1` | `-0.02562 / -0.00791 / +0.00160` | `+202.7` | `64.3` | `32.0` | `+106.4` | `+2.116` | `evaluated_supported` |
| `r28_ret_4h` | `rust_factor_ast` | `-1` | `+0.05598 / +0.03826 / -0.00546` | `-275.0` | `61.4` | `30.6` | `-367.0` | `-4.810` | `falsified_retained` |

- **Real Local-CPU 2-Model-Family Consumption (Exact Same Immutable `FactorVersion`s):**
  - **Family 1 (Exported):** `arm0_zerofit_xs_ridge` (`ridge_fixed_l2`, consuming `tab_52`), 3 exported verified files, `artifactBundleDigest = 93807f9ec07a4b920d23df3db90d15b3b24de3190a0d67357f3f966d5602ecc5`, `inner_dev` RankIC24h `-0.03195`, net `-860.7 bps`, Sharpe `-8.690` (`0.133s` CPU).
  - **Family 2 (Exported):** `arm2_temporal_tcn_3seed` (`temporal_tcn_3seed`, PyTorch 2.11.0 CPU, 3 seeds `[42, 137, 2026]` x 3 epochs early-stopped strictly inside `train` with `24.0h` internal post-label-`availableAt` purge `idx 1176..1199`, consuming **ONLY `cs_z_26`** `26x48h`), 5 exported verified files, `artifactBundleDigest = 6c5a2ceb55d6be4db06fb1f0e9b8c987a6e4433af13f13fbcbb8367afed4d76b`, `inner_dev` RankIC24h `+0.01428`, net `-548.7 bps`, Sharpe `-4.345` (`605.695s` CPU).
  - **In-Memory-Only Control (Not Exported):** `arm0b_purged_cv_xs_ridge` (`ridge_purged_inner_cv`, 3 expanding inner CV folds each enforcing `24.0h` post-label-`availableAt` purge via `48h` index gap, selected lambdas `[150000, 500000, 1500000]`, `exportScope = "executed_in_memory_only"`, `eligibleForModelArtifactConsumption = false`), `inner_dev` RankIC24h `-0.01573`, net `-479.2 bps`, Sharpe `-4.025` (`0.66s` CPU).

### 6.4 Isolated Docker `MondayV3` Ingestion & Two-Stage PIT `asOf` Readback

- Executed on throwaway isolated Compose project `monday-foundry-v3-item212-real` (`http://127.0.0.1:3398`, torn down cleanly; `liveControlPlaneMutated: false`).
- Ingested `ProtectedWindowBoundary` (`gov:boundary:p2-r28-item212-live-v3-windows`), `Study` (`gov:study:p2-r28-item212-real-cpu`), `train` & `inner_dev` `ValidationSplit`s (`rangeFrom`/`rangeTo` historical market dates, `knownAt` real December 2026 UTC), 3 `Factor`s + 3 immutable `FactorVersion`s (`1.0.0-real-item212`), 3 real `pre_all_costs` `EvaluationReport`s (`2 evaluated_supported` + `1 falsified_retained`), 2 `PlaybookProgram`s (`gov:prog:p2-r28-item212-arm0-ridge` + `gov:prog:p2-r28-item212-arm2-tcn`), and 6 `RecordModelFactorConsumption` records.
- Verified **both** historical End-of-August PIT isolation (`asOf = 2026-08-31T23:59:59.000Z` → `0` factors, `0` versions, `0` evaluations, `0` consumers for both `operator` and `research-agent`) **and** post-registration December PIT visibility (`asOf = 2026-12-26T04:00:29.232Z` → all `3` factors, `3` versions, `3` evaluations, `6` consumptions across `["ridge_fixed_l2", "temporal_tcn_3seed"]`, 100% raw JSON bit-for-bit parity between `operator` and `research-agent`).
