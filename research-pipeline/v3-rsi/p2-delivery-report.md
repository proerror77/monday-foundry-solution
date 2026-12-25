# MondayV3 P2 Delivery Report — R28 Factor Assets & Lineage

- **Repository:** `proerror77/monday-foundry-solution`
- **Base Commit (`main`):** `848598a996ccd7b863bbca06b51c13620575d12f`
- **Working Branch:** `feat/v3-p2-r28-factor-assets` (pushed ONLY to branch; NO PR created, NO merge, NO production mutation)
- **Ontology Release:** `MondayV3` (`3.10.0`, definition digest `74abf3126acf06aa3348456b6e90d210fa7e7d6caf93ac88d3c2fa1417f56ff6`, implementation SHA-256 `c648d79e0195c6fff6a1e1e9831616258a42c2f27d5c370b9f587377eb3fba08`, **0 external imports / 0 external I/O**, 36 objectTypes)
- **Machine-Verifiable Artifacts:**
  - Audited R28 Inventory: `research-pipeline/v3-rsi/r28-factor-inventory.json`
  - Isolated Docker E2E Proof & Compliance Blocker Report: `research-pipeline/v3-rsi/p2-r28-factor-assets-proof.json`

---

## 1. Empirically Audited R28 Inventory (Code-Verified)

Audited directly from `research-pipeline/pipeline_worker_r28_xs_dl_foundry.py` (pre-P2 SHA-256 `a72b3c6711246b9b1455de00eb986dcafdbe6936534a4fee673de8df3b49f844`, post-Round-2 SHA-256 `21433a843ff1f6a1e20957678982ec7a139c1fd5b846c29776b61985a643d80a`), `research-pipeline/lib/weak_signal_optimizer.py` (`R28_CANONICAL_FEATURE_NAMES_52`), and `research-pipeline/ablation_r28_af_runner.py`.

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

### 1.3 R28 Model Consumption Matrix & Audited Code-vs-Doc Discrepancies

- **Actual Model Arms in `main()` (6 arms, not 5):**
  1. `arm0_zerofit_xs_ridge` (`ridge_fixed_l2`) → consumes `tab_52` (52 features)
  2. `arm0b_purged_cv_xs_ridge` (`ridge_purged_inner_cv`) → consumes `tab_52` (52 features)
  3. `arm1_lgbm_xs_3seed` (`lightgbm_3seed`) → consumes `tab_52` (52 features)
  4. `arm2_temporal_tcn_3seed` (`temporal_tcn_3seed`) → consumes **ONLY `cs_z_26` `(26 × 48h)`** (omits `ts_z_26`!)
  5. `arm3_xs_asset_transformer_3seed` (`xs_asset_transformer_3seed`) → consumes **BOTH** `cs_z_26` `(26 × 48h)` AND `tab_52` (52 features)
  6. `arm4_hetero_xs_dl_lgbm_ensemble` (`hetero_dl_lgbm_ensemble`) → blends `0.50*arm1 + 0.25*arm2 + 0.25*arm3`
- **Audited Discrepancies Reported Honestly:**
  1. **Arm count mismatch (`r28-disc-1-arm-count`):** Module docstring claims 5 arms, while `main()` actually defines and evaluates 6 arms (adding `arm0b_purged_cv_xs_ridge`).
  2. **Non-uniform feature consumption (`r28-disc-2-model-matrix-consumption`):** `arm2_temporal_tcn_3seed` consumes only 26 CS-standardized channels over 48h, not all 52 tabular features.
  3. **Actual forward horizons (`r28-disc-3-horizon-mapping`):** Exact R28 targets are `["4h", "12h", "24h"]` with `24h` purge gap, not `["1h", "4h", "8h", "24h"]`.
  4. **Fixed real callsite bug (`r28-disc-4-xstfm-val-callsite-bug`):** Pre-P2 `pipeline_worker_r28_xs_dl_foundry.py:1057` omitted `feats["tab_52"]` in `predict_xstfm_slice(...)`; fixed at post-Round-2 line `1135` and covered by `test_r28_factor_lineage.py`.
  5. **Sibling ablation extensions (`r28-disc-5-sibling-ablation-extras`):** `ablation_r28_af_runner.py` shares the exact 26→52 base features in Arms A–D, adding weak-factor pool (Arm E) and 12 PIT relational features (Arm F).

---

## 2. Explicit Ownership Matrix (`MondayV3` Research Domain)

| Object / Action | Authoritative Source | Permitted Writers (`roles.json` + Guards) | Permitted Readers | Denied Writers (Verified) |
| --- | --- | --- | --- | --- |
| `Factor` (`gov:factor:<family>:<slug>`) | Governed Action `RegisterFactor` / `UpdateFactorStatus` | `RegisterFactor`: `research-agent`, `operator`; `UpdateFactorStatus`: `independent-evaluator`, `operator` | `research-agent`, `independent-evaluator`, `operator`, `portfolio-risk-agent`, `strategy-deployment-agent` (Research domain, zero sealed rows) | `trading-operations-agent`, `portfolio-risk-agent`, `market-intelligence-agent`, `strategy-deployment-agent`; `research-agent` denied on `UpdateFactorStatus` |
| `FactorVersion` (`gov:factor-version:<slug>:<ver>`) | Governed Action `RegisterFactorVersion` (strictly immutable content fields) | `RegisterFactorVersion` & `RecordModelFactorConsumption`: `research-agent`, `operator`; `RecordFactorEvaluation`: `independent-evaluator`, `operator` | Same Research-domain readers via `QueryFactorAssets` / `QueryModelFactorLineage` (strict PIT `asOf` + MAC) | `trading-operations-agent`, `portfolio-risk-agent`, `market-intelligence-agent`, `strategy-deployment-agent`; `research-agent` denied on `RecordFactorEvaluation` |

---

## 3. Coordinator Review Fix Round 2 (All 3 Blockers Resolved)

### 3.1 Blocker 1 — Real Materialized Artifact Binding & Zero Stale SHA Default (`r28_factor_lineage.py`, `pipeline_worker_r28_xs_dl_foundry.py`, `r28-factor-adapter.mjs`)
- **Deleted hardcoded stale commit SHA (`848598a996ccd7b863bbca06b51c13620575d12f`):** `resolve_code_provenance()` computes live worker SHA-256 on disk and dynamically inspects `git rev-parse HEAD` + `git status --porcelain`; when unavailable or dirty without a pinned commit, it sets `codeCommitSha: null` and `codeProvenanceStatus: "unverified"` with explicit `unverifiedReasons`.
- **Eliminated fabricated `<raw.npz>#tab_52` & "first `.npz`/`.json`" shortcuts:** `pipeline_worker_r28_xs_dl_foundry.py` now materializes transformed matrices (`r28_matrix_cs_z_26.npz`, `r28_matrix_ts_z_26.npz`, `r28_matrix_tab_52.npz`) to disk with resolvable `file://` URIs and real file SHA-256 digests, and captures **every** materialized file produced by each executed arm (sorted with explicit `role`, `sha256`, `byteSize`, `verified`, and deterministic `artifactBundleDigest`).
- **Strict `declaredSpec` vs `executionEvidence` Separation + Strict Dual-Language Verifier:** Implemented `verify_r28_execution_manifest` (Python) and `verifyR28ExecutionManifest` (JS mirror), verified in `test_r28_factor_lineage.py` and `handlers-and-runtime-v3.test.mjs` across all 5 mandatory cases:
  - **(a) Missing / unresolvable URI & `#tab_52` fragment:** Rejected fail-closed (`matrix_fabricated_fragment_uri` / `artifact_uri_unresolvable`).
  - **(b) Content digest mismatch:** Tampering same-length bytes in either model artifact or materialized `tab_52` matrix fails verification (`artifact_digest_mismatch` / `matrix_digest_mismatch`).
  - **(c) Multi-file 4-file arm list:** 3-seed checkpoints + 1 predictions file all captured, verified, and hashed; mutating the 3rd file (`lgbm_seed2026.json`) fails verification.
  - **(d) Unexecuted arm exclusion:** When 2 of 6 arms run, the 4 unexecuted arms are marked `executed: false` with empty artifacts and excluded from `executionEvidence.executedArms`.
  - **(e) `cs_z_26`-only binding for `arm2_temporal_tcn_3seed`:** Binds ONLY materialized `cs_z_26` URI/SHA-256 + 26 `cs_*` features (never `tab_52`), and forging `tab_52` onto `arm2_temporal_tcn_3seed` fails both Python and JS verifiers.

### 3.2 Blocker 2 — Stage 2A Metadata-Only Protected-Window Audit & Stage 2B Case B Compliance Blocker Report
- **ZERO restricted or monolithic data bytes downloaded!** Strictly metadata-only inspection across live local Foundry (`http://127.0.0.1:4780`, `MondayV2`), `solution-v3/handlers/guards.mjs`, `research-pipeline/v3-rsi/quarantine.mjs`, `evidence/2026-12-studies.json`, `pipeline_worker_r28_xs_dl_foundry.py`, local filesystem, and GCS (`gs://monday-oi-research-2026/`).
- **Complete Protected Windows Audited Across ALL Months (Sep, Oct, Nov, Dec):**
  - **Sep–Oct 2026:** `oi-vol-sequence-wf` (`FOLD_VALIDATION`, `2026-09-01..2026-10-31`), `src:split:r31-val-30d-oct` (`FOLD_VALIDATION`, `2026-09-30..2026-10-31`), R28 WF OOS folds `2026-09` & `2026-10`.
  - **November 2026:** `oi-vol-sequence-nov-untouched` (live local Foundry `MondayV2`, `role: holdout`, `2026-11-01..2026-11-30`), `src:research:split:oi-vol:holdout` (`holdout`, `2026-11-01..2026-11-30`), `oi-vol-sequence-nov` (`SEALED_HOLDOUT`), `src:split:r31-oos-30d-nov` (`FOLD_VALIDATION` contaminated, `2026-11-01..2026-11-30`), R28 WF OOS fold `2026-11`.
  - **December 2026:** `src:split-rsi-r7-sealed-holdout-1207-20261207` (live local Foundry `MondayV2`, `holdout`, `2026-12-01..2026-12-07`), `src:split:r31-inner-dev-dec1-7` (`FOLD_VALIDATION`, `2026-12-01..2026-12-07`), `claim:rsi-r23-sealed-20261208-20261215` (live local Foundry `MondayV2`, `holdout`, `2026-12-08..2026-12-15`), `gov:split:dec-2026-sealed-holdout` (global `SEALED_HOLDOUT`), `src:split:r31-sealed-holdout-dec08-15`, `src:research:split:r30-l2:holdout` / `r30-ofp:holdout` (`2026-12-08..2026-12-31`), `src:split:r28-sealed-holdout-from-2026-12-08`, and `funding_lake` R1–R4 sealed/contaminated windows (`2026-12-20..2026-12-25`).
- **Stage 2B Classification: `Case B` (`blocked_no_compliant_pre_sliced_r28_shard`):**
  - `gs://monday-oi-research-2026/rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz` (3,430,825 bytes, SHA-256 `955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03`) is a **monolithic** archive spanning `2026-06-01T00:00:00Z..2026-12-01T00:00:00Z`, directly overlapping protected October/November windows and R28 walk-forward OOS months (`2026-09`, `2026-10`, `2026-11`) -> **`excluded_monolithic_overlaps_protected_window` (NOT downloaded)**.
  - `gs://monday-oi-research-2026/foundry-models/monday-xs-dl-4h/04e5b567fadfc37eed88f9d7c5c71b33a68ae5d46ac5486c735d15e30bd5cdfb.tar.gz` (1,321,295 bytes, created `2026-12-16T03:25:44Z`) is a frozen historical model tarball trained/validated over the monolithic 183d window (including November OOS) with 0 verified R28 `Experiment`/`Evidence` records in local `MondayV2` -> **`excluded_historical_bundle_trained_on_monolithic_nov_window_unverified_provenance` (NOT downloaded)**.
  - Every other GCS dataset (`bybit_1m_183d_48sym.npz`, `xs_macro_panel_24m.npz`, `squeeze_monster_24m.npz`, `aligned_5m_panel.parquet`, `dev_pre_holdout.seqbin.gz`, `market_raw/2026-12-*`, `funding_lake/2026-12-*`, `microstructure-dl-v1/*`, `rsi-r7/r23/r37-sealed*`) and local directory (`/tmp/mon-90864c4b/`, `~/.config/monday/market-snapshots/`, `~/.cache/`, `research-pipeline/`) was audited and documented in `p2-r28-factor-assets-proof.json:complianceBlockerReport`.
  - **Remediation to unblock real local-CPU R28 execution:** Publish an authorized offline/evaluator pre-cut shard covering strictly `2026-06-01T00:00:00Z..2026-08-31T23:59:59Z` (with 24h purge margin before all Sep/Oct/Nov/Dec protected windows).
  - All isolated Docker E2E fixtures are explicitly segregated under `syntheticIsolatedContractFixtures` (never claimed as real R28 market performance metrics).

### 3.3 Blocker 3 — Fail-Closed Nesting Depth Overflow (`MAX_FACTOR_JSON_NESTING_DEPTH = 24`)
- Exported single shared constant `MAX_FACTOR_JSON_NESTING_DEPTH = 24` in `solution-v3/handlers/factor-assets-validator.mjs`.
- Updated `findForbiddenKeyRecursive` to inspect ALL depths `0..24` and **fail closed** when `depth > 24` by returning `{ kind: 'nesting_depth_exceeded', depth, maxDepth: 24 }` (never returning `null`!).
- Aligned `detectInlineMatrixOrWeightBlob` and all 4 callers (`validateFactorDefinitionSpecJson`, `validateFactorExpressionAstJson`, `validateFactorTransformConfigJson`, `validateFactorHorizonMappingJson`) to reject `depth > 24` with `code: 'nesting_depth_exceeded'` (HTTP `409`).
- Verified in BOTH unit tests (`handlers-and-runtime-v3.test.mjs`) and live isolated Docker E2E (`p2-r28-factor-proof-driver.mjs`): 17-, 18-, 20-, and 24-level nested forbidden keys (`hyperparameters`, `leverage`, `arms`) AND 25-level benign nesting overflow (zero forbidden keys) all fail closed (`409`).

---

## 4. Verification Matrix & Live Isolated Docker E2E Readback

### 4.1 Automated Checks (All Exit Code 0)

| Check | Result |
| --- | --- |
| `npm run build && npm run build -- --check` | **PASS** (0 stale artifacts; `MondayV3 3.10.0`, 36 objectTypes, **0 external imports / 0 external I/O** in `solution-v3/package/implementation.mjs`) |
| `PYTHONDONTWRITEBYTECODE=1 npm test` | **PASS** (**500 pass, 0 fail**, 3 pre-existing skipped; 503 total) |
| `PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s research-pipeline/v3-rsi -p "test_*.py" -v` | **PASS** (**18/18 OK** in 0.322s, 0 `__pycache__`) |
| `node research-pipeline/v3-rsi/restate_funding_v35_reports.mjs --dry-run` | **PASS** (exit 0) |
| `P2_PROOF_OUT=research-pipeline/v3-rsi/p2-r28-factor-assets-proof.json node --test solution-v3/tests/v3-runtime.e2e.mjs` | **PASS** (**8/8 live isolated Docker E2E tests pass, 0 fail**, 104.6s) |

### 4.2 Live Isolated Docker E2E Readback IDs (`syntheticIsolatedContractFixtures` in `p2-r28-factor-assets-proof.json`)

- **Registered Real Audited R28 Factors:**
  - `gov:factor:r28_xs_perp:r28_ret_4h` (`canonicalDefinitionDigest = 31e9d06d4ec643de77b0e557e05325285ec3e2c473ccab402b6859081fbef251`, `rust_factor_ast`)
  - `gov:factor:r28_xs_perp:r28_oi_x_ret_24h` (`canonicalDefinitionDigest = 297941ebc8bac0cd34cc74ebc4038f0be629c331084f85feab1a7a978bbae6d7`, `python_panel_transform`)
  - `gov:factor:r28_xs_perp:r28_prem_diff_24h` (`canonicalDefinitionDigest = 44dd388ee569f21c205ad131601faeb46e741a8a85b432408321e91e32364d6c`, `rust_factor_ast`, written by privileged `operator` alongside marked rows with zero MAC taint)
- **Registered Immutable FactorVersions:**
  - `gov:factor-version:r28_ret_4h:1.0.0` (`immutabilityDigest = 77c8447fe14586ac146c36c1d23a8b12c82186a61b6ee33711e61fff5f47a8b9`, `evaluated_supported` at baseline)
  - `gov:factor-version:r28_ret_4h:0.9.0-falsified` (`immutabilityDigest = b99842e941fc106e383ef5802667cea40caec462a733574db8a13a41906868d9`, `falsified_retained` at baseline, linked to `gov:dir:p2-r28-ret4h-require-robust-clip`)
  - `gov:factor-version:r28_oi_x_ret_24h:1.0.0` (`immutabilityDigest = 47ef7280ca66e802158b3f0455d0b1f5072266282ea12856540872beda7e9862`, `registered` at baseline)
- **Evaluations (`pre_all_costs` synthetic contract fixtures):** `src:eval:p2-r28-ret4h-v1-supported`, `src:eval:p2-r28-ret4h-v09-falsified`
- **Cross-Model Consumers (2 distinct R28 model families linked to the exact same immutable `FactorVersion`):**
  - `res:model:p2-r28-arm1-lgbm-v1` (`lightgbm_3seed`, `gov:prog:p2-r28-arm1-lgbm-xs-3seed`, `artifactDigest = a2758156a075d96079c63bac56ec38bc82a79ebf915fe5f08f69867776875061`)
  - `res:model:p2-r28-arm3-xstfm-v1` (`xs_asset_transformer_3seed`, `gov:prog:p2-r28-arm3-xs-transformer-3seed`, `artifactDigest = 9de1dd678a08ed4947d9d9aec2b9dc010225af61d140c9cadb731a1a20c85948`)
- **All 5 Mandatory Negative Tests + Blind Review Round 1 (7 findings) + Coordinator Round 2 (3 blockers) Verified Live in Docker:**
  - Version mutation (`409` + bit-for-bit untouched), broken/mismatched lineage (`409`), duplicate registration (`409`), unauthorized principal (`403`), PIT `asOf` + MAC raw JSON bit-for-bit invariance for both `operator` and `research-agent`, zero-taint operator writes across all 5 actions alongside marked rows, `statusLedgerJson` PIT (all 4 vectors), no `sealedEvaluationAttestedAt` side-channel, full leak/containment screening, immutable evaluation ledger + `createdAt` guard + consumption replay parity, recursive 17–24 forbidden key detection, and 25-level benign nesting overflow fail-closed (`409`).
