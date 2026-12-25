# MondayV3 P2 Delivery Report — R28 Factor Assets & Lineage

- **Repository:** `proerror77/monday-foundry-solution`
- **Base Commit (`main`):** `848598a996ccd7b863bbca06b51c13620575d12f`
- **Working Branch:** `feat/v3-p2-r28-factor-assets` (pushed ONLY to branch; NO PR created, NO merge, NO production mutation)
- **Ontology Release:** `MondayV3` (`3.10.0`, definition digest `74abf3126acf06aa3348456b6e90d210fa7e7d6caf93ac88d3c2fa1417f56ff6`, implementation SHA-256 `3d8db709428b78c1927dee33d4c7862f1f5fcf15b8c778716fa15759a3dafae0`, **0 external imports / 0 external I/O**, 36 objectTypes)
- **Machine-Verifiable Artifacts:**
  - Audited R28 Inventory: `research-pipeline/v3-rsi/r28-factor-inventory.json`
  - Isolated Docker E2E Proof: `research-pipeline/v3-rsi/p2-r28-factor-assets-proof.json`

---

## 1. Empirically Audited R28 Inventory (Code-Verified)

Audited directly from `research-pipeline/pipeline_worker_r28_xs_dl_foundry.py` (pre-P2 SHA-256 `a72b3c6711246b9b1455de00eb986dcafdbe6936534a4fee673de8df3b49f844`, post-P2 SHA-256 `46981bb5ce94b4007dff7994b8960ef3d5830c9360ea1b51d54b67561ffcf281`), `research-pipeline/lib/weak_signal_optimizer.py` (`R28_CANONICAL_FEATURE_NAMES_52`), and `research-pipeline/ablation_r28_af_runner.py`.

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
  4. **Fixed real callsite bug (`r28-disc-4-xstfm-val-callsite-bug`):** `pipeline_worker_r28_xs_dl_foundry.py:1057` omitted `feats["tab_52"]` in `predict_xstfm_slice(...)`; fixed in this branch and covered by `test_r28_factor_lineage.py`.
  5. **Sibling ablation extensions (`r28-disc-5-sibling-ablation-extras`):** `ablation_r28_af_runner.py` shares the exact 26→52 base features in Arms A–D, adding weak-factor pool (Arm E) and 12 PIT relational features (Arm F).

---

## 2. Explicit Ownership Matrix (`MondayV3` Research Domain)

| Object / Action | Authoritative Source | Permitted Writers (`roles.json` + Guards) | Permitted Readers | Denied Writers (Verified) |
| --- | --- | --- | --- | --- |
| `Factor` (`gov:factor:<family>:<slug>`) | Governed Action `RegisterFactor` / `UpdateFactorStatus` | `RegisterFactor`: `research-agent`, `operator`; `UpdateFactorStatus`: `independent-evaluator`, `operator` | `research-agent`, `independent-evaluator`, `operator`, `portfolio-risk-agent`, `strategy-deployment-agent` (Research domain, zero sealed rows) | `trading-operations-agent`, `portfolio-risk-agent`, `market-intelligence-agent`, `strategy-deployment-agent`; `research-agent` denied on `UpdateFactorStatus` |
| `FactorVersion` (`gov:factor-version:<slug>:<ver>`) | Governed Action `RegisterFactorVersion` (strictly immutable content fields) | `RegisterFactorVersion` & `RecordModelFactorConsumption`: `research-agent`, `operator`; `RecordFactorEvaluation`: `independent-evaluator`, `operator` | Same Research-domain readers via `QueryFactorAssets` / `QueryModelFactorLineage` (strict PIT `asOf` + MAC) | `trading-operations-agent`, `portfolio-risk-agent`, `market-intelligence-agent`, `strategy-deployment-agent`; `research-agent` denied on `RecordFactorEvaluation` |

---

## 3. Verification Matrix & Real-Factor Isolated Docker E2E Readback

### 3.1 Automated Checks (All Exit Code 0)

| Check | Result |
| --- | --- |
| `npm run build && npm run build -- --check` | **PASS** (0 stale artifacts; 0 external imports / 0 external I/O in `solution-v3/package/implementation.mjs`) |
| `PYTHONDONTWRITEBYTECODE=1 npm test` | **PASS** (**499 pass, 0 fail**, 3 pre-existing skipped; 502 total) |
| `PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s research-pipeline/v3-rsi -p "test_*.py" -v` | **PASS** (**14/14 OK** in 0.120s, including Python↔JS digest parity, 0 `__pycache__`) |
| `node research-pipeline/v3-rsi/restate_funding_v35_reports.mjs --dry-run` | **PASS** (exit 0) |
| `P2_PROOF_OUT=research-pipeline/v3-rsi/p2-r28-factor-assets-proof.json node --test solution-v3/tests/v3-runtime.e2e.mjs` | **PASS** (**8/8 live isolated Docker E2E tests pass, 0 fail**, 150.3s) |

### 3.2 Live Isolated Docker E2E Readback IDs (`p2-r28-factor-assets-proof.json`)

- **Registered Real Audited R28 Factors:**
  - `gov:factor:r28_xs_perp:r28_ret_4h` (`canonicalDefinitionDigest = 31e9d06d4ec643de77b0e557e05325285ec3e2c473ccab402b6859081fbef251`, `rust_factor_ast`)
  - `gov:factor:r28_xs_perp:r28_oi_x_ret_24h` (`canonicalDefinitionDigest = 297941ebc8bac0cd34cc74ebc4038f0be629c331084f85feab1a7a978bbae6d7`, `python_panel_transform`)
  - `gov:factor:r28_xs_perp:r28_prem_diff_24h` (`canonicalDefinitionDigest = 44dd388ee569f21c205ad131601faeb46e741a8a85b432408321e91e32364d6c`, `rust_factor_ast`, written by privileged `operator` alongside marked rows with zero MAC taint!)
- **Registered Immutable FactorVersions:**
  - `gov:factor-version:r28_ret_4h:1.0.0` (`immutabilityDigest = 6b2a193c7c07efeb25cd2c168670d55c12d59b30ff45feec19f3a9b3aa899cd7`, `evaluated_supported` at baseline)
  - `gov:factor-version:r28_ret_4h:0.9.0-falsified` (`immutabilityDigest = a39e4d04f7a910c4e497482267da598ff4e89c0328c0eebc36b71d92348d28c1`, `falsified_retained` at baseline, linked to `gov:dir:p2-r28-ret4h-require-robust-clip`)
  - `gov:factor-version:r28_oi_x_ret_24h:1.0.0` (`immutabilityDigest = e434728a75e7b9a508c50e5bc2b3018b0cc6d754d99af59fbcdf35cbf0b5dd28`)
- **Evaluations (`pre_all_costs` verified):** `src:eval:p2-r28-ret4h-v1-supported`, `src:eval:p2-r28-ret4h-v09-falsified`
- **Cross-Model Consumers (2 distinct R28 model families linked to the exact same immutable `FactorVersion`):**
  - `res:model:p2-r28-arm1-lgbm-v1` (`lightgbm_3seed`, `gov:prog:p2-r28-arm1-lgbm-xs-3seed`, `artifactDigest = a2758156a075d96079c63bac56ec38bc82a79ebf915fe5f08f69867776875061`)
  - `res:model:p2-r28-arm3-xstfm-v1` (`xs_asset_transformer_3seed`, `gov:prog:p2-r28-arm3-xs-transformer-3seed`, `artifactDigest = 9de1dd678a08ed4947d9d9aec2b9dc010225af61d140c9cadb731a1a20c85948`)
- **All 5 Mandatory Negative Tests Verified Live in Docker:**
  1. **Version mutation (`版本变更`):** 409 rejected; stored `FactorVersion` bit-for-bit untouched.
  2. **Broken/mismatched lineage (`错误血缘`):** 409 rejected for missing `factorRef`, mismatched `datasetFamily`, strategy config in `expressionAstJson`, invalid SHA-256 digest, inline raw matrix payload, inline base64 model weights, missing boundary projection, `sealed_holdout` `splitRef`, and expired boundary projection.
  3. **Duplicate registration (`重复`):** 409 rejected for duplicate `(family, canonicalDefinitionDigest)` under different `factorId` AND duplicate `(factorRef, immutabilityDigest)` under different `factorVersionId`.
  4. **Unauthorized principal (`越权`):** 403 rejected for `trading-operations-agent` (`RegisterFactor`), `portfolio-risk-agent` (`RegisterFactorVersion`), and `research-agent` (`RecordFactorEvaluation`, `UpdateFactorStatus`).
  5. **Future data & PIT `asOf` + MAC blocking (`未来数据阻断`):** 100% raw JSON bit-for-bit invariance across `QueryFactorAssets` and `QueryModelFactorLineage` for BOTH `operator` and `research-agent` after injecting future versions, future evaluations (with `updateFactorStatus: true`), future consumers, future splits, backdated `knownAt` with future `createdAt`, and synthetic `SEALED_HOLDOUT` / `FOLD_VALIDATION` marked rows; `includeContainmentAudit: true` denied for `research-agent`; malformed/null `asOf` rejected fail-closed; monotonic time-travel verified at `asOfLater`; privileged `operator` clean writes alongside marked rows succeed (200) with zero MAC taint.

---

## 4. Blind Review Round 1 Surgical Fixes (All 7 Findings Closed & Proven Live)

1. **[P0-1] Append-Only `Factor.statusLedgerJson` & Mandatory `UpdateFactorStatus.updatedAt`:** Added `statusLedgerJson` on `Factor`, required strict monotonic ISO-8601 UTC `updatedAt` on `UpdateFactorStatus` (and `evaluatedAt` ledger append on `RecordFactorEvaluation(..., updateFactorStatus: true)`), and reconstructed `Factor`'s PIT `status` / `falsifiedReason` / `falsifyingEvaluationRef` / `falsifyingDirectiveRef` strictly from ledger entries `<= asOfMs`. All 4 reproduced vectors (`deprecated` at T3, manual `falsified_retained` at T3, T3 `RecordFactorEvaluation` using T1 report, and T3 revert-to-active preserving T2 `falsified_retained`) proven in unit + live Docker E2E.
2. **[P0-2] Removed `sealedEvaluationAttestedAt` PIT Side-Channel:** Removed `'sealedEvaluationAttestedAt'` from `permittedProgramById` in `collectPitPermittedFactorLineagePoolQuery`. Proven live in Docker: recording a `SEALED_HOLDOUT` attestation at `T3 > T2` leaves both `QueryFactorAssets` and `QueryModelFactorLineage` at `T2` bit-for-bit identical for `operator` and `research-agent`.
3. **[P0-3] Full Containment & Leak Screening (Zero Marked-Row Scans):** Enforced mandatory dynamic boundary validation, `HISTORICAL_CONTAMINATED_SPLIT_IDS_GUARD`, and `splitWindowViolatesHoldoutGuard` in `CanUpdateFactorStatus`, plus `SEALED_LEAKAGE_TEXT_RE_GUARD` / `CONTAMINATED_REFS_RE_GUARD` / `textReferencesRestrictedDigest` across all 5 P2 write guards and read-side `queries.mjs`. Proven live in Docker alongside privileged `operator` clean unmarked writes across all 5 actions with zero MAC taint.
4. **[P1-1] Immutable Evaluation Ledger, Guarded `createdAt`, & Consumption Replay Parity:** Rejected overwrites of existing `reportId` in `RecordFactorEvaluation` (`409`), wired & validated `createdAt` in `CanRegisterFactor` / `CanRegisterFactorVersion` (rejecting invalid/conflicting `createdAt` with `409`, never `500`), enforced `FactorVersion.knownAt >= parentFactor.knownAt`, and wired `armName` + full metadata equality into `CanRecordModelFactorConsumption`.
5. **[P1-2] Recursive Config Separation & Mixed-Type Matrix/Vector Rejection:** Recursively walked all nested objects/arrays for forbidden config keys and switched `detectInlineMatrixOrWeightBlob` to numeric-count thresholds so mixed-type 2D matrices and 101-element mixed vectors fail closed (`409`).
6. **[P2-1] Cross-Language Python↔JS `paramsDigest` Parity:** Normalized integral floats in `r28_factor_lineage.py:canonical_json`; verified bit-for-bit parity across all 26 factors and `paramsDigest` in `test_cross_language_python_js_digest_parity`.
7. **[P2-2] Complete 15 Rust FactorASTs, Post-P2 Line Refs, & Principal Role Hardening:** Completed clipped `IfElse`/`GreaterThan`/`LessThan` Rust `FactorAst` generation for all 15 `rust_factor_ast`-capable R28 factors (all verified via `validateFactorAst`), updated `r28-factor-inventory.json` to post-P2 line numbers (`1063-1136` / `1126`), and rejected arbitrary 64-hex values in `principal.role`.

---

## 5. Honest Artifact/Data Gaps & Residual Risks

1. **No Historical R28 Colab Output Backfill:** No local non-sealed R28 Colab GPU output (`aip_job_output.json`), `shadow_manifest_r28.json`, or `bybit_1h_oi_funding_183d_36sym.npz` exists in this isolated workspace. Zero historical R28 performance metrics or Colab bundle SHA-256 hashes were fabricated; isolated Docker E2E evaluation/artifact fixtures are explicitly segregated under `newGovernedReplayConfig` while anchoring to real audited R28 code definitions and live `pipeline_worker_r28_xs_dl_foundry.py` SHA-256 `codeDigest`.
2. **R28 Worker Runtime Execution Untested on GPU:** `pipeline_worker_r28_xs_dl_foundry.py` requires CUDA GPU and GCS credentials (`MONDAY_GCS_BUCKET`); this delivery verified syntax, AST callsite integrity, and `r28_factor_lineage.py` manifest emission offline without provisioning paid cloud GPUs.
