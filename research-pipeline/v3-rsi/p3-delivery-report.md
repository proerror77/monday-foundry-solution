# MondayV3 P3 Delivery Report — R28 Budgeted Automated Factor Factory

- **Repository:** `proerror77/monday-foundry-solution`
- **Base Commit (`origin/main`):** `7bc21e0b3766dfabad87dff95f0656f561433ba7`
- **Clean Execution Code Commit (`codeCommitSha`):** `371e290a83820d3bcc3bc75f37686a4b4eef29b9`
- **Working Branch:** `feat/v3-p3-r28-automated-factor-factory` (pushed ONLY to branch; NO PR created, NO merge, NO live `MondayV3` mutations, NO deploy, NO timer changes, NO paid cloud resources)
- **Ontology Release:** `MondayV3` (`3.10.0`, definition digest `8338d6f107537c347fee9a81ff955bd4ca056524c3ccdab0ae0373c41ce6f915`, implementation SHA-256 `9b772cbb33efbb0d7839ae01145fdd75dc50bd2cf9003547ed42f5a77768f6e7`, **0 external imports / 0 external I/O**, 37 objectTypes, 87 bounded linkTypes)
- **Machine-Verifiable Artifacts:**
  - Pre-Registered Frozen Evaluation Rules: `research-pipeline/v3-rsi/p3-r28-factory-rules.v1.json` (canonical SHA-256 `e22037f158cd6fde1741b22c7b72088dd342d18d70988cb991d3b9481181c892`, verified identically in Python & JS)
  - Real Local-CPU & Isolated Docker `MondayV3` Factory Proof (`isSyntheticContractFixture: false`): `research-pipeline/v3-rsi/p3-r28-factor-factory-proof.json`

---

## 1. Pre-Registered Frozen Evaluation Rules & Single Authorized Real-Data Source

Frozen in `research-pipeline/v3-rsi/p3-r28-factory-rules.v1.json` (`frozenRulesDigest = e22037f158cd6fde1741b22c7b72088dd342d18d70988cb991d3b9481181c892`) **prior** to running any candidate evaluation:

| Contract Dimension | Frozen Pre-Registered Specification |
| --- | --- |
| Authorized Non-Sealed Real Data | `gs://monday-oi-research-2026/non-sealed-exports/r28-bybit-1h-20260601-20260830t23-avail20260831t00-item212-20261226T034746Z/bybit_1h_oi_funding_20260601_20260830t23_avail20260831t00_36sym.npz` (`2,835,776` bytes, SHA-256 `ab8290ad87b251ad3ad3adec840b4511794772938a7376db4c6be8fa9efb3ba1`, manifest SHA-256 `e4cdc32243733f35988cd4f5fc6d503b53a49333cc8c157e17350dc212d05abe`; `NHOUR = 2184`, `open <= 2026-08-30T23:00:00Z`, `availableAt <= 2026-08-31T00:00:00Z`, read-only in `/tmp/`) |
| Forbidden Inputs (Enforced Fail-Closed) | Superseded `20261226T025424Z` GCS prefix (`Refusing superseded GCS prefix`), monolithic 183d mixed bundle (`955cf242...` rejected in both Python runner & V3 `CanRecordFactorFactoryRun`), and all `SEALED_HOLDOUT` / `FOLD_VALIDATION` splits |
| Close-Time `availableAt` Splits & 24.0h Purges | `warmup` `0..167` (`168h`); `train` decisions `168..1415` (`1,248` bars, label `availableAt <= 2026-07-31T00:00:00Z`); `24.0h` purge `1440..1463`; `inner_dev` decisions `1464..2159` (`696` bars, decision `open <= 2026-08-29T23:00:00Z`, decision `availableAt <= 2026-08-30T00:00:00Z`, `+24h` label `availableAt <= 2026-08-31T00:00:00Z`); `24.0h` post-label purge before `2026-09-01T00:00:00Z` |
| Hard Search & Compute Budgets | `maxCandidatesGenerated = 12`, `maxInnerDevEvaluations = 8`, `maxCpuSeconds = 120`, `maxWallSeconds = 180`, `stopOnBudgetExhausted = true` |
| Stage 2 PIT Causality & Coverage | Prefix invariance `max_abs_diff == 0.0` at `[720, 1416, 1800]` (`f(X[:t]) == f(X)[:t]`), finite coverage `>= 99.5%`, active cross-section std `> 1e-4` ratio `>= 0.99` |
| Stage 3 & Stage 4 Two-Stage Deduplication | Stage 1: exact `canonicalDefinitionDigest` & `immutabilityDigest` vs all 26 R28 baseline factors + prior queue; Stage 2: **`train`-ONLY** cross-sectional Spearman rank correlation `max |rho| < 0.85` (zero `inner_dev` peeking) |
| Stage 5 Full-Cost (`pre_all_costs`) & Incremental Value | `grossReturnBps - venueFeeBps - slippageBps == netReturnBps` (`residual == 0.0`), 6bp all-in net return `> 0.0 bps`, `sharpeNet6bp >= 1.5`, plus linear ridge orthogonalization fitted **strictly on `train`** against all 26 R28 baseline factors requiring `incrementalRankIc24h > 0.005` and `incrementalNetReturnBps6bp > 0.0 bps` on `inner_dev` |
| Stage 6 Cumulative Multiple-Testing (`N_cumulative`) | Prior historical R28 lineage floor `32` (`26` audited raw factors + `3` P2 standalone factor evals + `3` P2 executed model arms) + all `inner_dev` evaluated candidates (never omitting failed candidates, never resetting); Bailey & López de Prado (2014) skew/kurtosis-adjusted `DSR >= 0.95` AND conservative `N_cumulative`-scaled Benjamini-Hochberg `q <= 0.10` |
| Stage 7 Hard No-Auto-Promotion Policy | Passing all gates without independent holdout attestation -> **`pending_independent_review` ONLY** (`autoPromotionAllowed: false`); failing any gate -> **`falsified_retained`** (never deleted); `0` passing candidates explicitly accepted |

---

## 2. Minimal Incremental `MondayV3` P3 Factory Governance Contracts (`solution-v3/`)

| Object / Action / Query | Authoritative Source | Permitted Writers (`roles.json` + Guards) | Permitted Readers | Key Governance Invariants |
| --- | --- | --- | --- | --- |
| `FactorFactoryRun` (`gov:factor-factory-run:<id>`) | Governed Action `RecordFactorFactoryRun` (`sourceBacked: false`) | `research-agent`, `operator` (`independent-evaluator` & `trading-operations-agent` denied `403`) | `ResearchAgent`, `IndependentEvaluatorAgent`, `operator` | Bounded `FactorFactoryRunStudy` link to `Study` + scalar `history` keys `trainSplitRef`/`innerDevSplitRef` (`0` unbounded fan-out links per `AGENTS.md L33`); enforces `consumed <= cap`, funnel conservation, monotonic `cumulativeTrialsDenominator = prior + new` (`new == innerDevEvaluatedCount`), non-backdated timestamps (`startedAt >= split.rangeTo`), `UNMARKED_SQL_FILTER_GUARD`, and strict `200` idempotent replay (`409` on conflict) |
| `ReviewFactorCandidateAdmission` (on `FactorVersion`) | Governed Evaluator Action | `independent-evaluator`, `operator` (`research-agent` & `trading-operations-agent` denied `403`) | Same Research-domain readers | **Hard No-Auto-Promotion Gate:** `approved_for_production` / `promoted` without a verified `PlaybookProgram` carrying `sealedEvaluationConclusion == "meets_objectives"` + 64-hex `sealedEvaluationHash` fails closed (`409`, `independent_validation_required_for_promotion`); records `cumulativeTrialsDenominator`, `deflatedSharpeRatio`, `bhFdrQValue`, `incrementalValue`, `eliminationStage`, `eliminationReason`, and updates `Factor.statusLedgerJson` atomically |
| `QueryFactorFactoryStatus` | Governed Read-Only Function | Read-only (`scenarioEvaluation: true`) | `ResearchAgent`, `IndependentEvaluatorAgent`, `operator` | Mandatory strict ISO-8601 UTC `asOf` (rejects missing/`null`/malformed `asOf`), wall-clock `ProtectedWindowBoundary` verification, exhaustive PIT timestamp gating (`asOf = 2026-08-31T23:59:59.000Z` returns `0` December runs/candidates), `100%` raw JSON bit-for-bit parity (`operator == research-agent`), privileged-only `containmentAudit` |

---

## 3. Real Local-CPU R28 Automated Factor Factory Funnel, Resource & Multiple-Testing Ledger

Executed cleanly at committed `codeCommitSha = 371e290a83820d3bcc3bc75f37686a4b4eef29b9` (`codeProvenanceStatus = "verified"`, `codeDigest = verifiedCommitBlobSha256 = 1b78a2994aa4d65e1fe36b7279a8b7738d46c4e9d1c3d85df96d5059bb5402fd`, CPU-only, `0` GPU, `0` paid cloud resources):

### 3.1 Resource Budget & Cumulative Multiple-Testing Summary Across Both Real Runs

| Run ID | Stop Reason | Generated (`Cap`) | PIT Rej | Stage 1 Expr Dedup Rej | Stage 2 `train` Corr Dedup Rej | Budget Skipped | `inner_dev` Evaluated (`Cap`) | Pending Indep. Review | Falsified Retained | Auto-Promoted | CPU Sec (`Cap`) | `N_cumulative` (`prior + new`) |
| --- | --- | -: | -: | -: | -: | -: | -: | -: | -: | -: | -: | -: |
| `gov:factor-factory-run:p3-r28-item212-local-cpu-v1` | `completed_queue` | `10` (`12`) | `1` | `1` | `3` | `0` | `5` (`8`) | **`0`** | **`5`** | **`0`** | `4.437s` (`120s`) | **`32 + 5 = 37`** |
| `gov:factor-factory-run:p3-r28-item212-tight-budget-v1` | `budget_exhausted` | `6` (`6`) | `1` | `1` | `2` | `1` | `1` (`1`) | **`0`** | **`1`** | **`0`** | `1.803s` (`120s`) | **`37 + 1 = 38`** |

### 3.2 Complete 10-Candidate Real Primary Factory Funnel & Elimination Table

| # | Candidate Slug | Role / Kind | Stage Reached | Max `train` `\|rho\|` (vs Baseline) | `inner_dev` Gross / Fee / Slip / **Net 6bp** (`bps`) | Sharpe 6bp | Orthog. Inc. RankIC24h / Inc. Net 6bp | DSR / BH `q` (`N=37`) | Governed Verdict & Exact Elimination Stage |
| -: | --- | --- | --- | --- | --- | -: | --- | --- | --- |
| 1 | `r28_p3_probe_noncausal_fwd_ret_4h` | Stress probe (`python_panel_transform`) | Stage 2 PIT Gate | — | Not evaluated on `inner_dev` | — | — | — | `eliminated_pre_eval` (`pit_causality_or_coverage`: `max_abs_diff = 6.361936 > 0`) |
| 2 | `r28_p3_probe_dup_prem_diff_24h` | Stress probe (`rust_factor_ast`) | Stage 3 Dedup 1 | — | Not evaluated on `inner_dev` | — | — | — | `eliminated_pre_eval` (`stage1_expression_dedup`: exact `canonicalDefinitionDigest` collision `44dd388e...` with `r28_prem_diff_24h`) |
| 3 | `r28_p3_probe_collinear_ret_23h` | Stress probe (`rust_factor_ast`) | Stage 4 Dedup 2 | `0.9573` (`r28_ret_24h`) | Not evaluated on `inner_dev` | — | — | — | `eliminated_pre_eval` (`stage2_train_rank_corr_dedup`: `\|rho\| >= 0.85` on `train`) |
| 4 | `r28_p3_fund_vel_24h_vs_72h` | Novel (`rust_factor_ast`) | Stage 5–7 Eval | `0.5816` (`r28_fund_cum_24h`) | `-180.6 / 51.5 / 25.6 /` **`-257.7`** | `-3.863` | `+0.01218 / +152.9 bps` | `0.0005 / 1.0000` | **`falsified_retained`** (`inner_dev_full_cost_gate`: standalone net `-257.7 bps <= 0`, despite positive orthogonalized residual `+152.9 bps`) |
| 5 | `r28_p3_prem_zscore_72h` | Novel (`rust_factor_ast`) | Stage 4 Dedup 2 | `0.8859` (`r28_prem_diff_24h`) | Not evaluated on `inner_dev` | — | — | — | `eliminated_pre_eval` (`stage2_train_rank_corr_dedup`: `\|rho\| >= 0.85` on `train`) |
| 6 | `r28_p3_oi_accel_12h_72h` | Novel (`rust_factor_ast`) | Stage 5–7 Eval | `0.4533` (`r28_oi_ret_24h`) | `+71.2 / 61.5 / 30.6 /` **`-20.9`** | `-0.333` | `+0.01366 / -264.3 bps` | `0.0121 / 1.0000` | **`falsified_retained`** (`inner_dev_full_cost_gate`: positive gross `+71.2 bps` turned negative `-20.9 bps` after `92.1 bps` 6bp friction) |
| 7 | `r28_p3_prem_minus_fund_carry_24h` | Novel (`rust_factor_ast`) | Stage 5–7 Eval | `0.7544` (`r28_prem_ma_24h`) | `-237.5 / 26.9 / 12.8 /` **`-277.2`** | `-2.761` | `-0.00632 / -169.2 bps` | `0.0006 / 1.0000` | **`falsified_retained`** (`inner_dev_full_cost_gate`) |
| 8 | `r28_p3_vol_scaled_oi_x_ret_12h` | Novel (`python_panel_transform`) | Stage 5–7 Eval | `0.3479` (`r28_oi_x_ret_24h`) | `-375.9 / 55.3 / 27.5 /` **`-458.7`** | `-10.362` | `-0.00993 / -450.1 bps` | `0.0000 / 1.0000` | **`falsified_retained`** (`inner_dev_full_cost_gate`) |
| 9 | `r28_p3_tv_weighted_ret_asym_24h` | Novel (`python_panel_transform`) | Stage 5–7 Eval | `0.7011` (`r28_ret_24h`) | `-88.1 / 49.5 / 33.7 /` **`-171.3`** | `-2.029` | `+0.00541 / +163.3 bps` | `0.0029 / 1.0000` | **`falsified_retained`** (`inner_dev_full_cost_gate`: standalone net `-171.3 bps <= 0`, despite positive orthogonalized residual `+163.3 bps`) |
| 10 | `r28_p3_range_compression_oi_build_24h` | Novel (`python_panel_transform`) | Stage 4 Dedup 2 | `0.8853` (`r28_oi_ret_24h`) | Not evaluated on `inner_dev` | — | — | — | `eliminated_pre_eval` (`stage2_train_rank_corr_dedup`: `\|rho\| >= 0.85` on `train`) |

### 3.3 Preserved Negative Item #212 Model Baselines (Explicitly Retained in Rules, `FactorFactoryRun.baselineContextJson`, `QueryFactorFactoryStatus` & Proof JSON)

| Model Arm | Model Family | Consumed Matrix | `inner_dev` Gross (`bps`) | Fee (`bps`) | Slippage (`bps`) | **Net 6bp (`bps`)** | **Sharpe 6bp** | RankIC 24h | Artifact Bundle SHA-256 |
| --- | --- | --- | -: | -: | -: | -: | -: | -: | --- |
| `arm0_zerofit_xs_ridge` | `ridge_fixed_l2` | `tab_52` (52) | `-799.1` | `41.1` | `20.5` | **`-860.7`** | **`-8.690`** | `-0.03195` | `93807f9ec07a4b920d23df3db90d15b3b24de3190a0d67357f3f966d5602ecc5` |
| `arm2_temporal_tcn_3seed` | `temporal_tcn_3seed` | `cs_z_26` (26×48h) | `-487.1` | `43.6` | `18.0` | **`-548.7`** | **`-4.345`** | `+0.01428` | `6c5a2ceb55d6be4db06fb1f0e9b8c987a6e4433af13f13fbcbb8367afed4d76b` |

---

## 4. Isolated Docker `MondayV3` Ingestion, Next-Step Consumer & Live Negative Proofs

Executed on throwaway isolated Compose project `monday-foundry-v3-p3-r28-factory` (`http://127.0.0.1:3399`, torn down cleanly; `liveControlPlaneMutated: false`) with **100% honest December 2026 UTC timestamps** (`2026-12-26T04:57:33.286Z .. 2026-12-26T04:58:43.613Z`, `anyTimestampBackdatedToAugust2026: false`):

- **Ingested & Read Back Actual `MondayV3` Objects:**
  - `ProtectedWindowBoundary`: `gov:boundary:p3-r28-item212-live-v3-windows`
  - `Study`: `gov:study:p3-r28-automated-factor-factory`
  - `ValidationSplit`s: `gov:split:p3-r28-item212-train-2026-06-08` (`train`), `gov:split:p3-r28-item212-inner-dev-2026-08-01` (`inner_dev`)
  - `FactorFactoryRun`s (2): `gov:factor-factory-run:p3-r28-item212-local-cpu-v1` (`N_cumulative = 37`), `gov:factor-factory-run:p3-r28-item212-tight-budget-v1` (`stopReason = "budget_exhausted"`, `N_cumulative = 38`)
  - `Factor`s (5) & Immutable `FactorVersion`s (5): `r28_p3_fund_vel_24h_vs_72h`, `r28_p3_oi_accel_12h_72h`, `r28_p3_prem_minus_fund_carry_24h`, `r28_p3_vol_scaled_oi_x_ret_12h`, `r28_p3_tv_weighted_ret_asym_24h`
  - `EvaluationReport`s (5 unmarked `pre_all_costs` reports) & `LearningDirective`: `gov:dir:p3-r28-factory-incremental-and-dsr-discipline`
- **Next-Step Consumer (`buildNextStepResearchQueueFromV3` reading live `QueryFactorFactoryStatus` + `QueryFactorAssets` + `QueryResearchKnowledgeNetwork` + `RecommendNextResearchAxis`):**
  - `independentEvaluatorReviewQueue`: `[]` (`independentReviewQueueEmptyAccepted: true`)
  - `researchAgentNextPlanningInput`: `nextRunPriorCumulativeTrialsFloor = 38`, `blockedCanonicalDefinitionDigestCount = 10` (all 10 evaluated & pre-eval eliminated digests blocked from repeat registration), `blockedCollinearAxes` surfacing all 3 `train`-collinear pairs (`r28_oi_ret_24h`, `r28_prem_diff_24h`, `r28_ret_24h`), `retainedFailureLessonCount = 5`, `recalledRequiredDirectives = ["gov:dir:p3-r28-factory-incremental-and-dsr-discipline"]`, and `2` preserved negative model baselines
  - `productionExecutionGate`: `approvedForProductionExecution = []`, `refusedFromProductionExecution = 5` (`zeroUnvalidatedFactorsAdmittedToProduction: true`)
- **All 6 Mandatory Negative & Governance Proofs Verified Live in Docker + Offline CI:**
  1. **Two-Stage PIT `asOf`:** `asOf = 2026-08-31T23:59:59.000Z` returns `0` factory runs, `0` factors, `0` versions, `0` reviews across `QueryFactorFactoryStatus`, `QueryFactorAssets`, and `QueryModelFactorLineage` with `100%` raw JSON bit-for-bit parity (`operator == research-agent`); `asOf = 2026-12-26T04:58:43.613Z` returns complete 2-run state (`N_cumulative = 38`) with `100%` raw JSON parity.
  2. **Repeat-Trigger Idempotency:** Re-submitting `RecordFactorFactoryRun` and `ReviewFactorCandidateAdmission` returns HTTP `200` no-op with `0` revision bump and `0` `N_cumulative` inflation; conflicting replay returns HTTP `409`.
  3. **Budget Exhaustion & Monotonic Denominator:** Tight-budget run halts cleanly with `stopReason = "budget_exhausted"`; over-budget recording fails HTTP `409`; resetting/decreasing `priorCumulativeTrials` fails HTTP `409`.
  4. **Hard No-Auto-Promotion (`409`) & RBAC (`403`):** Attempting `approved_for_production` or `promoted` without independent holdout attestation fails closed (`409`, `independent_validation_required_for_promotion`); `research-agent` calling `ReviewFactorCandidateAdmission` fails `403`; `independent-evaluator` and `trading-operations-agent` calling `RecordFactorFactoryRun` fail `403`.
  5. **Zero-Valid-Candidates Run Acceptance:** `0` passing candidates (`pendingIndependentReviewCount = 0`) recorded cleanly with intact `N_cumulative` denominator (`37` -> `38`), retained `falsified_retained` objects, and empty `[]` evaluator review queue.
  6. **Isolation & MAC Zero-Taint:** `+1h` `availableAt` violation shard rejected, non-causal lookahead probe rejected at PIT gate, monolithic 183d shard rejected (`409`), missing boundary family rejected (`409`), and injecting `SEALED_HOLDOUT` + `FOLD_VALIDATION` marked rows yields `100%` raw JSON invariance AND HTTP `200` zero MAC taint on privileged `operator` writes (read back cleanly by unprivileged `research-agent`).

---

## 5. Honest Limitations

1. **Single 29-Day Non-Sealed `inner_dev` Window (`2026-08-01..2026-08-29T23Z`, `availableAt <= 2026-08-31T00:00Z`):** Under strict source isolation before the earliest live `MondayV3` protected window (`2026-09-01T00:00:00.000Z`), `inner_dev` spans `696` hourly decision bars (`87` non-overlapping `8h` rebalance intervals). All 5 deduplicated causal candidates failed standalone 6bp `pre_all_costs` net return on `inner_dev` (`0` passing candidates), even though two (`r28_p3_fund_vel_24h_vs_72h` and `r28_p3_tv_weighted_ret_asym_24h`) exhibited positive `train`-orthogonalized residual returns (`+152.9 bps` and `+163.3 bps`). Thresholds were not relaxed and no candidates were back-fitted.
2. **No Independent Holdout Evaluation or Production Promotion in P3:** In accordance with P3 authority boundaries, zero sealed/holdout windows (`>= 2026-09-01T00:00:00Z`) were accessed, zero candidates were promoted to production, and live `monday-control-plane-gcp` was untouched.
3. **Scope Boundary:** P3 delivers strictly the governed factor factory, cumulative multiple-testing ledger, admission gate, and next-step queue consumer on `MondayV3`; outer-loop researcher efficiency / RSI self-improvement metrics remain scoped to P4+.
