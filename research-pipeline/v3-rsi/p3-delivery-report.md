# MondayV3 P3 Delivery Report — R28 Budgeted Automated Factor Factory

- **Repository:** `proerror77/monday-foundry-solution`
- **Synced Base Commit (`origin/main`):** `74a4bcc828783828c45742e7006460b67a7caeaa` (`MondayV3 3.11.0`, preserving 100% of NBA Shock Discovery PRs `#153`–`#156` & P0–P2; original P3 dispatch base `7bc21e0b3766dfabad87dff95f0656f561433ba7`)
- **Clean Execution Code Commit (`codeCommitSha`):** `2198f4217657f6e9056fed38c3c7c1afa188555c` (`git diff 2198f4217657f6e9056fed38c3c7c1afa188555c..HEAD --stat` touches strictly `research-pipeline/v3-rsi/p3-r28-factor-factory-proof.json` and `research-pipeline/v3-rsi/p3-delivery-report.md`)
- **Working Branch:** `feat/v3-p3-r28-automated-factor-factory` (pushed ONLY to branch; NO PR created, NO merge, NO live `MondayV3` mutations, NO deploy, NO timer changes, NO paid cloud resources, ZERO AlphaPilot spillover)
- **Ontology Release:** `MondayV3` (`3.11.0`, definition digest `99c8f189fb694eafd5d2d9831bd1a040bcb9e5a202a049ef5b1dc04ec32ca76f`, implementation SHA-256 `c39c4a5c27c94bcd3679e5451e87495401ea26f1441b996afe1cf42a024037b4`, `restrictedFunctionsSha256` `2326b2474b0174c935a5d371c20094ffe84a2c17cb7199c38d9167fd4b6700eb`, **0 external imports / 0 external I/O**, 37 objectTypes, 87 bounded linkTypes, 31 objectViews, 15 savedObjectSets)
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
| `QueryFactorFactoryStatus` | Governed Read-Only Function | Read-only (`scenarioEvaluation: true`) | `ResearchAgent`, `IndependentEvaluatorAgent`, `operator` (`403` for all 4 other roles via `roles.restrictedFunctions` + handler RBAC) | Mandatory strict ISO-8601 UTC `asOf` (rejects missing/`null`/malformed `asOf`), wall-clock `ProtectedWindowBoundary` verification (**fails closed HTTP `409 Conflict` when missing, expired, or corrupted — never returning a zeroed `N_cumulative` floor**), exhaustive PIT timestamp gating (`asOf = 2026-08-31T23:59:59.000Z` returns `0` December runs/candidates), `100%` raw JSON bit-for-bit parity (`operator == research-agent`), privileged-only `containmentAudit` |

---

## 3. Real Local-CPU R28 Automated Factor Factory Funnel, Resource & Multiple-Testing Ledger

Executed cleanly at committed `codeCommitSha = 2198f4217657f6e9056fed38c3c7c1afa188555c` (`codeProvenanceStatus = "verified"`, `codeDigest = verifiedCommitBlobSha256 = ba5dc7aeb39f586248db371cd40f516d1d28096357c5aae0bc22c35752648250`, CPU-only, `0` GPU, `0` paid cloud resources):

### 3.1 Resource Budget & Cumulative Multiple-Testing Summary Across Both Real Runs

| Run ID | Stop Reason | Generated (`Cap`) | PIT Rej | Stage 1 Expr Dedup Rej | Stage 2 `train` Corr Dedup Rej | Budget Skipped | `inner_dev` Evaluated (`Cap`) | Pending Indep. Review | Falsified Retained | Auto-Promoted | CPU Sec (`Cap`) | `N_cumulative` (`prior + new`) |
| --- | --- | -: | -: | -: | -: | -: | -: | -: | -: | -: | -: | -: |
| `gov:factor-factory-run:p3-r28-item212-local-cpu-v1` | `completed_queue` | `10` (`12`) | `1` | `1` | `3` | `0` | `5` (`8`) | **`0`** | **`5`** | **`0`** | `4.310s` (`120s`) | **`32 + 5 = 37`** |
| `gov:factor-factory-run:p3-r28-item212-tight-budget-v1` | `budget_exhausted` | `10` (`12`) | `1` | `1` | `3` | `4` | `1` (`1`) | **`0`** | **`1`** | **`0`** | `3.078s` (`120s`) | **`37 + 1 = 38`** |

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

Executed on throwaway isolated Compose project `monday-foundry-v3-p3-r4-clean` (`http://127.0.0.1:3399`, torn down cleanly with `0` remaining containers or volumes; `liveControlPlaneMutated: false`) with **100% honest December 2026 UTC timestamps** (`2026-12-26T22:29:59.037Z .. 2026-12-26T22:31:34.927Z`, `anyTimestampBackdatedToAugust2026: false`):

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
  1. **Two-Stage PIT `asOf`:** `asOf = 2026-08-31T23:59:59.000Z` returns `0` factory runs, `0` factors, `0` versions, `0` reviews across `QueryFactorFactoryStatus`, `QueryFactorAssets`, and `QueryModelFactorLineage` with `100%` raw JSON bit-for-bit parity (`operator == research-agent`); `asOf = 2026-12-26T22:30:53.088Z` returns complete 2-run state (`N_cumulative = 38`) with `100%` raw JSON parity.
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

---

## 6. Round-1 Independent Blind Review Remediations (`4 P0 + 3 P1 + 1 P2` — All Resolved)

| Finding ID | Severity | Adversarial Vulnerability | Resolution & Executable Regression Proof |
| --- | --- | --- | --- |
| **`P0-1`** | **P0** | Direct promotion bypass of `ReviewFactorCandidateAdmission` via P2 `RecordFactorEvaluation(..., { lifecycleState: 'evaluated_supported' })` | `CanRecordFactorEvaluation` (`solution-v3/handlers/guards.mjs`) inspects `vp.lifecycleState === 'pending_independent_review'`, `vp.admissionReviewLedgerJson`, and unmarked `FactorFactoryRun.candidateLedgerJson` (`factorVersionId` or `canonicalSlug`), failing closed (`409`) on any `evaluated_supported` attempt via `RecordFactorEvaluation`. Verified in unit + live Docker E2E + real proof JSON. |
| **`P0-2`** | **P0** | Holdout-attestation forgery in `CanReviewFactorCandidateAdmission` via unrelated-study, marked, retroactively-consumed, or future-dated `PlaybookProgram` | `CanReviewFactorCandidateAdmission` queries `PlaybookProgram` with unmarked SQL filtering (zero MAC taint), enforces `pp.studyRef === rp.studyRef === vp.studyRef`, `!QUARANTINED_STUDY_IDS_GUARD.has(pp.studyRef)`, `!hasRestrictedMarkingGuard(pp)`, `!hasLeakText(...)`, `pp.knownAt <= attestedAt <= reviewedAt`, and pre-attestation `consumption.recordedAt <= attestedAt`; `collectPitPermittedFactorLineagePoolQuery` enforces PIT attestation checks on readback. Verified across all 4 forgery vectors + 1 valid positive vector. |
| **`P0-3`** | **P0** | Historical PIT `asOf` time-travel leak into `Factor.status` when `reviewedAt < factoryRun.knownAt` (or `< report.knownAt` / `< directive.recordedAt`) | `CanReviewFactorCandidateAdmission` enforces `reviewedAt >= max(vp.knownAt, vp.createdAt, rp.completedAt, rp.knownAt, ep.knownAt, ep.evaluatedAt, dp.recordedAt, dp.knownAt)`; `CanRecordFactorFactoryRun` enforces `knownAt >= max(trSp.knownAt, devSp.knownAt, study.knownAt)`; `collectPitPermittedFactorLineagePoolQuery` filters `Factor.statusLedgerJson` by `permittedFactoryRunById.has(entry.factoryRunRef)`. Verified write-side (`409`) and read-side (`status === "active"`). |
| **`P0-4`** | **P0** | Missing, expired, or corrupted `ProtectedWindowBoundary` returned HTTP `200` with zeroed `N_cumulative = 0` in `QueryFactorFactoryStatus` | `QueryFactorFactoryStatus` fails closed by throwing an engine `Conflict` (`HTTP 409`, `code: "CONFLICT"`, never `200` and never `500`) whenever `globalBoundaryUnavailable` or `hasCorruptedBoundaryProjection` is true, and emits `boundaryProtectionVerified: true`; `buildNextStepResearchQueueFromV3` asserts `boundaryProtectionVerified === true` and `minDomainFloor = 32`. Verified in unit + live Docker E2E. |
| **`P1-1`** | **P1** | `QueryFactorFactoryStatus` & direct `Can*` guard `/ontology/functions` RBAC missing (`200` for 4 unauthorized roles) + omitted `principal` fail-open | Added `roles.restrictedFunctions` in `solution-v3/policies/roles.json`, enforced in BOTH `scripts/install-monday-v3.mjs` (fresh install & in-place upgrade) AND `docker/bootstrap.mjs`, plus handler defense-in-depth (`assertAuthorizedFactorFactoryQueryPrincipal` & `isAuthorizedP3ActionGuardPrincipal`, failing closed on omitted `principal` and arbitrary 64-hex `owner` without live `access.allows`). All 4 unauthorized roles (`trading-operations-agent`, `market-intelligence-agent`, `portfolio-risk-agent`, `strategy-deployment-agent`) and cross-role direct guard calls verified returning HTTP `403` in live Docker. |
| **`P1-2`** | **P1** | `CanRecordFactorFactoryRun` accepted unauthorized R28 `sourceShardDigest`, arbitrary `frozenRulesDigest`, and `priorCumulativeTrials < 32` floor reset | Enforced exact R28 contract allowlist in `CanRecordFactorFactoryRun` (`sourceShardDigest == ab8290ad...`, `frozenRulesDigest == e22037f1...`, `priorCumulativeTrials >= 32`) and fail-closed `ValueError` in `run_p3_r28_factor_factory.py` whenever `prior_cumulative_trials_override < 32`. Verified in Python `unittest`, JS unit tests, and live Docker (`409`). |
| **`P1-3`** | **P1** | `CanReviewFactorCandidateAdmission` admitted cross-study / unlisted candidates and sub-threshold metrics (`sharpe < 1.5`, `DSR < 0.95`, `BH q > 0.10`, `incRankIC <= 0.005`, `incNet <= 0`) | Enforced `vp.studyRef === rp.studyRef`, `ep.splitRef === rp.innerDevSplitRef`, `cumulativeTrialsDenominator === rp.cumulativeTrialsDenominator`, `innerDevEvaluated === true` membership in `rp.candidateLedgerJson`, and all 5 pre-registered passing thresholds (`sharpe >= 1.5`, `DSR >= 0.95`, `BH q <= 0.10`, `incRankIC24h > 0.005`, `incNet6bp > 0`). Verified in unit + live Docker (`409`). |
| **`P2-1`** | **P2** | Proof commit touched `v3-runtime.e2e.mjs` after `codeCommitSha` + `immutabilityDigest` commit-SHA sensitivity | Added `--declared-code-commit-sha` to `run_p3_r28_factor_factory.py` (cryptographically verified against git ancestor + exact blob SHA-256) and landed all code, package, and unit/E2E test changes in `codeCommitSha = 2198f4217657f6e9056fed38c3c7c1afa188555c` first so `git diff 2198f4217657f6e9056fed38c3c7c1afa188555c..HEAD --stat` touches strictly `p3-r28-factor-factory-proof.json` and `p3-delivery-report.md`. |

---

## 7. Mainline Sync (`74a4bcc8`, `MondayV3 3.11.0`), Official Production Install / Upgrade `restrictedFunctions` Enforcement & Complete Diff Scope

### 7.1 Official Production Install / Upgrade `restrictedFunctions` Pipeline (`scripts/install-monday-v3.mjs` & `docker/bootstrap.mjs`)

1. **Cryptographic Overlay & Release Sealing:** `buildMondayV3SolutionPackage`, `buildMondayV3Overlay` (`solution-overlay.json`), `buildApolloV3ContractManifest` (`release.json`), and `buildApolloV3ReleaseManifest` (`apollo-release-manifest.json`) cryptographically bind `restrictedFunctionsSha256` (`2326b2474b0174c935a5d371c20094ffe84a2c17cb7199c38d9167fd4b6700eb`) alongside `rolesSha256`; any mutation to `roles.restrictedFunctions` deterministically alters `packageDigest`, `overlayDigest`, and `solutionConfigDigest`, forcing a governed upgrade.
2. **Strictly `MondayV3`-Scoped Transactional Role Reconciliation, Zero Cross-Ontology Mutations on Shared Subjects & Zero Implicit Env-Var Role Rewrites (`computeMondayV3RoleGrants`, `buildMondayV3RoleReconciliationSql`, `reconcileMondayV3RoleGrants`):**
   - **`resource_grants`:** Managed-principal deletes/inserts are strictly scoped to `resource = '<targetOntologyId>' OR starts_with(resource, '<targetOntologyId>/')`, and cross-subject `restrictedFunctions` revocations are strictly scoped to `permission = 'execute_function' AND resource IN ('<targetOntologyId>/function/<fn>', ...)`. Non-V3 `resource_grants` on shared subjects (`Monday`, `MondayV2`, etc.) are never touched.
   - **`security_memberships`:** Never executes a `DELETE FROM security_memberships` on shared subjects (`subject = digest([issuer, tenant, name])`); strictly additive `INSERT ... ON CONFLICT (subject, kind, name) DO NOTHING` preserves `100%` of unrelated non-V3 `marking` and `group` memberships on shared subjects.
   - **`organization_members`:** Uses `INSERT ... ON CONFLICT (organization_id, member_owner) DO NOTHING`, never overwriting or downgrading pre-existing organization roles (`admin`, `owner`, `editor`, custom roles) on shared subjects.
   - **`object_policies`:** Strictly scoped to `ontology = '<targetOntologyId>'`, never deleting or mutating policies belonging to other ontologies.
   - **`security_epoch` + `pg_notify('eigos_security_epoch', ...)`:** Bumps `security_epoch` and emits `pg_notify` so running `gateway` processes invalidate cached `Access` snapshots immediately with zero restart.
   - **Zero Implicit Env-Var Triggering:** `FOUNDRY_ADMIN_DATABASE_URL` in `process.env` supplies the connection URL *only* when role reconciliation is explicitly requested (`--apply-roles` / explicit `--admin-db-url`) or required by a live activating `restrictedFunctions` release — `--dry-run`, `--verify-only`, prepare-only (without `--activate-upgrade`), and `noop-already-installed` (without `--apply-roles`) perform zero role/grant/marking/org mutations even when `FOUNDRY_ADMIN_DATABASE_URL` is set.
3. **Mandatory Pre-Activation Preflight Gate, Attempt-Scoped Transactional CAS Recovery Ownership & Zero Residual Newly-Inserted Shared State (`preflightRestrictedFunctionsActivation`, `rollbackActivatedMondayV3Upgrade`, `quarantineFailedFreshRestrictedInstall`, `RestrictedFunctionsGovernanceError`):**
   - **Pre-Activation Preflight:** Before activating any fresh install, `--activate-upgrade`, or `runApolloAdapter` `apply` carrying non-empty `roles.restrictedFunctions`, immediately refuses conflicting skip flags (`--skip-roles`, `--no-apply-roles`, `--skip-verify-rbac`, `--no-verify-rbac`) and live-preflights (a) admin DB / `adminStore` reachability & privileges across all catalog/security tables + `security_epoch_seq` (snapshotting `<targetOntologyId>`-scoped grants & policies) and (b) live RBAC verifier capability (gateway reachability + every denied principal token) BEFORE activation.
   - **Mandatory Attempt Identity Validation (`missing_recovery_identity`):** Both `quarantineFailedFreshRestrictedInstall` (`targetOntologyId`, `failedReleaseDigest`, `failedInstallationId`, `failedJobId`) and `rollbackActivatedMondayV3Upgrade` (`targetOntologyId`, `failedReleaseDigest`, `failedInstallationId`, `failedJobId`, `baselineReleaseDigest`, `baselineInstallationId`) require explicit non-empty ownership identifiers for **this exact failed attempt**; missing or empty identifiers refuse all writes (`writesExecuted === 0`, `rollbackSucceeded === false`, `0` rows or `security_epoch` altered).
   - **Same-Transaction Locked CAS Ownership Check (`pg_advisory_xact_lock` + `SELECT ... FOR UPDATE`):** Inside a single transaction, locks `ontology`, `releases`, `solution_installations`, `bundle_activation_receipts`, and `solution_install_jobs` `FOR UPDATE` and verifies the live active ontology pointer and active installation still match **this exact attempt** (and zero concurrent `installed` installations exist). If a concurrent successor release has already replaced the active pointer, recovery refuses all writes (`writesExecuted === 0`, `refusedReason === "superseded_by_concurrent_release"`, leaving the concurrent successor release, its installation, its jobs, its receipts, and its grants `100%` untouched).
   - **Strict Per-Attempt Scoping, Pre-Automate RBAC Verification, Symmetric `T0` Authorized Grant Preservation & Exact `RETURNING` Compensation of Newly-Inserted Shared State:** `verifyRestrictedFunctionsRbac` executes immediately after `reconcileMondayV3RoleGrants` (**before** `provisionAutomateRules` and `provisionOperationsSpec`) so RBAC verification failures never provision workflows or rules onto an aborted release. `reconcileMondayV3RoleGrants` captures the exact newly-inserted `security_memberships` and `organization_members` rows via `INSERT ... ON CONFLICT DO NOTHING RETURNING ...`, and both `rollbackActivatedMondayV3Upgrade` and `quarantineFailedFreshRestrictedInstall` share `buildUnauthorizedRestrictedGrantPredicate(plan)` to strip strictly unauthorized `restrictedFunctions` grants while preserving pre-existing **authorized** `T0` `execute_function` grants symmetrically across in-memory and PostgreSQL recovery. When CAS confirms ownership on a failed post-reconcile attempt, `$qf$` also defensively cleans ontology-scoped `bundle_evaluation_policy`, Automate (`rule_matches`, `object_rules`, `workflow_steps`, `workflow_outcomes`, `workflow_monitor_*`, `workflow_runs`, `workflow_trials`, `workflow_trial_receipts`, `workflow_graph_receipts`, `workflow_publications`, `workflow_revisions`, `workflows`), and Operations (`data_health_alerts`, `data_health_checks`, `edit_policies`, `compute_endpoints`, `object_views`, `object_sets`, `semantic_*`) rows, mutates strictly this attempt's `failedReleaseDigest` / `failedInstallationId` / `failedJobId` rows (preserving `100%` of historical succeeded/failed `solution_install_jobs`, `solution_installations`, `releases`, and `bundle_activation_receipts` untouched), deletes **strictly and only** the `insertedSecurityMemberships`, `insertedOrganizationMembers`, and newly-created `organizations` rows created by this aborted attempt (`T0 === T_after`), and verifies unpublication cleanly via post-commit read-only SQL (avoiding org-scoped HTTP calls against deleted brand-new organizations).
4. **Empirical Live Isolated Mainline (`74a4bcc8` `MondayV3 3.11.0`) -> P3 In-Place Upgrade, Row-by-Row `T0 vs AFTER` CAS & Zero-Residual Verification Matrix (Recorded in `p3-r28-factor-factory-proof.json` & Tested in `v3-runtime.e2e.mjs` + `apollo-v3.test.mjs`):**
   - Booted isolated Foundry **first** on unmodified pre-P3 `origin/main` (`74a4bcc828783828c45742e7006460b67a7caeaa`, `baselineProvenanceMode = "git_archive_74a4bcc8"`, `definitionDigest = 73d5a8797586737361807e92a3641680081dd831b722876a60d86b51f1a8055b`), ingested pre-upgrade NBA shock opportunities, seeded historical succeeded `solution_install_jobs` + `solution_installations` + `bundle_activation_receipts` rows, seeded `17` stale over-broad `execute_function` grants across all 7 principals + `group:eigos-members`, configured initially-absent shared subjects (`independent-evaluator`, `portfolio-risk-agent`, `strategy-deployment-agent`) with **zero** V3 markings and **zero** `organization_members` rows at `T0`, AND pre-seeded **all 4 cross-ontology sentinels on shared subjects** (`operator`, `research-agent`, `market-intelligence-agent`, `trading-operations-agent`):
     1. Coexisting `MondayV2` `resource_grants` (`4` rows on shared subjects);
     2. Unrelated non-V3 `security_memberships` (`kind='marking', name='v2-confidential-sentinel'` AND `kind='group', name='v2-ops-sentinel'` — `8` rows across shared subjects);
     3. Pre-existing distinct `organization_members` roles & microsecond timestamps (`operator='admin'`, `research-agent='admin'`, `market-intelligence-agent='editor'`, `trading-operations-agent='editor'`);
     4. Coexisting `MondayV2` `object_policies` row (`MondayV2 / EvaluationReport`).
   - Verified live against PostgreSQL 17 row-by-row (`T0 vs AFTER`) BEFORE final upgrade:
     - **`Pos 4`:** `--dry-run` and prepare-only (with `FOUNDRY_ADMIN_DATABASE_URL` set in `env`) caused `0` role/grant/marking/org/policy mutations and `0` activations (`baselineRelease` unchanged);
     - **`Neg 1`:** All `5` preflight reject vectors (`--skip-roles`, `--skip-verify-rbac`, missing admin DB capability, missing RBAC verifier tokens, fresh-install preflight reject on uncreated org) refused BEFORE activation (`rollbackAttempted: false`, active release unchanged at `74a4bcc8` baseline);
     - **`Neg 2`:** Injected live role-reconciliation failure automatically rolled back to `74a4bcc8` baseline (`rollbackAttempted: true`, `rollbackSucceeded: true`, `activeReleaseAfterRecovery === baselineRelease`) with `100%` of shared-subject cross-ontology sentinels intact;
     - **`Neg 3` (Upgrade Rollback + Fresh-Install Quarantine Row-by-Row `T0 === T_after`):** Verified mid-attempt via live PostgreSQL `SELECT` that newly-inserted `FOLD_VALIDATION` markings and `organization_members` rows were written, then injected post-reconcile rogue `execute_function` grant (`HTTP 200` instead of `403`) -> proved `T0 === T_after` row-by-row across `ontology`, `solution_installations`, historical `solution_install_jobs` (`0` historical jobs rewritten), historical `bundle_activation_receipts`, `security_memberships` (`0` residual newly-inserted markings, pre-existing markings/groups untouched), `organization_members` (`0` residual newly-inserted org members, pre-existing roles/timestamps untouched), `object_policies`, and `organizations` on **both** upgrade rollback and fresh-install quarantine;
     - **Brand-New Organization (`orgExists === false`) Default Fresh-Install Quarantine & Pre-Existing Authorized `T0` `execute_function` Grant Preservation (`defaultFreshInstallBrandNewOrgQuarantineVerified: true`, `authorizedT0ExecuteFunctionGrantPreservedOnFreshQuarantineVerified: true`):** Verified live in PostgreSQL under default flags (NO `--skip-automate`, NO `--skip-operations`) for both (A) pre-Automate RBAC failure (`0` workflows/rules ever written) and (B) post-Automate/Operations verification failure (cleaning populated `workflows`, append-only `workflow_revisions`, `object_rules`, `bundle_evaluation_policy`, `data_health_checks`, `edit_policies`, `object_views`, `object_sets`, deleting the newly-created org with `rollbackSucceeded === true`, `orgExists === false`, `workflowsCount === 0`, `objectRulesCount === 0`, `enabledObjectRulesCount === 0`, and `T0 === T_after` across all 17 snapshotted catalog, Automate, Operations & security tables including pre-existing authorized `operator` `execute_function` grants);
     - **Missing Recovery Identity & Concurrent Successor CAS Conflict (`writesExecuted === 0`):** Invoked both quarantine and upgrade rollback against live PostgreSQL with missing/empty attempt identities (`refusedReason === "missing_recovery_identity"`) AND after simulating a concurrent active successor release (`refusedReason === "superseded_by_concurrent_release"`) -> proved `writesExecuted === 0` and `100%` row-by-row invariance across all 17 snapshotted catalog/security items including `security_epoch`.
   - Executed official online upgrade (`runApolloAdapter` `--activate-upgrade --apply-roles --verify-rbac`) AND a second idempotent re-run without wiping PostgreSQL:
     - **All 4 same-subject cross-ontology sentinels verified `100%` byte-for-byte / row-for-row identical** (`beforeEqualsAfterUpgradeByteForByte: true`, `beforeEqualsAfterIdempotentRerunByteForByte: true`);
     - `4/4` unauthorized roles (`trading-operations-agent`, `market-intelligence-agent`, `portfolio-risk-agent`, `strategy-deployment-agent`) calling `QueryFactorFactoryStatus` -> **`HTTP 403`**;
     - `independent-evaluator` calling `CanRecordFactorFactoryRun` -> **`HTTP 403`**; `research-agent` calling `CanReviewFactorCandidateAdmission` -> **`HTTP 403`** (`14/14` active installer probes `HTTP 403`, `17` stale grants revoked on `MondayV3Upgrade`, `2` injected stale grants revoked on primary `MondayV3`);
     - `3/3` authorized roles (`research-agent`, `independent-evaluator`, `operator`) calling `QueryFactorFactoryStatus` -> **`HTTP 200`** (`100%` raw JSON bit-for-bit parity);
     - `0` regressions on NBA Shock Discovery (`InspectPreGameShockOpportunities` returning `HTTP 200` with surviving pre-upgrade shock records + `RelateV3DomainRecords` `HTTP 200` for `market-intelligence-agent`) and P0–P2 (`QueryResearchKnowledgeNetwork`, `QueryFactorAssets`, `QueryModelFactorLineage` `HTTP 200`).

### 7.2 Complete Diff Scope vs `origin/main` (`74a4bcc828783828c45742e7006460b67a7caeaa` — 28 Files, Zero AlphaPilot Spillover, Zero Raw Blobs)

- **Installer & Bootstrap RBAC Enforcement (2 files):**
  - `scripts/install-monday-v3.mjs`
  - `docker/bootstrap.mjs`
- **MondayV3 Ontology, Handlers, Policies & Built Package (16 files):**
  - `solution-v3/ontology/domains/research.mjs`
  - `solution-v3/ontology/actions.mjs`
  - `solution-v3/ontology/functions.mjs`
  - `solution-v3/ontology/agents.mjs`
  - `solution-v3/integrations/operations-config.mjs`
  - `solution-v3/policies/roles.json`
  - `solution-v3/handlers/factor-assets-validator.mjs`
  - `solution-v3/handlers/guards.mjs`
  - `solution-v3/handlers/edits.mjs`
  - `solution-v3/handlers/queries.mjs`
  - `solution-v3/handlers/index.mjs`
  - `solution-v3/package/implementation.mjs`
  - `solution-v3/package/manifest.json`
  - `solution-v3/package/mondayv3.package.json`
  - `solution-v3/package/operations.json`
  - `solution-v3/package/roles.json`
- **R28 Automated Factor Factory Rules, Local-CPU Runner, Isolated Docker Driver & Proof Artifacts (6 files):**
  - `research-pipeline/v3-rsi/p3-r28-factory-rules.v1.json`
  - `research-pipeline/v3-rsi/run_p3_r28_factor_factory.py`
  - `research-pipeline/v3-rsi/test_p3_r28_factor_factory.py`
  - `research-pipeline/v3-rsi/p3-r28-factor-factory-driver.mjs`
  - `research-pipeline/v3-rsi/p3-r28-factor-factory-proof.json`
  - `research-pipeline/v3-rsi/p3-delivery-report.md`
- **Automated Unit & Isolated Docker E2E Regression Tests (4 files):**
  - `solution-v3/tests/apollo-v3.test.mjs`
  - `solution-v3/tests/ontology-v3.test.mjs`
  - `solution-v3/tests/handlers-and-runtime-v3.test.mjs`
  - `solution-v3/tests/v3-runtime.e2e.mjs`
