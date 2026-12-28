# P4 Gate-2 Unseen Evaluation Proposal (For Coordinator & Owner Review Prior to Real-Data Execution)

> **Gate-1 Status:** Pure code, ontology contracts, frozen equal-budget protocol (`p4-equal-budget-protocol.v1.json`), and synthetic live Docker E2E verification ONLY. **Zero real-data experiments have been run, zero new market data has been fetched, and zero real-data study figures are quoted or committed in this proposal.**

---

## 1. Why `1704..2159` on `ab8290ad` Is Structurally Disqualified

- The existing non-sealed Bybit 1h shard (`ab8290ad...`, covering `2026-06-01T00:00:00Z .. 2026-08-31T23:00:00Z`) had bars `1464..2159` already consumed by P2 factor evaluation and P3 automated factor factory discovery (`inner_dev` and feedback directives).
- Evaluating a P4 candidate researcher (`v1`) on bars `1704..2159` of `ab8290ad` would fall **100% inside the previously consumed `1464..2159` window** on the exact same `datasetSourceDigest`.
- Under the P4 ontology guard (`CanRecordImprovementDecision`), any `verdict = 'adopt'` whose `[evalCoverageFrom, evalCoverageTo + evalLabelHorizonHours]` overlaps with `candidateVersion.feedbackLineageJson.consumedIntervals`, transitive `FactorFactoryRun`/`EvaluationReport`/`Study` splits, or any prior run on the same `datasetSourceDigest` (with `>= 24h` purge margin) is **hard-rejected with `HTTP 409` (`eval_window_overlaps_prior_or_feedback_lineage`)**.
- Likewise, the legacy monolithic archive (`955cf242...`) and any window touching `>= 2026-09-01T00:00:00Z` (`SEALED_HOLDOUT` floor) remain unconditionally forbidden.

---

## 2. Candidate Genuinely-Unseen Non-Sealed Evaluation Options for Gate 2

All options below satisfy **zero overlap with `ab8290ad` (`2026-06-01 .. 2026-08-31`)** and **zero touch of sealed windows (`>= 2026-09-01`)**, while respecting `>= 24h` purge clearance and full `ProtectedWindowBoundary` verification:

### Candidate Option 1 — Owner-Authorized Earlier Unseen Bybit 1h Export (`2026-03-01 .. 2026-05-30T00:00Z`)
- **Coverage & Isolation:** Fresh source-isolated Bybit 1h export strictly covering `2026-03-01T00:00:00Z .. 2026-05-30T00:00:00Z` (`availableAt <= 2026-05-31T00:00:00Z`), leaving a full `24h` label horizon (`2026-05-30T00:00:00Z + 24h = 2026-05-31T00:00:00Z`) PLUS a full `24h` purge buffer (`+ 24h = 2026-06-01T00:00:00Z`) before `ab8290ad` starts on `2026-06-01T00:00:00Z`.
- **Critical Temporal-Directionality Caveat (Anti-Future-Knowledge Guard):**
  - While spatially non-overlapping with `2026-06-01 .. 2026-08-31`, this window lies **backward in calendar time** relative to June–August P2/P3 feedback.
  - Because `CanRecordImprovementDecision` enforces **strict forward-time causality** (`knownAt <= evalCoverageFrom` for every directive, study, factory run, report, and candidate version in `candidateVersion.feedbackLineageJson`), any `v1` informed by June–August P2/P3 feedback (`knownAt >= 2026-08-31`) will be **rightly rejected (`HTTP 409`, `future_knowledge_leak_in_candidate_lineage`)** if submitted for `adopt` against a March–May window!
  - Therefore, Option 1 is valid **only** either (a) when `v1` is derived strictly from pre-March feedback (`knownAt <= 2026-03-01`), or (b) as an explicit **non-adoption backward-regime sensitivity check** (`verdict = 'reject'` / diagnostic only, never for `adopt`).

### Candidate Option 2 — Causally Forward True Unseen Window (Recommended for Genuine `adopt` Proof)
- **Coverage & Isolation:** Because `ab8290ad` ends at `2026-08-31T23:00:00Z` and `SEALED_HOLDOUT` begins at `2026-09-01T00:00:00Z`, a causally forward non-sealed Bybit evaluation window must start strictly at **`evalCoverageFrom >= sealedHoldoutEnd + 24h purge`** after the current sealed holdout window closes (and remain bounded away from any subsequent sealed holdout boundary by `>= 24h` label horizon + `>= 24h` purge on both ends), with all feedback informing `v1` satisfying `latestFeedbackKnownAt <= evalCoverageFrom` and `candidateVersion.createdAt <= evalCoverageFrom`.
- **Strengths:**
  - Satisfies **both** zero source/label overlap AND strict forward time-arrow causality (`knownAt <= evalCoverageFrom <= evalCoverageTo < decidedAt`).
  - Matches exact Bybit-native cross-sectional perpetual microstructure without cross-venue domain shift.
  - Eligible for an honest, unforced `adopt` or `reject` `ImprovementDecision` under `CanRecordImprovementDecision`.
- **Prerequisite:** Owner authorization of the forward post-holdout non-sealed collection window (`>= sealedHoldoutEnd + 24h`) and updated `ProtectedWindowBoundary` registration by `independent-evaluator` / `operator`.

### Candidate Option 3 — Cross-Market Unseen Orthogonal Venue (AlphaPilot Non-Bybit Non-Sealed Window)
- **Coverage & Isolation:** A registered AlphaPilot non-Bybit, non-sealed 1h window (e.g., `kline/1h/hyperliquid` or `kline/1h/binance` strictly before `2026-09-01T00:00:00Z` with `>= 24h` purge before sealed boundaries AND zero overlap with any feedback lineage informing `v1`, using the already-governed `HistoricalDataSource` catalog from PR `#157`).
- **Causality & Scope Caveats:**
  - Must still obey `knownAt <= evalCoverageFrom` for every feedback item in `candidateVersion.feedbackLineageJson` (e.g., feedback extracted from an earlier period `[T_a, T_b]` with `knownAt <= T_eval_start` tested forward on `[T_eval_start, T_eval_end]` of the orthogonal venue).
  - Explicitly distinguishes **cross-venue generalization / transfer** (Hyperliquid/Binance) from **Bybit-native generalization** — never substitutes Binance/Hyperliquid as Bybit data (preserving PR `#157`'s zero cross-market substitution invariant!).

---

## 3. Decision Requested Before Gate 2

Please confirm which option (`Option 2` forward causally unseen Bybit window, `Option 3` causally forward cross-venue AlphaPilot transfer window, or `Option 1` restricted strictly to pre-March feedback / diagnostic-only) is approved by `Mike-1-1` and the owner, together with the authorized non-sealed source URI/SHA-256 and `ProtectedWindowBoundary`, before any Gate-2 real-data execution begins.
