# MondayV3 (v3.0.0) — Ontology-Driven Quantitative Trading Architecture

`MondayV3` (`solution-v3/`) rebuilds Monday's trading Ontology from first principles on `@mdn-foundry/engine`.
`Monday` V1 (`solution/`) and `MondayV2` (`solution-v2/`, 2.5.0) remain intact and read-only until migration and cutover are explicitly approved.

## Why V3 Replaces V2's Structure

1. **Trading-first scope (63 total types vs 115 in V2)**: Removes 36 cloud/IT objects from the core trading release and consolidates V2's three fragmented trading layers (`trading/index.mjs`, ETH/USDT-hardcoded `paper.mjs`, and WETH/Wei-hardcoded `facts.mjs`) into 6 cohesive domains (`Market`, `Trading`, `Opportunity`, `Strategy`, `Risk`, `Research`).
2. **Zero hardcoded currencies or free-text metric blobs**: Replaces repeated regexes and unstructured `text` metrics with 12 versioned `ValueTypes`, 10 scalar `StructTypes` (`MoneyAmount`, `PerformanceMetrics`, `ExecutionCostBreakdown`, `MarkoutProfile`, `SelectivityStats`, `FeedHealthSummary`, `DerivativeSpec`, `PredictionSpec`, `DataQualityMetrics`, `RiskThresholdSpec`), and 12 `SharedProperties`.
3. **Full native Foundry metamodel adoption**:
   - **10 Polymorphic Interfaces** with real implementors and real SQL/Function/Action/Automate/AgentProfile consumers (`Observable`, `EvidenceBacked`, `PointInTimeObservation extends [Observable, EvidenceBacked]`, `Reconcilable`, `RiskBearing`, `Reviewable`, `Scenario`, `DecisionRecord`, `DecisionOutcomeObservation`, `ProcessLog`).
   - **Native `bitemporal: true`** on 9 PIT entities (`ExecutionVenue`, `Instrument`, `Market`, `PortfolioSnapshot`, `StrategyVersion`, `StrategyDeployment`, `RiskPolicy`, `RiskLimit`, `DatasetVersion`).
   - **Native `TimeSeries` (`eigos-timeseries` + `eigos-timeseries-ref`) and `derived` properties** on `Market`, `TradingRuntime`, `StrategyDeployment`, `Portfolio`, `Opportunity`, `SearchSession`, `Strategy`, and `RiskPolicy`.
   - **6 declarative `ontology_sql` Functions** compiled via `parseOntologySql`, plus 8 `scenarioEvaluation`-enabled read-only analytics and decision functions.
   - **Native `Scenario` review & atomic merge workflow** (`SubmitScenarioReview`, `ApproveScenarioReview`, `RejectScenarioReview`, `ApplyAllocationScenario`, `ApplyRiskPolicyScenario`).
   - **3 native `decisionPolicies`** (`StrategyPromotionDecisionLoop`, `AllocationDecisionLoop`, `ResearchDecisionLoop`) binding `DecisionLog` to `DecisionObservation` with Machinery `autoObserve`.
   - **Native `Action.reservation`** (`held` -> `committed` -> `released`) on compute budget leases.
   - **Native `classificationProperty`** (`dataClassification: { sensitivity, compartments }`) on `EvaluationReport`, `LearningDirective`, and `DataExposureRecord`.
   - **8 Machinery lifecycles** with `dwellSeconds` SLAs, numeric `metrics`, `subprocesses`, and acyclic cross-process `requires` guards.
   - **Interface-driven Automate rules** (`Reconcilable` mismatch rule + structured cost/quality/deployment rules) and **6 trading-native `AgentProfiles`** exposing `interfaces`.
4. **Modular handler source -> deterministic zero-import bundle**: Handlers live cleanly in `solution-v3/handlers/{guards,queries,edits,index}.mjs` with zero duplicated type lists, and `npm run build` compiles them into the exact-bytes zero-import `solution-v3/package/implementation.mjs`.
5. **1:1 alignment with `proerror77/monday` Contracts 1–4**: `solution-v3/integrations/seam-v3.mjs` validates and projects Contract 4 (`monday.execution_quality_rollup.v1` and `monday.account_ledger_projection.v1`) directly into `ExecutionQualityRollup`, `TradingAccount`, `Position`, `PortfolioSnapshot`, and open `Order`.

## §7.3 & ADR-0005 / ADR-0007 Airgap Invariants

- Pure Rust `hft-live` owns millisecond market data, frozen model inference, `AccountLedger`, and hard risk with zero Foundry runtime calls.
- Zero `MondayV3` Action declares external dispatch `effects` (`action.effects === undefined`).
- Zero `MondayV3` Action mutates `Order`, `Fill`, `Position`, `Balance`, or `RiskLimit`.
- Every `Opportunity` structurally fixes `executable: false`.
- `StrategyDeployment` activation/suspension/retirement stays pull-only via `monday-executor` and verified SHA-256 `ExecutionReceipt`s.
