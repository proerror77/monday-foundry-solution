# MondayV3 — Ontology-Driven Quantitative Trading Architecture

`MondayV3` (`solution-v3/`, package version `3.15.0`) is Monday's sole active Ontology on `@mdn-foundry/engine`.
Legacy `Monday` V1 (`src/`, `solution/`) and `MondayV2` (`solution-v2/`) definitions have been retired from this repository; shared client, redaction, and unified-installer helpers live in `lib/`.
Release `3.13.0` integrates the multi-agent Research Lab workflow natively into `MondayV3` without adding redundant object types: unified `Study` path/branch lineage (`studySlug`, `stageKey`, `branchRole`, `StudyParentStudy`), falsifiable plan/budget gates (`UpdateStudyPlan`, four-eyes `ApplyStudyPlanScenario`), `[P0]/[P1]/[P2]` `OperationalReview` research queues blocking `AdvanceStudyState`, the `ReviewBlockedStudy` Automate convergence rule, and the PIT-safe `QueryResearchLabIndex` read model.

Release `3.15.0` adds wallet research snapshots.
A content-addressed GMGN research archive is the source of truth.
`RegisterWalletProfiles` writes each `WalletProfile` and its `WalletCohort` together.
Research agents and Workbench can navigate `WalletProfileCohort` in both directions.
Each profile belongs to one cohort per snapshot. Submit one class per batch, up to 100 profiles.
Replaying identical inputs preserves revisions. Corrections require a new snapshot ID.
Keep raw trades outside the Ontology. Observed holding times do not establish executable returns.

Release `3.14.0` adds [offline CEX replay](cex-replay.md) to `Study`.
`RequestCexReplay` freezes inputs before independent approval.
`InspectCexReplay` checks current eligibility.
An offline worker runs Monday's Rust `ReplayDriver` and calls `RecordCexReplayResult`.
The record cannot authorize deployment or trading.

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

## MDN-Apollo Deployment & V2 -> V3 Side-by-Side Rollout

`MondayV3` (`3.0.0`) deploys through **MDN-Apollo** (`v0.7.0`) as an immutable, content-addressed `solution` product (`solutionId: "monday-v3"`, `ontologyId: "MondayV3"`). It coexists side-by-side with `MondayV2` (`2.5.0`) in its own Ontology namespace with `migration: { mode: "online", reversible: true, minFromVersion: "2.5.0" }`, requiring zero downtime or destructive overwrite of V2 state.

### 1. Build & Pack Content-Addressed Apollo Release

```sh
npm run build -- --check
npm run pack:apollo:v3 -- --channel=dev
```

This writes three deterministic artifacts under `dist/apollo-v3/`:
- `monday-v3-3.0.0.tar.gz` — immutable archive containing `release.json`, `solution-package.json` (`mdn-solution-package-v1`), `solution-overlay.json` (`mdn-solution-overlay-v1`), `apollo-release-manifest.json`, and `package/*`.
- `release.json` — MDN-Apollo release manifest declaring `foundry` compatibility (`>=0.20.2 <1.0.0`), `node` (`>=22.13.0`), `postgres` (`>=17.0.0`), `apollo` (`>=0.5.0 <1.0.0`), and `migration` (`online`, `reversible: true`, `minFromVersion: "2.5.0"`).
- `monday-v3-3.0.0.pack-receipt.json` — outer archive SHA-256 digest and pinned component digests.

### 2. Sign & Register in MDN-Apollo Catalog

From `MDN-Apollo`, sign the outer archive with the publisher Ed25519 key (`mdn-apollo-release-signature-v1`) and register the signed release into the Fleet Catalog before promoting across `dev -> rc -> release` channels:

```sh
node signing.mjs sign \
  --solution=monday-v3 --version=3.0.0 --kind=solution --channel=dev \
  --foundry-version=0.20.2 \
  --archive=<path>/monday-v3-3.0.0.tar.gz \
  --dependencies='{"mdn-foundry":">=0.20.2 <1.0.0"}' \
  --compatibility='{"foundry":">=0.20.2 <1.0.0","node":">=22.13.0","postgres":">=17.0.0","apollo":">=0.5.0 <1.0.0"}' \
  --migration='{"mode":"online","reversible":true,"minFromVersion":"2.5.0"}' \
  --sign-key=/abs/path/to/publisher.priv.pem > signature.json

node fleet.mjs register-release <fleet-db> \
  --publisher-public-key=/abs/path/to/publisher.pub.pem \
  --release-manifest=<path>/release.json \
  --digest=<archive-sha256> \
  --signature-file=signature.json
```

### 3. Apply & Readback Verification (Site Adapter or Direct CLI)

MDN-Apollo Spoke / Airgap rollouts invoke `scripts/install-monday-v3.mjs` directly under the Site Rollout Adapter contract (`--apollo-adapter <apply|verify> <target> <archive-sha256> <archive.tar.gz>`):
1. Verifies the outer `.tar.gz` SHA-256 and all 6 inner `package/*` SHA-256 digests.
2. Installs or prepares an upgrade via native `install_solution_package` / `prepare_solution_upgrade` inside the target RLS Organization and `MondayV3` Ontology namespace.
3. Idempotently provisions all 6 declarative `automate.json` workflows and rules.
4. Executes read-only readback verification (`list_solution_installations`, `raw_definition` digest parity, `validate_action` probe on `RelateV3DomainRecords`, and Automate rule parity).

### 4. Recall & Rollback

Because `MondayV3` installs side-by-side (`coexistsWith: ["Monday", "MondayV2"]`) and `migration.reversible === true`, rollback never touches `MondayV2` data:
- In MDN-Apollo: execute `fleet.mjs recall-release --digest=<archive-sha256> --reason="..."` to immediately block further promotion, downloads, and waves.
- Keep `monday-export-manifests` and `monday-executor` pinned to `MondayV2` until V3 readback, Automate parity, and shadow verification pass every gate.
