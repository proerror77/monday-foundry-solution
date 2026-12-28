# Monday Architecture: Two-Repo Control/Execution Split & §7.3 Latency-Based Risk Boundary

Monday separates **latency-insensitive research & governance** from **latency-sensitive execution & hard risk** across two independent repositories joined exclusively by five cold, cryptographically verified contracts.

- **`proerror77/monday-foundry-solution`** (this repository): live **`MondayV3`** Ontology `SolutionPackage` (`solution-v3/`, deployed on GCP `monday-control-plane-gcp` at loopback/Tailscale `:4780`, `--org monday --ontology MondayV3`, per `proerror77/monday` ADR-0008 / ADR-0009; legacy `Monday` V1 and `MondayV2` definitions are retired), shared workstation/installer libraries (`lib/`), cold seam contracts (`contracts/`), and offline research pipelines (`research-pipeline/`).
- **`proerror77/monday`** (separate repository): pure Rust `rust_hft` execution engine, frozen model inference, in-process millisecond hard risk, and cold seam CLIs (`tools/foundry-seam`).

**Core §7.3 invariant**: Foundry is **never** in the trading hot path. No Ontology action may place or cancel an order, mutate live risk limits, sign transactions or deployment bundles, read raw holdout rows, or directly pause/resume live trading.

---

## One research lifecycle

Use [the research entry point](research-pipeline/README.md#workflow) for direct Colab and managed Evolve attempts.
Keep one approved plan, one controller per attempt and one registry for model versions.
Each provider supplies its own evidence. A failed invocation never selects another provider.

| Change | Owner | Reuse |
| --- | --- | --- |
| Read facts | MondayV3 | Query the existing object or follow a link. |
| Derive a business decision | MondayV3 Function | Share the rule across readers. Actions recheck their guards under the write lock. |
| Change business state | MondayV3 Action | Preserve actor, authority, markings and transition history. |
| Add a trainer | Research worker | Pin its code, dataset and output contract in the reviewed plan. |
| Add a provider | Compute adapter | Return actual receipts and independently verifiable artifact bytes. |
| Add a model version | Foundry Registry | Register TrainingRun and ModelArtifact. Keep model selection separate from Function definitions. |
| Compose a strategy | StrategyVersion | Pin code, parameters and model digest. Bind an ensemble through one immutable bundle. |
| Observe execution | Runtime and source adapter | Publish timestamped observations. Keep registration separate from approval. |

An experiment can produce zero or many model versions. A scoring attempt consumes an existing version.
Keep diagnostics and infrastructure probes out of candidate selection.
Direct Colab uses allocation and release receipts. Managed Evolve uses the native invocation.
Both paths verify the stored evidence again before projection. Never synthesize an invocation for an external job.

### Learning across runs

1. Record independent evaluation and the research decision, including negative outcomes.
2. Extract reusable constraints into reviewed LearningDirectives. Preserve restricted markings.
3. Link the next plan to the applicable directives. Explain the change and recheck at launch.
4. Compare a frozen baseline and challenger under the same budget and costs.
5. Require independent improvement before adoption. Keep promotion, risk review and host activation separate.

Only training and inner-development feedback may guide search. Keep independent and sealed results out of optimization.

## 1. System Topology & Airgap Diagram

```text
+======================================================================================+
|  LATENCY-INSENSITIVE CONTROL PLANE  (proerror77/monday-foundry-solution)             |
|  Unified MDN Foundry (127.0.0.1:4780) · org: monday · ontology: MondayV3             |
|                                                                                      |
|  * Research Governance: Study (ResearchLifecycle), Factor / FactorVersion /          |
|    FactorFactoryRun, HistoricalDataSource, DecisionLog <-> DecisionObservation       |
|  * Institutional Memory: LearningDirective + QueryResearchKnowledgeNetwork           |
|  * Holdout Isolation: ValidationSplit / ProtectedWindowBoundary                      |
|                       + FOLD_VALIDATION / SEALED_HOLDOUT markings                    |
|  * Promotion & Four-Eyes: PlaybookProgram -> EvaluationReport -> TradingMandate      |
|    via native OntologyScenario review & atomic merge                                 |
|  * Governance Mirrors: RiskPolicy (bitemporal mirror), ExecutionTelemetry /          |
|    AccountLedger cold backflow, VenueApiSurface / VenueApiChangeNotice               |
|  * Dual Cold Observability: off-box QuestDB (us ASOF JOIN) + MondayV3 Ontology SQL   |
|  * Research Pipeline: research-pipeline/ (v3-rsi/, polymarket/, polymarket-rs/)      |
+======================================================================================+
       ^                      |                        ^                       ^
       | Contract 1           | Contract 2             | Contract 3            | Contract 4 (cold async)
       | monday-foundry-      | monday.runtime_        | monday-execution-     | monday.execution_quality_rollup.v1
       | seam/v1              | bundle.v1 +            | receipt/v1            | + monday.account_ledger_projection.v1
       | (cold read-only)     | SignedDeploymentEnv.   | (cold pull receipt)   |
       |                      |                        |                       | ColdTelemetrySink -> off-box QuestDB
       | monday-export-       | monday-bundle-sign     | monday-executor       |  + MondayV2 (4780) Ontology SQL;
       | manifests ->         | (Ed25519) -> offline   | -> RecordExecution-   | AccountLedger -> MondayV2 1:1 IDs
       | sync:domains -> RO   | verify on startup      |    Receipt            | (hot_path_foundry_calls_forbidden=true)
       |                      v                        |                       |
+======================================================================================+
|  LATENCY-SENSITIVE EXECUTION & HARD-RISK HOT PATH  (proerror77/monday :: rust_hft)   |
|  Zero Foundry runtime dependency · Zero network calls to 4780 on order path          |
|                                                                                      |
|  * Millisecond Market Data & Feature Extraction                                      |
|  * Frozen Model Inference: shared/model-runtime, hft-strategy-gbdt-wick              |
|    (verified offline against contracts/strategy_b_v2_rust_parity_spec.json)          |
|  * In-Process Hard Risk & AccountLedger: risk-control/risk, oms-core, portfolio-core |
|    - cb_moderate cross-market 60m waterfall circuit breaker                          |
|    - -800 bps IOC catastrophic stop-loss                                             |
|    - max_concurrent = 4, daily -5% kill switch, max-DD -15% emergency halt           |
|    - bounded slippage & post-only / IOC guards                                       |
|  * DuckDB Execution Ledger, ColdTelemetrySink & Cold Seam CLIs (tools/foundry-seam)  |
+======================================================================================+
```

---

## 2. Responsibility & Authority Matrix

| Dimension | Latency-Insensitive Control Plane (`monday-foundry-solution` / `MondayV3`) | Latency-Sensitive Hot Path (`proerror77/monday` / `rust_hft`) |
| --- | --- | --- |
| **Time Horizon** | Minutes to weeks (studies, approvals, cold telemetry, audits) | Sub-millisecond to seconds (market data, inference, order routing, risk checks) |
| **Runtime Target** | Unified MDN Foundry (`4780`), isolated RLS namespace (`org:monday`, `MondayV3`), Postgres `inventory` (`postgres_readonly`) | Standalone Rust `hft-live` process; zero runtime dependency on Foundry |
| **Research & Memory** | `Study`, `Factor` / `FactorVersion` / `FactorFactoryRun`, `HistoricalDataSource`, `LearningDirective`, `DecisionLog`, `research-pipeline/` | Consumes only frozen, signed model & parameter artifacts; never runs research or reads holdout rows |
| **Holdout Enforcement** | Enforces `ValidationSplit` + `ProtectedWindowBoundary` + native `classificationProperty` (`FOLD_VALIDATION` / `SEALED_HOLDOUT`) | Never accesses holdout datasets or evaluation labels |
| **Risk Authority** | **Governance mirror only**: `RiskPolicy`, `OperationalReview`, four-eyes `OntologyScenario` approvals, and `TradingMandate` readiness gates | **Authoritative in-process hard risk** (`risk-control/risk`, `oms-core`, `portfolio-core`): `cb_moderate`, `-800 bps` IOC SL, `max_concurrent=4`, daily `-5%` / max-DD `-15%` halts, slippage bounds |
| **Deployment Lifecycle** | Records desired-state intent on `TradingMandate` (`Authorized -> Activating`, `SuspensionRequested`, `RetirementRequested`); never executes or signs | `monday-bundle-sign` signs `SignedDeploymentEnvelope` offline (Ed25519); pull-mode `monday-executor` applies lifecycle transitions and reports verified `ExecutionReceipt`s |
| **Telemetry & Ledger** | Dual cold observability sinks: off-box QuestDB (microsecond `ASOF JOIN`) + unified MDN Foundry `4780` `MondayV3` Ontology SQL (`ExecutionTelemetry` + `AccountLedger` 1:1 IDs) | Authoritative in-process Rust `AccountLedger` (exact-decimal positions, open orders, exchange reconciliation; `hot_path_foundry_calls_forbidden: true`), `ColdTelemetrySink`, and DuckDB execution ledger |
| **Secret Isolation** | Zero exchange API keys, zero Ed25519 private signing keys, zero live trading credentials | Signing keys and exchange credentials remain strictly within host/runtime boundaries |

---

## 3. The Four Cold Airgap Contracts (`contracts/`)

All cross-repository interfaces are versioned in [contracts/README.md](contracts/README.md):

1. **`monday-foundry-seam/v1`** ([contracts/monday-foundry-seam.v1.schema.json](contracts/monday-foundry-seam.v1.schema.json))
   - **Producer**: `tools/foundry-seam` (`monday-export-manifests`) in `proerror77/monday` and `research-pipeline/consolidate_seam.py` in this repo.
   - **Consumer**: `npm run sync:domains -- --require-index` → Postgres `inventory` (`sources.*`) → 37 `postgres_readonly` Data Connections & Pipelines across 7 Business Domains.
   - **Guardrails**: Fail-closed SHA-256 verification of `manifest-index.json`, symlink/path confinement, redaction of secrets/IPs, single-writer namespace separation (no `gov:`, `claim:`, `v1:`, `auto-*` keys from pipelines), and `complete: false` protection so partial reads never corrupt standing records.
2. **`monday.runtime_bundle.v1` + `SignedDeploymentEnvelope`** ([contracts/monday-runtime-bundle.v1.schema.json](contracts/monday-runtime-bundle.v1.schema.json))
   - **Producer**: Cold research/promotion pipeline + offline `monday-bundle-sign` (Ed25519) in `tools/foundry-seam`.
   - **Consumer**: `hft-live` (`shared/model-runtime`, `hft-strategy-gbdt-wick`), verified strictly offline before loading a frozen model/policy.
   - **Parity Anchor**: [contracts/strategy_b_v2_rust_parity_spec.json](contracts/strategy_b_v2_rust_parity_spec.json) freezes the exact feature contract, 10 Layer-2 golden inference vectors, hard-risk thresholds, and SHA-256 reference to the Layer-1 fixture archive.
3. **`monday-execution-receipt/v1`** ([contracts/monday-execution-receipt.v1.schema.json](contracts/monday-execution-receipt.v1.schema.json))
   - **Producer**: External pull-mode `monday-executor` in `tools/foundry-seam`.
   - **Consumer**: `RecordExecutionReceipt` + `ExecutionReceiptIsVerified` in `MondayV2` (`solution-v2/implementation.mjs`), advancing `StrategyDeployment` (`Activating -> Active`, `Active -> Suspended`, `Retired`) only upon verified SHA-256 external receipts.
4. **`monday.execution_quality_rollup.v1` + `monday.account_ledger_projection.v1`** ([contracts/monday-cold-execution-telemetry.v1.schema.json](contracts/monday-cold-execution-telemetry.v1.schema.json))
   - **Producer**: Rust `ColdTelemetrySink` (W2-PR3), pure in-process Rust `AccountLedger` cold projection exporter (W3-PR2), and cold Paper exporters.
   - **Consumers (Dual Cold Observability Sinks)**: Off-box **QuestDB** for microsecond `ASOF JOIN` execution analytics (`questdb_table_ref`), and unified MDN Foundry (`4780`) **`MondayV2` Postgres `inventory` / Ontology SQL** for cold execution-quality rollups and 1:1 semantic ID projections (`execution_venue_ref`, `trading_account_ref`, `strategy_version_ref`, `portfolio_ref`, optional `latest_snapshot_ref` / `latest_receipt_ref`).
   - **Guardrails**: Codifies the §7.3 / ADR-0005 airgap with `hot_path_foundry_calls_forbidden: true` (const), exact decimal strings for all ledger quantities/prices/PnL, strict `additionalProperties: false`, and canonical SHA-256 `payload_digest`.

---

## 4. Latency-Based Risk Boundary (§7.3)

Risk controls are intentionally split by latency and authority:

- **Hot-path hard risk (millisecond, authoritative in Rust)**: Enforced in-process inside `risk-control/risk`, `oms-core`, and `portfolio-core` with zero network hops to Foundry. Even if unified MDN Foundry (`4780`) is completely offline, `hft-live` enforces `cb_moderate`, `-800 bps` IOC SL, `max_concurrent=4`, daily `-5%` kill switch, max-DD `-15%` emergency halt, and slippage bounds deterministically.
- **Cold governance risk (minutes–days, authoritative in `MondayV3`)**: Governs whether a `PlaybookProgram` / `TradingMandate` is allowed to progress (`Study -> PlaybookProgram -> EvaluationReport -> TradingMandate`) via native `OntologyScenario` four-eyes review and `RiskPolicy` gates. Resuming a `Suspended` mandate structurally requires returning to `AwaitingApproval` with fresh review.

---

## 5. Related Documentation

- [docs/v3/architecture.md](docs/v3/architecture.md) — `MondayV3` domain architecture, §7.3 airgap invariants, and MDN-Apollo deployment workflow
- [contracts/README.md](contracts/README.md) — Single source of truth for the cold seam schemas (`monday-foundry-seam/v1`, `monday.runtime_bundle.v1`, `monday-execution-receipt/v1` & `v2`, `monday-cold-execution-telemetry.v1.schema.json`) and `strategy_b_v2_rust_parity_spec.json`
- [research-pipeline/README.md](research-pipeline/README.md) — Offline RSI, Polymarket (`polymarket/`, `polymarket-rs/`), and Shadow ETL pipelines
