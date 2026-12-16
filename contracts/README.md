# Cold Seam Contracts (`contracts/`)

This directory is the **single source of truth** for the four cold, airgapped contracts bridging:

- **`proerror77/monday-foundry-solution`** — `MondayV2` governance control plane on unified MDN Foundry (`http://127.0.0.1:4780`, `--org monday --ontology MondayV2`)
- **`proerror77/monday`** — pure Rust low-latency execution & in-process hard-risk hot path (`rust_hft` + `tools/foundry-seam`)

All four contracts preserve the **§7.3 / ADR-0005 airgap**: Foundry never enters the hot path, never signs orders or bundles, never mutates live risk limits, and never reads raw holdout rows.

---

## 1. The Four Cold Contracts

| # | Contract | Schema File | Direction | Tooling & Verification |
| --- | --- | --- | --- | --- |
| 1 | `monday-foundry-seam/v1` | [monday-foundry-seam.v1.schema.json](monday-foundry-seam.v1.schema.json) | `proerror77/monday` & `research-pipeline/` → `MondayV2` (`4780`) | `monday-export-manifests` / `consolidate_seam.py` → `npm run sync:domains -- --require-index` → Postgres `inventory` (`sources.*`) → `postgres_readonly` Data Connections & Pipelines |
| 2 | `monday.runtime_bundle.v1` + `SignedDeploymentEnvelope` | [monday-runtime-bundle.v1.schema.json](monday-runtime-bundle.v1.schema.json) | Approved `StrategyVersion` + frozen model/policy → `hft-live` | Operator seals `RuntimeBundle` and signs offline via `monday-bundle-sign` (Ed25519 `SignedDeploymentEnvelope` binding `bundle_id`/`bundle_hash`, plus optional detached `RuntimeBundleAttestation`); `hft-live` verifies signature, `payload_hash`, and `bundle_hash` before loading — zero Foundry calls at runtime |
| 3 | `monday-execution-receipt/v1` | [monday-execution-receipt.v1.schema.json](monday-execution-receipt.v1.schema.json) | `monday-executor` → `MondayV2` (`4780`) | Pull-mode `monday-executor` executes lifecycle intent (`monday-executor:ActivateStrategy`, `SuspendStrategy`, `RetireStrategy`) externally, persists an atomic `PersistedExecutionReceipt` on disk, and posts `RecordExecutionReceiptInput` via `RecordExecutionReceipt` (`ExecutionReceiptIsVerified` guard) |
| 4 | `monday.execution_quality_rollup.v1` + `monday.account_ledger_projection.v1` | [monday-cold-execution-telemetry.v1.schema.json](monday-cold-execution-telemetry.v1.schema.json) | Rust `ColdTelemetrySink` / `AccountLedger` cold exporters & cold Paper exporters → Dual Cold Sinks (off-box QuestDB + `MondayV2` `4780`) | Async cold rollups (`executionQualityRollup`) feed off-box QuestDB for microsecond ASOF JOIN analysis (`questdb_table_ref`) and unified MDN Foundry `4780` `MondayV2` Postgres `inventory` / Ontology SQL; `accountLedgerProjection` maps pure in-process Rust `AccountLedger` state 1:1 to `MondayV2` semantic IDs (`monday_v2_refs`) with `hot_path_foundry_calls_forbidden: true` |

### Contract 1 — `monday-foundry-seam/v1`

- Matches `verifyManifestIndex`, `buildManifestIndex`, and `collectDomain` in [solution-v2/integrations/domain-collectors.mjs](../solution-v2/integrations/domain-collectors.mjs), the 47 authoritative read-only types across 7 Business Domains in [solution-v2/resources/domains.mjs](../solution-v2/resources/domains.mjs), and `ManifestIndex` / `DomainManifest` in `proerror77/monday` (`rust_hft/tools/foundry-seam/src/seam_schema.rs`).
- Accepts optional `mondayCommit` (emitted by `monday-export-manifests --monday-commit`) and `includedRuns` (emitted by `consolidate_seam.py`) in `manifest-index.json`.
- Enforces fail-closed SHA-256 verification of every listed domain manifest (`manifest-index.json`), symlink/path confinement, exact `recordCount` and `complete` matching, secret redaction, and single-writer namespace partitioning (pipeline keys must never use `gov:`, `claim:`, `v1:`, `auto-review:`, `auto-risk:`, or `auto-infra:` prefixes).

### Contract 2 — `monday.runtime_bundle.v1` + `SignedDeploymentEnvelope`

- Strictly `snake_case` with `additionalProperties: false`, matching `hft-governance-contracts` (`runtime_bundle.rs`, `lib.rs`) and `hft-foundry-seam` (`bundle_sign.rs`).
- Requires all 14 top-level `RuntimeBundle` fields (`schema_version`, `source_bundle_hash`, `bundle_id`, `candidate_id`, `candidate_content_hash`, `dataset_manifest_id`, `evaluator_version`, `evaluation_protocol_hash`, `evaluator_config_hash`, `evaluation_metrics_hash`, `sealed_evaluation_hash`, `artifact`, `bundle_hash`, `created_at`), plus optional additive top-level `evm_clmm_pools` (`#/$defs/evmClmmPoolConfig[]`) for Stage 3 (`P2-4`) read-only public-EVM Uniswap v3/v4 CLMM projection (parameterized by EIP-155 `chain_id`, enforcing `univ3` 20-byte pool address vs `univ4` 32-byte `PoolId` pairing via `oneOf`, `hooks == 0x0000...0000` fail-closed static-fee `1..999999`, `token*_decimals` `0..36` for `i128` safety, `invert_pair` for quote-as-`token0` pools such as `USDC/WETH`, bounded `depth_ticks` `1..2000`, and optional `code_hash`; strictly read-only in Phase 1 with zero DEX execution or private keys, verified via patched `alloy-primitives`/`alloy-sol-types` + `reqwest`/`tungstenite` without `alloy/provider|consensus`).
- Models `artifact` as the externally-tagged Rust `RuntimeArtifact` `oneOf` covering all 6 variants (`ProbabilityReversal`, `Formula`, `Onnx`, `CexFourStage`, `FrozenModel`, and `GbdtWick` with all 33 `RuntimeGbdtWickStrategy` fields including `LightGbmEnsembleV1` and optional `micro_toxicity_guard` carrying `MicroTransformer30s2mV1` for `Shadow` / `ActiveBidGuard` passive-entry adverse-selection protection, `proerror77/monday#1560`).
- `#/$defs/runtimeGbdtWickStrategy` enforces exact `(venue, market, precommit_id)` pairing via `oneOf`, matching `RuntimeGbdtWickStrategy::validate` in `proerror77/monday` (`proerror77/monday#1487`, `proerror77/monday#1495` `c794c50f`): accepts both Bybit Linear (`("bybit", "linear", "^bybit-gbdt-wick-precommit:.+")`, VIP0 taker fee `5.5 bps`) and Binance USD-M (`("binance", "usdm", "^binance-gbdt-wick-precommit:.+")`, VIP0 taker fee `5.0 bps`) while rejecting cross-venue mismatches and unsupported venues/markets.
- Models `#/$defs/signed_deployment_envelope` (`{ envelope, key_id, signature_hex }` referencing `bundle_id` and `bundle_hash` rather than embedding the bundle inline) and detached `#/$defs/runtime_bundle_attestation` (`{ schema_version, bundle_id, bundle_hash, key_id, signature_hex }`). Private signing keys never enter Foundry containers or this repository.

### Contract 3 — `monday-execution-receipt/v1`

- Matches `RecordExecutionReceiptInput` and `PersistedExecutionReceipt` in `proerror77/monday` (`rust_hft/tools/foundry-seam/src/executor/types.rs`), `RecordExecutionReceipt` ([solution-v2/ontology/governance.mjs](../solution-v2/ontology/governance.mjs)), `ExecutionReceipt` ([solution-v2/ontology/capabilities/index.mjs](../solution-v2/ontology/capabilities/index.mjs)), and `ExecutionReceiptIsVerified` ([solution-v2/implementation.mjs](../solution-v2/implementation.mjs)).
- Split via top-level `oneOf` into:
  - `#/$defs/recordExecutionReceiptInput` — wire payload posted to `RecordExecutionReceipt` (`receiptId`, `title`, `operationId`, `externalId`, `providerRef`, `status`, `sequence`, `observedAt`, `payloadDigest`, `verifiedSource`, plus optional `artifactRefs`).
  - `#/$defs/persistedExecutionReceipt` — atomic on-disk `monday-execution-receipt/v1` record (`schemaVersion`, `deploymentId`, `revision`, `idempotencyKey`, `isFixture`, `evidence`, `receiptInput`, `confirmationAction`, `submitted`, plus optional `submittedAt` and `lastError`).
- Accepts `monday-executor:` and `monday:` prefixes (as well as bare lifecycle operation names) on `operationId`, and rejects governance-reserved or sandbox prefixes (`governance:`, `foundry:governance`, `colab:`, `gcp:`, `rcpt:gov:`, `rcpt:resume:`, `rcpt:request:`) on trading deployment lifecycle transitions (`Activating -> Active`, `Active -> Suspended`, `Retired`).

### Contract 4 — `monday.execution_quality_rollup.v1` + `monday.account_ledger_projection.v1`

- Pre-aligns `contracts/` ahead of `proerror77/monday` **W2-PR3** (Rust `ColdTelemetrySink` dual cold observability sinks) and **W3-PR2** (pure in-process Rust `AccountLedger` → `MondayV2` 1:1 semantic ID projection). Strictly `snake_case` with `additionalProperties: false` on every object.
- Split via top-level `oneOf` into two versioned cold payload kinds:
  - `#/$defs/executionQualityRollup` (`schema_version: "monday.execution_quality_rollup.v1"`): emitted asynchronously by `ColdTelemetrySink` and cold Paper exporters for **dual cold observability sinks** — **off-box QuestDB** for microsecond-precision `ASOF JOIN` execution analytics (`questdb_table_ref`), and **unified MDN Foundry `4780` `MondayV2` Postgres `inventory` / Ontology SQL** for cold governance rollups (`trade_count`, `tp_hits`, `sl_hits`, `ttl_exits`, `selectivity_counters`, optional `feed_validity_transitions` for `P0-1` `FeedValidityGate`, optional `oms_reject_escalation` for `P0-3` `AccountLedger`/`SubmitRejectPolicy`, optional `fill_markouts_bps` for `P2-1` exact-decimal `[0,1,2,4,8,16]s` fill markouts, optional `onchain_state_checks[]` array for `P2-2..P2-4` multi-chain reorg/drift/bloom telemetry, `realized_half_spread_p50_bps`, `realized_half_spread_p90_bps`, `mean_net_bps`, `max_drawdown_pct`, optional `fill_selectivity_gap_bps`, `evaluated_armed_signals`, `missed_deep_wicks_count`, `top_symbol`, `top_symbol_share_pct`, `portfolio_snapshot_id`, `execution_receipt_ids`, `notes`, plus canonical `payload_digest`).
  - `#/$defs/accountLedgerProjection` (`schema_version: "monday.account_ledger_projection.v1"`): defines the cold 1:1 semantic ID projection between pure in-process Rust `AccountLedger` domain objects (exact-decimal `positions`, non-terminal `open_orders`, and exchange `reconciliation`) and `MondayV2` records (`monday_v2_refs`: `execution_venue_ref`, `trading_account_ref`, `strategy_version_ref`, `portfolio_ref`, optional `latest_snapshot_ref` and `latest_receipt_ref`).
- Structurally enforces the **§7.3 / ADR-0005 zero-hot-path airgap**: `accountLedgerProjection` requires `hot_path_foundry_calls_forbidden: true` (const), exact decimal strings for all monetary/quantity fields (never JSON floats), and SHA-256 `payload_digest` integrity verification. High-frequency ticks and order updates stay off-box in QuestDB and in-process inside Rust `AccountLedger`; Foundry never sits on the order path.

---

## 2. Rust Parity Specification (`strategy_b_v2_rust_parity_spec.json`)

- File: [strategy_b_v2_rust_parity_spec.json](strategy_b_v2_rust_parity_spec.json) (verbatim frozen copy)
- Verified SHA-256: `85064ca4eb9854e17fead1ff3be4df60de17e1c6cd55dd002963c6dd0416bc7b`
- Pins the exact 19-feature contract, LightGBM split semantics, 10 Layer-2 golden inference vectors, `cb_moderate` 60m cross-market waterfall circuit breaker, `-800 bps` IOC catastrophic stop, `rolling_q50` anti-drift threshold, and PR1 clarifications for Rust `hft-strategy-gbdt-wick` parity.
- References the 3.8 MB Layer-1 bar/feature/event golden fixture archive (`strategy_b_v2_layer1_golden_fixtures.json.gz`) **by SHA-256 only** (`2c1f4fe6240af9b12e3dffc7360a48a8dc5dd688aba2f14746939eaf00086660`). The compressed binary fixture is intentionally **not** committed into git; obtain it from the pinned research artifact store and verify its SHA-256 before running parity tests.
