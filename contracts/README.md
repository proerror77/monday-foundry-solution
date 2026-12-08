# Cold Seam Contracts (`contracts/`)

This directory is the **single source of truth** for the three cold, airgapped contracts bridging:

- **`proerror77/monday-foundry-solution`** — `MondayV2` governance control plane on unified MDN Foundry (`http://127.0.0.1:4780`, `--org monday --ontology MondayV2`)
- **`proerror77/monday`** — pure Rust low-latency execution & in-process hard-risk hot path (`rust_hft` + `tools/foundry-seam`)

All three contracts preserve the **§7.3 airgap**: Foundry never enters the hot path, never signs orders or bundles, never mutates live risk limits, and never reads raw holdout rows.

---

## 1. The Three Cold Contracts

| # | Contract | Schema File | Direction | Tooling & Verification |
| --- | --- | --- | --- | --- |
| 1 | `monday-foundry-seam/v1` | [monday-foundry-seam.v1.schema.json](monday-foundry-seam.v1.schema.json) | `proerror77/monday` & `research-pipeline/` → `MondayV2` (`4780`) | `monday-export-manifests` / `consolidate_seam.py` → `npm run sync:domains -- --require-index` → Postgres `inventory` (`sources.*`) → `postgres_readonly` Data Connections & Pipelines |
| 2 | `monday.runtime_bundle.v1` + `SignedDeploymentEnvelope` | [monday-runtime-bundle.v1.schema.json](monday-runtime-bundle.v1.schema.json) | Approved `StrategyVersion` + frozen model/policy → `hft-live` | Operator seals `RuntimeBundle` and signs offline via `monday-bundle-sign` (Ed25519 `SignedDeploymentEnvelope` binding `bundle_id`/`bundle_hash`, plus optional detached `RuntimeBundleAttestation`); `hft-live` verifies signature, `payload_hash`, and `bundle_hash` before loading — zero Foundry calls at runtime |
| 3 | `monday-execution-receipt/v1` | [monday-execution-receipt.v1.schema.json](monday-execution-receipt.v1.schema.json) | `monday-executor` → `MondayV2` (`4780`) | Pull-mode `monday-executor` executes lifecycle intent (`monday-executor:ActivateStrategy`, `SuspendStrategy`, `RetireStrategy`) externally, persists an atomic `PersistedExecutionReceipt` on disk, and posts `RecordExecutionReceiptInput` via `RecordExecutionReceipt` (`ExecutionReceiptIsVerified` guard) |

### Contract 1 — `monday-foundry-seam/v1`

- Matches `verifyManifestIndex`, `buildManifestIndex`, and `collectDomain` in [solution-v2/integrations/domain-collectors.mjs](../solution-v2/integrations/domain-collectors.mjs), the 37 authoritative read-only types across 7 Business Domains in [solution-v2/resources/domains.mjs](../solution-v2/resources/domains.mjs), and `ManifestIndex` / `DomainManifest` in `proerror77/monday` (`rust_hft/tools/foundry-seam/src/seam_schema.rs`).
- Accepts optional `mondayCommit` (emitted by `monday-export-manifests --monday-commit`) and `includedRuns` (emitted by `consolidate_seam.py`) in `manifest-index.json`.
- Enforces fail-closed SHA-256 verification of every listed domain manifest (`manifest-index.json`), symlink/path confinement, exact `recordCount` and `complete` matching, secret redaction, and single-writer namespace partitioning (pipeline keys must never use `gov:`, `claim:`, `v1:`, `auto-review:`, `auto-risk:`, or `auto-infra:` prefixes).

### Contract 2 — `monday.runtime_bundle.v1` + `SignedDeploymentEnvelope`

- Strictly `snake_case` with `additionalProperties: false`, matching `hft-governance-contracts` (`runtime_bundle.rs`, `lib.rs`) and `hft-foundry-seam` (`bundle_sign.rs`).
- Requires all 14 top-level `RuntimeBundle` fields (`schema_version`, `source_bundle_hash`, `bundle_id`, `candidate_id`, `candidate_content_hash`, `dataset_manifest_id`, `evaluator_version`, `evaluation_protocol_hash`, `evaluator_config_hash`, `evaluation_metrics_hash`, `sealed_evaluation_hash`, `artifact`, `bundle_hash`, `created_at`).
- Models `artifact` as the externally-tagged Rust `RuntimeArtifact` `oneOf` covering all 6 variants (`ProbabilityReversal`, `Formula`, `Onnx`, `CexFourStage`, `FrozenModel`, and `GbdtWick` with all 32 `RuntimeGbdtWickStrategy` fields and `LightGbmEnsembleV1`).
- Models `#/$defs/signed_deployment_envelope` (`{ envelope, key_id, signature_hex }` referencing `bundle_id` and `bundle_hash` rather than embedding the bundle inline) and detached `#/$defs/runtime_bundle_attestation` (`{ schema_version, bundle_id, bundle_hash, key_id, signature_hex }`). Private signing keys never enter Foundry containers or this repository.

### Contract 3 — `monday-execution-receipt/v1`

- Matches `RecordExecutionReceiptInput` and `PersistedExecutionReceipt` in `proerror77/monday` (`rust_hft/tools/foundry-seam/src/executor/types.rs`), `RecordExecutionReceipt` ([solution-v2/ontology/governance.mjs](../solution-v2/ontology/governance.mjs)), `ExecutionReceipt` ([solution-v2/ontology/capabilities/index.mjs](../solution-v2/ontology/capabilities/index.mjs)), and `ExecutionReceiptIsVerified` ([solution-v2/implementation.mjs](../solution-v2/implementation.mjs)).
- Split via top-level `oneOf` into:
  - `#/$defs/recordExecutionReceiptInput` — wire payload posted to `RecordExecutionReceipt` (`receiptId`, `title`, `operationId`, `externalId`, `providerRef`, `status`, `sequence`, `observedAt`, `payloadDigest`, `verifiedSource`, plus optional `artifactRefs`).
  - `#/$defs/persistedExecutionReceipt` — atomic on-disk `monday-execution-receipt/v1` record (`schemaVersion`, `deploymentId`, `revision`, `idempotencyKey`, `isFixture`, `evidence`, `receiptInput`, `confirmationAction`, `submitted`, plus optional `submittedAt` and `lastError`).
- Accepts `monday-executor:` and `monday:` prefixes (as well as bare lifecycle operation names) on `operationId`, and rejects governance-reserved or sandbox prefixes (`governance:`, `foundry:governance`, `colab:`, `gcp:`, `rcpt:gov:`, `rcpt:resume:`, `rcpt:request:`) on trading deployment lifecycle transitions (`Activating -> Active`, `Active -> Suspended`, `Retired`).

---

## 2. Rust Parity Specification (`strategy_b_v2_rust_parity_spec.json`)

- File: [strategy_b_v2_rust_parity_spec.json](strategy_b_v2_rust_parity_spec.json) (verbatim frozen copy)
- Verified SHA-256: `85064ca4eb9854e17fead1ff3be4df60de17e1c6cd55dd002963c6dd0416bc7b`
- Pins the exact 19-feature contract, LightGBM split semantics, 10 Layer-2 golden inference vectors, `cb_moderate` 60m cross-market waterfall circuit breaker, `-800 bps` IOC catastrophic stop, `rolling_q50` anti-drift threshold, and PR1 clarifications for Rust `hft-strategy-gbdt-wick` parity.
- References the 3.8 MB Layer-1 bar/feature/event golden fixture archive (`strategy_b_v2_layer1_golden_fixtures.json.gz`) **by SHA-256 only** (`2c1f4fe6240af9b12e3dffc7360a48a8dc5dd688aba2f14746939eaf00086660`). The compressed binary fixture is intentionally **not** committed into git; obtain it from the pinned research artifact store and verify its SHA-256 before running parity tests.
