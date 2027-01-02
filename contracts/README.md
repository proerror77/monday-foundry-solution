# Monday cold contracts

Monday owns execution, signing and live risk checks. MondayV3 records observations and governs mandates on MDN Foundry.
Under §7.3 and ADR-0005, the order path makes no Foundry calls. Raw holdout rows stay outside the Ontology.

| Contract | Producer | Consumer |
| --- | --- | --- |
| 1. [`monday-foundry-seam/v3`](monday-foundry-seam.v3.schema.json) | `monday-export-manifests` | [Manifest verifier](../lib/seam-index.mjs) |
| 2. [`monday.runtime_bundle.v1`](monday-runtime-bundle.v1.schema.json) | Offline bundle signer | `hft-live` |
| 3. [`monday-execution-receipt/v3`](monday-execution-receipt.v3.schema.json) | `monday-executor` | MondayV3 `RecordExecutionReceipt` |
| 4. [Execution quality and ledger V1](monday-cold-execution-telemetry.v1.schema.json) | Cold telemetry and ledger exporters | [MondayV3 projections](../solution-v3/integrations/seam-v3.mjs) |
| 5. [`monday.protected_window_boundary.v1`](monday-protected-window-boundary.v1.schema.json) | Operator or independent evaluator | `ValidationSplit` boundary projections for overlap checks |

## Contract 1 — `monday-foundry-seam/v3`

The Rust exporter writes `manifest-index.json` and one file for each of Market, Opportunity, Research, Strategy, Risk, Trading and Operations.
[The source catalog](../solution-v3/resources/sources.mjs) assigns 24 source types to these domains. For example, `Portfolio` is a source type in Trading.

Use `verifyManifestIndex(dir, { requireIndex: true })` to require all seven domains. The verifier checks each file's raw bytes against its lowercase SHA-256, counts the records and checks the effective completeness flag.
The index requires an RFC 3339 `generatedAt`. Each domain file requires a non-empty `scope` and each record must be an object.
The verifier rejects duplicate JSON keys, unknown or duplicate domains, misplaced sources, unsafe paths and symbolic links. An incomplete file cannot establish that a missing record has disappeared.

The Python research consolidator still writes `monday-foundry-seam/v1` archives. Validate those files with the [historical V1 schema](monday-foundry-seam.v1.schema.json). The V3 verifier rejects them.

## Contract 2 — `monday.runtime_bundle.v1` + `SignedDeploymentEnvelope`

- Strictly `snake_case` with `additionalProperties: false`, matching `hft-governance-contracts` (`runtime_bundle.rs`, `lib.rs`) and `hft-foundry-seam` (`bundle_sign.rs`).
- Requires all 14 top-level `RuntimeBundle` fields (`schema_version`, `source_bundle_hash`, `bundle_id`, `candidate_id`, `candidate_content_hash`, `dataset_manifest_id`, `evaluator_version`, `evaluation_protocol_hash`, `evaluator_config_hash`, `evaluation_metrics_hash`, `sealed_evaluation_hash`, `artifact`, `bundle_hash`, `created_at`), plus optional additive top-level `evm_clmm_pools` (`#/$defs/evmClmmPoolConfig[]`) for Stage 3 (`P2-4`) read-only public-EVM Uniswap v3/v4 CLMM projection (parameterized by EIP-155 `chain_id`, enforcing `univ3` 20-byte pool address vs `univ4` 32-byte `PoolId` pairing via `oneOf`, `hooks == 0x0000...0000` fail-closed static-fee `1..999999`, `token*_decimals` `0..36` for `i128` safety, `invert_pair` for quote-as-`token0` pools such as `USDC/WETH`, bounded `depth_ticks` `1..2000`, and optional `code_hash`; strictly read-only in Phase 1 with zero DEX execution or private keys, verified via patched `alloy-primitives`/`alloy-sol-types` + `reqwest`/`tungstenite` without `alloy/provider|consensus`).
- Models `artifact` as the externally-tagged Rust `RuntimeArtifact` `oneOf` covering all 6 variants (`ProbabilityReversal`, `Formula`, `Onnx`, `CexFourStage`, `FrozenModel`, and `GbdtWick` with all 33 `RuntimeGbdtWickStrategy` fields including `LightGbmEnsembleV1` and optional `micro_toxicity_guard` carrying `MicroTransformer30s2mV1` for `Shadow` / `ActiveBidGuard` passive-entry adverse-selection protection, `proerror77/monday#1560`).
- `#/$defs/runtimeGbdtWickStrategy` enforces exact `(venue, market, precommit_id)` pairing via `oneOf`, matching `RuntimeGbdtWickStrategy::validate` in `proerror77/monday` (`proerror77/monday#1487`, `proerror77/monday#1495` `c794c50f`): accepts both Bybit Linear (`("bybit", "linear", "^bybit-gbdt-wick-precommit:.+")`, VIP0 taker fee `5.5 bps`) and Binance USD-M (`("binance", "usdm", "^binance-gbdt-wick-precommit:.+")`, VIP0 taker fee `5.0 bps`) while rejecting cross-venue mismatches and unsupported venues/markets.
- Models `#/$defs/signed_deployment_envelope` (`{ envelope, key_id, signature_hex }` referencing `bundle_id` and `bundle_hash` rather than embedding the bundle inline) and detached `#/$defs/runtime_bundle_attestation` (`{ schema_version, bundle_id, bundle_hash, key_id, signature_hex }`). Private signing keys never enter Foundry containers or this repository.

## Contract 3 — `monday-execution-receipt/v3`

The [action input](monday-execution-receipt.v3.schema.json#/$defs/recordExecutionReceiptInput) carries two distinct digests.

| Field | Meaning | Use |
| --- | --- | --- |
| `payloadDigest` (required) | SHA-256 of the configuration observed by the host | `MandateTransitionIsValid` compares it with `configDigest` for activation. `RecordMandateActivated` copies it to `observedDigest`. |
| `evidenceDigest` (optional) | SHA-256 of the canonical redacted host execution and readback evidence | `RecordExecutionReceipt` stores it on `ExecutionReceipt` when supplied. |

The [guard](../solution-v3/handlers/guards.mjs) checks the executor prefix and requires 64 lowercase hexadecimal characters for each supplied digest.
Replaying the same receipt makes no change. A replay can supply a missing `evidenceDigest` if every other field matches. The edit rejects conflicting fields and preserves any existing evidence.
The required `EvidenceBacked.evidenceDigest` interface field continues to map to `payloadDigest` for existing lineage queries. Read `ExecutionReceipt.evidenceDigest` directly for the host evidence hash.

The Rust executor stores a [`monday-v3-mandate-receipt/v1` file](monday-execution-receipt.v3.schema.json#/$defs/persistedExecutionReceipt) on the host.
It sorts the redacted evidence object's keys recursively, serializes compact UTF-8 JSON and hashes those bytes.
The file requires `evidenceDigest` for replay. Its nested `receiptInput` can omit that field. Command output stays on the host.
The [V1](monday-execution-receipt.v1.schema.json) and [V2](monday-execution-receipt.v2.schema.json) schemas remain available for historical audits.

## Contract 4 — Cold execution telemetry

The [frozen V1 schema](monday-cold-execution-telemetry.v1.schema.json) defines the Rust wire payloads. The adapter verifies `payload_digest` before projection.
Both Rust producers hash compact UTF-8 JSON without `payload_digest`. The rollup uses Rust struct field order and `serde_json` float formatting. The ledger sorts object keys recursively. Partial and enriched adapter inputs also use sorted keys.
Counts must be integers from 0 through 9,007,199,254,740,991, including the sum of reorg counts.

- `monday.execution_quality_rollup.v1` supplies `meanNetBps` per trade. A portfolio return requires separate capital and net PnL data. Order counts come only from `selectivity_counters.submitted_orders` and `selectivity_counters.filled_orders`. Only `missed_deep_wicks_count` supplies `missedDeepWicksCount`. Missing counts stay absent.
- `monday.account_ledger_projection.v1` requires `hot_path_foundry_calls_forbidden: true` and uses `monday_v2_refs`. The adapter also accepts `ontology_refs` and `monday_v3_refs` with the same keys. All supplied maps must agree. Each map requires venue, account, strategy version and portfolio references. Only the latest receipt and snapshot references are optional.
- Each position retains its exact decimal quantities. The adapter emits a `MarginAccount` only for an explicit `margin_mode` of `self_custody_wallet`, `spot_cash`, `isolated_margin`, `cross_margin` or `portfolio_margin`. Otherwise it returns `marginAccount: null` and retains positions and balances.
- Enriched adapter inputs can supply `balances[]` with `asset_id`, exact decimal string `amount`, and optional `available`, `in_flight_transfer`, `settlement_unit_ref` and `updated_at`. The frozen Rust ledger has no `balances` or `margin_mode` field.

## Schema digests

Run `shasum -a 256 contracts/*.schema.json` from the repository root to check the file bytes.

| File | SHA-256 |
| --- | --- |
| [monday-cold-execution-telemetry.v1.schema.json](monday-cold-execution-telemetry.v1.schema.json) | `cd517b91f8d80dbb8bbb9417cac8d4fca2ac918a5edd0cc5c7263eb2086e7b9f` |
| [monday-execution-receipt.v1.schema.json](monday-execution-receipt.v1.schema.json) | `b847e55bfa6a00fac4e5875e8f6d632fa662d10d8854ee51f407bfa43515cd20` |
| [monday-execution-receipt.v2.schema.json](monday-execution-receipt.v2.schema.json) | `5004e34f9510ea8e698ddd6495b09789783d866e46e8555516115ffc2ad895bc` |
| [monday-execution-receipt.v3.schema.json](monday-execution-receipt.v3.schema.json) | `a926a4b16b5c2673d23b299fbc7c3fd06a5a95ec0e7c19e2392ac891ed2023ea` |
| [monday-foundry-seam.v1.schema.json](monday-foundry-seam.v1.schema.json) | `7e1f843f7464a4455fcd5ce159b67e4f1d6c39dab59e9dc7f857b68b6254967a` |
| [monday-foundry-seam.v3.schema.json](monday-foundry-seam.v3.schema.json) | `c63b0a28b22f227c0733a06038980081a1582b371ef0bf7d7acffab57acd3c4a` |
| [monday-protected-window-boundary.v1.schema.json](monday-protected-window-boundary.v1.schema.json) | `3179e1357717b4a68ebf6abd6bac6c87b8ce52c8bb93b7dcadfe63fbff59e2c0` |
| [monday-runtime-bundle.v1.schema.json](monday-runtime-bundle.v1.schema.json) | `d59dedb044f61bd3f6b11e711d60241d56026132cae8cfde721e70f7ab3c0330` |

## Rust Parity Specification (`strategy_b_v2_rust_parity_spec.json`)

- File: [strategy_b_v2_rust_parity_spec.json](strategy_b_v2_rust_parity_spec.json) (frozen specification with repository-relative paths)
- Verified SHA-256: `878bf3bf004f238676972a8a1cf7bde28ea2bb3ab38aebf59b57e08f047e048c`
- Pins the exact 19-feature contract, LightGBM split semantics, 10 Layer-2 golden inference vectors, `cb_moderate` 60m cross-market waterfall circuit breaker, `-800 bps` IOC catastrophic stop, `rolling_q50` anti-drift threshold, and PR1 clarifications for Rust `hft-strategy-gbdt-wick` parity.
- References the 3.8 MB Layer-1 bar/feature/event golden fixture archive (`strategy_b_v2_layer1_golden_fixtures.json.gz`) **by SHA-256 only** (`2c1f4fe6240af9b12e3dffc7360a48a8dc5dd688aba2f14746939eaf00086660`). The compressed binary fixture is intentionally **not** committed into git; obtain it from the pinned research artifact store and verify its SHA-256 before running parity tests.
