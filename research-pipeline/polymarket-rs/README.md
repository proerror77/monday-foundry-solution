# Polymarket Rust Analytics (`research-pipeline/polymarket-rs`)

Pure zero-panic Rust research analytics workspace for `MondayV3 3.12.0`. This workspace replaces the superseded Python analytics scripts under `research-pipeline/polymarket/` while preserving strict ADR-0005 / §7.3 isolation:

- **Airgap**: Emits `executable: false`, zero raw rows, and zero unredacted EVM addresses or transaction hashes. Never imports execution adapters, broadcasts transactions, or modifies `/Users/proerror/Documents/monday` (`rust_hft` stays free of `parquet`).
- **Pre-read Protected-Window Gate**: `calibrate` requires a verified MondayV3 `ProtectedWindowBoundary` (`monday.protected_window_boundary.v1`) and validates timestamps BEFORE joining market data.
- **Native SII `v2026-12-24.1` Schema Support**: Resolves `SII-SCHEMA-01..05` directly on ZSTD/Snappy Parquet tables (`address`, `nonusdc_side`, `direction`, `token_amount <= 0` dust drop counter, single-quoted `outcome_prices`, `uint64` timestamps, `0`/`false` -> `DN_NO`).
- **OhMyRust Strict Floor**: Zero production `.unwrap()`, `.expect()`, `panic!`, `todo!`, or `unsafe`; `max-fn-params-bools = 0`; `ohmyrust audit --strict` passes with `100/100` (`0` violations).

## Workspace Layout

- `crates/pm-core`: Pure-Rust, zero-C-dependency library (`serde`, `serde_json`, `sha2`, `chrono`, `thiserror`) containing `canonical`, `types`, `calibration`, `metrics`, `wallet`, and `maker`.
- `crates/pm-cli`: `pm-research` CLI binary adding `clap`, `csv`, and columnar Arrow/Parquet (`ZSTD` + `SNAPPY`) I/O.

## Build, Test, and Audit

Use `blaze` for sub-second inner-loop checks on pure-Rust `pm-core`:

```bash
cd research-pipeline/polymarket-rs
blaze check -p pm-core
blaze build -p pm-core
```

Note on `blaze 0.20261027.0` limits: `blaze test -p pm-core` hits an upstream `libtest` (`test::test_main_inner`) writable-static error, and `pm-cli` links `zstd-sys` (C build script) to decompress real SII ZSTD Parquet files. Use `cargo` for full tests, Clippy, and release CLI builds:

```bash
cd research-pipeline/polymarket-rs
ohmyrust audit --strict --cwd . --json
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo build --release -p pm-cli
```

## CLI Commands (`pm-research`)

```bash
# 1. Page & Clemen FLB calibration + NegRisk simplex coherence (mandatory boundary)
target/release/pm-research calibrate \
  --markets /path/to/markets.parquet \
  --quant /path/to/quant.parquet \
  --boundary-json /path/to/boundary.json \
  --as-of 2026-08-30T23:59:59Z \
  --fee-rate 0.05 \
  --risk-free-rate 0.045

# 2. SII on-chain wallet cohort / single-wallet reverse-engineering
target/release/pm-research wallet-audit \
  --fills /path/to/users.parquet \
  --markets /path/to/markets.parquet \
  --boundary-json /path/to/boundary.json \
  --pit-cutoff-utc 2026-08-31T00:00:00Z

# 3. Zero-fee Maker fill & adverse-selection calibration
target/release/pm-research maker-calibrate \
  --quotes /path/to/quotes.json \
  --mandate-id gov:mandate:pm-maker-paper-01

# 4. Prediction-market strategy evaluation metrics (MondayV3 EvaluationReport)
target/release/pm-research eval-metrics \
  --predictions /path/to/predictions.json \
  --trades /path/to/trades.json \
  --neg-risk-events /path/to/events.json
```
