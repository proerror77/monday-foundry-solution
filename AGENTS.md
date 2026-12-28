# Monday Foundry Solution

Monday's **`MondayV3`** Ontology definitions (`solution-v3/`), installed on unified MDN Foundry.
Legacy V1 (`Monday`) and V2 (`MondayV2`) ontologies are retired. One engine only: never copy, fork,
or reimplement storage, permissions, history, automation, process mining, or a workbench here.

## Authority

- Monday (`proerror77/monday`) owns the hot path, risk, signing, holdout enforcement, and execution
  ledger. This repository may describe and govern them; it may not act on them. No Ontology action
  may place or cancel an order, mutate live risk limits, pause or resume trading directly, sign
  bundles, read raw holdout rows, or declare external dispatch `effects`.
- An object type is admitted only when one source of truth, one writer, and one reader can be named.
  Otherwise it stays in the backlog table of `docs/relations.md`.
- A fact is never refused. Only a claim can be refused.

## MondayV3 Rules

- `solution-v3/` is the sole canonical Ontology release (`MondayV3`, 7 domains: `Market`,
  `Opportunity`, `Strategy`, `Trading`, `Risk`, `Research`, `Operations`). Any new object type,
  relation, or process needs the owner's explicit confirmation first.
- The Ontology holds no raw market rows. Facts arrive from authoritative sources or carry immutable
  URIs + SHA-256 digests (`EvidenceBacked`). Never load hand-made market rows as objects.
- Relations must not fan out with time. High-frequency records (`ExecutionTelemetry`, `Order`,
  `Fill`, `FactorVersion`, `FactorFactoryRun`, receipts, snapshots) reference standing entities by
  bounded scalar keys rather than unbounded reverse links.
- Shared workstation clients, redaction guards, seam index verifiers, and unified installer
  primitives live in `lib/` (`lib/foundry-target.mjs`, `lib/redact.mjs`, `lib/seam-index.mjs`,
  `lib/unified-installer.mjs`).

## Working Here

- `solution-v3/` is the source. `solution-v3/package/` is generated deterministically by
  `npm run build` and committed (`npm run build -- --check` must pass).
- `solution-v3/handlers/*.mjs` are bundled into zero-import exact-bytes
  `solution-v3/package/implementation.mjs`. Guards decide; edits apply; the engine re-runs guards
  under the write lock.
- The engine package in `vendor/` is pinned by source commit and SHA-256 bytes (`npm run verify:vendor`).
- This repository is public. Never commit secrets, tokens, IP addresses, or sealed holdout rows.
- `main` is protected. Change it through a pull request with passing `test`, `e2e`, and
  `polymarket-rs` checks.

## Checks

- `npm run verify:vendor && npm run build -- --check` for package integrity.
- `npm test` for `MondayV3` schema, handlers, Apollo packaging, contracts, and research-pipeline tests.
- `npm run test:e2e` for real `@mdn-foundry/engine` + PostgreSQL 17 `MondayV3` end-to-end verification
  (uses an isolated Compose project and cleans up automatically).
- `cargo clippy --all-targets -- -D warnings && cargo test --locked` inside `research-pipeline/polymarket-rs/`
  when modifying Rust Polymarket analytics.
- Every new guard needs a test that fails when the guard is removed.

## Local Environment

- Use `npm run local` (defaults to `solution-v3/package`). It manages only its own Compose project.
- `.local/` holds local test-harness secrets and keys. Never commit it, print it, or mount private keys.
- Run `npm run local -- backup` before any local change that could lose records. Never delete files
  in `~/.monday-foundry/backups/`.
