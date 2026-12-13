# Research Pipeline (`research-pipeline/`)

Version-controlled, lightweight RSI quant research assembly line integrated with **`MondayV2`** on unified MDN Foundry (`http://127.0.0.1:4780`, `--org monday --ontology MondayV2`).

All scripts here belong strictly to the **latency-insensitive control & research plane**: they govern studies, enforce pre-run directives and holdout boundaries, orchestrate Colab sandbox runs, emit `monday-foundry-seam/v1` manifests, and record cold read-only Paper telemetry backflow. They **never** touch the Rust trading hot path, order signing, or live risk limits (§7.3 airgap).

---

## Layout

| Path | Role |
| --- | --- |
| `configs/*.json` | Pre-registered study specifications (`rsi_r4`–`rsi_r10`), dataset SHA-256 pins, split windows, and Colab specs |
| `lib/*.py` | Dataset loader (SHA-256 + sealed-holdout guard), feature factories, ML models, statistical gates, and `monday-foundry-seam/v1` emitters |
| `pipeline_worker*.py` | Stateless Colab worker entrypoints executed inside sandbox sessions |
| `foundry_env.sh` | Shell helper loading runtime-only credentials from `~/.config/monday/` (`0600`, never printed or committed) |
| `foundry_pre_run_gate.mjs` | Fail-closed Ontology V2 pre-run gate (`Study -> Hypothesis -> Zero-Fit Evidence -> ResearchPlanVersion -> Active LearningDirectives -> ComputeLease`) |
| `run_pipeline.sh` | End-to-end study runner: pre-run gate → SHA-256 pre-registration lock → Colab sandbox execution → artifact download → `monday-foundry-seam/v1` emission |
| `consolidate_seam.py` | Deduplicates and normalizes per-run `seam-manifest/` directories into a single SHA-256-indexed `monday-foundry-seam/v1` bundle (`--base-dir` / `RSI_RESEARCH_ROOT`) |
| `sync_to_unified_foundry.sh` | One-command sync of consolidated manifests (`sync:domains --require-index`), read-only Aliyun Tokyo discovery (`bybit-100usd-paper-tokyo` only), and baseline RSI `LearningDirective` seeding |
| `register_strategy_b_v2_and_directives.mjs` | Idempotent registration of `LD-RSI-R7-01`, `LD-RSI-R8-01`, and `Strategy B v2` (`Strategy -> StrategyProposal -> StrategyVersion -> ValidationProtocol -> StrategyValidation`) |
| `paper_engine/strategy_b_paper_runner.py` | Isolated Paper-only Strategy B v2 runner (`PAPER_ONLY_ZERO_REAL_MONEY`, public WS/REST only, zero private keys) |
| `paper_engine/deploy_paper_tokyo.sh` | Explicit-approval (`DEPLOY_PAPER_APPROVED=1`) Paper deployment helper targeting `bybit-100usd-paper-tokyo` with SHA-256 model verification |
| `paper_engine/check_paper_status.sh` | Read-only status/ledger probe for the isolated Tokyo Paper runner (never prints public IPs) |
| `paper_engine/paper_backflow_to_foundry.mjs` | Cold, read-only async Paper telemetry backflow writing `PortfolioSnapshot` and `Evidence` (with SHA-256 digest) into `MondayV2` |

---

## Workflow

### 1. Ontology V2 Pre-Run Gate (`foundry_pre_run_gate.mjs`)

Before any Colab sandbox VM starts, `foundry_pre_run_gate.mjs` enforces `MondayV2` governance fail-closed:

```bash
# Acquire study plan approval & ComputeLease (requires ~/.config/monday/*.token)
node research-pipeline/foundry_pre_run_gate.mjs acquire \
  research-pipeline/configs/rsi_r10_beta_neutral_ortho.json \
  research-pipeline/runs/rsi-r10-beta-neutral-ortho-20261208

# Optional plan-only dry check (no ComputeLease)
node research-pipeline/foundry_pre_run_gate.mjs acquire \
  research-pipeline/configs/rsi_r10_beta_neutral_ortho.json \
  research-pipeline/runs/rsi-r10-beta-neutral-ortho-20261208 \
  --plan-only
```

- Queries all active `LearningDirective` records visible to `research-agent` and ensures `PlanAddressesActiveDirectives` is satisfied.
- Records pre-compute zero-fit baseline `Evidence` (`ZeroFitEvidenceExists`).
- Executes four-eyes `ApproveResearchPlan` (`research-agent` proposes, `operator` approves) and tracks `ComputeLease` allocation/release via `ExecutionReceipt`.

### 2. Colab Sandbox Execution (`run_pipeline.sh`)

```bash
./research-pipeline/run_pipeline.sh research-pipeline/configs/rsi_r10_beta_neutral_ortho.json
```

1. Runs `[0/5]` `foundry_pre_run_gate.mjs acquire`.
2. Writes a pre-registration SHA-256 lock (`prereg.txt`) over config, worker, and `lib/*.py`.
3. Allocates the Colab runtime, records `AllocateCompute` receipt, uploads the code bundle and ephemeral GCS access token (deleted immediately after upload).
4. Polls worker completion (`@@STAGE_OK pipeline@@`), downloads results, stops the Colab runtime, and records `ReleaseCompute` receipt on exit.
5. Emits `monday-foundry-seam/v1` manifests into `runs/<study_id>/seam-manifest/`.

### 3. Unified MDN Foundry Sync (`sync_to_unified_foundry.sh`)

```bash
# Optional: point to an external local research root holding runs/*/seam-manifest
export RSI_RESEARCH_ROOT="$HOME/Documents/monday-research/rsi-pipeline"

./research-pipeline/sync_to_unified_foundry.sh --dry-run
./research-pipeline/sync_to_unified_foundry.sh
```

- Loads `0600` credentials at runtime from `~/.config/monday/` via `foundry_env.sh` (zero secrets stored in git).
- Runs `consolidate_seam.py` → `node scripts/sync-domains.mjs --domain Data --domain Research --require-index` → read-only Aliyun discovery (`bybit-100usd-paper-tokyo` only) → `seed-rsi-directives.mjs`.

### 4. Cold Paper Telemetry Backflow (`paper_backflow_to_foundry.mjs`)

```bash
# Dry-run telemetry read without writing to Foundry
node research-pipeline/paper_engine/paper_backflow_to_foundry.mjs --dry-run

# Record canonical SHA-256 PortfolioSnapshot + Evidence into MondayV2
node research-pipeline/paper_engine/paper_backflow_to_foundry.mjs
```

---

## Runtime Environment Variables (Zero Secrets in Repo)

| Variable | Default | Purpose |
| --- | --- | --- |
| `FOUNDRY_URL` | `http://127.0.0.1:4780` | Unified MDN Foundry endpoint |
| `FOUNDRY_ORG` | `monday` | RLS-isolated organization namespace |
| `FOUNDRY_ONTOLOGY` | `MondayV2` | Target Ontology namespace |
| `FOUNDRY_TOKEN_FILE` | `~/.config/monday/foundry-operator.token` | Runtime Bearer JWT file (`0600`) |
| `FOUNDRY_INVENTORY_DATABASE_URL` | loaded from `~/.config/monday/inventory-writer.dsn` | Postgres `inventory_writer` DSN for `sync:domains` |
| `RSI_RESEARCH_ROOT` | `research-pipeline/` | Optional directory containing local `runs/*/seam-manifest` |
| `MONDAY_COLAB_POOL_PREFIX` | `colab:default:consumer:` | ComputePool prefix for `ComputeLease` requests |
| `MONDAY_ALIYUN_SCOPE_REF` | `aliyun:paper:ap-northeast-1` | Allowed Paper resource scope ref recorded in `DeploymentEnvironment` |

---

## Excluded Artifacts (`.gitignore`)

Heavy datasets (`*.npz`, `*.tar.gz`, `*.json.gz`), local run outputs (`runs/`, `consolidated-seam/`, `sealed_*/`, `data_*/`, `l2_audit/`), Python bytecode (`__pycache__/`), and credential files (`*.token`, `*.dsn`) are blocked by [research-pipeline/.gitignore](.gitignore) and must never be committed.

## Read-only MDN Agents compute inventory

Run `node scripts/check-evolve-compute.mjs TEAM_ID SERVER_ID` from the repository root.
The command uses the Agents site reader (`MDN_AGENTS_SITE_READ`) to check team registration, Vault resolution and MCP health.
The connection must pin organization `monday` and ontology `MondayV2` and allow only the endpoint, training run and model artifact list tools.
The direct Foundry research client reads endpoint and lease inventory using `FOUNDRY_RESEARCH_TOKEN_FILE` and `FOUNDRY_URL`.

Set `MONDAY_TRAINING_ENDPOINT_ID`, `MONDAY_DEVELOPMENT_ENDPOINT_ID` and `MONDAY_RESEARCH_INFERENCE_ENDPOINT_ID` to distinct research targets.
Use `MONDAY_STUDY_ID` and `MONDAY_LEASE_ID` to select the authorized study lease.
Exit 2 reports missing selections or incompatible resources. Exit 1 indicates a connection or inventory error.
Exit 0 confirms the inventory checks only. The research controller still requires independent approval and scientific admission before dispatch.
