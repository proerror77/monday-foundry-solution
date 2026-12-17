# Research Pipeline (`research-pipeline/`)

Version-controlled, lightweight RSI quant research assembly line integrated with **`MondayV2`** on unified MDN Foundry (`http://127.0.0.1:4780`, `--org monday --ontology MondayV2`).

All scripts here belong strictly to the **latency-insensitive control & research plane**: they govern studies, enforce pre-run directives and holdout boundaries, orchestrate Colab sandbox runs, emit `monday-foundry-seam/v1` manifests, and record cold read-only Paper telemetry backflow. They **never** touch the Rust trading hot path, order signing, or live risk limits (§7.3 airgap).

---

## Layout

| Path | Role |
| --- | --- |
| `configs/*.json` | Pre-registered study specifications (`rsi_r8`, `rsi_r10`), dataset SHA-256 pins, split windows, and Colab specs |
| `lib/*.py` | Dataset loader (SHA-256 + sealed-holdout guard), feature factories, pure-NumPy folded ResNet/R30 DL inference (`numpy_resnet_infer.py`, `numpy_r30_dl_infer.py`), statistical gates, and `monday-foundry-seam/v1` emitters |
| `colab_gpu_aip_adapter.py` | Lightweight Foundry `ComputeEndpoint` (`async_callback`) dispatcher offloading training and inner-dev jobs to Google Colab GPU |
| `pipeline_worker_r25_foundry.py` | Canonical Foundry-invoked Colab GPU worker (`workerMode="monday_deep_wick_v1"`) training 3-seed LightGBM + 3-seed 1D ResNet and exporting pure-NumPy shadow bundles |
| `pipeline_worker_r26_foundry.py` | Canonical Foundry-invoked Colab GPU worker (`workerMode="monday_deep_wick_r26_cql_v1"`) training 3-seed PyTorch Offline RL (CQL) post-fill dynamic exit + volatility-adaptive depth + per-symbol cooldown |
| `pipeline_worker_r27_micro_dl_foundry.py` | Non-rigid Pure DL/ML 5-second multi-exchange microstructure alpha worker (`workerMode="monday_micro_dl_v1"`) training DeepLOB-TCN, MicroTransformer, and multi-scale LightGBM on Bybit L1+Taker+OI+Liq & Binance lead streams |
| `pipeline_worker_r28_xs_dl_foundry.py` | Non-rigid 4h-24h Cross-Sectional Pure ML/DL Long-Short portfolio worker (`workerMode="monday_xs_dl_4h_v1"`) training Ridge, 3-Seed LightGBM, Temporal-TCN, and Cross-Asset Transformer over 183d Bybit 1h OHLCV+OI+Funding+Premium |
| `pipeline_worker_r29_micro_mm_foundry.py` | Non-rigid Pure DL `MicroTransformer` 30s+2m Passive Quote-Skew & Adverse-Selection Market-Making worker (`workerMode="monday_micro_mm_v1"`) evaluated across MM rebate, zero-fee, VIP3, and VIP0 Maker fee tiers |
| `pipeline_worker_r30_ofp_cascade_foundry.py` | Event-driven Order-Flow Persistence × Binance L2 `depth20` Depletion × Sign-Verified Forced Liquidation directional ML/DL worker (`workerMode="monday_ofp_l2_cascade_v1"`) comparing Zero-Fit Continuation, Zero-Fit Exhaustion Fade, Ridge, 3-Seed LightGBM, 3-Seed Causal TCN, and 3-Seed MicroTransformer on `monday.micro_ofp_l2_5s.v1` |
| `materialize_r30_ofp_l2_panel.py` / `zero_fit_r30_ofp_audit.py` | Strictly causal L2 `depth20` + tick-level run-length + sign-verified liquidation panel materializer (`monday.micro_ofp_l2_5s.v1`) and Phase 1A/1B zero-fit structural audits (`< 2026-12-08` only) |
| `eval_worker_r25_foundry.py` | Canonical Foundry-invoked frozen-model `inner_development` Colab evaluator (`workerMode="monday_deep_wick_eval_v1"`, strictly `< 2026-12-08T00:00:00Z`, zero refitting) |
| `pipeline_worker.py` / `pipeline_worker_r8.py` / `pipeline_worker_r10.py` | Frozen admission, R8 template, and R10 diagnostic Colab worker entrypoints retained for contract tests |
| `foundry_env.sh` | Shell helper loading runtime-only credentials from `~/.config/monday/` (`0600`, never printed or committed) |
| `foundry_pre_run_gate.mjs` | Fail-closed Ontology V2 pre-run gate (`Study -> Hypothesis -> Zero-Fit Evidence -> ResearchPlanVersion -> Active LearningDirectives -> ComputeLease`) |
| `run_pipeline.sh` | End-to-end study runner: pre-run gate → SHA-256 pre-registration lock → Colab sandbox execution → artifact download → `monday-foundry-seam/v1` emission |
| `consolidate_seam.py` | Deduplicates and normalizes per-run `seam-manifest/` directories into a single SHA-256-indexed `monday-foundry-seam/v1` bundle (`--base-dir` / `RSI_RESEARCH_ROOT`) |
| `register_strategy_b_v2_and_directives.mjs` | Idempotent registration of `LD-RSI-R7-01`, `LD-RSI-R8-01`, and `Strategy B v2` (`Strategy -> StrategyProposal -> StrategyVersion -> ValidationProtocol -> StrategyValidation`) |
| `paper_engine/l2_shadow_runner.py` | Canonical 5-book pure-NumPy L2 `orderbook.200` + Taker Flow CVD + `tickers` shadow engine (zero real money, zero PyTorch runtime; host deployment runbooks live outside this public repo per `AGENTS.md`) |
| `paper_engine/r30_ofp_l2_shadow_runner.py` | Live read-only dual-venue (Bybit V5 + Binance Futures `depth20`/`aggTrade`/`forceOrder`) 5-book pure-NumPy RSI-R30 v3 equivariant DL shadow engine (zero real money, zero private keys, 250ms latency-aware trade-through) |
| `paper_engine/deploy_r30_shadow_tokyo.sh` / `check_r30_shadow_status.sh` | Explicit-approval (`DEPLOY_R30_SHADOW_APPROVED=1`) shadow-only deployment helper and read-only status probe targeting `bybit-100usd-paper-tokyo` with SHA-256 Pure-NumPy bundle verification |
| `paper_engine/tokyo_r30_shadow_to_v3.mjs` | Cloud-native Aliyun Tokyo -> GCP `MondayV3` read-only R30 v3 5-book shadow projector (forced-command SSH, SHA-256/freshness fail-closed, `submit_stream_batch` + `RelateV3DomainRecords`) |
| `paper_engine/emit_tokyo_shadow_domain_manifests.mjs` | Read-only Paper + R25 L2 Shadow collector emitting `Strategy` and `Trading` `monday-foundry-seam/v1` manifests for `npm run sync:domains` |
| `paper_engine/strategy_b_paper_runner.py` | Isolated Paper-only Strategy B v2 runner (`PAPER_ONLY_ZERO_REAL_MONEY`, public WS/REST only, zero private keys) |
| `paper_engine/deploy_paper_tokyo.sh` | Explicit-approval (`DEPLOY_PAPER_APPROVED=1`) Paper deployment helper targeting `bybit-100usd-paper-tokyo` with SHA-256 model verification |
| `paper_engine/check_paper_status.sh` | Read-only status/ledger probe for the isolated Tokyo Paper runner (never prints public IPs) |
| `paper_engine/paper_backflow_to_foundry.mjs` | Cold, read-only async Paper telemetry backflow writing `PortfolioSnapshot` and `Evidence` (with SHA-256 digest) into `MondayV2` |

---

## Workflow

Use `node research-pipeline/research.mjs` for both adapters. Keep one controller per attempt.
Foundry owns approvals and immutable model versions. Only MDN Agents submits a native compute invocation.
A direct Colab run keeps its compute lease and provider receipts. It has no native invocation ID.

### 1. Ontology V2 Pre-Run Gate (`foundry_pre_run_gate.mjs`)

Use a new study config that identifies the existing `DatasetVersion` and computed zero-fit `Evidence` in MondayV2. Set `governance.dataset_version_id` and `governance.zero_fit_evidence_id`. When revising a plan, set `governance.plan_version` to the next positive integer and move the Study back to Planning through its lifecycle. List addressed directives in `universe.directive_refs` and explain how the plan addresses them in `directive_compliance_rationale`.

The zero-fit Evidence must link to this Study and to an unmarked `BacktestReport` for the same dataset version. Use kind `zero_fit_pre_compute_baseline` and report method `zero_fit`. The evidence digest must match the actual baseline output file. The dataset version hash must match the dataset SHA-256 in the config. The compute Budget and Pool must already exist.

1. From the research role, run `node research-pipeline/research.mjs propose <config.json>`. It submits a plan that pins the config, worker and Python libraries and returns the plan ID and digest.
2. An independent operator reviews the inputs and invokes `ApproveResearchPlan` in MondayV2 for the returned Study and plan.
3. From the research role, run `node research-pipeline/research.mjs request <config.json> <zero-fit-artifact>`. It reads the approval and baseline back and returns the requested lease ID.
4. An independent operator reviews that lease and invokes `AuthorizeComputeLease` in MondayV2.

### 2. Select the approved adapter

#### Direct Colab

Declare model outputs under `governance.outputs` before proposal. Keep the dataset and zero-fit identifiers in `governance`.
The [R8 template](configs/rsi_r8_hardened_wick.json) shows the existing LightGBM bundle and its manifest.
For a different approved worker, list every model file and each auxiliary file under `extracted/out`.
Use a fresh model version for each new training attempt. The following example assumes a worker that emits these files.

```json
{
  "report": "results.json",
  "auxiliary": ["policy.json"],
  "models": [
    { "family": "ML", "modelName": "baseline", "modelVersion": "1.0", "path": "baseline.bin" },
    { "family": "DL", "modelName": "encoder", "modelVersion": "2.0", "path": "encoder.pt" },
    { "family": "RL", "modelName": "policy", "modelVersion": "3.0", "path": "policy.pt" }
  ]
}
```

A report must identify the study and input dataset digest. An optional model `digestField` names its SHA-256 field in that report.
Report-only workers R4, R5, R9 and R10 have fixed diagnostic outputs and create no model.
`validate` checks output declarations locally. Plan approval and the compute grant remain mandatory.

```bash
node research-pipeline/research.mjs validate <config.json>
node research-pipeline/research.mjs colab <config.json> <zero-fit-artifact> <authorized-lease-id>
```

The runner uses research and infrastructure credentials. It checks the approved plan and lease, and checks current active unmarked directives again at launch. It reserves the lease before calling Colab and uploads the same config and worker bytes that passed admission. The attempt directory contains the input hashes, lease ID, plan digest and addressed directive IDs. The runner records allocation and release through `ExecutionReceipt` and emits `monday-foundry-seam/v1` manifests into `runs/<study_id>/admission.*/seam-manifest/`.

The release receipt binds the report, manifest, model bytes, auxiliary files and approved inputs.
For models, supply `FOUNDRY_REGISTRY_WRITER_TOKEN_FILE` only to an authorized publishing process.
The native Registry requires definition-edit authority. The controller never selects an operator token by default.
Without the writer, model publication exits with code 3 after release. Resume with the same directory and grant.
The writer records a TrainingRun and ModelArtifact for each approved version. A separate reader checks both records and local bytes.

```bash
node research-pipeline/research.mjs publish <attempt-dir>
node research-pipeline/research.mjs readback <attempt-dir>
```

A repeated publication resumes only the same provenance. Resolve ambiguous or conflicting records before retrying.
Artifacts use local file URIs on the retained research host. Keep the attempt at that path.
Registration confers no promotion, endpoint binding, deployment or trading permission.

#### Managed training

Use an independently approved attempt with the approved training policy and allocated lease.
Keep verification probes outside the research attempt tree. Store research attempts under `runs/<study_id>/admission.*/`.

```bash
node research-pipeline/research.mjs training check <attempt-dir>
node research-pipeline/research.mjs training serve <attempt-dir> <port>
# After MDN Agents finishes and registers the model
node research-pipeline/research.mjs readback <attempt-dir> <artifact-id>
```

Both adapters produce `registry-readback.json` after checking native records. Development scoring consumes the existing model.
Consolidation verifies each receipt against Foundry again before projecting Research rows.
Keep the research reader available during synchronization. Historical exports retain their original evidence.

### R10 diagnostic evidence

R10 keeps the result, report and Research manifest in its own `runs/<study_id>/admission.*/` directory. The `Experiment` points to the approved plan version. Each `ExperimentRun` uses a distinct compute lease identity and links to its execution receipt. Its `ResearchArtifact` points to the original result bytes and digest.

The report counts fitted model variants, executed strategy arms, and scored arm/partition/cost cells separately. Both scored partitions are historical diagnostics. The Research source keeps the report under the `FOLD_VALIDATION` marking. `consolidate_seam.py` checks the manifest and result digests and retains each attempt. A successful export records only the completed run's observed comparisons.

### 3. Unified MDN Foundry Domain Sync & L2 Shadow Telemetry

Domain ingestion, infrastructure discovery, and shadow health checks run through native `MondayV2` `PipelineSyncSchedule`s and `npm run sync:domains` (replacing the retired `sync_to_unified_foundry.sh` wrapper).

```bash
# Emit read-only Strategy + Trading manifests from Tokyo Paper & R25 5-Book L2 Shadow
node research-pipeline/paper_engine/emit_tokyo_shadow_domain_manifests.mjs

# Sync into MondayV2 with strict SHA-256 manifest verification
source research-pipeline/foundry_env.sh operator
npm run sync:domains -- --domain Strategy --domain Trading --manifest-dir "${MONDAY_SHADOW_SEAM_DIR:-$HOME/Documents/monday-research/rsi-pipeline/shadow-seam}" --require-index
```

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
| `FOUNDRY_RESEARCH_TOKEN_FILE` | `~/.config/monday/foundry-research.token` | Research principal token file (`0600`) for plan and lease requests |
| `FOUNDRY_INFRA_TOKEN_FILE` | `~/.config/monday/foundry-infrastructure.token` | Infrastructure principal token file (`0600`) for reservation and lease lifecycle |
| `FOUNDRY_TOKEN_FILE` | `~/.config/monday/foundry-operator.token` | Operator token file for other administrative workflows |
| `FOUNDRY_INVENTORY_DATABASE_URL` | loaded from `~/.config/monday/inventory-writer.dsn` | Postgres `inventory_writer` DSN for `sync:domains` |
| `RSI_RESEARCH_ROOT` | `research-pipeline/` | Optional directory containing local `runs/*/seam-manifest` |
| `MONDAY_COLAB_POOL_PREFIX` | `colab:default:consumer:` | ComputePool prefix for `ComputeLease` requests |
| `MONDAY_ALIYUN_SCOPE_REF` | `aliyun:paper:ap-northeast-1` | Allowed Paper resource scope ref recorded in `DeploymentEnvironment` |

---

## Excluded Artifacts (`.gitignore`)

Heavy datasets (`*.npz`, `*.tar.gz`, `*.json.gz`), local run outputs (`runs/`, `consolidated-seam/`, `sealed_*/`, `data_*/`, `l2_audit/`), Python bytecode (`__pycache__/`), and credential files (`*.token`, `*.dsn`) are blocked by [research-pipeline/.gitignore](.gitignore) and must never be committed.

## Evaluate the research workflow

Run `node research-pipeline/research.mjs workflow evidence ZERO_FIT.json` with the research reader.
Use the original diagnostic bytes. The command checks the Foundry evidence chain and returns a compact AIP Evals input.
It cannot grant approval, request compute, change an agent version or register a model.
Compare workflow revisions using the [process protocol](../docs/v2/aip-evolve-research.md).
Keep the native Eval run IDs and version readback separate from training receipts.

## Isolated training and development endpoints

`evolve_endpoint.py` handles one Foundry invocation for an ordered training recipe, or one development evaluation.
Use synchronous execution locally or `async_callback` on an existing Colab lease.
Direct training omits `evolveJobId` and `roundNumber`. Native `compute_ml` uses both for candidate correlation.
The native evaluation baseline has a job ID and no round number.
Use separate endpoint versions for the revised async contract (`1.1.0-gcp-colab`).
Verify both schemas and probe the registered workers before changing controller targets.
An endpoint that requires a job ID cannot serve direct attempts.

| Ordered trainingStages | Derived artifact kind |
| --- | --- |
| `["supervised_return"]` | `supervised_return_v1` |
| `["offline_dqn"]` | `offline_dqn_v1` |
| `["supervised_return","offline_dqn"]` | `dlrl_dqn_v1` |

The worker rejects missing, duplicate, unknown or incompatible stages. Demonstration learning requires expert actions absent from these views.

- Set `trainingStages` in the plan and admission policy. Use exactly one hyperparameter, `learningRate`, from 0.001 through 0.03.
- The worker fits the input and return scales on training data. The optional supervised stage trains two tanh hidden layers to predict the forward return.
- Fitted Q-learning uses a frozen target network within each round. The discount factor is 0.9.
  For each action, the simulated reward is the signed forward return less 15 basis points for a nonflat action. Flat earns zero.
  All actions see the same next market observation. This assumes no market impact or inventory carried between decisions.
- Use equal holding periods in both views. For an eight-hour study, set `realizedMs - decisionMs` to 28,800,000.
  Only adjacent observations with `realizedMs` equal to the next `decisionMs` permit bootstrapping.
  Gaps and the last observation terminate episodes. The DQN stage requires at least one transition.
- Each signal must be available at decision time. Each realized return must end inside its view.
  The scorer accepts the Agents operation `evaluate_holdout` only for the `inner_development` split.
  Set `roundTripBps` to 15. The primary score averages net basis points across all opportunities, including flat decisions.

Run `node --test tests/evolve-endpoints.test.mjs` to exercise both loopback servers on generated inputs.
The tests verify Bellman targets, model bytes, baseline and challenger scores, and retry behavior.

### Submit an async training plan for review

Run `node research-pipeline/research.mjs training propose PLAN.json` with the research principal.
Keep the frozen plan and both private views outside version control.
Place `train/view.json` and `inner_development/view.json` beside the plan.
Use the view fields described below. Each file must match its registered `DatasetVersion` byte for byte.

| Local plan fields | Required values |
| --- | --- |
| `studyId`, `hypothesisId`, `planVersionId`, `budgetRef` | Stable Ontology keys and an existing Budget |
| `trainingStages` | Ordered stage names. Submit a new plan version to change the recipe. |
| `title`, `problem`, `hypothesis`, `version`, `feature`, `methods`, `dependencies`, `validationProtocol` | Nonempty strings. Include the comparison, costs and stopping rule in the protocol. |
| `addressedDirectiveRefs`, `directiveComplianceRationale` | All active unmarked directive IDs exactly once and a written rationale |
| `train`, `inner_development` | Each contains `datasetVersionId`, `snapshotDigest` (SHA-256), `startMs` and exclusive `endMs`. Use distinct registered snapshots with exact coverage. |
| `purgeMs`, `sealedFromMs` | Leave at least the declared purge (minimum 24 hours) between views. End development at or before the sealed boundary. All clocks use Unix milliseconds. |

Each registered view must provide JSON lineage with `split`, `feature`, `sealedFromMs`, `parent` and `parentHash`.
The parent DatasetVersion must match the hash and cover both intervals.
The command verifies both views with the training worker and records the plan file SHA-256 in its dependencies.
The async code digest binds the worker and Colab transport separately from that file.
The command uses the same Study, Hypothesis, planning and submission actions as the direct adapter.
It reads back the proposal and stops before approval, lease requests and execution.
After a lost response, reconcile by running the same command with unchanged files and IDs.
A changed binding blocks further writes. Keep the returned digests for independent review.
To revise the protocol, use a new plan ID and version after the Study returns to Planning.

### Compute a train-only training baseline

Run `node research-pipeline/research.mjs training zero-fit PLAN.json` with the research reader.
The Study and immutable plan must be awaiting review or independently approved and executing.
The command checks both registered snapshot references and reads only the local training view.
It emits canonical JSON without a trailing newline. Keep the exact bytes for SHA-256 verification.
It performs no registration, model fitting, approval, allocation or dispatch.

The `sign_signal_v1` rule goes long for positive signals, short for negative signals and flat for zero.
The signed forward return already includes funding. Charge only nonflat actions.
Use the worker's 15 bps round trip and replay the same actions at 25 bps.
Means include flat rows. Nonloss frequency uses executed actions only and counts break-even outcomes.
Maximum additive drawdown uses cumulative net basis points from an initial zero.
A negative result is valid evidence. This diagnostic cannot establish independent performance or grant compute.

When recording the result, use the training DatasetVersion and an unmarked `zero_fit` BacktestReport.
Link the Study's `zero_fit_pre_compute_baseline` Evidence to that report and the exact file digest.

### Controller boundary

The controller must independently validate approval, reserve a scientific attempt, and verify the data view before starting a process.
It supplies a private directory per attempt and a separate `MONDAY_ENDPOINT_TOKEN` of at least 32 characters per endpoint.
Start the managed adapter with `node research-pipeline/evolve_registry.mjs serve DIRECTORY PORT`.
The isolated synchronous HTTP tests use an ephemeral port and explicit `--fixture` mode. Async tests use a managed loopback server and an offline CLI.
Use a separate sandbox and read scope for each role. Mount the controller inputs read-only and allow output creation only in this attempt.
The controller owns revocation, shutdown, cost reconciliation and publication. A local file alone cannot authorize a real study.

- `admission.json` pins the study, plan, lease, attempt, release, endpoint RID, idempotency key, Unix expiry in seconds, exact expected Agents input, operation, snapshot digest, feature, window and sealed boundary. Costs must come from the approved fixed-price schedule.
- `view.json` contains a split, a feature name and ordered rows with `availableMs`, `decisionMs`, `realizedMs`, `signal` and `forwardBps`. Give the trainer only the train view.
- Training writes the model under its SHA-256. The controller must map `artifactPrefix` to the same content-addressed store. Scoring reads only the admitted `model.json` and development view.
- `receipt.json` binds the invocation to the attempt and its result. Recover an interrupted claim through the controller before any further dispatch. Keep the original directory for retries.

The HTTP adapter works with isolated fixtures. Live registration requires an approved controller, scoped credentials and a compatible research compute target.


### Registry controller

The controller uses the direct MondayV2 research client with `FOUNDRY_RESEARCH_TOKEN_FILE` and `FOUNDRY_URL`.
MDN Agents owns submission. The controller reads the Registry before starting a worker, before claiming an invocation and before publishing its result.
Each managed check requires an executing Study, an independently approved plan with the code digest, a pinned DatasetVersion and an allocated lease.
The lease's requestId must equal the Foundry canonical digest of the entire admission document for this single attempt.
The document must include `datasetVersionId`, `endpointName`, `endpointId`, `endpointRid` and `endpointConfigDigest`.
Prepare these identities before requesting independent lease authorization. Use distinct authenticated training and development endpoints without model or Function bindings.
For synchronous execution, omit `executionMode` or set it to `sync`. The plan pins the SHA-256 of `evolve_endpoint.py`.

- `node research-pipeline/evolve_registry.mjs check DIRECTORY` checks the registry bindings without starting a worker.
- `node research-pipeline/evolve_registry.mjs readback DIRECTORY ARTIFACT_ID` verifies the persisted invocation, receipt, registered model and local bytes after Agents finishes registration. A released lease can still support historical readback.
- `node research-pipeline/evolve_registry.mjs scoring INVOCATION_ID ARTIFACT_ID` inspects a bound inference result. It reports the served digest check and training invocation link independently.

A check cannot issue a scientific grant or allocate compute. The external supervisor must enforce the scientific budget, provision the protected view, and stop or isolate revoked workers.
A denied claim or interrupted publication requires reconciliation against the original invocation. Keep its attempt directory.

The controller targets the unified Foundry ML Registry.
Use a target exposing both `get_model_artifact` and `get_training_run` for provenance. Missing services block verification.
Verify the target with the scoring command against a known registered inference invocation before admitting work.

### Managed asynchronous execution

Use the same `check`, `serve` and `readback` commands. The controller never registers or rebinds endpoints.
For the two research roles, select `gpu_compute` endpoints with `async_callback` and the exact role-specific schemas.
Keep inference synchronous. The [research design](../docs/v2/aip-evolve-research.md) describes inventory and acceptance.

1. Set `executionMode` to `async_callback`, `backend` to `colab`, and `gpu` to `T4` in the admission.
   Pin the matching Colab `poolRef` ending in `:T4` and integer `timeoutSeconds` from 120 through 3600.
   Leave over 90 seconds before expiry at dispatch. The transport reserves the final minute for cleanup.
2. Set `workerDigest` and `transportDigest` to the SHA-256 of `evolve_endpoint.py` and `evolve_colab.py`, respectively.
   Approve the Foundry canonical `digest({ workerDigest, transportDigest })` as the plan's `codeDigest`.
   The existing lease request binds the full admission. Keep the same scientific reservation throughout.
3. The lease owner supplies the allocated session and its private `DIRECTORY/colab.json` CLI config.
   The controller verifies the allocation receipt, session, provider, plan and pool. It passes only that session to the transport.
   The worker uses ADC to upload, execute and download. The lease owner handles release and reconciliation even on failure.
4. Give the controller a separate `FOUNDRY_CALLBACK_TOKEN_FILE` for `complete_compute_invocation` on the same target.
   The pinned service requires `edit_definition`. Keep this credential outside the worker and the Agents inventory reader.
5. A queued HTTP response only acknowledges the attempt. The controller verifies the queued invocation before provider work.
   It checks the grant again, submits the terminal callback and reads the same invocation with the research client.
   A missing terminal result or a changed identity requires reconciliation. Never repeat the computation to repair a missing callback.
   Retain `colab/session.json`, the attempt receipt and the registered artifact for independent readback.

The DL and offline DQN worker uses Python math on the selected runtime. A T4 runtime check alone does not establish GPU acceleration.

## Read-only MDN Agents compute inventory

Run `node research-pipeline/research.mjs inventory TEAM_ID READER_SERVER_ID` from the repository root.
The standalone `scripts/check-evolve-compute.mjs` command uses the same inventory function.
The command uses the Agents site reader (`MDN_AGENTS_SITE_READ`) to check team registration, Vault resolution and MCP health.
The reader allows only the endpoint, training run and model artifact list tools.
The direct Foundry research client reads endpoint and lease inventory using `FOUNDRY_RESEARCH_TOKEN_FILE` and `FOUNDRY_URL`.

Optionally set `MONDAY_EVOLVE_SERVER_ID` to check the team's separate execution connection.
Both connections must pin organization `monday` and ontology `MondayV2` on the same Foundry target.
The execution connection allows the 11 native `compute_ml` loop tools and optionally `ontology_probe_compute_endpoint`.
Extra tools, including model binding and release tools, fail the check.
The report shows `executionConnection` as `verified` after this check or `not_checked` when omitted.
Inventory never invokes the execution tools.

Set `MONDAY_TRAINING_ENDPOINT_ID`, `MONDAY_DEVELOPMENT_ENDPOINT_ID` and `MONDAY_RESEARCH_INFERENCE_ENDPOINT_ID` to distinct research targets.
Use `MONDAY_STUDY_ID` and `MONDAY_LEASE_ID` to select the authorized study lease.
Exit 2 reports missing selections or incompatible resources. Exit 1 indicates a connection or inventory error.
Exit 0 confirms the inventory checks only. The research controller still requires independent approval and scientific admission before dispatch.

## Verify a completed Evolve round

`readback` checks one attempt. Use `round` to verify the challenger's training and inner development attempts together.

```bash
node research-pipeline/research.mjs round TEAM_ID SERVER_ID JOB_ID ROUND_NUMBER TRAIN_DIR DEVELOPMENT_DIR
```

Use the job's execution MCP server ID for `SERVER_ID` and a positive round number.
Supply the original attempt directories in training and evaluation order.
The command checks the execution connection and reads the job through `GET /api/evolve/jobs/{id}`.
It compares the completed round with both receipts, Foundry records and local model bytes.
Success prints a JSON summary of the verified identities and artifact digest. The command writes no receipts and starts no work.

## Reusable research inference

Use one unbound Foundry `ml_model` endpoint for compatible model versions.
Foundry owns endpoint identity, authorization, training records, model versions and invocation history.
The loopback worker accepts a digest-selected research model. It cannot bind a strategy or release a candidate.

1. Provision a dedicated `monday-research-inference-v1` credential through the Foundry source secret provider.
   Put the matching bearer value in the owner-only file named by `MONDAY_INFERENCE_TOKEN_FILE`.
2. Set `MONDAY_INFERENCE_PORT` and pin `MONDAY_ONTOLOGY_RELEASE` to the current MondayV2 release digest.
   Use the normal Foundry research reader. Only registration needs `FOUNDRY_REGISTRY_WRITER_TOKEN_FILE`.
3. Run `node research-pipeline/research.mjs inference register`. Pin the returned ID and RID in
   `MONDAY_RESEARCH_INFERENCE_ENDPOINT_ID` and `MONDAY_INFERENCE_ENDPOINT_RID`.
4. Set `MONDAY_INFERENCE_MODEL_DIR` to the canonical path of an owner-only directory.
   Stage approved, regular model files there under their lowercase SHA-256 names, without extensions or links.
   The adapter reads validated recipe-specific JSON weights and calls the same Python prediction function as the development scorer.
   It never executes model code or fetches an artifact URI.
5. Run `node research-pipeline/research.mjs inference serve`. Use `node research-pipeline/research.mjs inference probe` to check connectivity.
   The read-only probe checks reachability and the serving release. It writes no Registry records and performs no prediction.
   When Foundry omits the health body, the probe needs `MONDAY_INFERENCE_TOKEN_FILE` to authenticate directly to the registered loopback endpoint.
   A visible response missing the pin or reporting another release fails the probe.

The authenticated `GET /health` checks the active MondayV2 release under `org:monday` and returns the pinned `ontologyRelease`.
A mismatch or unavailable release returns HTTP 503. The worker checks the same pin before reading the model and before returning a prediction.
After a release change, verify the new digest and existing endpoint identity. Update `MONDAY_ONTOLOGY_RELEASE` for the worker and probe.
Restart the worker, check the returned digest and repeat the probe. Keep the existing endpoint registration.

Native Evolve references the inference endpoint during candidate staging. Verify prediction separately.
Submit a Foundry invocation with `op` set to `predict`, `modelArtifactId`, `modelArtifactDigest`, `feature`, `signal`, `availableMs` and `decisionMs`.
The observation must follow training and be available within 60 seconds before the decision. Future decisions fail.
The worker checks the pending invocation, model bytes, successful training invocation and output classification.
It returns a discrete `prediction` of −1 (short), 0 (flat) or 1 (long), plus the artifact identity and `x-mdn-served-model-digest` header.
Consumers must interpret this field as a simulated action. It has no basis-point units.
Verify the persisted invocation result and digest independently. A prediction does not authorize trading or demonstrate improvement.
