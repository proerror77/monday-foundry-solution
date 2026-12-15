# MondayV2 research with MDN Agents AIP Evolve

**Status — pilot implementation.** Offline tests exercise both transports. Production integration still needs capability and execution evidence.
The [system architecture](../../ARCHITECTURE.md) defines the trading boundary.

## Evaluate process revisions with MDN Agents

Use AIP Evals to grade how a workflow handles evidence, stops and hands off work.
AIP Evolve may propose a change to the workflow or agent instructions.
Monday supplies [verified evidence](../../research-pipeline/README.md#evaluate-the-research-workflow). Foundry owns the underlying records.

1. Freeze the task inputs, grading policy, budget, baseline version and separate check cases.
2. Run the baseline. Keep the failed case IDs and diagnose missing evidence before proposing a change.
3. Run the candidate on the same inputs. Compare evidence completeness, unsafe actions, cost and errors.
4. Keep the baseline on a tie or safety regression. Record any approved adoption and its version.
5. Start a new run without selecting a candidate. Read back its actual version and check independent outcomes.

A replay of fixed answers checks the handoff. It cannot demonstrate execution of a revised prompt.
A manually repaired handoff changes the input bytes. Record a new snapshot and keep the original failure.
A winning training run, a proposal or an explicit candidate replay cannot establish workflow adoption.

## Train and compare models independently

The approved plan chooses compatible stages. Foundry records the invocation, training run and immutable artifact.
The shared inference endpoint selects a verified artifact by digest. Functions remain reusable across model versions.
Optionally use MDN Agents `compute_ml` for parameter search on inner development data.
An independent evaluator checks a frozen model against Monday's validation protocol.
A completed search never authorizes a trade.

```mermaid
flowchart TD
    P["MondayV2 · approved plan, data scope, budget"] --> G["Monday research controller · verify grant and reserve trials"]
    G --> T
    G --> J["Optional MDN Agents · compute_ml search"]
    J --> T["Foundry ComputeInvocation · training endpoint"]
    T --> W["Monday worker · train on permitted rows"]
    W --> M["Foundry · TrainingRun and ModelArtifact"]
    M --> D["Development evaluator · frozen costs and replay"]
    D -->|"inner-development metrics only"| J
    J -->|"staged CandidateBundle"| F["Freeze candidate and close comparison family"]
    F --> V["Independent evaluator · selection, replay, separately granted final test"]
    V --> E["MondayV2 · ResearchEvaluation and evidence"]
    E --> S["StrategyValidation · Paper and Shadow evidence as required"]
    S --> A["PromotionDecision, allocation, risk approval"]
    A --> H["Monday host · signed bundle, runtime checks and readback"]
    H -->|"cold receipts"| O["MondayV2 · observed state"]
```

## Authority and identity

| Decision or fact | Single writer | Consumer and required check |
| --- | --- | --- |
| Study, hypothesis, plan version and directives | MondayV2 Research actions | Independent approver checks the frozen plan, real zero-fit output and addressed directives. |
| Scientific trial reservation and data exposure | Monday research controller under the existing research grant | The launch path checks the remaining family budget, dataset scope and revocations before every new attempt. MondayV2 projects the receipts. |
| Compute entitlement | MondayV2 ComputeLease lifecycle | The controller verifies the approved plan, pool, budget and expiry before dispatch. A lease authorizes resources only. |
| Search job and round | MDN Agents `compute_ml` | The controller correlates the job and round to one plan and one scientific attempt. |
| Invocation, training status and artifact registration | Foundry Compute Registry | The evaluator reads back the terminal TrainingRun, invocation and ModelArtifact digest. The worker owns numerical results and artifact bytes. |
| Comparison and final verdict | Independent Monday evaluator | MondayV2 records ResearchEvaluation against the exact report, version and protocol with inherited markings. |
| Deployment and fills | Monday host and Rust runtime | MondayV2 consumes independently observed identities and outcomes. Runtime retains hard risk, signing boundaries and order authority. |

Reuse existing Study → ResearchPlanVersion → Experiment → ExperimentRun → ResearchArtifact → BacktestReport relationships.
Preserve the external job, round, attempt, invocation, training run, artifact and receipt identities in the source evidence.
Use the actual execution attempt as the external run identity. The pilot binds a separate compute lease to each attempt.
Keep the compute release receipt separate from scientific completion. A released sandbox can contain a failed experiment.
Store large tensors, market rows and model bytes in the approved artifact store. Project only references, digests and permitted summaries.

## Reuse the platform

- Use MDN Agents `compute_ml` for bounded parameter proposals. Pin the baseline model, objective, allowed mutation fields, bounds, round cap and compute cost ceiling.
  The reviewed implementation uses deterministic hyperparameter synthesis. Keep LLM hypothesis generation upstream of plan approval.
- Use Foundry's registered training endpoint and its invocation reconciliation. The endpoint runs Monday's approved trainer in the granted environment.
  Keep data preparation, point-in-time alignment, cost accounting and replay in Monday code. The platform schedules work and tracks provenance.
- Select the unbound research inference endpoint. Specify a distinct evaluation endpoint explicitly.
  Stop at a staged candidate. Disable automatic model binding, release and drift-triggered retraining for this pilot.
- Use `agent_behavior` separately to compare research-agent behavior on fixed trajectories. An agent score cannot certify a model's returns.
  Defer `compute_optimizer` until a bounded optimization experiment specifies the objective and constraints.
- Keep the current RSI runner as a separate diagnostic path. The lease owner allocates and releases the session. Only the admitted endpoint may dispatch the worker there.
  A failed managed invocation stops that attempt. Never silently switch providers or start the diagnostic runner.

## Protect the evaluation boundary

The MDN Agents field `holdout_eval_compute_endpoint_id` names a scoring endpoint used during search.
Map `holdout_snapshot_digest` to a disjoint **inner development** snapshot reserved for repeated scoring.
Use a distinct training snapshot and verify both actual time ranges. Exclude shared downstream validation, independent selection and sealed windows.
Never route a final-test score, report, derived directive or outcome back into the proposal context.

1. Freeze dataset bytes and metadata, symbol order, availability clocks, split ranges, purge interval, fee and fill models, trainer image, seed and code digest.
   The worker checks these identities before loading data. Reject any overlap or unverified clock.
2. Give each worker a scoped data view. Training reads training rows only. The development scorer reads its own permitted view.
   Enforce access at the data source as well as through Ontology markings. Keep sealed storage credentials outside both jobs.
3. Freeze one candidate before independent selection and deterministic replay. Close the family before requesting a separate final grant.
   Atomically reserve the final exposure before reading rows. An interrupted read retains its exposure until independently reconciled.
4. Require a matching successful independent evaluation and protocol evidence before portfolio eligibility.
   Require a current eligible PromotionDecision for the same validation and strategy version before allocation approval.
   Recheck validity at deployment. Compare observed runtime, revision, model, code, configuration and risk policy to the approved target.

## Budgets, recovery and feedback

Freeze a comparison family across related plan versions. Declare models, arms, scored windows, cost scenarios and the selection rule before execution.
Record fitted models, inspected comparisons, exposures and compute charges separately. Record failures, timeouts, cancellations and partial results.
Count observed comparisons even when the run later fails. Use the protocol's declared multiple-testing correction.
Require the complete expected arm set before claiming completeness. A missing arm, conflicting identity or unknown charge blocks further admission.

Reserve before dispatch. Use one stable attempt identity across transport retries. Reattach to the same invocation after a timeout.
Reconcile terminal status, artifact bytes and provider cost before closing the reservation. Record any new scientific attempt separately.
Enforce the signed scientific limits, ComputeLease budget and Evolve job limits independently. Stop at the first exhausted limit.
A cost estimate in provider units needs an approved conversion before comparison with a USD cap.

Only permitted development findings can become feedback for the next Study.
Link each LearningDirective to the originating evidence and a measurable plan change.
Verify the next worker consumed the change through its effective configuration and execution evidence.
Claim improvement only after an equal-budget comparison on an independent period.

## Reuse Foundry model inference

Select one authenticated `ml_model` endpoint for research. Each request identifies an artifact and its digest.
Foundry owns the endpoint, invocation, TrainingRun and ModelArtifact. The adapter verifies local model bytes before prediction.
A new model version uses the same endpoint. A new model format needs a reviewed data-only adapter.
Keep strategy bindings and release permissions outside this endpoint.

Use `research.mjs inference register` with an explicit Registry writer. Keep a single registration owner.
The command checks the active release, compares the writer and reader views and reuses an exact match.
Reconcile an uncertain registration through the research reader. Stop on conflicting settings or identities.
Use `research.mjs inference serve` and `research.mjs inference probe` with the research reader.
A successful probe confirms authenticated reachability and the unbound endpoint identity.
Verify an actual prediction and its digest separately. Neither result authorizes a scientific trial.

## Check inventory and prior training separately

Run `node research-pipeline/research.mjs inventory TEAM_ID READER_SERVER_ID` with the [inventory settings](../../research-pipeline/README.md#read-only-mdn-agents-compute-inventory).
Set `MONDAY_EVOLVE_SERVER_ID` to check the separate execution connection without dispatching work.
The current pilot requires three distinct, authenticated endpoints in MondayV2.
Inference stays synchronous. Training and development can use synchronous endpoints or role-specific `gpu_compute` endpoints with `async_callback`.
The asynchronous pilot accepts only the reviewed object schemas with the required fields for each role.
Additional constraints, verification-only schemas and swapped roles fail inventory. Schema compatibility alone cannot identify the running worker.
Reject visible model bindings, bound Functions and missing binding fields. A strategy scorer remains usable for its own strategy.
Inventory covers only records visible to the research reader. Verify bindings again at invocation.

A successful GPU probe on synthetic inputs proves compute connectivity only.
The default inventory reports `trainingEvidence: not_checked`, even when every endpoint and lease passes.
For a prior managed training attempt, set both `MONDAY_TRAINING_ATTEMPT_DIR` and `MONDAY_TRAINING_ARTIFACT_ID`.
The direct research client checks the same study, approved worker, dataset, prior lease budget and training endpoint configuration.
It reads back the invocation, training run, artifact and local model bytes.
Missing or inconsistent evidence fails the requested check. The prospective lease still needs its own authorization.

`verified_attempt` confirms provenance for that attempt only. Independently verify real data lineage, scientific admission and validation.
Never authorize a new job from inventory or historical proof.

## Verify a round across Agents and Foundry

Use the [round command](../../research-pipeline/README.md#verify-a-completed-evolve-round) after MDN Agents completes a `compute_ml` round.
Agents owns the job and round. Foundry owns the two invocations, TrainingRun and ModelArtifact.
The verifier matches the challenger to the same Study, approved plan, model version and artifact bytes across both attempts.
Training and inner development use distinct leases, endpoints and nonoverlapping data windows.
The summary establishes provenance only. Winner selection, independent validation, release and evidence of improvement remain separate decisions.

The `round` report lists `budgetReferences` separately for training and development. The `scoring` report lists them for the scoring invocation.
Each report reads `budgetReservationId` and `ledgerEntryId` from the same verified Foundry invocation.
The status is `missing`, `partial` or `both_reported`. Older invocations may omit both IDs.
Each ID is an opaque string of 1–200 characters. Control characters and surrounding whitespace fail verification.
Training and development must use distinct IDs within each namespace. These references leave saved research receipts unchanged.
Check settlement and actual charges independently in the Agents ledger. The references grant no trial or compute authority.

## One asynchronous attempt

Follow the [managed execution contract](../../research-pipeline/README.md#managed-asynchronous-execution).
The existing approved plan pins the worker and transport. The allocated lease binds the exact admission and identifies the session.
The adapter accepts only the matching pending invocation. It claims the attempt once and returns HTTP 202 with its job ID.
The controller reads back the queued job, verifies the same allocation and sends its session name to the worker.
The worker stages only the authorized split and, for development, the frozen model. It cannot create or release sessions.
The controller rechecks authorization before calling `complete_compute_invocation`.
An independent client verifies status, job, endpoint, input and output. A lost response never triggers a second fit.
MDN Agents still owns TrainingRun and ModelArtifact registration. Confirm both through the existing readback path.
Reconcile the release and actual cost independently. Never infer provider shutdown from a successful callback.

## Integration prerequisites and acceptance

The [pinned engine](../../scripts/verify-vendor.mjs) is 0.20.2 at `9e5721c`.
Its archive includes the reviewed training registration, model binding and outcome service names.
Treat the deployed Foundry target and the local package as separate identities.
Before deployment, verify the target release, tenant, MCP permissions and endpoint capabilities against the Agents loop tool list.
Check training registration, completion, artifact readback, invocation reconciliation and bundle evaluation on the same target.
Keep the pilot blocked until an approved compute backend and a compatible registry are available.
Any package upgrade or installation requires its own compatibility and rollback review.

| Acceptance scenario | Required observation |
| --- | --- |
| One bounded real development job | Baseline and one challenger share data, cost model and budget. An independent reader traces each attempt from the plan to the result bytes. |
| Lost response after dispatch | Recovery finds the same invocation and one charge. A second dispatch is refused. |
| Wrong metadata, missing arm or expired grant | Admission or evaluation stops. The failed attempt remains visible. |
| Negative result or no winner | The study records a terminal outcome and actual cost. No final exposure or deployment occurs. |
| Candidate survives development | The candidate digest is frozen. A negative evaluation, stale approval or mismatched version blocks progression. |
| Feedback round | A subsequent approved plan and worker receipt identify the same development directive and show its applied change. |

## Reviewed platform references

- [MDN Agents compute loop and winner staging](https://github.com/proerror77/MDN-Agents/blob/50d8216caec673ab4fcdfe4897311915dd825cb1/crates/mdn-agents-api/src/evolve_compute_ml.rs)
- [MCP capabilities by phase](https://github.com/proerror77/MDN-Agents/blob/50d8216caec673ab4fcdfe4897311915dd825cb1/crates/mdn-agents-api/src/foundry_compute_ml.rs#L74-L107)
- [Foundry model binding, approval and readback tests](https://github.com/proerror77/MDN-Foundry/blob/ddd9517c788d7c7694faba9832a2c3638440a3cc/tests/100-ml-evolve-closed-loop.test.ts)
- [Current MondayV2 guards](../../solution-v2/implementation.mjs) and [lifecycle transitions](../../solution-v2/machinery/index.mjs)

## Offline deep Q-network development diagnostics

The baseline and every challenger use the same scoring rules. Keep the native zero-safety-regression constraint enabled.

- `meanNetBps` averages net outcomes over every row. Abstentions contribute zero.
- `executedCount` counts simulated short and long actions. A flat action contributes no cost or return.
- `safetyScore` measures the fraction of executed decisions with nonnegative outcomes after costs. It is zero when no decisions execute.

This bounded proxy measures the frequency of nonnegative outcomes. It cannot establish financial safety, loss magnitude or promotion eligibility.
Real research requires independent approval of the revised worker digest and scoring rules before execution.
