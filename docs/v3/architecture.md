# MondayV3 — Ontology-Driven Quantitative Trading Architecture

`MondayV3` (`solution-v3/`, package version `3.20.3`) is Monday's sole active Ontology on `@mdn-foundry/engine`.
Legacy `Monday` V1 (`src/`, `solution/`) and `MondayV2` (`solution-v2/`) definitions have been retired from this repository; shared client, redaction, and unified-installer helpers live in `lib/`.
Release `3.13.0` integrates the multi-agent Research Lab workflow natively into `MondayV3` without adding redundant object types: unified `Study` path/branch lineage (`studySlug`, `stageKey`, `branchRole`, `StudyParentStudy`), falsifiable plan/budget gates (`UpdateStudyPlan`, four-eyes `ApplyStudyPlanScenario`), `[P0]/[P1]/[P2]` `OperationalReview` research queues blocking `AdvanceStudyState`, the `ReviewBlockedStudy` Automate convergence rule, and the PIT-safe `QueryResearchLabIndex` read model.

Release `3.15.0` adds two read-only [research evidence inspections](research-evidence.md).
Both use the caller's object permissions and existing feedback rules. Neither changes historical records.

Release `3.14.0` adds [offline CEX replay](cex-replay.md) to `Study`.
`RequestCexReplay` freezes inputs before independent approval.
`InspectCexReplay` checks current eligibility.
An offline worker runs Monday's Rust `ReplayDriver` and calls `RecordCexReplayResult`.
The record cannot authorize deployment or trading.

Release `3.16.0` binds [feature production contracts](feature-production.md) to immutable versions. The approved replay worker can preview results without publishing them.

Release `3.17.0` separates [individually approved experiments](cex-replay.md) from the research question. A retry keeps the same experiment identity.

Release `3.18.0` traces a research lesson through [a frozen comparison and independent review](research-replication.md).

Version `3.19.0` adds [prospective replication](research-replication.md) to the existing `Study` and `ResearchRun` lifecycle.
`PrecommitForwardReplication` fixes both periods before observation.
`VerifyForwardReplicationInputs` binds independent evidence and four offline permits before the operator can approve each experiment.
The worker and the signature verifier stay outside the Ontology. Historical replay limits and trading permissions stay unchanged.

Release `3.20.0` adds researcher version selection and rollback under a [frozen equal-budget protocol](../../research-pipeline/v3-rsi/p4-equal-budget-protocol.v1.json).
`ResearchTrajectory` records each run, `ResearchEfficiency` aggregates the evidence, and `ImprovementDecision` records the independent decision to adopt, reject or roll back a `ResearcherVersion`.

Release `3.20.1` pins the Foundry health history and workflow adoption query fixes.
It preserves the 3.20.0 business types, handlers and trading permissions.
A site must verify both the installed engine digest and the signed solution archive.
The package version alone does not establish which engine is running.

Release `3.20.2` supports scoped Function reads on the Foundry Agent profile.
The [research index](research-evidence.md) reconstructs past revisions and separates plan review from execution.
Automatic planning stops if protection or scoring evidence cannot distinguish a direction.

Release `3.20.3` pins Foundry [`f3bfa69`](https://github.com/proerror77/MDN-Foundry/commit/f3bfa695617ee620a7887fa935ce66dcdcd92d96).
The engine shares async storage across access measurements and rechecks transient freshness warnings during active builds.
The business types, handlers, permissions and automation rules match 3.20.2.
An online upgrade from 3.19.0 adds four research types.
Apollo must not downgrade in place. Restoring 3.19.0 requires a maintenance window and a validated projection.

## Model research decisions

The seven domains are Market, Opportunity, Strategy, Trading, Risk, Research and Operations.
The [domain definitions](../../solution-v3/ontology/index.mjs) own object and link identities.
The [decision policies](../../solution-v3/ontology/decisions.mjs) separate mandate promotion, portfolio risk and research evidence.

Use [Palantir's design principles](https://www.palantir.com/docs/foundry/ontology/ontology-best-practices)
as design guidance. Monday uses MDN Foundry for storage, permissions, history and actions.

### What earns an identity?

| Question | Authoritative record | Who decides or consumes it? |
| --- | --- | --- |
| What would falsify this hypothesis? | Study fixes the hypothesis, period, acceptance criteria and budget. | A reviewer approves the plan. |
| Which treatment may run? | ResearchRun freezes one parameter set, split revision, tape and engine. | The operator approves that experiment independently of the requester. |
| Which candidates survived screening? | FactorFactoryRun owns batch counts, budgets and cumulative trials. | The evaluator reviews each admission. |
| What was computed? | FactorVersion binds the executable definition, clocks and data references. | A model consumer traces its inputs. |
| Which result supports a decision? | EvaluationReport records the evidence. DecisionObservation records what happened after a decision. | A reviewer checks the current evidence against the original DecisionLog. |
| What should change next time? | LearningDirective records the lesson. Study identifies the constraints it considered. | A researcher must still show that the experiment used the change. |

A different hypothesis can have a child Study. A changed parameter within the same question needs its own experiment.
A worker retry preserves that experiment. Platform resources own scheduling, task attempts and logs.
Embedding repeated requests on Study would mix approvals and make comparisons depend on the latest write.
Creating a second batch ledger would duplicate FactorFactoryRun. These choices avoid
[overloaded objects and technical replicas](https://www.palantir.com/docs/foundry/ontology/ontology-anti-patterns).

### Ownership and cardinality

Each ResearchRun belongs to one Study through ResearchRunStudy. Each Study has at most 32 experiments, subject to its approved cap.
Use Study.researchRuns for navigation. Filter by state, arm and changed variable before comparing results.
The experiment's EvidenceBacked digest identifies the frozen request. The receipt digest identifies the later result.
Opaque request and receipt bytes support replay verification. Typed properties derive from those bytes in the same write.
Use external storage for raw books, matrices, binaries and transaction logs.

Pipelines and the offline Rust worker compute. Functions read and validate. Actions record decisions or receipts under the write lock.
Study approval alone cannot authorize a run. An adverse review or a changed boundary can block an approved request.
A diagnostic receipt carries no independent performance verdict. Only signed runtime bundles can cross the execution boundary.
The Rust runtime retains risk and order authority.

### Business drills

Follow [task-based validation](https://www.palantir.com/docs/foundry/ontology/ontology-design-validation).
Start with the identifier alone. Use a research principal and published operations. Keep forbidden reads closed.

1. Ask which of two experiments can run. Approve only the control. Check both with InspectCexReplay.
2. Ask what changed. Use CompareResearchRuns to identify the treatment and its terminal evidence. Retry the same receipt and verify a stable revision.
3. Try the control receipt on the treatment. Expect rejection. Open a blocking review and confirm pickup stops.
4. Ask whether historical Paper profit informs research. Use InspectResearchDecision and check the same exclusion in the recommendation.
5. Trace a feature with QueryFactorAssets. Read its time and cost assumptions. Missing historical contracts remain unknown.

See [replay](cex-replay.md), [feature contracts](feature-production.md) and [evidence review](research-evidence.md).
The [handler tests](../../solution-v3/tests/cex-replay.test.mjs) and [engine suite](../../solution-v3/tests/v3-runtime.e2e.mjs)
exercise the contracts. Synthetic runs only test behavior.

## Release and recovery

Use a clean merged commit. Run the package checks and build the archive with the exact source identity.

```sh
npm run verify:vendor
npm run build -- --check
npm run pack:apollo:v3 -- --channel dev --source "$(git rev-parse HEAD)"
```

Check the archive against the committed package and release manifest. Sign the exact bytes offline.
Use the site's authorized Apollo channel, change controls and adapter. Keep the prior verified archive available.
Before an upgrade from the single-request model, stop if a Study has a pending legacy request. Resolve it under its original authority.
The archived Study fields remain read-only. Recheck the source, target identity and pending requests immediately before cutover.

Verify the active definition, installed implementation bytes, role grants, current version, health and signed archive digest.
Run the read-only drills on permitted evidence. Check the disposition of every pre-existing request.
On drift or failed verification, stop new work. Use the governed rollback path to the previous compatible signed archive.
Preserve all records and verify readback after recovery.
