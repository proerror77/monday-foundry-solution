# Paper observations

Run the existing writer from the repository root. Keep one owner. The CLI installs no scheduler.

```sh
node research-pipeline/paper_engine/paper_backflow_to_foundry.mjs --dry-run
node research-pipeline/paper_engine/paper_backflow_to_foundry.mjs --audit-window
```

Both commands read the registered MondayV2 facts and the isolated service. Neither writes.
For five-minute sync, configure the existing controller to call this command without arguments.
Each tick reads current status and hashes without scanning historical files.
Stale observations (15 minutes), host ambiguity and identity drift fail closed.
Inactive or failed services retain a separate observation at the original status time.
They block validation and return exit code 2 after snapshot readback. Other failures use 1.

The portfolio snapshot retains the JSON revision and SHA-256 at source time.
A repeated key requires identical saved fields. Reconciliation stays unknown.
The independent window audit counts unique UTC minutes and recomputes closed ledger metrics.
Use `--record-evidence` to append and verify one immutable report for that window.
A report always needs review. It cannot advance validation, promote or deploy.
The historical version predates stable tie sorting. `frozenRunner()` reconstructs its bytes
for comparison and checks the registered hash. The stable parity reference remains unchanged.
