# Paper observations

Run the existing writer from the repository root. Keep one owner. The CLI installs no scheduler.

```sh
node research-pipeline/paper_engine/paper_backflow_to_foundry.mjs --dry-run
node research-pipeline/paper_engine/paper_backflow_to_foundry.mjs --audit-window
```

Both commands read the registered MondayV2 facts and the isolated service. Neither writes.
For five-minute sync, configure the existing controller to call this command without arguments.
Each tick reads current status and hashes without scanning historical files.
Each tick has a 270-second budget. Foundry requests can use up to 60 seconds each.
The local HTTP client closes every connection to prevent reuse after the blocking telemetry read.
Only queries retry once after a socket failure or HTTP 502, 503 or 504.
The 250 ms delay and both attempts share the original deadline.
The writer reserves 60 seconds for readback. A lost Action response triggers readback only.
The writer checks the 15-minute freshness limit before submission and after readback.
Host ambiguity and identity drift fail closed. Errors include the stage and elapsed milliseconds.
Failed requests report only the HTTP status or a transport or timeout category.
Inactive or failed services retain a separate observation at the original status time.
They block validation and return exit code 2 after snapshot readback. Other failures use 1.

The portfolio snapshot retains the JSON revision and SHA-256 at source time.
A repeated key requires identical saved fields. Reconciliation stays unknown.
The independent window audit counts unique UTC minutes and recomputes closed ledger metrics.
Use `--record-evidence` to append and verify one immutable report for that window.
A report always needs review. It cannot advance validation, promote or deploy.
The historical version predates stable tie sorting. `frozenRunner()` reconstructs its bytes
for comparison and checks the registered hash. The stable parity reference remains unchanged.
