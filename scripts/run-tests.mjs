import { spawn } from 'node:child_process';
import { holdTestSlot, testArgs } from './test-slot.mjs';

const [suite, ...files] = process.argv.slice(2);
// Queue before Node starts the file timeouts. exec preserves the driver's PID
// so that only its own test workers share the slot. Paths stay separate argv.
const fd = holdTestSlot();
const args = testArgs(suite, files);
const runner = fd === undefined
  ? spawn(process.execPath, args, { stdio: 'inherit' })
  : spawn('/bin/sh', ['-c', 'export MONDAY_TEST_DRIVER=$$; exec "$@"', 'run-tests', process.execPath, ...args],
    { stdio: ['inherit', 'inherit', 'inherit', fd] });
for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP']) {
  process.once(signal, () => runner.kill(signal));
}
runner.on('exit', (code, signal) => {
  if (signal) {
    process.removeAllListeners(signal);
    process.kill(process.pid, signal);
  } else {
    process.exitCode = code;
  }
});
