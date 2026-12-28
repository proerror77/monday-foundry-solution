import { spawnSync } from 'node:child_process';
import { closeSync, mkdirSync, openSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';

export const localMac = process.platform === 'darwin' && !process.env.CI;

export function testArgs(suite, files, serial = localMac) {
  const args = ['--test'];
  if (serial) args.push('--test-concurrency=1');
  else if (suite === 'e2e') args.push('--test-concurrency=2');
  if (suite === 'e2e') args.push('--test-timeout=600000');
  return [...args, ...files];
}

// All checkouts share one inode. Keep the descriptor open through teardown.
// lockf's descriptor form leaves the lock with us until the process exits.
let held;
export function holdTestSlot(seconds = 600) {
  if (!localMac) return;
  if (process.env.NODE_TEST_CONTEXT?.startsWith('child') && process.env.MONDAY_TEST_DRIVER === String(process.ppid)) return;
  if (held !== undefined) return held;
  if (!Number.isSafeInteger(seconds) || seconds < 0) throw new RangeError('Invalid local test slot timeout');
  const dir = join(homedir(), 'Library', 'Caches', 'monday-foundry-solution');
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  // A timed lockf on a descriptor can spin for the whole wait on macOS.
  // Try once even for a zero timeout. Only EX_TEMPFAIL means the slot is busy.
  const deadline = performance.now() + seconds * 1000;
  const sleeper = new Int32Array(new SharedArrayBuffer(4));
  const fd = openSync(join(dir, 'tests.lock'), 'a', 0o600);
  let delay = 250;
  try {
    do {
      const result = spawnSync('/usr/bin/lockf', ['-s', '-t', '0', '3'], {
        stdio: ['ignore', 'ignore', 'inherit', fd],
      });
      if (result.error) throw result.error;
      if (result.status === 0) {
        held = fd;
        return held;
      }
      if (result.status !== 75) throw new Error(`lockf failed: ${result.signal ?? result.status}`);
      const remaining = deadline - performance.now();
      if (remaining <= 0) break;
      Atomics.wait(sleeper, 0, 0, Math.min(delay, remaining));
      delay = Math.min(delay * 2, 1000);
    } while (performance.now() < deadline);
    throw new Error(`Could not acquire the local test slot within ${seconds}s`);
  } finally {
    if (held === undefined) closeSync(fd);
  }
}
