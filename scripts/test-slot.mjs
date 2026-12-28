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
  const dir = join(homedir(), 'Library', 'Caches', 'monday-foundry-solution');
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const fd = openSync(join(dir, 'tests.lock'), 'a', 0o600);
  const result = spawnSync('/usr/bin/lockf', ['-t', String(seconds), '3'], {
    stdio: ['ignore', 'ignore', 'inherit', fd],
  });
  if (result.status !== 0) {
    closeSync(fd);
    throw result.error ?? new Error(`Could not acquire the local test slot within ${seconds}s`);
  }
  held = fd;
  return held;
}
