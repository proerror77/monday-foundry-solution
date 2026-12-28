import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { testArgs } from '../scripts/test-slot.mjs';

const runner = fileURLToPath(new URL('../scripts/run-tests.mjs', import.meta.url));
const slot = new URL('../scripts/test-slot.mjs', import.meta.url).href;
const mac = process.platform === 'darwin';

function sandbox(t) {
  const home = mkdtempSync(join(tmpdir(), 'monday-tests-'));
  t.after(() => rmSync(home, { recursive: true, force: true }));
  const env = { ...process.env, HOME: home, CI: '' };
  delete env.NODE_TEST_CONTEXT;
  const checkout = name => {
    const cwd = join(home, name);
    mkdirSync(cwd);
    return { cwd, env, encoding: 'utf8', timeout: 15_000 };
  };
  return [checkout('one'), checkout('two')];
}

test('unit and E2E retain all paths, timeout and non-local concurrency', () => {
  const files = ['one.mjs', 'two with spaces.mjs'];
  assert.deepEqual(testArgs('unit', files, false), ['--test', ...files]);
  assert.deepEqual(testArgs('unit', files, true), ['--test', '--test-concurrency=1', ...files]);
  for (const serial of [false, true]) {
    assert.deepEqual(testArgs('e2e', files, serial),
      ['--test', '--test-concurrency=' + (serial ? 1 : 2), '--test-timeout=600000', ...files]);
  }
  const { scripts } = JSON.parse(readFileSync(new URL('../package.json', import.meta.url)));
  assert.equal(scripts.test, 'node scripts/run-tests.mjs unit tests/*.test.mjs solution-v3/tests/*.test.mjs');
  assert.equal(scripts['test:e2e'], 'node scripts/run-tests.mjs e2e solution-v3/tests/*.e2e.mjs');
});

test('direct heavy tests and each E2E file take the slot before setup', () => {
  for (const file of ['tests/contracts-and-pipeline.test.mjs', 'tests/xs-decision-layer-and-pit.test.mjs', 'solution-v3/tests/apollo-v3.test.mjs']) {
    const source = readFileSync(new URL('../' + file, import.meta.url), 'utf8');
    assert.match(source, /^holdTestSlot\(\);/m, file);
  }
  for (const path of ['solution-v3/tests']) {
    const dir = new URL('../' + path + '/', import.meta.url);
    const files = readdirSync(dir).filter(file => file.endsWith('.e2e.mjs'));
    assert.ok(files.length > 0);
    for (const file of files) {
      const source = readFileSync(new URL(file, dir), 'utf8');
      assert.match(source, /import \{ holdTestSlot.* from '\.\.\/\.\.\/scripts\/test-slot\.mjs'/, file);
      const start = source.indexOf('holdTestSlot();');
      assert.ok(start >= 0 && start < source.indexOf('before('), file);
    }
  }
});

const attempt = `import { holdTestSlot } from '${slot}'; holdTestSlot(0);`;
const fixture = `
  import assert from 'node:assert/strict';
  import { spawnSync } from 'node:child_process';
  import { holdTestSlot, localMac } from '${slot}';
  holdTestSlot(10);
  holdTestSlot(0);
  function checkExclusive() {
    if (!localMac) return;
    // This process inherits the worker environment but is not the driver's child.
    const other = spawnSync(process.execPath, ['--input-type=module', '-e', ${JSON.stringify(attempt)}], {encoding: 'utf8'});
    assert.equal(other.status, 1);
    assert.match(other.stderr, /Could not acquire the local test slot/);
  }
`;

test('unit workers share the driver slot and propagate failure', t => {
  const [unit] = sandbox(t);
  writeFileSync(join(unit.cwd, 'unit.mjs'), fixture + "checkExclusive(); throw Error('intentional failure');");
  const failed = spawnSync(process.execPath, [runner, 'unit', 'unit.mjs'], unit);
  assert.equal(failed.status, 1, failed.stderr);
  assert.match(failed.stdout, /intentional failure/);
  assert.equal(spawnSync(process.execPath, ['--input-type=module', '-e', attempt], unit).status, 0);
});

async function occupy(t, checkout) {
  const owner = spawn(process.execPath, ['--input-type=module', '-e',
    attempt + "process.send('owned'); process.on('message', ms => setTimeout(() => process.exit(), ms));"],
    { ...checkout, stdio: ['ignore', 'ignore', 'inherit', 'ipc'] });
  t.after(() => owner.kill());
  const exited = once(owner, 'exit');
  const [message] = await Promise.race([once(owner, 'message'), exited]);
  assert.equal(message, 'owned');
  return { owner, exited };
}

test('an interrupted holder frees the same slot across checkouts and CI never waits', { skip: !mac }, async t => {
  const [one, two] = sandbox(t);
  const { owner, exited } = await occupy(t, one);
  const acquire = env => spawnSync(process.execPath, ['--input-type=module', '-e', attempt], { ...two, env });
  const busy = acquire(two.env);
  assert.equal(busy.status, 1);
  assert.match(busy.stderr, /Could not acquire the local test slot/);
  assert.equal(acquire({ ...two.env, CI: 'true' }).status, 0);
  owner.kill('SIGKILL');
  await exited;
  assert.equal(acquire(two.env).status, 0);
});

test('E2E waits outside the file timeout and keeps the lock through after()', { skip: !mac }, async t => {
  const [one, two] = sandbox(t);
  const { owner } = await occupy(t, one);
  writeFileSync(join(two.cwd, 'queued case.mjs'), fixture + `
    import { after, test } from 'node:test';
    import { writeFileSync } from 'node:fs';
    test('runs', checkExclusive);
    after(() => {
      checkExclusive();
      writeFileSync('trace', 'cleaned');
    });
  `);
  owner.send(4500);
  const result = spawnSync(process.execPath, [runner, 'e2e', '--test-timeout=3500', 'queued case.mjs'], two);
  assert.equal(result.status, 0, result.stdout + result.stderr);
  assert.equal(readFileSync(join(two.cwd, 'trace'), 'utf8'), 'cleaned');
  assert.equal(spawnSync(process.execPath, ['--input-type=module', '-e', attempt], two).status, 0);
});

test('a busy macOS slot sleeps between immediate attempts and keeps one deadline', t => {
  const [local] = sandbox(t);
  // Simulate the macOS utility in a separate process, including on Linux CI.
  const result = spawnSync(process.execPath, ['--input-type=module', '-e', `
    import assert from 'node:assert/strict';
    import childProcess from 'node:child_process';
    import { fstatSync } from 'node:fs';
    import { syncBuiltinESMExports } from 'node:module';

    Object.defineProperty(process, 'platform', { value: 'darwin' });
    let now = 0;
    let outcomes = Array(5).fill({ status: 75 });
    const attempts = [];
    const waits = [];
    Object.defineProperty(performance, 'now', { value: () => now });
    Atomics.wait = (array, index, value, ms) => {
      assert.equal(Atomics.load(array, index), value);
      assert.ok(ms > 0 && Number.isFinite(ms));
      waits.push(ms);
      now += ms;
    };
    childProcess.spawnSync = (exe, args, { stdio }) => {
      assert.equal(exe, '/usr/bin/lockf');
      assert.deepEqual(args, ['-s', '-t', '0', '3']);
      attempts.push(stdio[3]);
      assert.ok(outcomes.length, 'unexpected lock attempt');
      return outcomes.shift();
    };
    syncBuiltinESMExports();
    const { holdTestSlot } = await import('${slot}');
    assert.throws(() => holdTestSlot(Infinity), RangeError);
    assert.throws(() => holdTestSlot(-1), RangeError);
    assert.throws(() => holdTestSlot(3), /within 3s/);
    assert.deepEqual(waits, [250, 500, 1000, 1000, 250]);
    assert.equal(now, 3000);
    assert.equal(attempts.length, 5);
    assert.throws(() => fstatSync(attempts.at(-1)), { code: 'EBADF' });

    outcomes = [{ status: 71 }, { error: new Error('spawn failed') }];
    assert.throws(() => holdTestSlot(), /71/);
    assert.throws(() => holdTestSlot(), /spawn failed/);
    assert.equal(now, 3000);
    assert.throws(() => fstatSync(attempts.at(-1)), { code: 'EBADF' });

    outcomes = [{ status: 75 }, { status: 0 }];
    const fd = holdTestSlot(2);
    assert.equal(fd, attempts.at(-1));
    assert.equal(holdTestSlot(0), fd);
    assert.ok(fstatSync(fd).isFile());
    assert.equal(now, 3250);
  `], local);
  assert.equal(result.status, 0, result.stderr);
});
