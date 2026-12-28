import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import test from 'node:test';
import { inspectSyncPins } from '../scripts/check-host-sync-pins.mjs';

test('inspectSyncPins passes when all pinned host sync scripts match manifest version and digest, and flags stale pins', () => {
  const dir = mkdtempSync(join(tmpdir(), 'monday-pin-check-'));
  try {
    const manifestPath = resolve(process.cwd(), 'solution-v3/package/manifest.json');
    const clean = inspectSyncPins({ manifestPath, syncDir: dir });
    assert.equal(clean.ok, true);
    assert.equal(clean.checkedCount, 0);

    writeFileSync(
      join(dir, 'ok-sync.mjs'),
      `const PINNED = { version: '${clean.expectedVersion}', definitionDigest: '${clean.expectedDigest}' };\n`,
    );
    writeFileSync(
      join(dir, 'ignored.mjs.bak-20261228'),
      `const PINNED = { version: '3.11.0', definitionDigest: '${'0'.repeat(64)}' };\n`,
    );
    const matching = inspectSyncPins({ manifestPath, syncDir: dir });
    assert.equal(matching.ok, true);
    assert.equal(matching.checkedCount, 1);

    writeFileSync(
      join(dir, 'stale-sync.mjs'),
      `const PINNED = { version: '3.11.0', definitionDigest: '${'a'.repeat(64)}' };\n`,
    );
    const drifted = inspectSyncPins({ manifestPath, syncDir: dir });
    assert.equal(drifted.ok, false);
    assert.equal(drifted.drifts.length, 2);
    assert.deepEqual(
      drifted.drifts.map((d) => [d.file, d.kind, d.found]),
      [
        ['stale-sync.mjs', 'version', '3.11.0'],
        ['stale-sync.mjs', 'definitionDigest', 'a'.repeat(64)],
      ],
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

const version = '9.8.7';
const definitionDigest = 'b'.repeat(64);
const staleVersion = '9.8.6';
const staleDigest = 'c'.repeat(64);

function fixture(t) {
  const syncDir = mkdtempSync(join(tmpdir(), 'monday-pin-check-'));
  t.after(() => rmSync(syncDir, { recursive: true, force: true }));
  const manifestPath = join(syncDir, 'manifest.json');
  writeFileSync(manifestPath, JSON.stringify({ version, definitionDigest }));
  return {
    write: (file, source) => writeFileSync(join(syncDir, file), source),
    inspect: () => inspectSyncPins({ manifestPath, syncDir }),
    cli: (...args) => spawnSync(process.execPath, [
      'scripts/check-host-sync-pins.mjs', '--manifest', manifestPath, '--sync-dir', syncDir, ...args,
    ], { encoding: 'utf8' }),
  };
}

test('host guards detect version and digest drift independently of the script name', (t) => {
  const { write, inspect } = fixture(t);
  function guards(v, d) {
    write('a.mjs', `if (access.ontology !== 'MondayV3' || access.version !== '${v}' || access.release !== release) {}`);
    write('b.mjs', `const definition = '${d}';
      if (body.definitionDigest !== definition) throw new Error('wrong digest');`);
    write('c.mjs', `const definition = "${d}";
      if (health?.status !== 'ok' || health.definitionDigest !== definition || !health.ontologyRelease) fail();
      if (access?.release !== health.ontologyRelease ||
          access.ontology !== "MondayV3" || access.version !== "${v}") fail();`);
    write('d.mjs', `
      function csv(str) {
        if (/[",\\n\\r]/.test(str)) return \`"\${str.replace(/"/g, '""')}"\`;
      }
      const response = await fetch(\`\${FOUNDRY_URL}/health\`, { signal: AbortSignal.timeout(10_000) });
      if (health.definitionDigest !== '${d}') {}
      console.log(JSON.stringify({ ok: true, ontologyVersion: '${staleVersion}', syncedAt: nowIso }));`);
  }
  guards(version, definitionDigest);
  const matching = inspect();
  assert.equal(matching.ok, true);
  assert.deepEqual(matching.checkedFiles, [
    { file: 'a.mjs', versions: [version], digests: [] },
    { file: 'b.mjs', versions: [], digests: [definitionDigest] },
    { file: 'c.mjs', versions: [version], digests: [definitionDigest] },
    { file: 'd.mjs', versions: [], digests: [definitionDigest] },
  ]);

  guards(staleVersion, staleDigest);
  const stale = inspect();
  assert.equal(stale.ok, false);
  assert.deepEqual(stale.drifts.map(({ file, kind, found }) => [file, kind, found]), [
    ['a.mjs', 'version', staleVersion],
    ['b.mjs', 'definitionDigest', staleDigest],
    ['c.mjs', 'version', staleVersion],
    ['c.mjs', 'definitionDigest', staleDigest],
    ['d.mjs', 'definitionDigest', staleDigest],
  ]);
});

test('one stale guard among matching explicit constants still fails', (t) => {
  const { write, inspect } = fixture(t);
  const versions = ['PINNED_VERSION', 'ONTOLOGY_VERSION', 'expectedVersion', 'releaseVersion'];
  const digests = ['PINNED_DIGEST', 'DEFINITION_DIGEST', 'expectedDigest', 'definitionDigest'];
  for (const name of versions) write(`${name}.mjs`, `const ${name} = '${version}';`);
  for (const name of digests) write(`${name}.mjs`, `const ${name} = '${definitionDigest}';`);
  write('mixed.mjs', `const expectedDigest = '${definitionDigest}';
    if (health.definitionDigest !== '${staleDigest}') fail();`);
  const report = inspect();
  assert.equal(report.ok, false);
  assert.equal(report.checkedCount, versions.length + digests.length + 1);
  assert.deepEqual(report.drifts, [
    { file: 'mixed.mjs', kind: 'definitionDigest', found: staleDigest, expected: definitionDigest },
  ]);
});

test('a stale named digest field fails even when the version matches', (t) => {
  const { write, inspect } = fixture(t);
  write('guard.mjs', `const guard = { expectedVersion: '${version}', expectedDigest: '${staleDigest}' };`);
  write('health.mjs', `const guard = { expectedVersion: '${version}', definitionDigest: '${staleDigest}' };
    if (health.definitionDigest !== guard.definitionDigest) fail();`);
  assert.deepEqual(inspect().drifts, [
    { file: 'guard.mjs', kind: 'definitionDigest', found: staleDigest, expected: definitionDigest },
    { file: 'health.mjs', kind: 'definitionDigest', found: staleDigest, expected: definitionDigest },
  ]);
});

test('ignore unrelated resources, unreferenced literals, comments, messages and backups', (t) => {
  const { write, inspect } = fixture(t);
  write('resource.mjs', `const job = { name: 'sample-endpoint', version: '1.0.0', idempotencyKey: 'example' };
    const endpoint = { version: '3.1.0', digest: '${staleDigest}', definitionDigest: '${staleDigest}' };
    if (access.ontology !== 'Other' || access.version !== '${staleVersion}') fail();
    const definition = '${staleDigest}';
    // if (health.definitionDigest !== definition) fail();
    /* const PINNED_VERSION = '${staleVersion}'; */
    const message = "if (health.definitionDigest !== '${staleDigest}')";
    throw new Error(\`access.ontology !== 'MondayV3' || access.version !== '${staleVersion}'\`);`);
  write('log.mjs', `console.log(JSON.stringify({ ok: true, ontologyVersion: '${staleVersion}', syncedAt: nowIso }));`);
  write('status.mjs', `function status() { return { ontologyVersion: '${staleVersion}' }; }`);
  write('backup.bak.mjs', `const PINNED_DIGEST = '${staleDigest}';`);
  assert.deepEqual(inspect().checkedFiles, []);
});

test('CLI rejects zero recognized scripts in human and JSON output', (t) => {
  const { cli } = fixture(t);
  const human = cli();
  assert.equal(human.status, 1);
  assert.doesNotMatch(human.stdout, /PASS/);
  assert.match(human.stderr, /no .*pin/i);
  const json = cli('--json');
  assert.equal(json.status, 1);
  assert.equal(JSON.parse(json.stdout).ok, false);
  assert.equal(JSON.parse(json.stdout).checkedCount, 0);
});
