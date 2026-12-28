import assert from 'node:assert/strict';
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
