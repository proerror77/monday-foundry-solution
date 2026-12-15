import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { monitorOpportunities } from '../integrations/opportunity-monitor.mjs';

function temp(t) {
  const out = mkdtempSync(join(tmpdir(), 'monday-monitor-'));
  t.after(() => rmSync(out, { recursive: true, force: true }));
  return out;
}

const read = out => JSON.parse(readFileSync(join(out, 'status.json')));
const one = (out, observedAt) => {
  const stop = new AbortController();
  return monitorOpportunities({
    out, retention: 2, signal: stop.signal, observe: async () => {
      stop.abort();
      return { observedAt, networks: [
        { market: 'ethereum', chainId: 'eip155:1', status: 'observed', routes: [{ status: 'candidate' }, { status: 'rejected' }] },
        { market: 'base', chainId: 'eip155:8453', status: 'unknown', routes: [] },
      ] };
    },
  });
};

test('counts routes separately from unknown chain reads and resumes from a rotating journal', async t => {
  const out = temp(t);
  for (let i = 1; i <= 4; i++) {
    const at = new Date(i * 1000).toISOString();
    const status = await one(out, at);
    assert.deepEqual(read(out), status);
    assert.equal(status.state, 'stopped');
    assert.equal(status.scans, i);
    assert.equal(status.latest.observedAt, at);
    assert.equal(status.chains['eip155:1'].observed, i);
    assert.equal(status.chains['eip155:1'].lastObservedAt, at);
    assert.equal(status.chains['eip155:8453'].unknown, i);
    assert.equal(status.chains['eip155:8453'].lastObservedAt, null);
    assert.deepEqual(status.totals, { candidate: i, rejected: i, unknown: i });
    // Simulate process death before the status rename.
    writeFileSync(join(out, '.status.tmp'), '{');
    writeFileSync(join(out, 'status.json'), '{}');
  }
  const db = new DatabaseSync(join(out, 'scans.sqlite'), { readOnly: true });
  try {
    assert.deepEqual(db.prepare('SELECT sequence FROM scans ORDER BY sequence').all().map(r => r.sequence), [3, 4]);
  } finally { db.close(); }
});

test('prevents overlapping writers and releases the lock after an observer error', async t => {
  const out = temp(t);
  await assert.rejects(monitorOpportunities({ out, observe: async () => {
    await assert.rejects(one(out, 'x'), /already running/);
    throw new Error('scan failed');
  } }), /scan failed/);
  assert.equal(read(out).state, 'failed');
  assert.equal(read(out).scans, 0);
  assert.equal((await one(out, 'x')).scans, 1);
  await assert.rejects(monitorOpportunities({ out, observe: async () => ({ networks: null }) }));
  assert.equal(read(out).state, 'failed');
  assert.equal(read(out).scans, 1);
  assert.equal(read(out).latest.observedAt, 'x');
});

test('rejects unrelated directories, missing journals and invalid intervals', async t => {
  const out = temp(t);
  await assert.rejects(monitorOpportunities({ out, intervalMs: 0 }), /Invalid/);
  writeFileSync(join(out, 'status.json'), '{}');
  await assert.rejects(one(out, 'x'), /Missing opportunity journal/);
  writeFileSync(join(out, 'other'), 'hello');
  await assert.rejects(one(out, 'x'), /dedicated/);
});
