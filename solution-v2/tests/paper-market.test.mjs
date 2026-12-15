import assert from 'node:assert/strict';
import { test } from 'node:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { digest, describe, interval, newWindow, policyDigest, reduceScan, sources } from '../integrations/paper-model.mjs';
import { monitorPaperMarket, verifyPaperMarket } from '../integrations/paper-market.mjs';

const start = Date.parse('2024-01-01T00:01:00Z');
const day = 86400000;
function scan(at, prices = [2000, 2000, 2000], size = 1) {
  const replies = prices.map((p, i) => {
    const bid = [[String(p), String(size)]], ask = [[String(p + 0.01), String(size)]];
    return { received: at, body: JSON.stringify(i === 0
      ? { T: at - 50, bids: bid, asks: ask }
      : { retCode: 0, result: { cts: at - 50, s: 'ETHUSDT', b: bid, a: ask } }) };
  });
  return { at, started: at - 100, replies };
}

function apply(state, observation) {
  reduceScan(state, observation, 'paper-test');
  return describe(state, 'paper-test', 'hash');
}

test('cost-adjusted forward signal uses later actual entry and unwind books, benchmarks stay separate', () => {
  const state = newWindow();
  const decision = apply(state, scan(start, [1990, 2010, 2010]));
  assert.equal(decision.strategies[0].signals, 1);
  assert.equal(decision.strategies[1].signals, 0);
  const opened = apply(state, scan(start + interval, [1995, 2005, 2005]));
  assert.equal(opened.strategies[0].roundTrips, 0);
  const { strategies: [cross, basis] } = apply(state, scan(start + interval * 2));
  assert.equal(cross.roundTrips, 1);
  assert.equal(cross.benchmarkRoundTrips, 0);
  assert.equal(cross.latest.benchmark, false);
  assert.deepEqual(cross.latest.legs.map(l => l.entryPrice), [1995.01, 2005]);
  assert.deepEqual(cross.latest.legs.map(l => l.exitPrice), [2000, 2000.01]);
  const expected = 0.01 * (9.98 - 8000.02 * 0.0007);
  assert.ok(Math.abs(cross.netUsdt - expected) < 1e-10);
  assert.equal(basis.roundTrips, 0);
  assert.equal(basis.netUsdt, 0);
  assert.equal(basis.benchmarkRoundTrips, 1);
  assert.ok(basis.benchmarkNetUsdt < 0);
});

test('bad clocks, crossing, wrong market, missing books and stale frames cannot start the clock', () => {
  const state = newWindow();
  for (const patch of [{ cts: start - 5001 }, { cts: start + 501 }, { cts: start - 3000 },
    { b: [['2500', '1']] }, { s: 'BTCUSDT' }, { a: [] }, { a: [['NaN', '1']] }]) {
    const observation = scan(start), raw = JSON.parse(observation.replies[1].body);
    Object.assign(raw.result, patch);
    observation.replies[1].body = JSON.stringify(raw);
    assert.equal(apply(state, observation).startedAt, null);
  }
  const missing = scan(start);
  missing.replies[1] = { error: 'timeout' };
  assert.equal(apply(state, missing).startedAt, null);
});

test('insufficient quantity or skipped scan cannot fabricate a fill or a completed unwind', () => {
  const state = newWindow();
  apply(state, scan(start, [1990, 2010, 2000]));
  const thin = apply(state, scan(start + interval, undefined, 0.009));
  assert.equal(thin.strategies[0].unfilled, 1);
  apply(state, scan(start + 2 * interval, [2010, 1990, 2000]));
  apply(state, scan(start + 3 * interval));
  const late = apply(state, scan(start + 5 * interval));
  assert.equal(late.strategies[0].unresolved, 1);
  assert.equal(late.strategies[0].roundTrips, 0);
  assert.equal(late.strategies[0].netUsdt, 0);
});

test('24h test requires elapsed time, populated time slots and bounded missing intervals', () => {
  const state = newWindow();
  for (let offset = 0; offset < day; offset += interval) reduceScan(state, scan(start + offset), 'paper-test');
  assert.equal(describe(state, 'run', 'hash').accepted, false);
  const summary = apply(state, scan(start + day));
  assert.equal(summary.terminal, true);
  assert.equal(summary.coverage, 1);
  assert.equal(summary.accepted, true);
  const gap = newWindow();
  for (let i = 0; i < 3; i++) apply(gap, scan(start + i * interval));
  const outage = apply(gap, scan(start + day));
  assert.equal(outage.terminal, true);
  assert.equal(outage.accepted, false);
  assert.ok(outage.maxGapMs > 120000);
});

function fixture(t) {
  const out = mkdtempSync(join(tmpdir(), 'monday-paper-'));
  t.after(() => rmSync(out, { recursive: true, force: true }));
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    assert.equal(options.redirect, 'error');
    assert.equal(options.method, undefined);
    assert.equal(options.headers, undefined);
    const index = sources.findIndex(s => s.url === url);
    assert.ok(index >= 0);
    return new Response(scan(Date.now()).replies[index].body);
  });
  return out;
}

test('writer resumes the same run, rejects concurrent writers and validates the whole journal', async t => {
  const out = fixture(t);
  const first = await monitorPaperMarket(out, { once: true });
  assert.equal(first.current.validScans, 1);
  assert.equal(first.current.policyDigest, policyDigest);
  const lock = new DatabaseSync(join(out, '.writer'));
  lock.exec('BEGIN EXCLUSIVE');
  await assert.rejects(monitorPaperMarket(out, { once: true }), /locked/);
  lock.close();
  // Stop on restart before a second request. The journal remains authoritative.
  await monitorPaperMarket(out, { signal: AbortSignal.abort() });
  writeFileSync(join(out, 'status.json'), '{"accepted":true}');
  assert.deepEqual(verifyPaperMarket(out), first.current);
  await assert.rejects(monitorPaperMarket(out, { signal: AbortSignal.abort() }), /Invalid paper journal/);
  writeFileSync(join(out, 'status.json'), JSON.stringify(first));
  const db = new DatabaseSync(join(out, 'paper.sqlite'));
  const extra = scan(Date.now()); extra.started = extra.at;
  const hash = digest([first.hash, 2, extra]);
  db.prepare('INSERT INTO samples VALUES (2,?,?)').run(JSON.stringify(extra), hash);
  assert.equal(verifyPaperMarket(out).scans, 2);
  await monitorPaperMarket(out, { signal: AbortSignal.abort() });
  db.exec("UPDATE samples SET payload='{}' WHERE sequence=1");
  db.close();
  assert.throws(() => verifyPaperMarket(out), /Invalid paper journal/);
  await assert.rejects(monitorPaperMarket(out, { once: true }), /Invalid paper journal/);
});
