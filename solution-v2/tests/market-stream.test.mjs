import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, renameSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { verifyMarketSnapshot } from '../integrations/market-reception.mjs';
import { streamMarket } from '../integrations/market-stream.mjs';

const read = out => JSON.parse(readFileSync(join(out, 'status.json')));
function setup(t) {
  const out = mkdtempSync(join(tmpdir(), 'monday-stream-'));
  t.after(() => rmSync(out, { recursive: true, force: true }));
  let trade = 0;
  const fetchImpl = async () => Response.json([{
    coin: 'ETH', tid: ++trade, time: 1710000000000, px: '1000.50', sz: '1', side: 'B',
  }]);
  return { out, once: true, markets: ['hyperliquid'], fetchImpl };
}

test('a poll publishes a complete verified capture and restart preserves the previous bytes', async t => {
  const options = setup(t);
  const { out } = options;
  const first = await streamMarket(options);
  assert.deepEqual(read(out), first);
  const { latest } = first.markets.hyperliquid;
  assert.equal(first.state, 'stopped');
  assert.equal(latest.eventId, '1');
  assert.equal(latest.dir, 'captures/hyperliquid/' + latest.hash);
  const original = verifyMarketSnapshot(join(out, latest.dir));
  const next = await streamMarket(options);
  assert.equal(next.markets.hyperliquid.captures, 2);
  assert.equal(next.markets.hyperliquid.gaps, 1);
  assert.equal(next.markets.hyperliquid.latest.eventId, '2');
  assert.deepEqual(verifyMarketSnapshot(join(out, latest.dir)), original);
  const current = next.markets.hyperliquid.latest;
  writeFileSync(join(out, current.dir, current.hash + '.json'), 'altered');
  await assert.rejects(streamMarket(options), /digest mismatch/);
});

test('market errors stay separate and cannot replace prior evidence or store source messages', async t => {
  const options = setup(t);
  options.markets.push('coinbase');
  const fetchImpl = async (url, opts) => url.includes('coinbase')
    ? new Response('', { status: 429 }) : options.fetchImpl(url, opts);
  const first = await streamMarket({ ...options, fetchImpl });
  assert.equal(first.markets.coinbase.lastFailure, 'Market source HTTP 429');
  assert.equal(first.markets.coinbase.gaps, 1);
  assert.equal(first.markets.hyperliquid.state, 'ok');
  const next = await streamMarket({ ...options, fetchImpl: async () => { throw new Error('private text'); } });
  assert.equal(next.markets.coinbase.consecutiveFailures, 2);
  assert.equal(next.markets.hyperliquid.state, 'error');
  assert.deepEqual(next.markets.hyperliquid.latest, first.markets.hyperliquid.latest);
  assert.ok(!JSON.stringify(next).includes('private text'));
});

test('a stalled request leaves other polls running, blocks a second writer and aborts cleanly', async t => {
  const options = setup(t);
  const stop = new AbortController();
  options.markets.push('coinbase');
  const fetchImpl = (url, opts) => {
    if (!url.includes('coinbase')) return options.fetchImpl(url, opts);
    return new Promise((_, reject) => opts.signal.addEventListener('abort', () => reject(opts.signal.reason), { once: true }));
  };
  const task = streamMarket({ ...options, fetchImpl, once: false, intervalMs: 1000, signal: stop.signal });
  try {
    await assert.rejects(streamMarket(options), /already running/);
    for (let i = 0; i < 60 && read(options.out).markets.hyperliquid.captures < 2; i++) await sleep(50);
    const status = read(options.out);
    assert.equal(status.state, 'running');
    assert.equal(status.markets.coinbase.captures, 0);
    assert.ok(status.markets.hyperliquid.captures >= 2);
    assert.ok(Date.parse(status.heartbeatAt) > Date.parse(status.startedAt));
  } finally {
    stop.abort();
    await task;
  }
  assert.equal(read(options.out).state, 'stopped');
  await streamMarket(options);
});

test('storage quota survives restart and never removes published evidence', async t => {
  const options = setup(t);
  const first = await streamMarket(options);
  await assert.rejects(streamMarket({ ...options, maxBytes: first.bytes + 1 }), /storage limit/);
  const after = read(options.out);
  assert.equal(after.state, 'blocked');
  assert.equal(after.reason, 'storage-limit');
  assert.equal(after.bytes, first.bytes);
  assert.deepEqual(after.markets.hyperliquid.latest, first.markets.hyperliquid.latest);
  assert.equal(readdirSync(join(options.out, 'captures/hyperliquid')).length, 1);
  verifyMarketSnapshot(join(options.out, after.markets.hyperliquid.latest.dir));
  assert.ok(!readdirSync(options.out).includes('.staging'));
});

test('invalid options or an unrelated directory cannot claim the capture area', async t => {
  const options = setup(t);
  const file = join(options.out, '.staging');
  writeFileSync(file, 'other writer');
  for (const changes of [{ intervalMs: 0 }, { markets: ['..'] }, { markets: [] }, { maxBytes: Infinity }]) {
    await assert.rejects(streamMarket({ ...options, ...changes }), /configuration/);
  }
  await assert.rejects(streamMarket(options), /dedicated/);
  assert.equal(readFileSync(file, 'utf8'), 'other writer');
});

test('a timeout schedules independent backoff and a later sample clears the error state', async t => {
  const options = setup(t);
  const stop = new AbortController();
  const task = streamMarket({
    ...options, once: false, intervalMs: 1000, signal: stop.signal,
    fetchImpl: async () => { throw new DOMException('Timed out', 'TimeoutError'); },
  });
  try {
    for (let i = 0; i < 50 && !read(options.out).markets.hyperliquid.lastFailure; i++) await sleep(10);
    const row = read(options.out).markets.hyperliquid;
    assert.equal(row.lastFailure, 'timeout');
    assert.ok(Date.parse(row.nextAt) - Date.parse(row.lastFailureAt) >= 2000);
  } finally {
    stop.abort();
    await task;
  }
  const { markets: { hyperliquid } } = await streamMarket(options);
  assert.equal(hyperliquid.state, 'ok');
  assert.equal(hyperliquid.consecutiveFailures, 0);
  assert.equal(hyperliquid.gaps, 1);
});

test('restart rejects a status timestamp that conflicts with the verified capture', async t => {
  const options = setup(t);
  const status = await streamMarket(options);
  status.markets.hyperliquid.latest.eventTime = '2040-01-01T00:00:00.000Z';
  writeFileSync(join(options.out, 'status.json'), JSON.stringify(status));
  await assert.rejects(streamMarket(options), /capture identity/);
});

test('a fetch ignoring the poll deadline blocks the worker without retrying or publishing late data', { timeout: 5000 }, async t => {
  const options = setup(t);
  const timeout = AbortSignal.timeout.bind(AbortSignal);
  t.mock.method(AbortSignal, 'timeout', ms => timeout(ms === 45000 ? 10 : ms));
  let finish, attempts = 0;
  const fetchImpl = () => new Promise(resolve => { attempts++; finish = resolve; });
  await assert.rejects(streamMarket({ ...options, fetchImpl, once: false }), /ignored cancellation/);
  assert.equal(attempts, 1);
  const status = read(options.out);
  assert.equal(status.state, 'blocked');
  assert.equal(status.reason, 'stalled-poll');
  assert.equal(status.markets.hyperliquid.lastFailure, 'timeout');
  assert.equal(status.markets.hyperliquid.gaps, 1);
  assert.equal(status.markets.hyperliquid.captures, 0);
  t.mock.restoreAll();
  const restarted = await streamMarket(options);
  finish(await options.fetchImpl());
  await sleep(10);
  assert.deepEqual(read(options.out), restarted);
  assert.equal(readdirSync(join(options.out, 'captures/hyperliquid')).length, 1);
});

test('shutdown releases the lock even when a response body ignores cancellation', { timeout: 5000 }, async t => {
  const options = setup(t);
  const stop = new AbortController();
  const fetchImpl = async () => ({
    ok: true,
    arrayBuffer() {
      stop.abort();
      return new Promise(() => {});
    },
  });
  await assert.rejects(streamMarket({ ...options, signal: stop.signal, fetchImpl }), /ignored cancellation/);
  assert.equal(read(options.out).reason, 'stalled-poll');
  assert.equal((await streamMarket(options)).markets.hyperliquid.captures, 1);
});

test('rolling mode must start fresh and cannot switch modes on restart', async t => {
  for (const rolling of [false, true]) {
    const options = setup(t);
    const first = await streamMarket({ ...options, rolling });
    await assert.rejects(streamMarket({ ...options, rolling: !rolling }), /retention mode/);
    assert.deepEqual(read(options.out), first);
    verifyMarketSnapshot(join(options.out, first.markets.hyperliquid.latest.dir));
  }
  const options = setup(t);
  writeFileSync(join(options.out, 'unrelated'), 'keep');
  await assert.rejects(streamMarket({ ...options, rolling: true }), /empty dedicated/);
  await assert.rejects(streamMarket({ ...options, rolling: 'false' }), /configuration/);
});

test('rolling restart retires only the oldest verified capture and counts the remaining files', async t => {
  const options = { ...setup(t), rolling: true };
  const root = join(options.out, 'captures/hyperliquid');
  const hashes = [];
  for (let i = 0; i < 60; i++) hashes.push((await streamMarket(options)).markets.hyperliquid.latest.hash);
  const full = read(options.out);
  assert.deepEqual(full.markets.hyperliquid.retained, hashes);
  await assert.rejects(streamMarket({ ...options, maxBytes: full.bytes + 1 }), /storage limit/);
  assert.deepEqual(readdirSync(root).sort(), hashes.slice().sort());
  const rotated = await streamMarket(options);
  const row = rotated.markets.hyperliquid;
  assert.equal(rotated.format, 'monday.market-stream.rolling.v1');
  assert.equal(row.captures, 61);
  assert.deepEqual(row.retained, [...hashes.slice(1), row.latest.hash]);
  assert.deepEqual(readdirSync(root).sort(), row.retained.slice().sort());
  verifyMarketSnapshot(join(options.out, row.latest.dir));
  const restarted = await streamMarket({ ...options, fetchImpl: async () => new Response('', { status: 429 }) });
  assert.equal(restarted.bytes, rotated.bytes);
  assert.deepEqual(restarted.markets.hyperliquid.retained, row.retained);
});

test('rolling expiry rejects tampering, protects latest and recovers a partial retirement', async t => {
  const options = { ...setup(t), rolling: true };
  const { out } = options;
  const root = join(out, 'captures/hyperliquid');
  const first = (await streamMarket(options)).markets.hyperliquid.latest;
  for (let i = 1; i < 60; i++) await streamMarket(options);
  const oldest = join(out, first.dir);
  const foreign = join(oldest, 'other');
  writeFileSync(foreign, 'keep');
  await assert.rejects(streamMarket(options), /Unexpected rolling file/);
  assert.equal(readFileSync(foreign, 'utf8'), 'keep');
  const blocked = read(out);
  const row = blocked.markets.hyperliquid;
  assert.equal(row.expiring, first.hash);
  verifyMarketSnapshot(join(out, row.latest.dir));
  unlinkSync(foreign);
  const evidence = join(oldest, first.hash + '.json');
  const original = readFileSync(evidence);
  writeFileSync(evidence, 'altered');
  await assert.rejects(streamMarket(options), /digest mismatch/);
  assert.equal(readFileSync(evidence, 'utf8'), 'altered');
  unlinkSync(evidence);
  symlinkSync(join(out, 'status.json'), evidence);
  await assert.rejects(streamMarket(options), /Unexpected stream entry/);
  unlinkSync(evidence);
  writeFileSync(evidence, original);
  row.expiring = row.latest.hash;
  writeFileSync(join(out, 'status.json'), JSON.stringify(blocked));
  await assert.rejects(streamMarket(options), /Bad rolling window/);
  verifyMarketSnapshot(join(out, row.latest.dir));
  row.expiring = first.hash;
  writeFileSync(join(out, 'status.json'), JSON.stringify(blocked));
  const retired = join(root, '.expiring-' + first.hash);
  renameSync(oldest, retired);
  unlinkSync(join(retired, 'manifest-index.json'));
  const resumed = await streamMarket(options);
  assert.equal(resumed.markets.hyperliquid.captures, 62);
  assert.equal(resumed.markets.hyperliquid.expiring, undefined);
  assert.deepEqual(readdirSync(root).sort(), resumed.markets.hyperliquid.retained.slice().sort());
  verifyMarketSnapshot(join(out, resumed.markets.hyperliquid.latest.dir));
});

test('restart never recursively removes foreign staging contents', async t => {
  const options = { ...setup(t), rolling: true };
  await streamMarket(options);
  const dir = join(options.out, '.staging');
  mkdirSync(dir);
  writeFileSync(join(dir, 'foreign'), 'preserve');
  await assert.rejects(streamMarket(options), /Unexpected market staging file/);
  assert.equal(readFileSync(join(dir, 'foreign'), 'utf8'), 'preserve');
});
