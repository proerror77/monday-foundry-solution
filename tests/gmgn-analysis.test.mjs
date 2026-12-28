import assert from 'node:assert/strict';
import test from 'node:test';
import { analyzeWallet } from '../research-pipeline/gmgn/analysis.mjs';

const wallet = '0x' + 'a'.repeat(40);
const input = { chain: 'bsc', wallet };
const ts = 1_800_000_000;
const leg = (side, offset, extra = {}) => ({
  side, token: 'token', tx: 'tx' + offset, ts: ts + offset, flag: 1,
  amount: '123456789123456789.0010', usd: side === 'buy' ? 10 : 12, ...extra,
});
const buy = leg('buy', 0);
const sell = leg('sell', 60, { amount: '123456789123456789.001' });
const bar = (offset, open, volume = 1) => ({ ts: ts + offset, open, volume });

function fixture(activity, bars = []) {
  const requests = [];
  async function provider(op, args) {
    requests.push([op, args]);
    if (op === 'profits') return { rows: [{ wallet, realizedUsd: -45 }] };
    if (op === 'activity') return { rows: activity };
    assert.equal(op, 'bars');
    assert.ok(args.to - args.from <= 1800);
    return { rows: bars.filter(b => args.from <= b.ts && b.ts < args.to) };
  }
  return { requests, provider };
}

test('aligns both legs, ranks by most recent exit and computes equal-size stress without the best', async () => {
  const { provider, requests } = fixture([
    leg('sell', 151), buy, leg('buy', 91), sell,
  ], [bar(30, 100), bar(90, 130), bar(150, 80), bar(210, 60)]);
  const r = await analyzeWallet(provider, { ...input, wallet: wallet.toUpperCase() });
  assert.deepEqual(requests.slice(0, 3).map(([, args]) => args.period), ['7d', '30d', 'all']);
  assert.equal(r.profits['7d'].realizedUsd, -45);
  assert.equal(r.executable, false);
  assert.equal(r.researchOnly, true);
  assert.deepEqual(r.coverage, { sampled: 2, observed: 2, missing: 0, sameBar: 0 });
  assert.deepEqual(r.pairs.map(p => p.entryBarTs - p.buyTs), [59, 30]);
  assert.deepEqual(r.pairs.map(p => p.exitBarTs - p.sellTs), [59, 30]);
  const stress = ratio => ratio * .99 / 1.01 * .997 / 1.003 - 1 - .002;
  assert.equal(r.summary.meanStressedWithoutBest, stress(.75));
  assert.equal(r.summary.meanStressedReturn, (stress(.75) + stress(1.3)) / 2);
  assert.ok(Math.abs(r.summary.meanGrossReturn - .2) < 1e-12);
});

test('excludes partial, transferred, rounded and ambiguous cycles without fetching prices', async () => {
  for (const rows of [
    [], [sell], [buy], [buy, { ...sell, flag: 0 }], [{ ...buy, flag: 0 }, sell],
    [buy, leg('transferIn', 5), sell], [buy, leg('buy', 5, { flag: 0 }), sell],
    [buy, { ...sell, amount: '123456789123456789.002' }], [buy, { ...sell, token: 'other' }],
    [buy, { ...sell, ts }], [buy, { ...sell, tx: buy.tx }],
    [buy, sell, leg('sell', 60, { tx: 'tied' })], [leg('buy', 0, { tx: 'tied' }), buy, sell],
  ]) {
    const { requests, provider } = fixture(rows);
    const r = await analyzeWallet(provider, input);
    assert.equal(r.activity.eligiblePairs, 0);
    assert.equal(r.summary.meanStressedReturn, null);
    assert.equal(requests.length, 4);
  }
});

test('does not substitute neighboring, duplicate, zero-volume or invalid bars', async () => {
  for (const quotes of [[], [bar(30, 2)], [bar(30, 2), bar(60, 3)],
    [bar(30, 2), bar(90, 3, 0)], [bar(30, 0), bar(90, 2)],
    [bar(30, 2), bar(90, 3), bar(90, 4)]]) {
    const r = await analyzeWallet(fixture([buy, sell], quotes).provider, input);
    assert.equal(r.coverage.missing, 1);
    assert.equal(r.summary.meanGrossReturn, null);
    assert.equal(r.summary.meanStressedWithoutBest, null);
  }
});

test('keeps same-bar samples in the denominator without backfilling older cycles', async () => {
  const { requests, provider } = fixture([buy, sell, leg('buy', 95), leg('sell', 96)]);
  const r = await analyzeWallet(provider, { ...input, maxPairs: 1 });
  assert.equal(r.activity.eligiblePairs, 2);
  assert.deepEqual(r.coverage, { sampled: 1, observed: 0, missing: 0, sameBar: 1 });
  assert.equal(requests.length, 4);
});

test('separates long holds into bounded requests and matches by token', async () => {
  const { provider, requests } = fixture([buy, leg('transferOut', 1, { token: 'other' }),
    leg('sell', 8000)], [bar(30, 1), bar(8040, 2)]);
  const r = await analyzeWallet(provider, { ...input, chain: 'sol' });
  assert.equal(requests.length, 6);
  assert.equal(r.summary.meanProxyReturn, 1);
  assert.equal(r.summary.meanStressedWithoutBest, null);
});

test('rejects invalid bounds, mismatched wallet data and propagates provider failures', async () => {
  const { provider, requests } = fixture([]);
  for (const args of [{ chain: 'eth' }, { wallet: '' }, { maxPairs: 0 }, { maxPairs: 6 }, { maxPairs: 1.1 }]) {
    await assert.rejects(analyzeWallet(provider, { ...input, ...args }));
  }
  assert.equal(requests.length, 0);
  await assert.rejects(analyzeWallet(provider, { ...input, wallet: 'other' }), /mismatch/);
  const failure = new Error('rate_limited');
  const retry = fixture([buy, sell]).provider;
  await assert.rejects(analyzeWallet((op, args) => {
    if (op === 'bars') throw failure;
    return retry(op, args);
  }, input), error => error === failure);
});
