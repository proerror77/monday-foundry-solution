import assert from 'node:assert/strict';
import test from 'node:test';
import { assertAddress, createProvider } from '../research-pipeline/gmgn/provider.mjs';

const chain = 'bsc';
const wallet = '0x' + 'a'.repeat(40);
const token = '0x' + 'b'.repeat(40);
const tx = '0x' + 'c'.repeat(64);
const ts = 1_800_000_000;
const profits = { chain, wallets: [wallet], period: '30d' };
const pnl = { wallet_address: wallet, realized_profit: '6.5', unrealized_profit: '-2',
  realized_profit_cost: '10', total_realized_profit_cost: '300', buy: 10, sell: 12 };
const bars = { chain, token, from: ts, to: ts + 30 };
const bar = { time: ts * 1000, open: '0.05', volume: '90' };
const leg = { chain, wallet, token: { address: token }, tx_hash: tx, timestamp: ts,
  event_type: 'buy', token_amount: '123456789123456789.123', cost_usd: '10', is_open_or_close: 1 };
const track = { chain, source: 'smartmoney', limit: 3 };
const item = { maker: wallet, transaction_hash: tx, timestamp: ts, side: 'sell', base_address: token, token_amount: 1 };
const invalid = { code: 'GMGN_INVALID_RESPONSE' };

function stub(payload, calls = []) {
  return createProvider({ run: async (bin, args, options) => {
    calls.push({ bin, args, options });
    return { stdout: JSON.stringify(payload) };
  } });
}

test('Only bounded, typed read operations reach the CLI', async () => {
  const calls = [];
  const run = stub({}, calls);
  for (const [op, args] of [
    ['swap', {}], ['info', {}], ['__proto__', {}], ['discover', null],
    ['discover', { ...track, chain: 'eth' }], ['discover', { ...track, source: 'swap' }],
    ['discover', { ...track, limit: 101 }], ['discover', { ...track, limit: 0 }],
    ['profits', { ...profits, wallets: [] }], ['profits', { ...profits, wallets: [wallet, wallet.toUpperCase()] }],
    ['profits', { ...profits, wallets: Array(11).fill(wallet) }], ['profits', { ...profits, period: '1d' }],
    ['activity', { chain, wallet: '--raw' }], ['activity', { chain, wallet, command: 'swap' }],
    ['bars', { ...bars, resolution: '1s' }], ['bars', { ...bars, to: ts + 1801 }],
    ['bars', { ...bars, from: ts * 1000 }], ['bars', { ...bars, to: ts }],
  ]) await assert.rejects(run(op, { ...args, chain: args?.chain ?? chain }), { code: 'GMGN_INVALID_INPUT' });
  assert.equal(calls.length, 0);
  assert.equal(assertAddress(chain, wallet.toUpperCase()), wallet);
  assert.equal(assertAddress('sol', '1'.repeat(32)), '1'.repeat(32));
  assert.equal(assertAddress('sol', 'So11111111111111111111111111111111111111112'), 'So11111111111111111111111111111111111111112');
  for (const v of ['1'.repeat(44), '0'.repeat(32), 'z'.repeat(44), '2'.repeat(32)]) {
    assert.throws(() => assertAddress('sol', v), { code: 'GMGN_INVALID_INPUT' });
  }
});

test('Pacing precedes each CLI request and cancellation during the wait prevents launch', async () => {
  const calls = [];
  const controller = new AbortController();
  let cancel = false;
  const provider = createProvider({
    wait: async (ms, _value, { signal }) => {
      calls.push([ms, signal]);
      if (cancel) controller.abort();
    },
    run: async () => {
      calls.push('run');
      return { stdout: JSON.stringify({ list: [pnl] }) };
    },
  });
  const { signal } = controller;
  await provider('profits', profits, signal);
  await provider('profits', profits, signal);
  cancel = true;
  await assert.rejects(provider('profits', profits, signal), { name: 'AbortError' });
  assert.deepEqual(calls, [[700, signal], 'run', [700, signal], 'run', [700, signal]]);
});

test('Discovery counts distinct legs by maker and suppresses unrelated metadata', async () => {
  const calls = [];
  const rows = [item, { ...item, side: 'buy' }, { ...item, timestamp: ts + 1, transaction_hash: '0x' + 'd'.repeat(64) }];
  const { signal } = new AbortController();
  const result = await stub({ list: rows }, calls)('discover', track, signal);
  assert.equal(calls[0].options.signal, signal);
  assert.deepEqual(result, { wallets: [{ wallet, events: 3, lastAt: ts + 1 }], events: 3 });
  assert.equal(calls[0].bin, 'gmgn-cli');
  assert.equal(calls[0].options.shell, false);
  assert.deepEqual(calls[0].args, ['track', 'smartmoney', '--chain', chain, '--limit', '3', '--raw']);
  await assert.rejects(stub({ list: [item, item] })('discover', track), invalid);
  await assert.rejects(stub({ list: [{ ...item, timestamp: ts * 1000 }] })('discover', track), invalid);
});

test('P&L requires each requested wallet exactly once and uses selected-period cost', async () => {
  const calls = [];
  assert.deepEqual(await stub({ list: [pnl] }, calls)('profits', profits), {
    rows: [{ wallet, realizedUsd: 6.5, unrealizedUsd: -2, costUsd: 10, buys: 10, sells: 12 }],
  });
  assert.deepEqual(calls[0].args, ['portfolio', 'profits', '--chain', chain, '--wallet', wallet, '--period', '30d', '--raw']);
  for (const patch of [{ wallet_address: token }, { realized_profit: 'NaN' }, { buy: -1 },
    { period: 'all' }, { realized_profit_cost: null }, { realized_profit_cost: '9007199254740993' }]) {
    await assert.rejects(stub({ list: [{ ...pnl, ...patch }] })('profits', profits), invalid);
  }
  const batch = { ...profits, wallets: [wallet, token] };
  for (const list of [[pnl, pnl], [pnl]]) await assert.rejects(stub({ list })('profits', batch), invalid);
});

test('Activity preserves precise amounts and transfer barriers on a single page', async () => {
  const calls = [];
  const transfer = { ...leg, event_type: 'transferIn', token_amount: undefined, cost_usd: undefined };
  const run = stub({ activities: [leg, transfer], next: 'private-cursor' }, calls);
  assert.deepEqual(await run('activity', { chain, wallet }), { rows: [
    { token, tx, ts, side: 'buy', amount: leg.token_amount, usd: 10, flag: 1 },
    { token, tx, ts, side: 'transferIn' },
  ] });
  assert.deepEqual(calls[0].args, ['portfolio', 'activity', '--chain', chain, '--wallet', wallet, '--limit', '100', '--raw']);
  for (const patch of [{ wallet: token }, { chain: 'sol' }, { token_amount: 1 }, { token_amount: '1e8' },
    { is_open_or_close: null }, { tx_hash: 'missing' }, { type: 'sell' }]) {
    await assert.rejects(stub({ activities: [{ ...leg, ...patch }] })('activity', { chain, wallet }), invalid);
  }
});

test('30-second bars convert milliseconds, preserve zero volume and reject conflicts', async () => {
  const calls = [];
  const run = stub({ list: [{ ...bar, time: (ts + 30) * 1000, volume: '0' }, bar] }, calls);
  assert.deepEqual(await run('bars', bars), { rows: [{ ts, open: .05, volume: 90 }, { ts: ts + 30, open: .05, volume: 0 }] });
  assert.deepEqual(calls[0].args, ['market', 'kline', '--chain', chain, '--address', token,
    '--resolution', '30s', '--from', String(ts), '--to', String(ts + 30), '--raw']);
  for (const list of [[bar, bar], [{ ...bar, time: ts }], [{ ...bar, time: (ts + 60) * 1000 }],
    [{ ...bar, volume: '-1' }], [{ ...bar, open: '0' }]]) {
    await assert.rejects(stub({ list })('bars', bars), invalid);
  }
});

test('CLI failures are sanitized and never retried', async () => {
  let count = 0;
  for (const [payload, code] of [
    [new Error('secret'), 'GMGN_UNAVAILABLE'],
    [Object.assign(new Error('secret'), { stderr: 'secret HTTP 429 (~31s remaining)' }), 'GMGN_RATE_LIMITED'],
    ['secret', 'GMGN_INVALID_RESPONSE'],
    ['{"code":403,"list":[],"message":"secret"}', 'GMGN_INVALID_RESPONSE'],
    ['{"error":"RATE_LIMIT_EXCEEDED"}', 'GMGN_RATE_LIMITED'],
    ['{"list":[null]}', 'GMGN_INVALID_RESPONSE'],
  ]) {
    const run = createProvider({ run: async () => {
      count++;
      if (payload instanceof Error) throw payload;
      return { stdout: payload };
    } });
    await assert.rejects(run('profits', profits), error => {
      assert.equal(error.code, code);
      assert.ok(!error.stack.includes('secret'));
      if (payload.stderr) assert.equal(error.retryAfterSeconds, 31);
      return true;
    });
  }
  assert.equal(count, 6);
});
