import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { decodeSocket, recordSocketEvent, socketJournal } from '../integrations/market-sockets.mjs';

const time = 1797337109000;
const price = '1401.13';
const size = '0.1';

test('distinguish aggregate prints from maker-side Coinbase and shield native identities', () => {
  const data = { type: 'match', product_id: 'ETH-USD', trade_id: 123, side: 'sell', price, size, time: new Date(time).toISOString() };
  assert.equal(decodeSocket('coinbase', data)[0].takerSide, 'buy');
  assert.deepEqual(decodeSocket('coinbase', { ...data, type: 'last_match' }), []);
  const entry = { e: 'aggTrade', a: 76, s: 'ETHUSDT', T: time, p: price, q: size, m: true };
  for (const venue of ['binance', 'aster']) {
    const [e] = decodeSocket(venue, entry);
    assert.equal(e.kind, 'aggregateTrade');
    assert.equal(e.takerSide, 'sell');
    assert.throws(() => decodeSocket(venue, { ...entry, m: 'false' }));
    assert.throws(() => decodeSocket(venue, { ...entry, s: 'BTCUSDT' }));
    assert.throws(() => decodeSocket(venue, { ...entry, T: time / 1000 }));
  }
  const data2 = { channel: 'trades', data: [{ coin: 'ETH', side: 'B', px: price, sz: size, tid: 52, time, users: ['private'] }] };
  assert.equal(JSON.stringify(decodeSocket('hyperliquid', data2)).includes('private'), false);
  const trades = [{ market_kind: 'perps', market_symbol: 'ETH', market_id: 0, trade_id_str: '12345',
    size, price, timestamp: time, is_maker_ask: false, ask_account_id: 25 }];
  const frame = { type: 'update/trade', channel: 'trade:0', trades };
  assert.equal(decodeSocket('lighter', frame)[0].takerSide, 'sell');
  assert.deepEqual(decodeSocket('lighter', { ...frame, type: 'subscribed/trade' }), []);
  assert.throws(() => decodeSocket('lighter', { ...frame, channel: 'trade:1' }));
});

test('check order book market, quantity units and every item in a batch', () => {
  const bybit = { topic: 'publicTrade.ETHUSDT', data: [{ i: '123-abc', s: 'ETHUSDT', p: price, v: size, S: 'Sell', T: time }] };
  assert.equal(decodeSocket('bybit', bybit)[0].sizeUnit, 'ETH');
  assert.throws(() => decodeSocket('bybit', { ...bybit, data: [...bybit.data, { ...bybit.data[0], p: '0' }] }));
  const bitget = { arg: { channel: 'trade', instType: 'USDT-FUTURES', instId: 'ETHUSDT' },
    data: [{ tradeId: '123', ts: String(time), price, size, side: 'buy' }] };
  assert.equal(decodeSocket('bitget', bitget)[0].tradeId, '123');
  assert.throws(() => decodeSocket('bitget', { ...bitget, arg: { ...bitget.arg, instType: 'SPOT' } }));
  const okx = { arg: { channel: 'trades', instId: 'ETH-USDT-SWAP' },
    data: [{ instId: 'ETH-USDT-SWAP', tradeId: '456', ts: String(time), px: price, sz: size, side: 'sell' }] };
  const [unknown] = decodeSocket('okx', okx);
  assert.equal(unknown.sizeUnit, 'contracts');
  assert.equal(unknown.kind, 'aggregateTrade');
  assert.equal(unknown.matchCount, undefined);
  const withCount = count => decodeSocket('okx', { ...okx, data: [{ ...okx.data[0], count }] })[0];
  assert.equal(withCount('3').matchCount, 3);
  assert.equal(withCount('3').lastTradeId, '456');
  for (const invalid of [null, '0', '-1', '1.5', '9007199254740993']) assert.throws(() => withCount(invalid));
  assert.throws(() => decodeSocket('okx', { ...okx, arg: { ...okx.arg, instId: 'ETH-USDT' } }));
});

test('bind subscriptions to chain identity and preserve tentative fork evidence', () => {
  const session = {};
  const sent = [];
  const feed = m => decodeSocket('base', { jsonrpc: '2.0', ...m }, session, x => sent.push(x));
  assert.throws(() => feed({ id: 1, result: '0x1' }));
  assert.throws(() => feed({ id: 2, result: '0x01' }));
  feed({ id: 1, result: '0x2105' });
  assert.deepEqual(sent[0].params, ['newHeads']);
  feed({ id: 2, result: '0x01' });
  const result = { number: '0x12', hash: '0x' + 'a'.repeat(64), parentHash: '0x' + 'b'.repeat(64), timestamp: '0x65ff0011' };
  const head = subscription => feed({ method: 'eth_subscription', params: { subscription, result } });
  assert.throws(() => head('0x02'));
  assert.equal(head('0x01')[0].finalized, false);
  assert.equal(head('0x01')[0].chainId, 'eip155:8453');
});

test('cache bounds, restart and exclusive writer preserve distinct segments', t => {
  const out = mkdtempSync(join(tmpdir(), 'monday-sockets-'));
  t.after(() => rmSync(out, { recursive: true }));
  const j = socketJournal(out, 20);
  try {
    assert.throws(() => socketJournal(out));
    for (let index = 1; index <= 20; index++) j.append({ index });
    j.persist({ state: 'running' });
  } finally { j.close(); }
  assert.equal(readdirSync(out).filter(f => f.endsWith('.jsonl')).length, 16);
  const next = socketJournal(out);
  try { next.append({ index: 21 }); next.persist({ state: 'stopped' }); } finally { next.close(); }
  const status = JSON.parse(readFileSync(join(out, 'status.json'), 'utf8'));
  assert.equal(status.segment, 'events-000000000021.jsonl');
  assert.equal(JSON.parse(readFileSync(join(out, status.segment), 'utf8')).index, 21);
  writeFileSync(join(out, 'unrelated'), '');
  assert.throws(() => socketJournal(out));
});

test('exclude startup history, reconnect duplicates and clock anomalies from live freshness', () => {
  const row = { state: 'waiting', events: 0, freshEvents: 0, delayedEvents: 0, replays: 0 };
  const records = [];
  const seen = new Set();
  const record = (tradeId, age, opened = time - 1000) => recordSocketEvent('hyperliquid', row,
    { append: item => records.push(item) }, seen, { kind: 'trade', tradeId, eventTime: new Date(time - age).toISOString() }, time, opened);
  assert.equal(record('1', 52435), false);
  assert.equal(record('2', 1200), false);
  assert.equal(record('3', -2000), false);
  assert.equal(row.lastFreshAt, undefined);
  assert.equal(row.state, 'waiting');
  assert.equal(record('4', -133), true);
  assert.equal(row.state, 'receiving');
  row.state = 'waiting';
  assert.equal(record('4', -133, time), false);
  assert.equal(row.state, 'waiting');
  assert.deepEqual(records.map(r => r.fresh), [false, false, false, true]);
  assert.deepEqual([row.events, row.freshEvents, row.delayedEvents, row.replays], [4, 1, 3, 1]);
});
