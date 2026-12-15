// Public transport observations only. A live socket never certifies uninterrupted coverage.
import { closeSync, existsSync, fsyncSync, lstatSync, mkdirSync, openSync, readFileSync, readdirSync,
  renameSync, unlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';

const feeds = {
  coinbase: ['ws-feed.exchange.coinbase.com', { type: 'subscribe', product_ids: ['ETH-USD'], channels: ['matches', 'heartbeat'] }],
  binance: ['fstream.binance.com/market/ws/ethusdt@aggTrade'],
  aster: ['fstream.asterdex.com/ws/ethusdt@aggTrade'],
  bybit: ['stream.bybit.com/v5/public/linear', { op: 'subscribe', args: ['publicTrade.ETHUSDT'] }, { op: 'ping' }],
  okx: ['ws.okx.com/ws/v5/public', { op: 'subscribe', args: [{ channel: 'trades', instId: 'ETH-USDT-SWAP' }] }, 'ping'],
  bitget: ['ws.bitget.com/v2/ws/public', { op: 'subscribe', args: [{ instType: 'USDT-FUTURES', channel: 'trade', instId: 'ETHUSDT' }] }, 'ping'],
  hyperliquid: ['api.hyperliquid.xyz/ws', { method: 'subscribe', subscription: { type: 'trades', coin: 'ETH' } }, { method: 'ping' }],
  lighter: ['mainnet.zklighter.elliot.ai/stream?readonly=true', { type: 'subscribe', channel: 'trade/0' }],
};

const chains = {
  ethereum: [1, 'ethereum'], bsc: [56, 'bsc'], base: [8453, 'base'],
  arbitrum: [42161, 'arbitrum-one'], optimism: [10, 'optimism'], polygon: [137, 'polygon-bor'],
};
const rpc = (id, method, params = []) => ({ jsonrpc: '2.0', id, method, params });
for (const [name, [, host]] of Object.entries(chains)) feeds[name] = [host + '-rpc.publicnode.com', rpc(1, 'eth_chainId')];

const now = () => new Date().toISOString();
const check = ok => { if (!ok) throw new Error('Invalid public socket message'); };
const positive = x => typeof x === 'string' && /^\d{1,60}(\.\d{1,48})?$/.test(x) && /[1-9]/.test(x);
const invert = side => {
  check(['buy', 'sell'].includes(side));
  return side === 'buy' ? 'sell' : 'buy';
};

function trade(venue, id, time, price, size, takerSide) {
  check((typeof id === 'string' && /^[a-zA-Z0-9_-]{1,120}$/.test(id)) || (Number.isSafeInteger(id) && id > 0));
  check(['number', 'string'].includes(typeof time) && /^\d{13}$/.test(time));
  check(positive(price) && positive(size) && ['buy', 'sell'].includes(takerSide));
  const symbol = ['hyperliquid', 'lighter'].includes(venue) ? 'ETH' : venue === 'okx' ? 'ETH-USDT-SWAP' : 'ETHUSDT';
  const instrumentId = venue === 'coinbase' ? 'src:market:coinbase-exchange:ETH-USD' : 'src:market:' + venue + ':perpetual:' + symbol;
  return {
    kind: ['binance', 'aster', 'okx'].includes(venue) ? 'aggregateTrade' : 'trade', instrumentId, tradeId: String(id),
    eventTime: new Date(Number(time)).toISOString(), price, size, sizeUnit: venue === 'okx' ? 'contracts' : 'ETH', takerSide,
  };
}

function head(name, m, session, send) {
  const [chain] = chains[name];
  check(m.jsonrpc === '2.0' && !m.error);
  if (m.id === 1) {
    check(!session.bound && m.result === '0x' + chain.toString(16));
    session.bound = true;
    send(rpc(2, 'eth_subscribe', ['newHeads']));
    return [];
  }
  if (m.id === 2) {
    check(session.bound && !session.subscription && /^0x[0-9a-f]+$/.test(m.result));
    session.subscription = m.result;
    return [];
  }
  check(session.subscription && m.method === 'eth_subscription' && m.params?.subscription === session.subscription);
  const { number, hash, parentHash, timestamp } = m.params.result;
  check([hash, parentHash].every(h => /^0x[0-9a-f]{64}$/.test(h)));
  check([number, timestamp].every(x => /^0x[0-9a-f]{1,12}$/.test(x)));
  return [{ kind: 'head', chainId: 'eip155:' + chain, height: Number(number), hash, parentHash,
    eventTime: new Date(Number(timestamp) * 1000).toISOString(), finalized: false }];
}

export function decodeSocket(name, m, session = {}, send = () => {}) {
  check(Object.hasOwn(feeds, name) && m && !m.error && m.type !== 'error' && m.event !== 'error' && m.success !== false);
  if (Object.hasOwn(chains, name)) return head(name, m, session, send);
  const print = (...args) => trade(name, ...args);
  if (name === 'coinbase' && m.type === 'match') {
    check(m.product_id === 'ETH-USD');
    return [print(m.trade_id, Date.parse(m.time), m.price, m.size, invert(m.side))];
  }
  if (name === 'binance' || name === 'aster') {
    check(m.e === 'aggTrade' && m.s === 'ETHUSDT' && typeof m.m === 'boolean');
    return [print(m.a, m.T, m.p, m.q, m.m ? 'sell' : 'buy')];
  }
  if (name === 'bybit' && m.data) {
    check(m.topic === 'publicTrade.ETHUSDT');
    return m.data.map(t => {
      check(t.s === 'ETHUSDT' && ['Buy', 'Sell'].includes(t.S));
      return print(t.i, t.T, t.p, t.v, t.S.toLowerCase());
    });
  }
  if (name === 'okx' && m.data) {
    check(m.arg?.channel === 'trades' && m.arg.instId === 'ETH-USDT-SWAP');
    return m.data.map(t => {
      check(t.instId === m.arg.instId);
      // OKX identifies the aggregate by its last matched trade ID.
      const result = print(t.tradeId, t.ts, t.px, t.sz, t.side);
      if (t.count !== undefined) {
        check(['string', 'number'].includes(typeof t.count) && /^[1-9]\d*$/.test(t.count) && Number.isSafeInteger(Number(t.count)));
        result.matchCount = Number(t.count);
      }
      return { ...result, lastTradeId: result.tradeId };
    });
  }
  if (name === 'bitget' && m.data) {
    check(m.arg?.channel === 'trade' && m.arg.instType === 'USDT-FUTURES' && m.arg.instId === 'ETHUSDT');
    return m.data.map(t => print(t.tradeId, t.ts, t.price, t.size, t.side));
  }
  if (name === 'hyperliquid' && m.channel === 'trades') return m.data.map(t => {
    check(t.coin === 'ETH' && ['A', 'B'].includes(t.side));
    return print(t.tid, t.time, t.px, t.sz, t.side === 'A' ? 'sell' : 'buy');
  });
  if (name === 'lighter') {
    if (m.type === 'ping') send({ type: 'pong' });
    if (m.type === 'update/trade') {
      check(m.channel === 'trade:0');
      return (m.trades ?? []).map(t => {
        check(t.market_id === 0 && t.market_symbol === 'ETH' && t.market_kind === 'perps' && typeof t.is_maker_ask === 'boolean');
        return print(t.trade_id_str, t.timestamp, t.price, t.size, t.is_maker_ask ? 'buy' : 'sell');
      });
    }
  }
  // Ignore control frames, initial Coinbase last_match and Lighter subscription history.
  return [];
}

// Rotate only our own rolling cache. Immutable sample evidence lives in the separate snapshot store.
export function socketJournal(out, segmentBytes = 16 * 1024 * 1024) {
  mkdirSync(out, { recursive: true, mode: 0o700 });
  check(lstatSync(out).isDirectory());
  const path = file => join(out, file);
  const lock = path('.writer.lock');
  if (existsSync(lock)) check(lstatSync(lock).isFile() && !lstatSync(lock).size);
  const db = new DatabaseSync(lock);
  let fd;
  try {
    db.exec('BEGIN EXCLUSIVE');
    const files = readdirSync(out).filter(f => f !== '.writer.lock-journal');
    const marker = 'monday.socket-cache.v1';
    if (files.some(f => f !== '.writer.lock')) {
      check(files.includes(marker) && files.every(f => lstatSync(path(f)).isFile()
        && ([marker, '.writer.lock', 'status.json', '.status.tmp'].includes(f) || /^events-\d{12}\.jsonl$/.test(f))));
    } else writeFileSync(path(marker), '', { mode: 0o600, flag: 'wx' });
    const segments = files.filter(f => f.startsWith('events-')).sort();
    let index = segments.length ? Number(segments.at(-1).slice(7, 19)) : 0;
    let size = 0;
    return {
      append(row) {
        const line = JSON.stringify(row) + '\n';
        const bytes = Buffer.byteLength(line);
        check(bytes <= segmentBytes);
        if (fd === undefined || size + bytes > segmentBytes) {
          if (fd !== undefined) { fsyncSync(fd); closeSync(fd); fd = undefined; }
          const file = 'events-' + String(++index).padStart(12, '0') + '.jsonl';
          fd = openSync(path(file), 'wx', 0o600);
          segments.push(file);
          if (segments.length > 16) unlinkSync(path(segments.shift()));
          size = 0;
        }
        writeFileSync(fd, line);
        size += bytes;
      },
      persist(status) {
        if (fd !== undefined) fsyncSync(fd);
        writeFileSync(path('.status.tmp'), JSON.stringify({ ...status, heartbeatAt: now(), segment: segments.at(-1) }) + '\n',
          { flush: true, mode: 0o600 });
        renameSync(path('.status.tmp'), path('status.json'));
      },
      close() {
        try { if (fd !== undefined) closeSync(fd); } finally { db.close(); }
      },
    };
  } catch (error) { db.close(); throw error; }
}

// Retain delayed observations separately. Reconnect snapshots can repeat earlier trades.
export function recordSocketEvent(name, row, journal, seen, item, received, opened) {
  if (item.tradeId) {
    if (seen.has(item.tradeId)) {
      row.replays++;
      return false;
    }
    seen.add(item.tradeId);
    if (seen.size > 8192) seen.delete(seen.values().next().value);
  }
  const receivedAt = new Date(received).toISOString();
  const time = Date.parse(item.eventTime);
  const ageMs = received - time;
  const fresh = ageMs >= -1000 && ageMs <= (item.kind === 'head' ? 30000 : 5000)
    && (name !== 'hyperliquid' || time >= opened);
  journal.append({ source: name, receivedAt, ...item, ageMs, fresh });
  row.events++;
  row.lastEventAt = receivedAt;
  row.eventTime = item.eventTime;
  if (fresh) {
    row.freshEvents++;
    row.lastFreshAt = receivedAt;
    row.state = 'receiving';
  } else row.delayedEvents++;
  return fresh;
}

function connect(name, row, journal, fail) {
  const seen = new Set();
  const [host, subscription, ping] = feeds[name];
  let current, retry, failures = 0;
  function open() {
    const session = {};
    const ws = current = new WebSocket('wss://' + host);
    row.state = 'connecting';
    let received = Date.now(), opened;
    const send = m => ws.send(typeof m === 'string' ? m : JSON.stringify(m));
    const drop = reason => {
      if (current !== ws) return;
      current = undefined;
      clearInterval(timer);
      row.state = 'backoff';
      row.gaps++;
      row.lastFailure = reason;
      row.lastFailureAt = now();
      ws.close();
      retry = setTimeout(open, Math.min(60000, 1000 * 2 ** Math.min(failures++, 6)));
    };
    const timer = setInterval(() => {
      if (Date.now() - received > 45000) return drop('timeout');
      if (ping && ws.readyState === 1) send(ping);
    }, 15000);
    ws.onopen = () => {
      if (current !== ws) return;
      opened = Date.now();
      row.state = 'waiting';
      if (subscription) send(subscription);
    };
    ws.onerror = () => drop('transport');
    ws.onclose = () => drop('closed');
    ws.onmessage = ({ data }) => {
      if (current !== ws) return;
      received = Date.now();
      row.lastMessageAt = new Date(received).toISOString();
      if (data === 'pong') return;
      let batch;
      try { batch = decodeSocket(name, JSON.parse(data), session, send); }
      catch { return drop('invalid-message'); }
      try {
        for (const item of batch) {
          if (recordSocketEvent(name, row, journal, seen, item, received, opened)) failures = 0;
        }
      } catch (error) { fail(error); }
    };
    row.stop = () => {
      current = undefined;
      clearInterval(timer);
      clearTimeout(retry);
      ws.close();
    };
  }
  open();
}

export async function streamSockets({ out, signal }) {
  const journal = socketJournal(out);
  const status = { startedAt: now(), state: 'running', feeds: {} };
  let heartbeat;
  try {
    await new Promise((resolve, reject) => {
      if (signal.aborted) return resolve();
      signal.addEventListener('abort', () => resolve(), { once: true });
      for (const name of Object.keys(feeds)) {
        const row = status.feeds[name] = { events: 0, gaps: 0, freshEvents: 0, delayedEvents: 0, replays: 0 };
        connect(name, row, journal, reject);
      }
      journal.persist(status);
      heartbeat = setInterval(() => {
        for (const row of Object.values(status.feeds)) {
          if (row.state === 'receiving' && Date.now() - Date.parse(row.lastFreshAt) > 45000) row.state = 'quiet';
        }
        try { journal.persist(status); } catch (error) { reject(error); }
      }, 2000);
    });
    status.state = 'stopped';
  } finally {
    clearInterval(heartbeat);
    for (const row of Object.values(status.feeds)) row.stop?.();
    if (status.state === 'running') status.state = 'blocked';
    try { journal.persist(status); } finally { journal.close(); }
  }
}
