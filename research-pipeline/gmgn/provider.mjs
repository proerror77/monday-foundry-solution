// A closed read-only surface. Neither the executable nor the command is caller input.
import { execFile } from 'node:child_process';
import { setTimeout } from 'node:timers/promises';
import { promisify } from 'node:util';

function fail(code, retryAfterSeconds) {
  const error = Object.assign(new Error(code), { code });
  if (Number.isInteger(retryAfterSeconds) && retryAfterSeconds > 0 && retryAfterSeconds <= 86400) {
    error.retryAfterSeconds = retryAfterSeconds;
  }
  throw error;
}
function input(ok) { if (!ok) fail('GMGN_INVALID_INPUT'); }
function check(ok) { if (!ok) fail('GMGN_INVALID_RESPONSE'); }
const record = x => !!x && typeof x === 'object' && !Array.isArray(x);
const seconds = x => Number.isInteger(x) && x >= 1_000_000_000 && x < 10_000_000_000;
const decimal = /^-?\d+(?:\.\d+)?$/;
const alphabet = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz';

function base58Size(value) {
  let n = 0n;
  for (const ch of value) {
    const digit = alphabet.indexOf(ch);
    if (digit < 0) return -1;
    n = n * 58n + BigInt(digit);
  }
  let bytes = value.match(/^1*/)[0].length;
  for (; n; n >>= 8n) bytes++;
  return bytes;
}

function validAddress(chain, value) {
  if (typeof value !== 'string') return false;
  if (chain === 'bsc') return /^0x[\da-f]{40}$/i.test(value);
  return chain === 'sol' && value.length >= 32 && value.length <= 44 && base58Size(value) === 32;
}

export function assertAddress(chain, address) {
  input(validAddress(chain, address));
  return chain === 'bsc' ? address.toLowerCase() : address;
}

function request(op, params) {
  input(record(params) && ['sol', 'bsc'].includes(params.chain));
  const { chain, source, limit, wallets, period, from, to } = params;
  const keys = (...allowed) => input(Object.keys(params).every(k => k === 'chain' || allowed.includes(k)));
  const on = ['--chain', chain];
  switch (op) {
    case 'discover':
      keys('source', 'limit');
      input(['kol', 'smartmoney'].includes(source) && Number.isInteger(limit) && limit >= 1 && limit <= 100);
      return ['track', source, ...on, '--limit', String(limit)];
    case 'profits': {
      keys('wallets', 'period');
      input(Array.isArray(wallets) && wallets.length >= 1 && wallets.length <= 10);
      const ids = Array.from(wallets, w => assertAddress(chain, w));
      input(new Set(ids).size === ids.length && ['7d', '30d', 'all'].includes(period));
      return ['portfolio', 'profits', ...on, '--wallet', ...ids, '--period', period];
    }
    case 'activity':
      keys('wallet');
      return ['portfolio', 'activity', ...on, '--wallet', assertAddress(chain, params.wallet), '--limit', '100'];
    case 'bars':
      keys('token', 'from', 'to');
      input(seconds(from) && seconds(to) && from < to && to - from <= 1800);
      return ['market', 'kline', ...on, '--address', assertAddress(chain, params.token),
        '--resolution', '30s', '--from', String(from), '--to', String(to)];
    default: fail('GMGN_INVALID_INPUT');
  }
}

function numeric(value) {
  check(typeof value === 'number' || (typeof value === 'string' && decimal.test(value)));
  const n = Number(value);
  check(Number.isFinite(n) && Math.abs(n) <= Number.MAX_SAFE_INTEGER);
  return n;
}

function normalize(op, p, data) {
  const { chain } = p;
  const address = value => {
    check(validAddress(chain, value));
    return assertAddress(chain, value);
  };
  const hash = value => {
    check(typeof value === 'string' && (chain === 'bsc' ? /^0x[\da-f]{64}$/i.test(value)
      : value.length >= 64 && value.length <= 88 && base58Size(value) === 64));
    return chain === 'bsc' ? value.toLowerCase() : value;
  };
  const seen = new Set();
  const unique = key => {
    check(!seen.has(key));
    seen.add(key);
  };
  check(record(data));
  if (Number(data.code) === 429 || data.error === 'RATE_LIMIT_EXCEEDED') fail('GMGN_RATE_LIMITED');
  check(!data.error && data.success !== false && (data.code === undefined || data.code === 0));
  const records = op === 'activity' ? data.activities : data.list;
  check(Array.isArray(records) && records.length <= 100);
  for (const r of [data, ...records]) {
    check(record(r) && (!Object.hasOwn(r, 'chain') || r.chain === chain));
  }
  if (op === 'discover') {
    check(records.length <= p.limit);
    const wallets = new Map();
    for (const r of records) {
      const wallet = address(r.maker);
      check(seconds(r.timestamp) && ['buy', 'sell'].includes(r.side));
      // A transaction can have several legs; count events, not unique signatures.
      unique(JSON.stringify([wallet, hash(r.transaction_hash), address(r.base_address), r.side, r.token_amount, r.cost_usd]));
      const prev = wallets.get(wallet);
      wallets.set(wallet, { wallet, events: (prev?.events ?? 0) + 1, lastAt: Math.max(prev?.lastAt ?? 0, r.timestamp) });
    }
    return { wallets: [...wallets.values()], events: records.length };
  }
  if (op === 'profits') {
    const expected = p.wallets.map(w => address(w));
    check(records.length === expected.length);
    const rows = records.map(r => {
      const wallet = address(r.wallet_address);
      unique(wallet);
      check(expected.includes(wallet) && (r.period === undefined || r.period === p.period));
      check([r.buy, r.sell].every(n => Number.isSafeInteger(n) && n >= 0));
      const costUsd = numeric(r.realized_profit_cost);
      check(costUsd >= 0);
      return { wallet, realizedUsd: numeric(r.realized_profit), unrealizedUsd: numeric(r.unrealized_profit),
        costUsd, buys: r.buy, sells: r.sell };
    });
    return { rows };
  }
  if (op === 'activity') {
    const rows = records.map(r => {
      check(address(r.wallet) === address(p.wallet) && seconds(r.timestamp) && r.chain === chain);
      const side = r.event_type ?? r.type;
      check(['buy', 'sell', 'add', 'remove', 'transferIn', 'transferOut', 'burn', 'mint'].includes(side));
      check(r.type === undefined || r.type === side);
      const tx = hash(r.tx_hash);
      const token = address(r.token?.address);
      const base = { token, tx, ts: r.timestamp, side };
      const amount = r.token_amount;
      unique(JSON.stringify([token, tx, side, amount, r.cost_usd]));
      if (side !== 'buy' && side !== 'sell') return base;
      check(typeof amount === 'string' && /^\d+(?:\.\d+)?$/.test(amount) && /[1-9]/.test(amount));
      const usd = numeric(r.cost_usd);
      check(usd > 0 && [0, 1].includes(r.is_open_or_close));
      return { ...base, amount, usd, flag: r.is_open_or_close };
    });
    return { rows };
  }
  const rows = records.map(r => {
    const ts = r.time / 1000;
    check(Number.isSafeInteger(r.time) && seconds(ts) && ts % 30 === 0 && ts >= p.from && ts <= p.to);
    unique(ts);
    if (r.address !== undefined) check(address(r.address) === address(p.token));
    const open = numeric(r.open);
    const volume = numeric(r.volume);
    check(open > 0 && volume >= 0);
    return { ts, open, volume };
  });
  return { rows: rows.sort((a, b) => a.ts - b.ts) };
}

const runCli = promisify(execFile);

export function createProvider({ run = runCli, wait = run === runCli ? setTimeout : undefined } = {}) {
  return async (operation, params, signal) => {
    const args = request(operation, params);
    // Allow three quota units to refill at five units per second between sequential reads.
    if (wait) await wait(700, undefined, { signal });
    signal?.throwIfAborted();
    let stdout;
    try {
      ({ stdout } = await run('gmgn-cli', [...args, '--raw'], {
        encoding: 'utf8', shell: false, signal, timeout: 20_000, maxBuffer: 2 * 1024 * 1024,
      }));
    } catch (error) {
      // Never forward argv, stderr, authentication errors, or malformed provider output.
      const msg = String(error?.stderr ?? '');
      if (/RATE_LIMIT_EXCEEDED|HTTP 429/.test(msg)) {
        fail('GMGN_RATE_LIMITED', Number(msg.match(/~(\d+)s/)?.[1]));
      }
      fail('GMGN_UNAVAILABLE');
    }
    let data;
    try { data = JSON.parse(stdout); } catch { fail('GMGN_INVALID_RESPONSE'); }
    return normalize(operation, params, data);
  };
}
