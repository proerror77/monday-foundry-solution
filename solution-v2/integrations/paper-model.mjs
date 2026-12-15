// Reconstruct each decision from as-of public books. No order or execution interface.
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';

export const digest = value => createHash('sha256').update(JSON.stringify(value)).digest('hex');
export const interval = 15_000;
const day = 86_400_000, quantityEth = 0.01, slipBps = 1;
const iso = ms => new Date(ms).toISOString();
const instrument = (venue, product, url) => ({ venue, product, url, feeBps: product === 'spot' ? 10 : 6 });
const bybit = category => 'https://api.bybit.com/v5/market/orderbook?category=' + category + '&symbol=ETHUSDT&limit=1';
export const sources = [
  instrument('binance', 'perpetual', 'https://fapi.binance.com/fapi/v1/depth?symbol=ETHUSDT&limit=5'),
  instrument('bybit', 'perpetual', bybit('linear')),
  instrument('bybit', 'spot', bybit('spot')),
];
const strategies = { 'cross-perp': [[0, 1], [1, 0]], 'cash-and-carry': [[2, 1]] };
export const policyDigest = digest(['paper-v1', ...['paper-model.mjs', 'paper-market.mjs']
  .map(file => readFileSync(new URL(file, import.meta.url), 'utf8'))]);

function level(row) {
  if (!Array.isArray(row) || row.length !== 2 || !row.every(v =>
    typeof v === 'string' && /^\d{1,10}(\.\d{1,12})?$/.test(v) && Number(v) > 0)) throw new Error('Bad level');
  return row.map(Number);
}

function book(reply, index, at) {
  if (reply.error) return null;
  try {
    const data = JSON.parse(reply.body);
    const binance = index === 0;
    if (!binance && (data.retCode !== 0 || data.result.s !== 'ETHUSDT')) return null;
    const time = binance ? data.T : data.result.cts;
    if (!Number.isSafeInteger(time) || at - time > 5000 || time - reply.received > 500) return null;
    const [bid, bidSize] = level(binance ? data.bids[0] : data.result.b[0]);
    const [ask, askSize] = level(binance ? data.asks[0] : data.result.a[0]);
    if (bid >= ask) return null;
    return { time, bid, bidSize, ask, askSize };
  } catch { return null; }
}

function quote(books, [buy, sell]) {
  const a = books[buy], b = books[sell];
  if (!a || !b || Math.abs(a.time - b.time) > 2500) return null;
  if (a.askSize < quantityEth || b.bidSize < quantityEth) return null;
  const estimatedFeesBps = 2 * (sources[buy].feeBps + sources[sell].feeBps);
  const estimatedSlippageBps = 4 * slipBps;
  // Hypothesis: the spread converges. Reserve both observed half-spreads for the unwind.
  const unwind = (a.ask - a.bid + b.ask - b.bid) / 2;
  const estimatedEdgeBps = (b.bid - a.ask - unwind) * 10000 / a.ask - estimatedFeesBps - estimatedSlippageBps;
  return { buy, sell, estimatedFeesBps, estimatedSlippageBps, estimatedEdgeBps };
}

function settle(position, exit, at) {
  const { entry, buy, sell, ...trade } = position;
  let grossUsdt = 0, feesUsdt = 0, slippageUsdt = 0;
  const legs = [buy, sell].map(index => {
    const a = entry[index], b = exit[index], long = index === buy;
    const { venue, product, feeBps } = sources[index];
    const entryPrice = long ? a.ask : a.bid, exitPrice = long ? b.bid : b.ask;
    const turnover = (entryPrice + exitPrice) * quantityEth;
    grossUsdt += (long ? 1 : -1) * (exitPrice - entryPrice) * quantityEth;
    feesUsdt += turnover * feeBps / 10000;
    slippageUsdt += turnover * slipBps / 10000;
    return {
      venue, product, symbol: 'ETHUSDT', side: long ? 'buy' : 'sell',
      entryPrice, exitPrice, entrySizeEth: long ? a.askSize : a.bidSize, exitSizeEth: long ? b.bidSize : b.askSize,
      entryBid: a.bid, entryAsk: a.ask, entryBidSizeEth: a.bidSize, entryAskSizeEth: a.askSize,
      entryEventAt: iso(a.time), entryAt: iso(a.time), exitAt: iso(b.time),
    };
  });
  return { ...trade, quantityEth, closedAt: iso(at), grossUsdt, feesUsdt, slippageUsdt,
    netUsdt: grossUsdt - feesUsdt - slippageUsdt, legs };
}

function advance(strategy, books, at, remaining, runId) {
  const { strategyId, pending } = strategy;
  const quotes = strategies[strategyId].map(pair => quote(books, pair)).filter(Boolean);
  const best = quotes.sort((a, b) => b.estimatedEdgeBps - a.estimatedEdgeBps)[0];
  if (best) strategy.observations++;
  if (pending) {
    const { buy, sell, benchmark, openedAt, detectedAt } = pending;
    const previous = Date.parse(openedAt ?? detectedAt);
    const available = quote(books, openedAt ? [sell, buy] : [buy, sell]);
    strategy.pending = null;
    if (!available || at - previous > 25000 || Math.min(books[buy].time, books[sell].time) <= previous ||
        Math.floor(at / 3600000) !== Math.floor(previous / 3600000)) {
      if (!openedAt) strategy.unfilled++;
      else if (benchmark) strategy.benchmarkUnresolved++;
      else strategy.unresolved++;
    } else if (!openedAt) {
      strategy.pending = { ...pending, openedAt: iso(at), entry: books };
    } else {
      const result = settle(pending, books, at);
      if (benchmark) {
        strategy.benchmarkRoundTrips++;
        strategy.benchmarkNetUsdt += result.netUsdt;
      } else {
        strategy.roundTrips++;
        strategy.netUsdt += result.netUsdt;
      }
      if (!benchmark || !strategy.roundTrips) strategy.latest = result;
    }
  }
  // Do not initiate positions near the window end or across a possible hourly funding boundary.
  if (!best || strategy.pending || remaining < 60000 || at % 3600000 >= 3540000) return;
  const benchmark = best.estimatedEdgeBps <= 1;
  if (benchmark && at - strategy.lastBenchmark < 300000) return;
  if (benchmark) strategy.lastBenchmark = at;
  else strategy.signals++;
  strategy.pending = { ...best, strategyId, benchmark, detectedAt: iso(at), id: digest([runId, strategyId, at]) };
}

export function newWindow() {
  return { start: null, lastValid: null, slot: -1, validSlots: 0, maxGapMs: 0, gaps: 0, scans: 0, validScans: 0,
    strategies: Object.keys(strategies).map(strategyId => ({
      strategyId, observations: 0, signals: 0, roundTrips: 0, netUsdt: 0, benchmarkRoundTrips: 0,
      benchmarkNetUsdt: 0, unresolved: 0, benchmarkUnresolved: 0, unfilled: 0,
      pending: null, lastBenchmark: 0, latest: null,
    })) };
}

export function reduceScan(window, scan, runId) {
  const { at, replies } = scan;
  const books = replies.map((reply, i) => book(reply, i, at));
  const times = books.filter(Boolean).map(b => b.time);
  const valid = times.length === 3 && Math.max(...times) - Math.min(...times) <= 2500;
  window.through = at;
  if (window.start === null && valid) window.start = at;
  if (window.start === null) return;
  const elapsed = at - window.start;
  if (elapsed >= day) {
    window.maxGapMs = Math.max(window.maxGapMs, at - window.lastValid);
    if (at - window.lastValid > interval * 1.5) window.gaps++;
    window.terminal = true;
    return;
  }
  if (window.previousAt && at - window.previousAt > interval * 1.5) window.gaps++;
  window.previousAt = at;
  window.scans++;
  if (valid) {
    const gap = at - (window.lastValid ?? at);
    window.maxGapMs = Math.max(window.maxGapMs, gap);
    window.lastValid = at;
    window.validScans++;
    const slot = Math.min(day / interval - 1, Math.round(elapsed / interval));
    if (slot !== window.slot) window.validSlots++;
    window.slot = slot;
  } else window.gaps++;
  for (const strategy of window.strategies) advance(strategy, books, at, day - elapsed, runId);
}

export function describe(window, runId, evidenceDigest) {
  const { start, through, maxGapMs, gaps, scans, validScans, validSlots, terminal = false } = window;
  const coverage = validSlots / (day / interval);
  const accepted = terminal && coverage >= 0.95 && maxGapMs <= 120000 &&
    window.strategies.every(s => s.benchmarkRoundTrips > 0 && !s.unresolved && !s.pending);
  return { runId, policyDigest, evidenceDigest, startedAt: start === null ? null : iso(start), through: iso(through),
    terminal, accepted, coverage, maxGapMs, gaps, scans, validScans,
    strategies: window.strategies.map(({ pending, lastBenchmark, ...s }) => ({ ...s, open: Boolean(pending) })) };
}
