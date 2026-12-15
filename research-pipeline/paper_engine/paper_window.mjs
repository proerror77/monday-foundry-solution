// Closed Paper ledger audit only. This module cannot approve or advance a validation.
import { createHash } from 'node:crypto';

export const sha256 = bytes => createHash('sha256').update(bytes).digest('hex');
export class PaperError extends Error {}
export function check(ok, message) {
  if (!ok) throw new PaperError(message);
}
export function utc(value) {
  const ms = Date.parse(value);
  check(typeof value === 'string' && Number.isFinite(ms) &&
    new Date(ms).toISOString() === (value.includes('.') ? value : value.replace(/Z$/, '.000Z')), 'Invalid UTC time');
  return ms;
}

const day = 86_400_000;
const round = n => Number(n.toFixed(6));
function ledger(trades, start, end, limits) {
  let equity = limits.startingEquity, opening = equity, peak = equity, drawdown = 0, prev = -Infinity;
  let count = 0, maxTimeoutSpread = null;
  const symbols = new Map(), closes = [];
  let netUsd = 0;

  for (const row of trades) {
    const exit = utc(row.closed_utc), entry = utc(row.entry_utc);
    check(exit >= prev && exit >= entry && exit < end, 'Invalid close sequence');
    prev = exit;
    const fee = limits.makerBps + (row.reason === 'TP_PASSIVE' ? limits.makerBps : limits.takerBps);
    check(['TTL_60M_TAKER', 'TP_PASSIVE', 'CATASTROPHIC_SL'].includes(row.reason) &&
      typeof row.symbol === 'string' && row.symbol.length > 0 &&
      [row.fill_px, row.exit_px, row.net_vip0_bps, row.pnl_1000_usd, row.equity_1000_usd,
        row.timeout_half_spread_bps].every(Number.isFinite) && row.timeout_half_spread_bps >= 0 &&
      row.fill_px > 0 && row.exit_px > 0 && row.fee_bps === fee, 'Incomplete trade or VIP0 fee mismatch');
    const net = 10000 * (row.exit_px - row.fill_px) / row.fill_px - fee;
    check(Math.abs(net - row.net_vip0_bps) <= 0.005001, 'VIP0 return mismatch');
    // The runner sizes each entry from the most recent realized equity. Timestamps
    // have second precision, so allow either order for same-second events.
    let index = closes.length - 1;
    while (index >= 0 && closes[index].time > entry) index--;
    const unit = net / (10000 * limits.slots);
    const matches = value => Math.abs(value * unit - row.pnl_1000_usd) <= 0.000051 + 0.005001 * Math.abs(unit);
    let matched = false;
    while (index >= 0 && closes[index].time === entry) {
      if (matches(closes[index--].value)) matched = true;
    }
    check(matched || matches(closes[index]?.value ?? limits.startingEquity), 'Position PnL mismatch');
    // The runner stores rounded PnL and cent balances. A restart restores the cent balance.
    const balance = Math.max(1, equity + row.pnl_1000_usd);
    check(Math.abs(balance - row.equity_1000_usd) <= 0.010051, 'Ledger balance mismatch');
    equity = row.equity_1000_usd;
    closes.push({ time: exit, value: equity });
    if (exit < start) {
      opening = peak = equity;
      continue;
    }
    count++;
    netUsd += row.pnl_1000_usd;
    peak = Math.max(peak, equity);
    drawdown = Math.max(drawdown, 100 * (peak - equity) / peak);
    symbols.set(row.symbol, (symbols.get(row.symbol) ?? 0) + row.pnl_1000_usd);
    if (row.reason === 'TTL_60M_TAKER') maxTimeoutSpread = Math.max(maxTimeoutSpread ?? 0, row.timeout_half_spread_bps);
  }
  const netPct = 100 * netUsd / opening;
  const [symbol, usd] = [...symbols].sort((a, b) => b[1] - a[1])[0] ?? [];
  const topSharePct = netUsd > 0 && symbol ? round(100 * usd / netUsd) : null;
  return { count, opening, closing: equity, netUsd: round(netUsd), netPct: round(netPct), maxDrawdownPct: round(drawdown),
    maxTimeoutSpread, topSymbol: symbol ?? null, topSharePct, reviewConcentration: topSharePct === null || topSharePct > limits.maxSharePct,
    netPositive: netPct > 0, drawdownWithinLimit: drawdown <= limits.maxDrawdownPct,
    observedTimeoutSpreadWithinLimit: maxTimeoutSpread === null ? null : maxTimeoutSpread <= limits.maxSpreadBps };
}

export function auditWindow({ signals, trades }, validation, version, limits) {
  const { validationId, protocolRef: protocolId, versionRef: versionId } = validation;
  const { codeDigest, modelDigest } = version;
  const start = utc(validation.windowFrom), end = utc(validation.windowTo);
  check(start % day === 0 && end % day === 0 && end > start && end - start <= 31 * day, 'Expected 1–31 full UTC days');
  const minutes = new Set(), blocked = new Set();
  const daily = Array.from({ length: (end - start) / day }, (_, i) => ({
    day: new Date(start + i * day).toISOString().slice(0, 10), covered: 0, breakerMinutes: 0,
  }));
  let previous = -Infinity;
  for (const [time, cb, open] of signals) {
    const ms = utc(time);
    check(ms >= start && ms < end && ms >= previous && typeof cb === 'boolean' &&
      Number.isSafeInteger(open) && open >= 0, 'Invalid signal');
    previous = ms;
    const minute = Math.floor((ms - start) / 60000);
    const bucket = daily[Math.floor(minute / 1440)];
    if (!minutes.has(minute)) bucket.covered++;
    minutes.add(minute);
    if (cb && !blocked.has(minute)) bucket.breakerMinutes++;
    if (cb) blocked.add(minute);
  }
  const expected = (end - start) / 60000;
  return { schema: 'monday.paper_window.v1', validationId, protocolId, versionId, codeDigest, modelDigest,
    windowFrom: validation.windowFrom, windowTo: validation.windowTo,
    sourceDigest: sha256(JSON.stringify({ signals, trades })), expected, covered: minutes.size,
    duplicates: signals.length - minutes.size, missing: expected - minutes.size, daily,
    ledger: ledger(trades, start, end, limits), disposition: 'review_required',
    unverified: ['historical code continuity', 'critical errors and WS disconnects', 'rolling quantile and breaker decisions',
      'actual spread versus timeout fallback', 'execution replay and exact same-second ordering', 'unrealized positions'] };
}
