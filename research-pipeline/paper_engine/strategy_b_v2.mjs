// Pins shared by registration and the Paper observation adapter.
import { readFileSync } from 'node:fs';
import { check, sha256, utc } from './paper_window.mjs';

export const versionId = 'sv:strategy-b-gbdt-v2';
export const validationId = 'val:strategy-b-gbdt-v2-paper-20261208';
export const protocolId = 'proto:bybit-vip0-paper-7d-v2';
export const host = 'bybit-100usd-paper-tokyo';
export const codeDigest = 'd19f0d3c0fa7b612cfd66505ed474600b93deb55a395c47ab2c1e7e2cc1f8be2';
export const modelDigest = '409dbab56900f6d5d5ff0d982baedb0107f7ce83a64da2bc2a9b85aa91cd01da';

export const protocol = {
  protocolId,
  title: 'Bybit VIP0 7-Day Forward Paper Soak Protocol (v2)',
  version: '2.0.0',
  outOfSample: 'Strict live forward window >= 2026-12-08T00:00:00Z to 2026-12-15T00:00:00Z (0 overlap with burned Dec 1-7).',
  costs: 'VIP0 maker 2.0 bps/side (4.0 bps RT passive TP), taker 5.5 bps + live L2 half-spread on 60m timeout / -800 bps SL, 250ms order/cancel race delay.',
  robustness: 'Check cross-symbol concentration (no single coin >70% of PnL without review), cb_moderate false/true trigger audit, rolling_q50 stability, zero unhandled WS disconnects.',
  paperShadow: '7-day Paper soak on bybit-100usd-paper-tokyo (PAPER_ONLY_ZERO_REAL_MONEY) before Shadow/PromotionDecision review.',
  thresholds: 'Net positive VIP0 return, Max DD <= 5.0%, realized L2 half-spread <= 2.5 bps, zero critical runtime errors.',
  frozenAt: '2026-12-08T00:00:00.000Z',
};

export const windowFrom = '2026-12-08T00:00:00.000Z';
export const windowTo = '2026-12-15T00:00:00.000Z';
export const limits = { startingEquity: 1000, slots: 4, makerBps: 2, takerBps: 5.5, maxSpreadBps: 2.5,
  maxDrawdownPct: 5, maxSharePct: 70 };
const paramSpec = JSON.stringify({
  universe: 'Established_All_36',
  sleeve: 'bps_200__long_only',
  depths_bps: [200.0],
  circuit_breaker: 'cb_moderate_60m',
  catastrophic_sl_bps: 800.0,
  threshold_mode: 'rolling_q50_200',
  max_concurrent: 4,
  leverage: 1.0,
  daily_kill_switch_pct: -5.0,
  max_dd_halt_pct: -15.0,
  timeout_min: 60,
});
export const parameterDigest = sha256(paramSpec);

// This frozen version predates the stable tie-break in the parity reference.
// A mismatch must never silently change an existing version's code digest.
export function frozenRunner() {
  const current = readFileSync(new URL('strategy_b_paper_runner.py', import.meta.url), 'utf8');
  const frozen = current.replace('np.argsort(np.nan_to_num(tv1440, nan=-1.0), kind="stable")',
    'np.argsort(np.nan_to_num(tv1440, nan=-1.0))');
  check(sha256(frozen) === codeDigest, 'Frozen runner source drift');
  return frozen;
}

export function validateWindow(validation, registered, now) {
  check(validation.validationId === validationId && validation.versionRef === versionId &&
    validation.protocolRef === protocolId && validation.environment === 'paper:' + host &&
    Object.keys(protocol).every(key => key === 'title' || registered[key] === protocol[key]),
  'Unexpected validation protocol');
  check(utc(validation.windowFrom) === utc(windowFrom) && utc(validation.windowTo) === utc(windowTo) &&
    utc(windowTo) <= now, 'Unexpected or unfinished validation window');
}
