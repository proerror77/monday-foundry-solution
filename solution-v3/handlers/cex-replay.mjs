// Offline request and receipt wire contracts. Never unwrap an arbitrary executor command.
import { validateFactorAst } from './factor-ast-validator.mjs';

export const CEX_REPLAY_FAMILIES = new Map([
  ['bybit_linear', 'monday.bybit_l2_ofp.v1'],
  ['binance_usdm', 'monday.binance_usdm_l2.v1'],
]);
const CEX_REPLAY_AMOUNTS = ['initialCashUsd', 'tickSize', 'lotSize', 'minQty', 'minNotionalUsd', 'maxOrderNotionalUsd'];
const CEX_REPLAY_KEYS = [
  'schema', 'studyId', 'splitId', 'venue', 'symbol', 'fromUs', 'toUs', 'tapeSha256',
  ...CEX_REPLAY_AMOUNTS, 'intervalMs', 'threshold', 'latencyMs', 'formula',
];
const CEX_REPLAY_RESULT_BASE = ['schema', 'state', 'requestSha256', 'engineSha256'];
const CEX_REPLAY_TRACES = ['hostReceiptSha256', 'bboTraceSha256', 'executionEventsSha256', 'ledgerCheckpointDigest'];
const CEX_REPLAY_COUNTS = ['frameCount', 'eventCount', 'orderCount', 'fillCount', 'cancelCount'];
const CEX_REPLAY_BALANCES = ['cashBalanceUsd', 'realizedPnlUsd', 'totalFeesUsd', 'positionQty'];
const CEX_REPLAY_SILENCE_MS = 30_000;

function compactReplayObject(raw, limit) {
  if (typeof raw !== 'string' || raw.length > limit || !/^[ -~]+$/.test(raw)) return null;
  try {
    const doc = JSON.parse(raw);
    return doc && typeof doc === 'object' && !Array.isArray(doc) && JSON.stringify(doc) === raw ? doc : null;
  } catch {
    return null;
  }
}

const replayKeys = (doc, names) => Object.keys(doc).length === names.length && names.every(k => Object.hasOwn(doc, k));
export const replayHash = value => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);
const replayId = value => typeof value === 'string' && /^[A-Za-z0-9][A-Za-z0-9._:-]{0,199}$/.test(value);
const replayUnits = value => {
  const [whole, fraction = ''] = value.split('.');
  // Eight decimal places can push the scaled value past Number.MAX_SAFE_INTEGER.
  return BigInt(whole + fraction.padEnd(8, '0'));
};

export function parseCexReplayRequest(raw) {
  const r = compactReplayObject(raw, 16_384);
  if (!r || !replayKeys(r, CEX_REPLAY_KEYS) || r.schema !== 'monday.cex_replay.request.v1'
      || !replayId(r.studyId) || !replayId(r.splitId) || !replayHash(r.tapeSha256)
      || !CEX_REPLAY_FAMILIES.has(r.venue) || typeof r.symbol !== 'string' || !/^[A-Z0-9]{1,28}USDT$/.test(r.symbol)
      || !Number.isSafeInteger(r.fromUs) || !Number.isSafeInteger(r.toUs) || r.fromUs % 1000 || r.toUs % 1000
      || r.fromUs <= 0 || r.toUs <= r.fromUs || r.toUs - r.fromUs > 86_400_000_000 || r.toUs > 1_788_134_400_000_000
      || !Number.isInteger(r.intervalMs) || r.intervalMs < 1 || r.intervalMs > 86_400_000
      || !Number.isInteger(r.latencyMs) || r.latencyMs < 0 || r.latencyMs > CEX_REPLAY_SILENCE_MS
      || !Number.isFinite(r.threshold) || r.threshold < 0 || typeof r.formula !== 'object') return null;
  if (!CEX_REPLAY_AMOUNTS.every(k => typeof r[k] === 'string' && /^(0|[1-9][0-9]{0,7})(\.[0-9]{1,8})?$/.test(r[k]) && /[1-9]/.test(r[k]))
      || replayUnits(r.maxOrderNotionalUsd) > replayUnits(r.initialCashUsd)
      || replayUnits(r.minNotionalUsd) > replayUnits(r.maxOrderNotionalUsd)
      || replayUnits(r.minQty) % replayUnits(r.lotSize) !== 0n) return null;
  const ast = validateFactorAst(r.formula, { requireLiveCapability: true });
  return ast.ok && ast.liveCapability.eventDomain === 'Snapshot' ? r : null;
}

function replayDecimal(raw) {
  if (typeof raw !== 'string' || !/^-?(?:0|[1-9][0-9]{0,28})(?:\.[0-9]{1,28})?$/.test(raw)) return false;
  const coefficient = raw.replace(/[-.]/g, '').replace(/^0+/, '');
  return coefficient.length < 29 || (coefficient.length === 29 && coefficient <= '79228162514264337593543950335');
}

export function parseCexReplayResult(raw, req, requestSha256, engineSha256) {
  const r = compactReplayObject(raw, 4096);
  if (!r || r.schema !== 'monday.cex_replay.result.v1' || r.requestSha256 !== requestSha256 || r.engineSha256 !== engineSha256) return null;
  if (r.state === 'failed') {
    return replayKeys(r, [...CEX_REPLAY_RESULT_BASE, 'failureCode'])
      && ['host_failed', 'timeout', 'invalid_receipt'].includes(r.failureCode) ? r : null;
  }
  if (r.state !== 'completed' || !replayKeys(r, [...CEX_REPLAY_RESULT_BASE, ...CEX_REPLAY_TRACES, ...CEX_REPLAY_COUNTS,
    ...CEX_REPLAY_BALANCES, 'minEventTsUs', 'maxEventTsUs'])) return null;
  if (!CEX_REPLAY_TRACES.every(k => replayHash(r[k])) || !CEX_REPLAY_BALANCES.every(k => replayDecimal(r[k]))
      || !CEX_REPLAY_COUNTS.every(k => Number.isSafeInteger(r[k]) && r[k] >= 0)
      || r.frameCount < 1 || r.eventCount < r.frameCount || r.eventCount > 100_000
      || (r.totalFeesUsd.startsWith('-') && /[1-9]/.test(r.totalFeesUsd))
      || !Number.isSafeInteger(r.minEventTsUs) || !Number.isSafeInteger(r.maxEventTsUs)
      || r.minEventTsUs % 1000 || r.maxEventTsUs % 1000
      || r.maxEventTsUs - r.minEventTsUs > (r.frameCount - 1) * CEX_REPLAY_SILENCE_MS * 1000
      || r.minEventTsUs < req.fromUs || r.minEventTsUs > r.maxEventTsUs || r.maxEventTsUs >= req.toUs) return null;
  return r;
}

export function cexReplayActor(principal) {
  const id = principal?.actorOwner ?? principal?.owner;
  return typeof id === 'string' && id.trim() && !id.startsWith('org:') ? id : null;
}
