// Contract 4 (`monday.execution_quality_rollup.v1` + `monday.account_ledger_projection.v1`)
// projection adapter into MondayV3: `ExecutionTelemetry`, `MarginAccount`, `Position`, and `Balance`.
// Strictly read-only & fail-closed: validates schema_version, hot_path_foundry_calls_forbidden === true,
// canonical SHA-256 payload_digest, and single-writer key namespaces.
import { createHash } from 'node:crypto';
import { MARGIN_MODES, VALUE_TYPES } from '../ontology/types.mjs';
import { GOVERNANCE_RESERVED_KEY_RE } from '../resources/sources.mjs';

const valuePattern = name => new RegExp(VALUE_TYPES.find(type => type.apiName === name).schema.pattern);
const ENTITY_KEY = valuePattern('EntityKey');
const ASSET_CODE = valuePattern('AssetCode');
const SIGNED_DECIMAL = valuePattern('SignedDecimalString');

export function canonicalJson(value) {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  const keys = Object.keys(value).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalJson(value[k])}`).join(',')}}`;
}

export function sha256Canonical(value) {
  return createHash('sha256').update(canonicalJson(value)).digest('hex');
}

// cold_telemetry.rs hashes ExecutionQualityRollupDigestInput directly with serde_json::to_writer.
// Its nested structs have disjoint field names, so one ordering covers every object in the payload.
const ROLLUP_REQUIRED = [
  'schema_version', 'generated_at', 'strategy_version_id', 'account_id', 'venue_id', 'environment',
  'window_from', 'window_to', 'trade_count', 'tp_hits', 'sl_hits', 'ttl_exits', 'selectivity_counters',
  'realized_half_spread_p50_bps', 'realized_half_spread_p90_bps', 'mean_net_bps', 'max_drawdown_pct',
];
const ROLLUP_ORDER = new Map([
  ...ROLLUP_REQUIRED, 'fill_selectivity_gap_bps', 'evaluated_armed_signals', 'missed_deep_wicks_count',
  'top_symbol', 'top_symbol_share_pct', 'questdb_table_ref', 'portfolio_snapshot_id', 'execution_receipt_ids',
  'notes', 'feed_validity_transitions', 'oms_reject_escalation', 'fill_markouts_bps', 'onchain_state_checks',
  'post_only_reject_count', 'cancel_race_fill_count', 'partial_fill_count', 'burst_latency_applied_count', 'missed_touch_queue_count',
  'stale_count', 'crossed_count', 'gapped_count', 'cancel_all_triggers',
  'cancel_rejected_count', 'pending_fill_transitions', 'expected_reject_cooldowns', 'fatal_reject_halts',
  'h0s', 'h1s', 'h2s', 'h4s', 'h8s', 'h16s', 'sample_count',
  'chain_id', 'venue', 'reorg_resync_count', 'window_drift_count', 'bloom_retry_timeouts', 'last_verified_block', 'chain_ref',
].map((field, index) => [field, index]));
const ROLLUP_FLOATS = new Set([
  'realized_half_spread_p50_bps', 'realized_half_spread_p90_bps', 'mean_net_bps', 'max_drawdown_pct',
  'fill_selectivity_gap_bps', 'top_symbol_share_pct',
]);

function rollupDigest(body) {
  // Partial and enriched adapter inputs use sorted JSON. Never retry a failed Rust digest in that format.
  if (!ROLLUP_REQUIRED.every(field => Object.hasOwn(body, field))) return sha256Canonical(body);
  let enriched = false;
  const json = JSON.stringify(body, (key, value) => {
    if (typeof value === 'number' && ROLLUP_FLOATS.has(key)) {
      if (!Number.isFinite(value)) throw new Error(`Invalid rollup float: ${key}`);
      // serde_json preserves the decimal point on whole f64 values. Rust normalizes -0 to 0.0.
      const magnitude = Math.abs(value);
      if (magnitude >= 1e16 || (magnitude > 0 && magnitude < 1e-5)) return JSON.rawJSON(value.toExponential());
      if (Number.isInteger(value)) return JSON.rawJSON(`${value}.0`);
    }
    if (!value || typeof value !== 'object' || Array.isArray(value)) return value;
    const entries = Object.entries(value);
    if (entries.some(([name]) => !ROLLUP_ORDER.has(name))) enriched = true;
    return Object.fromEntries(entries.sort(([a], [b]) => ROLLUP_ORDER.get(a) - ROLLUP_ORDER.get(b)));
  });
  return enriched ? sha256Canonical(body) : createHash('sha256').update(json).digest('hex');
}

function assertPipelineKey(type, id) {
  if (typeof id !== 'string' || !ENTITY_KEY.test(id)) {
    throw new Error(`Missing or invalid primary key for ${type}`);
  }
  if (GOVERNANCE_RESERVED_KEY_RE.test(id)) {
    throw new Error(`Single-writer violation: ${type} key "${id}" is in a governance-reserved namespace`);
  }
}

function slug(raw) {
  return String(raw).replace(/[^A-Za-z0-9._:/-]+/g, '-').slice(0, 80);
}

function count(value, field) {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error(`${field} must be a non-negative safe integer`);
  }
  return value;
}

function validateRollupCounts(payload) {
  count(payload.trade_count, 'trade_count');
  for (const field of ['tp_hits', 'sl_hits', 'ttl_exits', 'evaluated_armed_signals', 'missed_deep_wicks_count']) {
    if (Object.hasOwn(payload, field)) count(payload[field], field);
  }
  for (const group of ['selectivity_counters', 'feed_validity_transitions', 'oms_reject_escalation']) {
    const counters = payload[group];
    if (counters == null) continue;
    if (typeof counters !== 'object' || Array.isArray(counters)) throw new Error(`${group} must be a count map`);
    for (const [name, value] of Object.entries(counters)) count(value, `${group}.${name}`);
  }
}

function onchainReorgCount(checks) {
  if (checks == null) return 0;
  if (!Array.isArray(checks)) throw new Error('onchain_state_checks must be an array');
  let total = 0;
  for (const item of checks) {
    for (const name of ['window_drift_count', 'bloom_retry_timeouts']) {
      if (Object.hasOwn(item, name)) count(item[name], name);
    }
    total = count(total + count(item.reorg_resync_count, 'reorg_resync_count'), 'onchainReorgCount');
  }
  return total;
}

export function projectExecutionQualityRollup(payload, { sourceSystem = 'monday-cold-telemetry', knownAt } = {}) {
  if (!payload || payload.schema_version !== 'monday.execution_quality_rollup.v1') {
    throw new Error(`Unsupported execution quality rollup schema_version: ${payload?.schema_version}`);
  }
  const { payload_digest: digest, ...body } = payload;
  if (typeof digest !== 'string' || !/^[a-f0-9]{64}$/.test(digest)) {
    throw new Error('executionQualityRollup requires a valid lowercase 64-hex payload_digest');
  }
  const expected = rollupDigest(body);
  if (digest !== expected) {
    throw new Error(`executionQualityRollup payload_digest mismatch (expected ${expected}, got ${digest})`);
  }
  validateRollupCounts(payload);

  const mandateId = payload.mandate_id ?? payload.deployment_id ?? `src:mandate:${slug(payload.strategy_version_id ?? 'run')}`;
  const telemetryId = `rollup:${slug(mandateId)}:${digest.slice(0, 16)}`;
  assertPipelineKey('ExecutionTelemetry', telemetryId);

  const envMap = { PAPER: 'paper', SHADOW: 'shadow', LIVE_SMALL: 'live_small', LIVE: 'live', paper: 'paper', shadow: 'shadow', live_small: 'live_small', live: 'live' };
  const environment = envMap[payload.environment] ?? 'paper';

  const performance = {
    tradeCount: payload.trade_count,
    ...(typeof payload.mean_net_bps === 'number' ? { meanNetBps: payload.mean_net_bps } : {}),
    ...(typeof payload.max_drawdown_pct === 'number' ? { maxDrawdownPct: payload.max_drawdown_pct } : {}),
    ...(typeof payload.realized_half_spread_p50_bps === 'number' ? { realizedHalfSpreadP50Bps: payload.realized_half_spread_p50_bps } : {}),
    ...(typeof payload.realized_half_spread_p90_bps === 'number' ? { realizedHalfSpreadP90Bps: payload.realized_half_spread_p90_bps } : {}),
  };

  const fm = payload.fill_markouts_bps;
  const markouts = fm
    ? {
        sampleCount: count(fm.sample_count, 'sample_count'),
        ...((fm.h0s ?? fm.m0s) != null ? { markout0sBps: String(fm.h0s ?? fm.m0s) } : {}),
        ...((fm.h1s ?? fm.m1s) != null ? { markout1sBps: String(fm.h1s ?? fm.m1s) } : {}),
        ...((fm.h2s ?? fm.m2s) != null ? { markout2sBps: String(fm.h2s ?? fm.m2s) } : {}),
        ...((fm.h4s ?? fm.m4s) != null ? { markout4sBps: String(fm.h4s ?? fm.m4s) } : {}),
        ...((fm.h8s ?? fm.m8s) != null ? { markout8sBps: String(fm.h8s ?? fm.m8s) } : {}),
        ...((fm.h16s ?? fm.m16s) != null ? { markout16sBps: String(fm.h16s ?? fm.m16s) } : {}),
      }
    : undefined;

  const counters = payload.selectivity_counters ?? {};
  const selectivity = Object.fromEntries(Object.entries({
    evaluatedArmedSignals: payload.evaluated_armed_signals ?? counters.evaluated_armed_signals,
    submittedOrders: counters.submitted_orders,
    filledOrders: counters.filled_orders,
    missedDeepWicksCount: payload.missed_deep_wicks_count,
    cancelRaceFillCount: counters.cancel_race_fill_count,
    legRecoveryTriggers: counters.leg_recovery_triggers,
    bundleRevertCount: counters.bundle_revert_count,
    ...(typeof payload.fill_selectivity_gap_bps === 'number' ? { fillSelectivityGapBps: payload.fill_selectivity_gap_bps } : {}),
  }).filter(([, value]) => value !== undefined));

  const feedHealth = (payload.feed_validity_transitions || payload.oms_reject_escalation || payload.onchain_state_checks)
    ? {
        validTransitions: payload.feed_validity_transitions?.valid_transitions ?? 0,
        staleTransitions: payload.feed_validity_transitions?.stale_transitions ?? payload.feed_validity_transitions?.stale_count ?? 0,
        crossedTransitions: payload.feed_validity_transitions?.crossed_transitions ?? payload.feed_validity_transitions?.crossed_count ?? 0,
        cancelAllTriggers: payload.feed_validity_transitions?.cancel_all_triggers ?? 0,
        omsExpectedRejects: payload.oms_reject_escalation?.expected_rejects ?? payload.oms_reject_escalation?.expected_reject_cooldowns ?? 0,
        omsFatalRejects: payload.oms_reject_escalation?.fatal_rejects ?? payload.oms_reject_escalation?.fatal_reject_halts ?? 0,
        onchainReorgCount: onchainReorgCount(payload.onchain_state_checks),
      }
    : undefined;

  const pa = payload.pnl_attribution;
  const pnlAttribution = pa && typeof pa === 'object'
    ? {
        ...(typeof pa.delta_pnl_usd === 'number' ? { deltaPnlUsd: pa.delta_pnl_usd } : {}),
        ...(typeof pa.gamma_pnl_usd === 'number' ? { gammaPnlUsd: pa.gamma_pnl_usd } : {}),
        ...(typeof pa.vega_pnl_usd === 'number' ? { vegaPnlUsd: pa.vega_pnl_usd } : {}),
        ...(typeof pa.carry_funding_pnl_usd === 'number' ? { carryFundingPnlUsd: pa.carry_funding_pnl_usd } : {}),
        ...(typeof pa.spread_capture_pnl_usd === 'number' ? { spreadCapturePnlUsd: pa.spread_capture_pnl_usd } : {}),
        frictionCostUsd: Math.max(0, Number(pa.friction_cost_usd ?? 0)),
      }
    : undefined;

  return {
    telemetryId,
    title: `执行质量与毒流遥测 (${environment}) ${payload.window_start ?? payload.window_from}..${payload.window_end ?? payload.window_to}`,
    mandateRef: mandateId,
    ...(payload.portfolio_id ? { portfolioRef: payload.portfolio_id } : {}),
    ...(payload.market_id ? { marketRef: payload.market_id } : {}),
    environment,
    windowFrom: payload.window_start ?? payload.window_from,
    windowTo: payload.window_end ?? payload.window_to,
    knownAt: knownAt ?? payload.emitted_at ?? payload.generated_at ?? payload.window_end ?? payload.window_to,
    evidenceDigest: digest,
    sourceSystem,
    performance,
    ...(markouts ? { markouts } : {}),
    ...(Object.keys(selectivity).length ? { selectivity } : {}),
    ...(feedHealth ? { feedHealth } : {}),
    ...(pnlAttribution ? { pnlAttribution } : {}),
  };
}

const LEDGER_REF_FIELDS = new Set([
  'trading_account_ref', 'portfolio_ref', 'execution_venue_ref', 'strategy_version_ref',
  'latest_receipt_ref', 'latest_snapshot_ref',
]);

function validateLedgerRefs(refs) {
  if (!refs || typeof refs !== 'object' || Array.isArray(refs)) throw new Error('Missing or invalid ledger refs');
  if (Object.keys(refs).some(key => !LEDGER_REF_FIELDS.has(key))) throw new Error('Unknown ledger ref field');
  assertPipelineKey('MarginAccount', refs.trading_account_ref);
  assertPipelineKey('Portfolio', refs.portfolio_ref);
  assertPipelineKey('ExecutionVenue', refs.execution_venue_ref);
  for (const field of ['strategy_version_ref', 'latest_receipt_ref', 'latest_snapshot_ref']) {
    const id = refs[field];
    if (field !== 'strategy_version_ref' && id == null) continue; // Frozen V1 allows null for absent pointers.
    if (typeof id !== 'string' || !/^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$/.test(id)) {
      throw new Error(`Invalid ledger refs.${field}`);
    }
  }
}

function ledgerRefs(payload) {
  const maps = ['ontology_refs', 'monday_v3_refs', 'monday_v2_refs']
    .filter(key => Object.hasOwn(payload, key)).map(key => payload[key]);
  if (!maps.length) throw new Error('Missing ledger refs');
  for (const map of maps) validateLedgerRefs(map);
  const [refs, ...aliases] = maps;
  if (aliases.some(alias => canonicalJson(alias) !== canonicalJson(refs))) throw new Error('Conflicting ledger refs');
  return refs;
}

function balanceMoney(assetId, amount) {
  if (typeof assetId !== 'string' || !ASSET_CODE.test(assetId)
    || typeof amount !== 'string' || !SIGNED_DECIMAL.test(amount) || amount.length > 100) {
    throw new Error('Ledger balance requires an asset_id and exact decimal amount');
  }
  return { assetId, amount };
}

export function projectAccountLedgerProjection(payload, { knownAt } = {}) {
  if (!payload || payload.schema_version !== 'monday.account_ledger_projection.v1') {
    throw new Error(`Unsupported accountLedgerProjection schema_version: ${payload?.schema_version}`);
  }
  if (payload.hot_path_foundry_calls_forbidden !== true) {
    throw new Error('§7.3 airgap violation: hot_path_foundry_calls_forbidden must be strictly true');
  }
  const { payload_digest: digest, ...body } = payload;
  if (typeof digest !== 'string' || !/^[a-f0-9]{64}$/.test(digest)) {
    throw new Error('accountLedgerProjection requires a valid lowercase 64-hex payload_digest');
  }
  // AccountLedgerProjectionV1 hashes serde_json::to_value, which recursively sorts object keys.
  const expected = sha256Canonical(body);
  if (digest !== expected) {
    throw new Error(`accountLedgerProjection payload_digest mismatch (expected ${expected}, got ${digest})`);
  }

  const refs = ledgerRefs(payload);
  const mismatchCount = count(payload.reconciliation?.mismatch_count, 'mismatchCount');
  const venueSlug = slug(payload.venue_id.toLowerCase());
  const acctSlug = slug(payload.account_id);
  const nativeSource = `account-ledger:${acctSlug}:seq:${payload.ledger_sequence}`;
  const reconciliationStatus = mismatchCount > 0
    ? 'mismatch'
    : payload.reconciliation.exchange_reconciled === true ? 'reconciled' : 'pending';

  const modeMap = {
    PAPER: 'PAPER_ONLY_ZERO_REAL_MONEY',
    PAPER_ONLY_ZERO_REAL_MONEY: 'PAPER_ONLY_ZERO_REAL_MONEY',
    SHADOW: 'SHADOW',
    LIVE_SMALL: 'LIVE_SMALL',
    LIVE: 'LIVE',
  };
  const parseOptionalFinite = (value) => {
    if (value === null || value === undefined || value === '') return undefined;
    const n = Number(value);
    return Number.isFinite(n) ? n : undefined;
  };
  const equityUsd = parseOptionalFinite(payload.equity_usd);
  const maintenanceMarginUsd = parseOptionalFinite(payload.maintenance_margin_usd);
  const explicitMarginBuffer = parseOptionalFinite(payload.margin_buffer_ratio);
  const marginBufferRatio = explicitMarginBuffer !== undefined
    ? explicitMarginBuffer
    : (equityUsd !== undefined && maintenanceMarginUsd !== undefined && maintenanceMarginUsd > 0
      ? equityUsd / maintenanceMarginUsd
      : undefined);
  const validStatuses = new Set(['active', 'margin_warning', 'restricted', 'closed', 'unknown']);
  const status = validStatuses.has(payload.status)
    ? payload.status
    : (payload.margin_warning === true ? 'margin_warning' : 'unknown');

  const marginAccount = MARGIN_MODES.includes(body.margin_mode) ? {
    accountId: refs.trading_account_ref,
    title: `账户 ${payload.account_id} (${payload.venue_id})`,
    portfolioRef: refs.portfolio_ref,
    venueRef: refs.execution_venue_ref,
    accountMode: modeMap[payload.account_mode] ?? payload.account_mode,
    marginMode: body.margin_mode,
    ...(equityUsd !== undefined ? { equityUsd } : {}),
    ...(maintenanceMarginUsd !== undefined ? { maintenanceMarginUsd } : {}),
    ...(marginBufferRatio !== undefined ? { marginBufferRatio } : {}),
    asOf: payload.projected_at,
    nativeSource,
    reconciliationStatus,
    mismatchCount,
    status,
  } : null;

  const positions = (payload.positions ?? []).map((pos) => {
    const symSlug = slug(pos.symbol).slice(0, 28);
    const posHash = sha256Canonical([payload.venue_id, payload.account_id, pos.symbol]).slice(0, 12);
    const positionId = `ledger:pos:${acctSlug.slice(0, 28)}:${venueSlug.slice(0, 24)}:${symSlug}:${posHash}`;
    assertPipelineKey('Position', positionId);
    const qtyNum = Number(pos.exact_decimal_qty);
    const side = qtyNum > 0 ? 'long' : qtyNum < 0 ? 'short' : 'flat';
    return {
      positionId,
      title: `${payload.venue_id} ${pos.symbol} 头寸 (${pos.exact_decimal_qty})`,
      accountRef: refs.trading_account_ref,
      marketRef: `src:market:mkt:${venueSlug}:${slug(pos.symbol)}`,
      side,
      quantity: pos.exact_decimal_qty,
      vwapPrice: pos.vwap_price,
      ...(pos.mark_price != null && String(pos.mark_price).trim() !== '' ? { markPrice: String(pos.mark_price).trim() } : {}),
      realizedPnl: { assetId: 'USD', amount: pos.realized_pnl_usd },
      unrealizedPnl: { assetId: 'USD', amount: pos.unrealized_pnl_usd },
      asOf: pos.updated_at,
      nativeSource,
      reconciliationStatus,
    };
  });

  const balances = (payload.balances ?? []).map((balance) => {
    const { asset_id: asset, settlement_unit_ref: unit } = balance;
    if (unit != null) assertPipelineKey('SettlementUnit', unit);
    const identity = [payload.venue_id, payload.account_id, asset, unit ?? null];
    return {
      balanceId: `ledger:bal:${sha256Canonical(identity)}`,
      title: `${payload.venue_id} ${asset} 余额 (${payload.account_id})`,
      accountRef: refs.trading_account_ref,
      ...(unit != null ? { settlementUnitRef: unit } : {}),
      amount: balanceMoney(asset, balance.amount),
      ...(balance.available != null ? { available: balanceMoney(asset, balance.available) } : {}),
      ...(balance.in_flight_transfer != null ? { inFlightTransfer: balanceMoney(asset, balance.in_flight_transfer) } : {}),
      asOf: balance.updated_at ?? payload.projected_at,
      nativeSource,
      reconciliationStatus,
    };
  });

  return {
    marginAccount,
    positions,
    balances,
    knownAt: knownAt ?? payload.projected_at,
  };
}
