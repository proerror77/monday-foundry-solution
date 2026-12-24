// Contract 4 (`monday.execution_quality_rollup.v1` + `monday.account_ledger_projection.v1`)
// projection adapter into MondayV3 (v3.1.0): `ExecutionTelemetry`, `MarginAccount`, `Position`, and `Balance`.
// Strictly read-only & fail-closed: validates schema_version, hot_path_foundry_calls_forbidden === true,
// canonical SHA-256 payload_digest, and single-writer key namespaces.
import { createHash } from 'node:crypto';
import { GOVERNANCE_RESERVED_KEY_RE } from '../resources/sources.mjs';

export function canonicalJson(value) {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  const keys = Object.keys(value).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalJson(value[k])}`).join(',')}}`;
}

export function sha256Canonical(value) {
  return createHash('sha256').update(canonicalJson(value)).digest('hex');
}

function assertPipelineKey(type, id) {
  if (typeof id !== 'string' || !id.trim()) {
    throw new Error(`Missing primary key for ${type}`);
  }
  if (GOVERNANCE_RESERVED_KEY_RE.test(id)) {
    throw new Error(`Single-writer violation: ${type} key "${id}" is in a governance-reserved namespace`);
  }
}

function slug(raw) {
  return String(raw).replace(/[^A-Za-z0-9._:/-]+/g, '-').slice(0, 80);
}

export function projectExecutionQualityRollup(payload, { sourceSystem = 'monday-cold-telemetry', knownAt } = {}) {
  if (!payload || payload.schema_version !== 'monday.execution_quality_rollup.v1') {
    throw new Error(`Unsupported execution quality rollup schema_version: ${payload?.schema_version}`);
  }
  const { payload_digest: digest, ...body } = payload;
  if (typeof digest !== 'string' || !/^[a-f0-9]{64}$/.test(digest)) {
    throw new Error('executionQualityRollup requires a valid lowercase 64-hex payload_digest');
  }
  const expected = sha256Canonical(body);
  if (digest !== expected) {
    throw new Error(`executionQualityRollup payload_digest mismatch (expected ${expected}, got ${digest})`);
  }

  const mandateId = payload.mandate_id ?? payload.deployment_id ?? `src:mandate:${slug(payload.strategy_version_id ?? 'run')}`;
  const telemetryId = `rollup:${slug(mandateId)}:${digest.slice(0, 16)}`;
  assertPipelineKey('ExecutionTelemetry', telemetryId);

  const envMap = { PAPER: 'paper', SHADOW: 'shadow', LIVE_SMALL: 'live_small', LIVE: 'live', paper: 'paper', shadow: 'shadow', live_small: 'live_small', live: 'live' };
  const environment = envMap[payload.environment] ?? 'paper';

  const performance = {
    tradeCount: payload.trade_count ?? 0,
    ...(typeof payload.mean_net_bps === 'number' ? { meanNetBps: payload.mean_net_bps, netReturnBps: payload.mean_net_bps } : {}),
    ...(typeof payload.max_drawdown_pct === 'number' ? { maxDrawdownPct: payload.max_drawdown_pct } : {}),
    ...(typeof payload.realized_half_spread_p50_bps === 'number' ? { realizedHalfSpreadP50Bps: payload.realized_half_spread_p50_bps } : {}),
    ...(typeof payload.realized_half_spread_p90_bps === 'number' ? { realizedHalfSpreadP90Bps: payload.realized_half_spread_p90_bps } : {}),
  };

  const fm = payload.fill_markouts_bps;
  const markouts = fm
    ? {
        sampleCount: fm.sample_count ?? payload.trade_count ?? 0,
        ...((fm.h0s ?? fm.m0s) != null ? { markout0sBps: String(fm.h0s ?? fm.m0s) } : {}),
        ...((fm.h1s ?? fm.m1s) != null ? { markout1sBps: String(fm.h1s ?? fm.m1s) } : {}),
        ...((fm.h2s ?? fm.m2s) != null ? { markout2sBps: String(fm.h2s ?? fm.m2s) } : {}),
        ...((fm.h4s ?? fm.m4s) != null ? { markout4sBps: String(fm.h4s ?? fm.m4s) } : {}),
        ...((fm.h8s ?? fm.m8s) != null ? { markout8sBps: String(fm.h8s ?? fm.m8s) } : {}),
        ...((fm.h16s ?? fm.m16s) != null ? { markout16sBps: String(fm.h16s ?? fm.m16s) } : {}),
      }
    : undefined;

  const selectivity = (payload.selectivity_counters || typeof payload.evaluated_armed_signals === 'number')
    ? {
        evaluatedArmedSignals: payload.evaluated_armed_signals ?? payload.selectivity_counters?.evaluated_armed_signals ?? 0,
        submittedOrders: payload.selectivity_counters?.submitted_orders ?? payload.trade_count ?? 0,
        filledOrders: payload.selectivity_counters?.filled_orders ?? payload.trade_count ?? 0,
        missedDeepWicksCount: payload.missed_deep_wicks_count ?? payload.selectivity_counters?.missed_touch_queue_count ?? 0,
        cancelRaceFillCount: payload.selectivity_counters?.cancel_race_fill_count ?? 0,
        legRecoveryTriggers: payload.selectivity_counters?.leg_recovery_triggers ?? 0,
        bundleRevertCount: payload.selectivity_counters?.bundle_revert_count ?? 0,
        ...(typeof payload.fill_selectivity_gap_bps === 'number' ? { fillSelectivityGapBps: payload.fill_selectivity_gap_bps } : {}),
      }
    : undefined;

  const feedHealth = (payload.feed_validity_transitions || payload.oms_reject_escalation || payload.onchain_state_checks)
    ? {
        validTransitions: payload.feed_validity_transitions?.valid_transitions ?? 0,
        staleTransitions: payload.feed_validity_transitions?.stale_transitions ?? payload.feed_validity_transitions?.stale_count ?? 0,
        crossedTransitions: payload.feed_validity_transitions?.crossed_transitions ?? payload.feed_validity_transitions?.crossed_count ?? 0,
        cancelAllTriggers: payload.feed_validity_transitions?.cancel_all_triggers ?? 0,
        omsExpectedRejects: payload.oms_reject_escalation?.expected_rejects ?? payload.oms_reject_escalation?.expected_reject_cooldowns ?? 0,
        omsFatalRejects: payload.oms_reject_escalation?.fatal_rejects ?? payload.oms_reject_escalation?.fatal_reject_halts ?? 0,
        onchainReorgCount: Array.isArray(payload.onchain_state_checks)
          ? payload.onchain_state_checks.reduce((acc, item) => acc + (item.reorg_resync_count ?? 0), 0)
          : 0,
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
    knownAt: knownAt ?? payload.emitted_at ?? payload.window_end ?? payload.window_to,
    evidenceDigest: digest,
    sourceSystem,
    performance,
    ...(markouts ? { markouts } : {}),
    ...(selectivity ? { selectivity } : {}),
    ...(feedHealth ? { feedHealth } : {}),
    ...(pnlAttribution ? { pnlAttribution } : {}),
  };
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
  const expected = sha256Canonical(body);
  if (digest !== expected) {
    throw new Error(`accountLedgerProjection payload_digest mismatch (expected ${expected}, got ${digest})`);
  }

  const refs = payload.monday_v2_refs;
  const venueSlug = slug(payload.venue_id.toLowerCase());
  const acctSlug = slug(payload.account_id);
  const nativeSource = `account-ledger:${acctSlug}:seq:${payload.ledger_sequence}`;
  const reconciliationStatus = payload.reconciliation.exchange_reconciled && payload.reconciliation.mismatch_count === 0
    ? 'reconciled'
    : payload.reconciliation.mismatch_count > 0
      ? 'mismatch'
      : 'pending';

  assertPipelineKey('MarginAccount', refs.trading_account_ref);
  assertPipelineKey('Portfolio', refs.portfolio_ref);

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
    : (payload.margin_warning === true ? 'margin_warning' : 'active');

  const marginAccount = {
    accountId: refs.trading_account_ref,
    title: `隔离保证金账户 ${payload.account_id} (${payload.venue_id})`,
    portfolioRef: refs.portfolio_ref,
    venueRef: refs.execution_venue_ref,
    accountMode: modeMap[payload.account_mode] ?? payload.account_mode,
    marginMode: 'cross_margin',
    ...(equityUsd !== undefined ? { equityUsd } : {}),
    ...(maintenanceMarginUsd !== undefined ? { maintenanceMarginUsd } : {}),
    ...(marginBufferRatio !== undefined ? { marginBufferRatio } : {}),
    asOf: payload.projected_at,
    nativeSource,
    reconciliationStatus,
    mismatchCount: payload.reconciliation.mismatch_count,
    status,
  };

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

  return {
    marginAccount,
    positions,
    knownAt: knownAt ?? payload.projected_at,
  };
}
