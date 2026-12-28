// PMXT & Telonex Historical L2 Orderbook Delta + Trade Tick Vendor Catalog for MondayV3.
//
// Complements `gov:hist-src:sii-polymarket-data` (which holds Polygon on-chain OrderFilled fills
// only, with zero L2 orderbook snapshots or unfilled quotes) by registering clean-room vendor
// schemas and local Parquet mirror specifications discovered from
// `evan-kolberg/prediction-market-backtesting` (v4.1-alpha).
//
// STRICT LICENSE & AIRGAP BOUNDARY:
//   - Upstream `evan-kolberg/prediction-market-backtesting` has mixed MIT + LGPL-3.0-or-later
//     licensing due to NautilusTrader integration.
//   - ZERO upstream LGPL code, crates, or adapters are imported into MondayV3.
//   - This module registers clean-room vendor data schemas, local Parquet mirror layout metadata,
//     and fail-closed `ProtectedWindowBoundary` projections ONLY (ADR-0005 / §7.3).
import {
  buildProtectedWindowBoundaryPayload,
  canonicalJsonBoundary,
  resolveDatasetBoundaryProjection,
  sha256HexBoundary,
  validateProtectedWindowBoundaryRecord,
  windowViolatesDynamicBoundaries,
} from '../../solution-v3/handlers/protected-window-boundary.mjs';

export const PMXT_TELONEX_SOURCE_ID = 'gov:hist-src:pmxt-telonex-l2';
export const PMXT_TELONEX_SOURCE_SLUG = 'pmxt-telonex-l2';
export const PMXT_TELONEX_DATASET_FAMILY = 'monday.polymarket_l2_book.v1';

export const PMXT_TELONEX_INDEX_URL =
  'https://evan-kolberg.github.io/prediction-market-backtesting/data-vendors/';
export const PMXT_TELONEX_DOCS_URL =
  'https://evan-kolberg.github.io/prediction-market-backtesting/data-loading/';
export const PMXT_TELONEX_REPO_URL =
  'https://github.com/evan-kolberg/prediction-market-backtesting';

export const PMXT_TELONEX_CHANGELOG_REVISION = 'v4.1-alpha-2026-05-16';
export const PMXT_TELONEX_COVERAGE_START_UTC = '2025-01-01T00:00:00.000Z';
export const PMXT_TELONEX_COVERAGE_END_UTC = '2026-12-27T23:59:59.000Z';
export const PMXT_TELONEX_UPSTREAM_UPDATED_AT = '2026-12-27T23:59:59.000Z';
export const PMXT_TELONEX_DEFAULT_KNOWN_AT = '2026-12-28T00:00:00.000Z';
export const PMXT_TELONEX_MIN_PURGE_MARGIN_SECONDS = 86_400; // Non-downgradeable 24h floor

function buildMonthlyPeriods(startYear, startMonth, endYear, endMonth) {
  const out = [];
  for (let yr = startYear; yr <= endYear; yr += 1) {
    const lo = yr === startYear ? startMonth : 1;
    const hi = yr === endYear ? endMonth : 12;
    for (let mo = lo; mo <= hi; mo += 1) {
      out.push(`${yr}-${String(mo).padStart(2, '0')}`);
    }
  }
  return Object.freeze(out);
}

export const PMXT_TELONEX_MONTHLY_PERIODS = buildMonthlyPeriods(2025, 1, 2026, 12);

/**
 * Clean-room reference metadata documenting PMXT and Telonex local Parquet mirror layouts
 * (zero upstream LGPL code imported; data layout & staging contract only).
 */
export const PMXT_TELONEX_LOCAL_MIRROR_LAYOUTS = Object.freeze({
  pmxt: Object.freeze({
    vendorSlug: 'pmxt',
    referenceProject: 'https://github.com/qoery-com/pmxt',
    supportedVenue: 'polymarket',
    dataKinds: ['l2_orderbook_deltas', 'l2_book_snapshots'],
    localMirrorConvention: '<LOCAL_MIRROR_ROOT>/pmxt/polymarket/<YYYY-MM>/<market_slug_or_token_id>.parquet',
    stagingRule: 'Stage raw vendor Parquet strictly outside git (/tmp or external volume); verify ProtectedWindowBoundary before download.',
    upstreamCodeImported: false,
  }),
  telonex: Object.freeze({
    vendorSlug: 'telonex',
    referenceDocs: 'https://evan-kolberg.github.io/prediction-market-backtesting/data-vendors/#telonex',
    supportedVenue: 'polymarket',
    dataKinds: ['l2_orderbook_deltas', 'clob_trade_ticks', 'btc_5m_book_replay'],
    localMirrorConvention: '<LOCAL_MIRROR_ROOT>/telonex/polymarket/<YYYY-MM>/<market_slug_or_token_id>.parquet',
    stagingRule: 'Stage raw vendor Parquet strictly outside git (/tmp or external volume); verify ProtectedWindowBoundary before download.',
    upstreamCodeImported: false,
  }),
});

export const PMXT_TELONEX_AUDITED_MANIFEST = Object.freeze({
  catalogId: PMXT_TELONEX_SOURCE_ID,
  sourceSlug: PMXT_TELONEX_SOURCE_SLUG,
  datasetFamily: PMXT_TELONEX_DATASET_FAMILY,
  referenceDocs: PMXT_TELONEX_INDEX_URL,
  referenceRepo: PMXT_TELONEX_REPO_URL,
  referenceRevision: PMXT_TELONEX_CHANGELOG_REVISION,
  vendors: ['pmxt', 'telonex'],
  supportedVenues: ['polymarket'],
  excludedVenues: ['binance', 'bybit', 'kalshi', 'limitless', 'opinion'],
  upstreamLgplCodeImported: false,
  licenseComplianceNote: 'Clean-room data schema and vendor mirror catalog only; zero LGPL-3.0 code imported.',
});

export const PMXT_TELONEX_AUDITED_INDEX_SHA256 = sha256HexBoundary(
  canonicalJsonBoundary(PMXT_TELONEX_AUDITED_MANIFEST),
);

/**
 * Default Polymarket L2 orderbook OOS validation & holdout protected temporal intervals
 * for `monday.polymarket_l2_book.v1` (>= 24h purge floor).
 */
export const PMXT_TELONEX_PROTECTED_WINDOWS = Object.freeze([
  Object.freeze({
    windowId: 'gov:boundary:win:pm-l2-oos-val-2026-09-to-2026-10',
    role: 'validation',
    rangeFrom: '2026-09-01T00:00:00.000Z',
    rangeTo: '2026-11-01T00:00:00.000Z',
    purgeGapSeconds: PMXT_TELONEX_MIN_PURGE_MARGIN_SECONDS,
  }),
  Object.freeze({
    windowId: 'gov:boundary:win:pm-l2-holdout-2026-11-to-2026-12',
    role: 'sealed_holdout',
    rangeFrom: '2026-11-01T00:00:00.000Z',
    rangeTo: '2026-12-31T23:59:59.000Z',
    purgeGapSeconds: PMXT_TELONEX_MIN_PURGE_MARGIN_SECONDS,
  }),
]);

export const PMXT_TELONEX_KNOWN_ISSUES = Object.freeze([
  Object.freeze({
    issueId: 'PMXT-TELONEX-VENDOR-L2-BOUNDARY',
    scope: 'global',
    severity: 'high',
    summary: 'PMXT and Telonex supply Polymarket historical L2 orderbook deltas and CLOB trade ticks via local Parquet mirrors (complementing SII on-chain fills which lack L2 quotes); vendor depth truncation, book-update batching, and clock alignment differ across PMXT and Telonex.',
    caveatRule: 'Verify active ProtectedWindowBoundary (monday.polymarket_l2_book.v1) with >= 86400s purge margin BEFORE any local mirror download or replay; record vendor provenance separately and never mix PMXT and Telonex deltas inside one orderbook state stream without explicit reconciliation.',
  }),
  Object.freeze({
    issueId: 'UPSTREAM-LGPL-CODE-EXCLUDED',
    scope: 'global',
    severity: 'high',
    summary: 'Upstream repository evan-kolberg/prediction-market-backtesting carries mixed MIT + LGPL-3.0-or-later licensing (NautilusTrader extension). MondayV3 imports ZERO upstream LGPL code, crates, or adapters.',
    caveatRule: 'Treat this source strictly as a clean-room data schema and local Parquet mirror vendor catalog; all backtest, metric, and calibration code in MondayV3 must remain clean-room MIT-compatible with zero LGPL imports.',
  }),
  Object.freeze({
    issueId: 'PMXT-TELONEX-NO-KALSHI-L2-PATH',
    scope: 'kalshi,limitless,opinion',
    severity: 'warning',
    summary: 'Kalshi lacks a public runnable historical L2 orderbook backtest path; Limitless.exchange and Opinion.trade adapters are unimplemented upstream.',
    caveatRule: 'Fail closed on requests for kalshi, limitless, opinion, binance, or bybit; never substitute Polymarket L2 books for another venue.',
  }),
  Object.freeze({
    issueId: 'PMXT-TELONEX-PASSIVE-QUEUE-UNCERTAINTY',
    scope: 'pmxt/polymarket/l2-book-deltas,telonex/polymarket/l2-book-deltas',
    severity: 'caveat',
    summary: 'Historical L2 orderbook delta feeds do not expose full FIFO order-ID queue position at every price level, so naive passive Maker fill assumptions overstate fill rates and understate adverse selection.',
    caveatRule: 'Require calibrated Maker fill-probability haircuts and post-fill adverse-selection markout checks before promoting any zero-fee Maker strategy.',
  }),
]);

function buildPmxtTelonexSeriesDefinitions(coverageEndUtc, syncedUntilUtc) {
  return [
    {
      seriesPath: 'pmxt/polymarket/l2-book-deltas',
      seriesKind: 'orderbook_l2',
      venue: 'polymarket',
      marketKind: 'PREDICTION_CLOB',
      quote: 'USDC',
      granularity: '1s',
      partitionUnit: 'month',
      periods: [...PMXT_TELONEX_MONTHLY_PERIODS],
      urlTemplate:
        'https://evan-kolberg.github.io/prediction-market-backtesting/data-vendors/pmxt/polymarket/l2-book-deltas/{period}.parquet',
      columns: [
        'ts_event_ns', 'ts_recv_ns', 'market_id', 'token_id', 'outcome',
        'side', 'action', 'price', 'size', 'level_index', 'sequence_num',
      ],
      physicalUnits: {
        ts_event_ns: 'utc_epoch_nanoseconds_clob_event',
        ts_recv_ns: 'utc_epoch_nanoseconds_vendor_capture',
        market_id: 'polymarket_gamma_market_id',
        token_id: 'erc1155_outcome_token_id',
        outcome: 'yes_or_no_outcome_label',
        side: 'bid_or_ask_side',
        action: 'snapshot_add_update_delete',
        price: 'usdc_per_outcome_share_0_to_1',
        size: 'outcome_share_qty',
        level_index: 'zero_based_depth_level',
        sequence_num: 'monotonic_book_sequence',
      },
      symbolCount: 5000,
      delistedCount: 0,
      sampleSymbols: ['POLYMARKET', 'BTC5M', 'NEGRISK'],
      coverageStartUtc: PMXT_TELONEX_COVERAGE_START_UTC,
      coverageEndUtc,
      syncedUntilUtc,
    },
    {
      seriesPath: 'telonex/polymarket/l2-book-deltas',
      seriesKind: 'orderbook_l2',
      venue: 'polymarket',
      marketKind: 'PREDICTION_CLOB',
      quote: 'USDC',
      granularity: '1s',
      partitionUnit: 'month',
      periods: [...PMXT_TELONEX_MONTHLY_PERIODS],
      urlTemplate:
        'https://evan-kolberg.github.io/prediction-market-backtesting/data-vendors/telonex/polymarket/l2-book-deltas/{period}.parquet',
      columns: [
        'ts_event_ns', 'ts_recv_ns', 'market_slug', 'condition_id', 'token_id',
        'side', 'action', 'price', 'size', 'book_depth_level', 'sequence_num',
      ],
      physicalUnits: {
        ts_event_ns: 'utc_epoch_nanoseconds_clob_event',
        ts_recv_ns: 'utc_epoch_nanoseconds_vendor_capture',
        market_slug: 'polymarket_market_slug',
        condition_id: 'ctf_condition_hex_id',
        token_id: 'erc1155_outcome_token_id',
        side: 'bid_or_ask_side',
        action: 'snapshot_add_update_delete',
        price: 'usdc_per_outcome_share_0_to_1',
        size: 'outcome_share_qty',
        book_depth_level: 'zero_based_depth_level',
        sequence_num: 'monotonic_book_sequence',
      },
      symbolCount: 5000,
      delistedCount: 0,
      sampleSymbols: ['POLYMARKET', 'BTC5M', 'NEGRISK'],
      coverageStartUtc: PMXT_TELONEX_COVERAGE_START_UTC,
      coverageEndUtc,
      syncedUntilUtc,
    },
    {
      seriesPath: 'telonex/polymarket/clob-trade-ticks',
      seriesKind: 'clob_fills',
      venue: 'polymarket',
      marketKind: 'PREDICTION_CLOB',
      quote: 'USDC',
      granularity: '1s',
      partitionUnit: 'month',
      periods: [...PMXT_TELONEX_MONTHLY_PERIODS],
      urlTemplate:
        'https://evan-kolberg.github.io/prediction-market-backtesting/data-vendors/telonex/polymarket/clob-trade-ticks/{period}.parquet',
      columns: [
        'ts_event_ns', 'ts_recv_ns', 'market_slug', 'token_id',
        'aggressor_side', 'price', 'size', 'usd_notional', 'trade_id',
      ],
      physicalUnits: {
        ts_event_ns: 'utc_epoch_nanoseconds_clob_match',
        ts_recv_ns: 'utc_epoch_nanoseconds_vendor_capture',
        market_slug: 'polymarket_market_slug',
        token_id: 'erc1155_outcome_token_id',
        aggressor_side: 'buy_or_sell_taker_side',
        price: 'usdc_per_outcome_share_0_to_1',
        size: 'outcome_share_qty',
        usd_notional: 'usdc_notional',
        trade_id: 'clob_trade_identifier',
      },
      symbolCount: 5000,
      delistedCount: 0,
      sampleSymbols: ['POLYMARKET', 'BTC5M'],
      coverageStartUtc: PMXT_TELONEX_COVERAGE_START_UTC,
      coverageEndUtc,
      syncedUntilUtc,
    },
    {
      seriesPath: 'telonex/polymarket/btc-5m-book-replay',
      seriesKind: 'orderbook_l2',
      venue: 'polymarket',
      marketKind: 'PREDICTION_BINARY_5M',
      quote: 'USDC',
      granularity: '5m',
      partitionUnit: 'month',
      periods: [...PMXT_TELONEX_MONTHLY_PERIODS],
      urlTemplate:
        'https://evan-kolberg.github.io/prediction-market-backtesting/data-vendors/telonex/polymarket/btc-5m-book-replay/{period}.parquet',
      columns: [
        'ts_event_ns', 'window_start_utc', 'window_end_utc', 'token_id',
        'best_bid', 'best_ask', 'bid_depth_top5', 'ask_depth_top5', 'microprice', 'imbalance',
      ],
      physicalUnits: {
        ts_event_ns: 'utc_epoch_nanoseconds_clob_event',
        window_start_utc: 'iso_utc_5m_market_open',
        window_end_utc: 'iso_utc_5m_market_expiry',
        token_id: 'erc1155_outcome_token_id',
        best_bid: 'usdc_per_outcome_share_0_to_1',
        best_ask: 'usdc_per_outcome_share_0_to_1',
        bid_depth_top5: 'outcome_share_qty',
        ask_depth_top5: 'outcome_share_qty',
        microprice: 'usdc_per_outcome_share_0_to_1',
        imbalance: 'normalized_ratio_minus1_to_1',
      },
      symbolCount: 256,
      delistedCount: 0,
      sampleSymbols: ['BTC5M', 'POLYMARKET'],
      coverageStartUtc: PMXT_TELONEX_COVERAGE_START_UTC,
      coverageEndUtc,
      syncedUntilUtc,
    },
  ];
}

/**
 * Builds the canonical `RegisterHistoricalDataSource` payload for `gov:hist-src:pmxt-telonex-l2`.
 * Strictly satisfies MondayV3 `HistoricalDataSource` schema and `CanRegisterHistoricalDataSource` guard.
 */
export function buildPmxtTelonexSourcePayload({
  sourceId = PMXT_TELONEX_SOURCE_ID,
  datasetFamily = PMXT_TELONEX_DATASET_FAMILY,
  indexSha256 = PMXT_TELONEX_AUDITED_INDEX_SHA256,
  changelogRevision = PMXT_TELONEX_CHANGELOG_REVISION,
  status = 'active',
  createdAt = PMXT_TELONEX_DEFAULT_KNOWN_AT,
  knownAt = PMXT_TELONEX_DEFAULT_KNOWN_AT,
  sourceSystem = 'pmxt-telonex-l2:vendor-schema-catalog-v1',
} = {}) {
  const knownMsCap = Number.isFinite(Date.parse(knownAt)) ? Date.parse(knownAt) : Number.POSITIVE_INFINITY;
  const clampToKnownAt = (iso) => {
    const ms = Date.parse(iso);
    if (!Number.isFinite(ms)) return iso;
    return ms > knownMsCap ? new Date(knownMsCap).toISOString() : new Date(ms).toISOString();
  };

  const coverageEndUtc = clampToKnownAt(PMXT_TELONEX_COVERAGE_END_UTC);
  const upstreamUpdatedAt = clampToKnownAt(PMXT_TELONEX_UPSTREAM_UPDATED_AT);
  const seriesDefinitions = buildPmxtTelonexSeriesDefinitions(coverageEndUtc, upstreamUpdatedAt);

  const partitioningSpec = {
    partitionedUrlTemplate:
      'https://evan-kolberg.github.io/prediction-market-backtesting/data-vendors/{seriesPath}/{period}.parquet',
    unpartitionedUrlTemplate:
      'https://evan-kolberg.github.io/prediction-market-backtesting/data-vendors/{tablePath}.parquet',
    monthBoundsRule: '[YYYY-MM-01T00:00:00.000Z, nextMonth-01T00:00:00.000Z)',
    yearBoundsRule: '[YYYY-01-01T00:00:00.000Z, (YYYY+1)-01-01T00:00:00.000Z)',
    forbidMixedProtectedBundle: true,
    crossMarketSubstitutionAllowed: false,
    minPurgeGapSeconds: PMXT_TELONEX_MIN_PURGE_MARGIN_SECONDS,
    minimumProtectedPurgeGapSeconds: PMXT_TELONEX_MIN_PURGE_MARGIN_SECONDS,
  };

  return {
    sourceId,
    title: 'PMXT & Telonex Polymarket L2 订单簿增量与逐笔成交数据源目录 (纯数据目录/零LGPL代码)',
    sourceSlug: PMXT_TELONEX_SOURCE_SLUG,
    providerName: 'PMXT & Telonex Local Parquet Mirrors (Schema Ref: evan-kolberg/prediction-market-backtesting)',
    status,
    indexUrl: PMXT_TELONEX_INDEX_URL,
    docsUrl: PMXT_TELONEX_DOCS_URL,
    repositoryUrl: PMXT_TELONEX_REPO_URL,
    indexSha256,
    changelogRevision,
    datasetFamily,
    supportedVenues: ['polymarket'],
    excludedVenues: ['binance', 'bybit', 'kalshi', 'limitless', 'opinion'],
    supportedGranularities: ['1s', '1m', '5m'],
    supportedSeriesJson: JSON.stringify(seriesDefinitions),
    partitioningSpecJson: JSON.stringify(partitioningSpec),
    coverageStartUtc: PMXT_TELONEX_COVERAGE_START_UTC,
    coverageEndUtc,
    upstreamUpdatedAt,
    licenseSpdx: 'MIT',
    attributionTerms:
      'Clean-room MondayV3 vendor schema & local Parquet mirror catalog ONLY (MIT). Upstream evan-kolberg/prediction-market-backtesting uses mixed MIT + LGPL-3.0-or-later (NautilusTrader); ZERO upstream LGPL code is imported. Stage raw vendor Parquet strictly outside git and verify ProtectedWindowBoundary before any download.',
    knownIssuesJson: JSON.stringify(PMXT_TELONEX_KNOWN_ISSUES),
    createdAt,
    knownAt,
    sourceSystem,
  };
}

/**
 * Builds the authoritative non-sensitive `ProtectedWindowBoundary` projection
 * (`ValidationSplit` role `boundary_projection`) for `monday.polymarket_l2_book.v1`.
 */
export function buildPmxtTelonexBoundaryProjection({
  boundaryId = `gov:boundary:${PMXT_TELONEX_DATASET_FAMILY}`,
  datasetFamily = PMXT_TELONEX_DATASET_FAMILY,
  boundaryAuthorityProducer = 'independent-evaluator',
  boundaryGeneratedAt = new Date(Date.now() - 60_000).toISOString(),
  boundaryExpiresAt = new Date(Date.now() + 30 * 86_400_000).toISOString(),
  extraProtectedWindows = [],
  restrictedRefIds = [],
} = {}) {
  const dedupMap = new Map();
  for (const w of [...PMXT_TELONEX_PROTECTED_WINDOWS, ...(extraProtectedWindows ?? [])]) {
    if (!w?.windowId) continue;
    dedupMap.set(w.windowId, {
      ...w,
      purgeGapSeconds: Math.max(
        PMXT_TELONEX_MIN_PURGE_MARGIN_SECONDS,
        Number.isSafeInteger(w.purgeGapSeconds) ? w.purgeGapSeconds : 0,
      ),
    });
  }
  return buildProtectedWindowBoundaryPayload({
    boundaryId,
    title: `Authoritative Protected-Window Boundary Projection (${datasetFamily}, Polymarket L2 OOS/holdout 2026-09..2026-12 + 24h purge)`,
    datasetFamily,
    boundaryAuthorityProducer,
    boundaryGeneratedAt,
    boundaryExpiresAt,
    protectedWindows: [...dedupMap.values()],
    restrictedRefIds,
    rule: 'Fail-closed gate blocking any PMXT or Telonex L2 Parquet mirror download or replay overlapping or within 24h (86400s) purge margin of 2026-09..2026-12 protected windows.',
  });
}

/**
 * Fail-closed pre-download gate verifying active `ProtectedWindowBoundary` projections
 * for `monday.polymarket_l2_book.v1` BEFORE any vendor download or local mirror replay.
 */
export function assertPmxtTelonexDownloadAllowed({
  rangeStartUtc,
  rangeEndUtc,
  boundaryProjections,
  datasetFamily = PMXT_TELONEX_DATASET_FAMILY,
  purgeGapSeconds = PMXT_TELONEX_MIN_PURGE_MARGIN_SECONDS,
  nowMs = Date.now(),
} = {}) {
  if (
    typeof purgeGapSeconds !== 'number'
    || !Number.isSafeInteger(purgeGapSeconds)
    || purgeGapSeconds < PMXT_TELONEX_MIN_PURGE_MARGIN_SECONDS
  ) {
    return {
      ok: false,
      errorCode: 'purge_margin_below_minimum_floor',
      httpRequestsAllowed: false,
      detail: {
        requestedPurgeSeconds: purgeGapSeconds,
        minimumRequiredPurgeSeconds: PMXT_TELONEX_MIN_PURGE_MARGIN_SECONDS,
      },
    };
  }
  const startMs = Date.parse(rangeStartUtc ?? '');
  const endMs = Date.parse(rangeEndUtc ?? '');
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || startMs >= endMs) {
    return {
      ok: false,
      errorCode: 'invalid_requested_range',
      httpRequestsAllowed: false,
      detail: { rangeStartUtc, rangeEndUtc },
    };
  }
  const rows = Array.isArray(boundaryProjections) ? boundaryProjections : [];
  if (rows.length === 0) {
    return {
      ok: false,
      errorCode: 'missing_boundary_projection',
      httpRequestsAllowed: false,
      detail: { datasetFamily },
    };
  }
  for (const row of rows) {
    const props = row?.validationSplitProperties ?? row?.properties ?? row;
    const recVerdict = validateProtectedWindowBoundaryRecord(props, {
      nowMs,
      allowExpired: true,
      requireRole: true,
    });
    if (recVerdict.structuralError) {
      return {
        ok: false,
        errorCode: recVerdict.reason ?? 'invalid_boundary_projection',
        httpRequestsAllowed: false,
        detail: { datasetFamily },
      };
    }
  }
  const normalizedRows = rows.map((row) => row?.validationSplitProperties ?? row?.properties ?? row);
  const projRes = resolveDatasetBoundaryProjection(datasetFamily, normalizedRows, { nowMs });
  if (!projRes.ok) {
    return {
      ok: false,
      errorCode: projRes.reason ?? 'invalid_boundary_projection',
      httpRequestsAllowed: false,
      detail: { datasetFamily },
    };
  }
  const flooredWindows = projRes.windows.map((w) => ({
    ...w,
    purgeGapSeconds: Math.max(PMXT_TELONEX_MIN_PURGE_MARGIN_SECONDS, Number(w.purgeGapSeconds ?? 0)),
  }));
  const violation = windowViolatesDynamicBoundaries(startMs, endMs, purgeGapSeconds, flooredWindows);
  if (violation.violated) {
    return {
      ok: false,
      errorCode: violation.kind === 'temporal_overlap'
        ? 'protected_window_temporal_overlap'
        : 'protected_window_purge_gap_violation',
      httpRequestsAllowed: false,
      detail: {
        datasetFamily,
        rangeStartUtc,
        rangeEndUtc,
        gapSeconds: violation.gapSeconds,
        violatedWindow: violation.window,
      },
    };
  }
  return {
    ok: true,
    errorCode: null,
    httpRequestsAllowed: true,
    datasetFamily,
    projectionCount: projRes.projectionCount,
    checkedProtectedWindowCount: flooredWindows.length,
  };
}
