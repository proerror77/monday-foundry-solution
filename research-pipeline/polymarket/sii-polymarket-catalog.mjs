// Official SII-WANGZJ/Polymarket_data (Shanghai Innovation Institute + Westlake University, MIT)
// MondayV3 HistoricalDataSource catalog, fail-closed ProtectedWindowBoundary projection,
// and metadata-only backfill receipt builder.
//
// Enforces ADR-0005 / §7.3 & MondayV3 HistoricalDataSource contracts:
//   1. Exact registered venue allowlist (`['polymarket']`) with explicit non-substitution
//      exclusions (`['kalshi', 'limitless', 'opinion', 'binance', 'bybit']`).
//   2. Zero raw market rows or secrets stored in Ontology metadata or receipt payloads.
//   3. Fail-closed ProtectedWindowBoundary pre-download gate (>= 24h / 86,400s purge floor)
//      protecting Polymarket OOS validation and holdout windows before any file download.
//   4. Explicit encoding of upstream data caveats (`SII-NO-L2-QUOTES`,
//      `SII-COMBOS-INCREMENTAL-GAP`, `SII-ZERO-ROUNDED-QUANT-DROP`,
//      `SII-POLYGON-SETTLEMENT-TIMESTAMPS`).
import {
  buildProtectedWindowBoundaryPayload,
  canonicalJsonBoundary,
  parseQuoteAwareHistoricalSymbol,
  resolveDatasetBoundaryProjection,
  sha256HexBoundary,
  validateProtectedWindowBoundaryRecord,
  windowViolatesDynamicBoundaries,
} from '../../solution-v3/handlers/protected-window-boundary.mjs';

export const SII_POLYMARKET_SOURCE_ID = 'gov:hist-src:sii-polymarket-data';
export const SII_POLYMARKET_SOURCE_SLUG = 'sii-polymarket-data';
export const SII_POLYMARKET_DATASET_FAMILY = 'monday.polymarket_onchain.v1';

export const SII_POLYMARKET_RELEASE_TAG = 'v2026-12-24.1';
export const SII_POLYMARKET_RELEASE_DATE = '2026-12-24';
export const SII_POLYMARKET_LAST_BLOCK = 99_576_580;
export const SII_POLYMARKET_TOTAL_SIZE_GB = 316;
export const SII_POLYMARKET_APPROX_TOTAL_ROWS = 7_520_000_000;
export const SII_POLYMARKET_EXACT_TOTAL_ROWS = 7_519_765_779;

export const SII_POLYMARKET_COVERAGE_START_UTC = '2022-11-21T00:00:00.000Z';
export const SII_POLYMARKET_COVERAGE_END_UTC = '2026-12-23T23:59:59.000Z';
export const SII_POLYMARKET_UPSTREAM_UPDATED_AT = '2026-12-24T00:00:00.000Z';
export const SII_POLYMARKET_DEFAULT_KNOWN_AT = '2026-12-28T00:00:00.000Z';

export const SII_POLYMARKET_INDEX_URL =
  'https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data/tree/v2026-12-24.1/2026-12-24';
export const SII_POLYMARKET_DOCS_URL =
  'https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data';
export const SII_POLYMARKET_REPO_URL =
  'https://github.com/SII-WANGZJ/Polymarket_data';

export const SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS = 86_400; // Non-downgradeable 24h floor
export const SII_POLYMARKET_SHA256_RE = /^[a-f0-9]{64}$/;

/**
 * Audited official table inventory for HuggingFace release `v2026-12-24.1` (`2026-12-24`, 316 GB Parquet,
 * 7.52B rows across 6 linked tables; Polygon V1-V3 exchange contracts, dual-node cross-checked collector).
 */
export const SII_POLYMARKET_TABLES = Object.freeze([
  Object.freeze({
    tableName: 'trades',
    fileName: 'trades.parquet',
    relativePath: '2026-12-24/trades.parquet',
    sizeGb: 52.0,
    rowCount: 1_444_404_625,
    incrementalCollectorSupported: true,
    description: 'One row per matched on-chain fill, linked to its Polymarket market.',
  }),
  Object.freeze({
    tableName: 'orderfilled',
    fileName: 'orderfilled.parquet',
    relativePath: '2026-12-24/orderfilled.parquet',
    sizeGb: 145.4,
    rowCount: 2_314_602_891,
    incrementalCollectorSupported: true,
    description: 'Raw OrderFilled events across all five Polygon V1-V3 exchange contracts.',
  }),
  Object.freeze({
    tableName: 'markets',
    fileName: 'markets.parquet',
    relativePath: '2026-12-24/markets.parquet',
    sizeGb: 0.9,
    rowCount: 6_676_020,
    incrementalCollectorSupported: true,
    description: 'Market metadata table, one row per Polymarket market (Gamma API + on-chain token linkage).',
  }),
  Object.freeze({
    tableName: 'quant',
    fileName: 'quant.parquet',
    relativePath: '2026-12-24/quant.parquet',
    sizeGb: 50.6,
    rowCount: 1_444_404_624,
    incrementalCollectorSupported: true,
    description: 'Normalized trades expressed for token1 (usually YES); 1 zero-rounded trade dropped vs trades.parquet.',
  }),
  Object.freeze({
    tableName: 'users',
    fileName: 'users.parquet',
    relativePath: '2026-12-24/users.parquet',
    sizeGb: 67.1,
    rowCount: 2_308_360_718,
    incrementalCollectorSupported: true,
    description: 'Every on-chain fill keyed by trader wallet address for behavioral & reverse-engineering studies.',
  }),
  Object.freeze({
    tableName: 'combos',
    fileName: 'combos.parquet',
    relativePath: '2026-12-24/combos.parquet',
    sizeGb: 0.2,
    rowCount: 1_316_901,
    incrementalCollectorSupported: false,
    description: 'Multi-market Combo trades with individual legs; published in release snapshots only (not incremental collector).',
  }),
]);

export const SII_POLYMARKET_AUDITED_MANIFEST = Object.freeze({
  dataset: 'SII-WANGZJ/Polymarket_data',
  authors: ['Zhengjie Wang (Shanghai Innovation Institute, Westlake University)', 'Yikang Li (Shanghai Innovation Institute)'],
  licenseSpdx: 'MIT',
  releaseTag: SII_POLYMARKET_RELEASE_TAG,
  releaseDate: SII_POLYMARKET_RELEASE_DATE,
  lastBlock: SII_POLYMARKET_LAST_BLOCK,
  totalSizeGb: SII_POLYMARKET_TOTAL_SIZE_GB,
  exactTotalRows: SII_POLYMARKET_EXACT_TOTAL_ROWS,
  coverageStartUtc: SII_POLYMARKET_COVERAGE_START_UTC,
  coverageEndUtc: SII_POLYMARKET_COVERAGE_END_UTC,
  collectorArchitecture: 'Polygon V1-V3 (5 exchange contracts) dual-node cross-checked incremental collector',
  tables: SII_POLYMARKET_TABLES.map((t) => ({
    fileName: t.fileName,
    relativePath: t.relativePath,
    sizeGb: t.sizeGb,
    rowCount: t.rowCount,
    incrementalCollectorSupported: t.incrementalCollectorSupported,
  })),
});

export const SII_POLYMARKET_AUDITED_INDEX_SHA256 = sha256HexBoundary(
  canonicalJsonBoundary(SII_POLYMARKET_AUDITED_MANIFEST),
);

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

export const SII_POLYMARKET_MONTHLY_PERIODS = buildMonthlyPeriods(2022, 11, 2026, 12);

/**
 * Default Polymarket on-chain OOS validation & holdout protected temporal intervals
 * for `monday.polymarket_onchain.v1` (zero sensitive metrics; strictly temporal boundaries
 * with >= 24h purge margin so partitions touching 2026-08-31..2026-12-31 fail closed).
 */
export const SII_POLYMARKET_PROTECTED_WINDOWS = Object.freeze([
  Object.freeze({
    windowId: 'gov:boundary:win:pm-onchain-oos-val-2026-09-to-2026-10',
    role: 'validation',
    rangeFrom: '2026-09-01T00:00:00.000Z',
    rangeTo: '2026-11-01T00:00:00.000Z',
    purgeGapSeconds: SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS,
  }),
  Object.freeze({
    windowId: 'gov:boundary:win:pm-onchain-holdout-2026-11-to-2026-12',
    role: 'sealed_holdout',
    rangeFrom: '2026-11-01T00:00:00.000Z',
    rangeTo: '2026-12-31T23:59:59.000Z',
    purgeGapSeconds: SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS,
  }),
]);

export const SII_POLYMARKET_KNOWN_ISSUES = Object.freeze([
  Object.freeze({
    issueId: 'SII-NO-L2-QUOTES',
    scope: 'global',
    severity: 'high',
    summary: 'SII-WANGZJ/Polymarket_data captures Polygon on-chain OrderFilled fills only (7.52B rows, 316 GB across 6 Parquet tables); CLOB L2 orderbook depth snapshots and unfilled quotes are NOT on-chain and are absent.',
    caveatRule: 'Use SII strictly for fill-level calibration, volume, wallet behavior, and settlement studies; pair with pmxt-telonex-l2 for L2 orderbook depth, spread, or passive Maker queue simulation.',
  }),
  Object.freeze({
    issueId: 'SII-COMBOS-INCREMENTAL-GAP',
    scope: '2026-12-24/combos,incremental',
    severity: 'warning',
    summary: 'The Polygon V1-V3 dual-node cross-checked incremental collector (fetch-onchain after block 99576580) generates orderfilled, trades, quant, and users tables, but does NOT produce combos.parquet; unlisted combo tokens remain in orderfilled only.',
    caveatRule: 'Never assume incremental post-cutoff partitions contain derived combo legs; rely on official release snapshots for combos or re-derive after market catalog updates.',
  }),
  Object.freeze({
    issueId: 'SII-ZERO-ROUNDED-QUANT-DROP',
    scope: '2026-12-24/quant,sii-monthly/quant',
    severity: 'caveat',
    summary: 'quant.parquet expresses every trade price and side relative to token1 (usually YES) and drops exactly 1 trade whose price rounds to 0 (1,444,404,624 rows vs 1,444,404,625 rows in trades.parquet).',
    caveatRule: 'Account for the 1-row exact cardinality delta between quant.parquet and trades.parquet during checksum reconciliation and exclude boundary zero-price artifacts from logit transforms.',
  }),
  Object.freeze({
    issueId: 'SII-POLYGON-SETTLEMENT-TIMESTAMPS',
    scope: 'global',
    severity: 'warning',
    summary: 'Trade timestamps reflect Polygon blockchain block settlement times (~2s cadence through block 99576580), NOT Polymarket CLOB off-chain matching-engine timestamps.',
    caveatRule: 'Do not use SII block timestamps for sub-second queue priority, cancel-race latency, or high-frequency adverse-selection markouts; use pmxt-telonex-l2 CLOB timestamps for microstructure.',
  }),
  Object.freeze({
    issueId: 'SII-MONOLITHIC-RELEASE-BOUNDARY-GATE',
    scope: 'global',
    severity: 'high',
    summary: 'Upstream HuggingFace release v2026-12-24.1 publishes monolithic Parquet files covering 2022-11-21 through 2026-12-23 (316 GB total), spanning both research-eligible history and protected evaluation windows.',
    caveatRule: 'Verify active ProtectedWindowBoundary (monday.polymarket_onchain.v1) with >= 86400s purge margin BEFORE any download or partition extraction, stage Parquet strictly outside git, and store metadata-only SHA-256 receipts in Ontology.',
  }),
]);

function buildSiiSeriesDefinitions(coverageEndUtc, syncedUntilUtc) {
  const mkMonthlySeries = ({
    seriesPath,
    seriesKind,
    fileName,
    granularity,
    marketKind = 'PREDICTION_BINARY',
    columns,
    physicalUnits,
    symbolCount = 6_676_020,
    sampleSymbols = ['POLYMARKET', 'PMQUANT', 'NEGRISK'],
  }) => ({
    seriesPath,
    seriesKind,
    venue: 'polymarket',
    marketKind,
    quote: 'USDC',
    granularity,
    partitionUnit: 'month',
    periods: [...SII_POLYMARKET_MONTHLY_PERIODS],
    urlTemplate: `https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data/resolve/${SII_POLYMARKET_RELEASE_TAG}/${SII_POLYMARKET_RELEASE_DATE}/${fileName}#slice={period}.parquet`,
    columns,
    physicalUnits,
    symbolCount,
    delistedCount: 0,
    sampleSymbols,
    coverageStartUtc: SII_POLYMARKET_COVERAGE_START_UTC,
    coverageEndUtc,
    syncedUntilUtc,
  });

  const mkReleaseTableSeries = ({
    seriesPath,
    seriesKind,
    fileName,
    granularity,
    marketKind = 'PREDICTION_BINARY',
    columns,
    physicalUnits,
    symbolCount = 6_676_020,
    sampleSymbols = ['POLYMARKET', 'PMQUANT', 'NEGRISK'],
  }) => ({
    seriesPath,
    seriesKind,
    venue: 'polymarket',
    marketKind,
    quote: 'USDC',
    granularity,
    partitionUnit: 'none',
    urlTemplate: `https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data/resolve/${SII_POLYMARKET_RELEASE_TAG}/${SII_POLYMARKET_RELEASE_DATE}/${fileName}`,
    columns,
    physicalUnits,
    symbolCount,
    delistedCount: 0,
    sampleSymbols,
    coverageStartUtc: SII_POLYMARKET_COVERAGE_START_UTC,
    coverageEndUtc,
    syncedUntilUtc,
  });

  const tradesCols = [
    'timestamp', 'market_id', 'condition_id', 'event_id', 'token_id',
    'side', 'price', 'usd_amount', 'token_amount', 'maker', 'taker', 'tx_hash', 'block_number',
  ];
  const tradesUnits = {
    timestamp: 'polygon_block_utc_timestamp_s',
    market_id: 'polymarket_gamma_market_id',
    condition_id: 'ctf_condition_hex_id',
    event_id: 'polymarket_event_id',
    token_id: 'erc1155_outcome_token_id',
    side: 'buy_or_sell_label',
    price: 'usdc_per_outcome_share_0_to_1',
    usd_amount: 'usdc_notional',
    token_amount: 'outcome_share_qty',
    maker: 'polygon_evm_address',
    taker: 'polygon_evm_address',
    tx_hash: 'polygon_tx_hash_hex',
    block_number: 'polygon_block_height',
  };

  const orderfilledCols = [
    'timestamp', 'block_number', 'tx_hash', 'log_index', 'exchange_contract',
    'order_hash', 'maker', 'taker', 'maker_asset_id', 'taker_asset_id',
    'maker_amount_filled', 'taker_amount_filled', 'fee',
  ];
  const orderfilledUnits = {
    timestamp: 'polygon_block_utc_timestamp_s',
    block_number: 'polygon_block_height',
    tx_hash: 'polygon_tx_hash_hex',
    log_index: 'evm_log_index',
    exchange_contract: 'polygon_v1_v3_exchange_address',
    order_hash: 'eip712_order_hash_hex',
    maker: 'polygon_evm_address',
    taker: 'polygon_evm_address',
    maker_asset_id: 'erc1155_or_usdc_asset_id',
    taker_asset_id: 'erc1155_or_usdc_asset_id',
    maker_amount_filled: 'atomic_units_u256',
    taker_amount_filled: 'atomic_units_u256',
    fee: 'atomic_usdc_fee_u256',
  };

  const marketsCols = [
    'id', 'condition_id', 'event_id', 'question', 'category',
    'token1', 'token2', 'outcome1', 'outcome2', 'end_date',
    'resolved_at', 'winning_outcome', 'neg_risk', 'volume_usd', 'active', 'closed',
  ];
  const marketsUnits = {
    id: 'polymarket_gamma_market_id',
    condition_id: 'ctf_condition_hex_id',
    event_id: 'polymarket_event_id',
    question: 'utf8_market_question_text',
    category: 'polymarket_category_slug',
    token1: 'erc1155_primary_outcome_token_id',
    token2: 'erc1155_secondary_outcome_token_id',
    outcome1: 'outcome1_label_usually_yes',
    outcome2: 'outcome2_label_usually_no',
    end_date: 'iso_utc_scheduled_resolution_time',
    resolved_at: 'iso_utc_actual_resolution_time',
    winning_outcome: 'resolved_outcome_label_or_binary_0_1',
    neg_risk: 'boolean_multi_outcome_negrisk_flag',
    volume_usd: 'cumulative_usdc_volume',
    active: 'boolean_market_active_flag',
    closed: 'boolean_market_closed_flag',
  };

  const quantCols = [
    'timestamp', 'market_id', 'condition_id', 'event_id',
    'price_token1', 'side_token1', 'usd_amount', 'token_amount', 'block_number',
  ];
  const quantUnits = {
    timestamp: 'polygon_block_utc_timestamp_s',
    market_id: 'polymarket_gamma_market_id',
    condition_id: 'ctf_condition_hex_id',
    event_id: 'polymarket_event_id',
    price_token1: 'usdc_implied_prob_token1_0_to_1',
    side_token1: 'buy_or_sell_token1_label',
    usd_amount: 'usdc_notional',
    token_amount: 'outcome_share_qty',
    block_number: 'polygon_block_height',
  };

  const usersCols = [
    'timestamp', 'wallet_address', 'role', 'market_id', 'token_id',
    'side', 'price', 'usd_amount', 'token_amount', 'tx_hash', 'block_number',
  ];
  const usersUnits = {
    timestamp: 'polygon_block_utc_timestamp_s',
    wallet_address: 'polygon_evm_address',
    role: 'maker_or_taker_role',
    market_id: 'polymarket_gamma_market_id',
    token_id: 'erc1155_outcome_token_id',
    side: 'buy_or_sell_label',
    price: 'usdc_per_outcome_share_0_to_1',
    usd_amount: 'usdc_notional',
    token_amount: 'outcome_share_qty',
    tx_hash: 'polygon_tx_hash_hex',
    block_number: 'polygon_block_height',
  };

  const combosCols = [
    'combo_id', 'market_id', 'leg_index', 'token_id',
    'condition_id', 'event_id', 'usd_amount', 'block_number',
  ];
  const combosUnits = {
    combo_id: 'polymarket_combo_identifier',
    market_id: 'polymarket_gamma_market_id',
    leg_index: 'zero_based_leg_position',
    token_id: 'erc1155_outcome_token_id',
    condition_id: 'ctf_condition_hex_id',
    event_id: 'polymarket_event_id',
    usd_amount: 'usdc_notional',
    block_number: 'polygon_block_height',
  };

  return [
    // Official release snapshot tables (6 Parquet tables in v2026-12-24.1 / 2026-12-24)
    mkReleaseTableSeries({
      seriesPath: '2026-12-24/trades',
      seriesKind: 'onchain_fills',
      fileName: 'trades.parquet',
      granularity: '2s',
      columns: tradesCols,
      physicalUnits: tradesUnits,
    }),
    mkReleaseTableSeries({
      seriesPath: '2026-12-24/orderfilled',
      seriesKind: 'onchain_events',
      fileName: 'orderfilled.parquet',
      granularity: '2s',
      columns: orderfilledCols,
      physicalUnits: orderfilledUnits,
    }),
    mkReleaseTableSeries({
      seriesPath: '2026-12-24/markets',
      seriesKind: 'market_metadata',
      fileName: 'markets.parquet',
      granularity: '1d',
      columns: marketsCols,
      physicalUnits: marketsUnits,
    }),
    mkReleaseTableSeries({
      seriesPath: '2026-12-24/quant',
      seriesKind: 'quant_fills',
      fileName: 'quant.parquet',
      granularity: '2s',
      columns: quantCols,
      physicalUnits: quantUnits,
    }),
    mkReleaseTableSeries({
      seriesPath: '2026-12-24/users',
      seriesKind: 'wallet_fills',
      fileName: 'users.parquet',
      granularity: '2s',
      columns: usersCols,
      physicalUnits: usersUnits,
    }),
    mkReleaseTableSeries({
      seriesPath: '2026-12-24/combos',
      seriesKind: 'combo_legs',
      fileName: 'combos.parquet',
      granularity: '2s',
      marketKind: 'PREDICTION_COMBO',
      columns: combosCols,
      physicalUnits: combosUnits,
      symbolCount: 1_316_901,
      sampleSymbols: ['PMCOMBO', 'POLYMARKET'],
    }),
    // Governed UTC monthly slice series (compatible with RecordHistoricalBackfillReceipt whole-month boundary checks)
    mkMonthlySeries({
      seriesPath: 'sii-monthly/trades',
      seriesKind: 'onchain_fills',
      fileName: 'trades.parquet',
      granularity: '2s',
      columns: tradesCols,
      physicalUnits: tradesUnits,
    }),
    mkMonthlySeries({
      seriesPath: 'sii-monthly/quant',
      seriesKind: 'quant_fills',
      fileName: 'quant.parquet',
      granularity: '2s',
      columns: quantCols,
      physicalUnits: quantUnits,
    }),
    mkMonthlySeries({
      seriesPath: 'sii-monthly/orderfilled',
      seriesKind: 'onchain_events',
      fileName: 'orderfilled.parquet',
      granularity: '2s',
      columns: orderfilledCols,
      physicalUnits: orderfilledUnits,
    }),
    mkMonthlySeries({
      seriesPath: 'sii-monthly/users',
      seriesKind: 'wallet_fills',
      fileName: 'users.parquet',
      granularity: '2s',
      columns: usersCols,
      physicalUnits: usersUnits,
    }),
    mkMonthlySeries({
      seriesPath: 'sii-monthly/markets',
      seriesKind: 'market_metadata',
      fileName: 'markets.parquet',
      granularity: '1d',
      columns: marketsCols,
      physicalUnits: marketsUnits,
    }),
  ];
}

/**
 * Builds the canonical `RegisterHistoricalDataSource` payload for `gov:hist-src:sii-polymarket-data`.
 * Strictly satisfies MondayV3 `HistoricalDataSource` schema and `CanRegisterHistoricalDataSource` guard.
 */
export function buildSiiPolymarketSourcePayload({
  sourceId = SII_POLYMARKET_SOURCE_ID,
  datasetFamily = SII_POLYMARKET_DATASET_FAMILY,
  indexSha256 = SII_POLYMARKET_AUDITED_INDEX_SHA256,
  changelogRevision = `${SII_POLYMARKET_RELEASE_TAG} (release ${SII_POLYMARKET_RELEASE_DATE}, block ${SII_POLYMARKET_LAST_BLOCK})`,
  status = 'active',
  createdAt = SII_POLYMARKET_DEFAULT_KNOWN_AT,
  knownAt = SII_POLYMARKET_DEFAULT_KNOWN_AT,
  sourceSystem = 'sii-polymarket-data:hf-release-v2026-12-24.1',
} = {}) {
  const knownMsCap = Number.isFinite(Date.parse(knownAt)) ? Date.parse(knownAt) : Number.POSITIVE_INFINITY;
  const clampToKnownAt = (iso) => {
    const ms = Date.parse(iso);
    if (!Number.isFinite(ms)) return iso;
    return ms > knownMsCap ? new Date(knownMsCap).toISOString() : new Date(ms).toISOString();
  };

  const coverageEndUtc = clampToKnownAt(SII_POLYMARKET_COVERAGE_END_UTC);
  const upstreamUpdatedAt = clampToKnownAt(SII_POLYMARKET_UPSTREAM_UPDATED_AT);
  const seriesDefinitions = buildSiiSeriesDefinitions(coverageEndUtc, upstreamUpdatedAt);

  const partitioningSpec = {
    partitionedUrlTemplate: `https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data/resolve/${SII_POLYMARKET_RELEASE_TAG}/${SII_POLYMARKET_RELEASE_DATE}/{seriesPath}.parquet#slice={period}.parquet`,
    unpartitionedUrlTemplate: `https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data/resolve/${SII_POLYMARKET_RELEASE_TAG}/{tablePath}.parquet`,
    monthBoundsRule: '[YYYY-MM-01T00:00:00.000Z, nextMonth-01T00:00:00.000Z)',
    yearBoundsRule: '[YYYY-01-01T00:00:00.000Z, (YYYY+1)-01-01T00:00:00.000Z)',
    forbidMixedProtectedBundle: true,
    crossMarketSubstitutionAllowed: false,
    minPurgeGapSeconds: SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS,
    minimumProtectedPurgeGapSeconds: SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS,
  };

  return {
    sourceId,
    title: 'SII-WANGZJ/Polymarket_data 链上成交历史数据源 (MIT, 316GB/7.52B行, 无L2盘口)',
    sourceSlug: SII_POLYMARKET_SOURCE_SLUG,
    providerName: 'Shanghai Innovation Institute & Westlake University (SII-WANGZJ)',
    status,
    indexUrl: SII_POLYMARKET_INDEX_URL,
    docsUrl: SII_POLYMARKET_DOCS_URL,
    repositoryUrl: SII_POLYMARKET_REPO_URL,
    indexSha256,
    changelogRevision,
    datasetFamily,
    supportedVenues: ['polymarket'],
    excludedVenues: ['binance', 'bybit', 'kalshi', 'limitless', 'opinion'],
    supportedGranularities: ['2s', '1d'],
    supportedSeriesJson: JSON.stringify(seriesDefinitions),
    partitioningSpecJson: JSON.stringify(partitioningSpec),
    coverageStartUtc: SII_POLYMARKET_COVERAGE_START_UTC,
    coverageEndUtc,
    upstreamUpdatedAt,
    licenseSpdx: 'MIT',
    attributionTerms:
      'MIT License (Wang & Li, Shanghai Innovation Institute + Westlake University, release v2026-12-24.1 / 2026-12-24, 316 GB Parquet, 7.52B rows across 6 tables through Polygon block 99576580, Polygon V1-V3 dual-node cross-checked incremental collector). Cite release tag v2026-12-24.1; stage Parquet strictly outside git; enforce ProtectedWindowBoundary before any download.',
    knownIssuesJson: JSON.stringify(SII_POLYMARKET_KNOWN_ISSUES),
    createdAt,
    knownAt,
    sourceSystem,
  };
}

/**
 * Builds the authoritative non-sensitive `ProtectedWindowBoundary` projection
 * (`ValidationSplit` role `boundary_projection`) for `monday.polymarket_onchain.v1`.
 * Fails closed on any download or backfill overlapping Polymarket OOS / holdout windows (+ 24h purge floor).
 */
export function buildSiiPolymarketBoundaryProjection({
  boundaryId = `gov:boundary:${SII_POLYMARKET_DATASET_FAMILY}`,
  datasetFamily = SII_POLYMARKET_DATASET_FAMILY,
  boundaryAuthorityProducer = 'independent-evaluator',
  boundaryGeneratedAt = new Date(Date.now() - 60_000).toISOString(),
  boundaryExpiresAt = new Date(Date.now() + 30 * 86_400_000).toISOString(),
  extraProtectedWindows = [],
  restrictedRefIds = [],
} = {}) {
  const dedupMap = new Map();
  for (const w of [...SII_POLYMARKET_PROTECTED_WINDOWS, ...(extraProtectedWindows ?? [])]) {
    if (!w?.windowId) continue;
    dedupMap.set(w.windowId, {
      ...w,
      purgeGapSeconds: Math.max(
        SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS,
        Number.isSafeInteger(w.purgeGapSeconds) ? w.purgeGapSeconds : 0,
      ),
    });
  }
  return buildProtectedWindowBoundaryPayload({
    boundaryId,
    title: `Authoritative Protected-Window Boundary Projection (${datasetFamily}, Polymarket OOS/holdout 2026-09..2026-12 + 24h purge)`,
    datasetFamily,
    boundaryAuthorityProducer,
    boundaryGeneratedAt,
    boundaryExpiresAt,
    protectedWindows: [...dedupMap.values()],
    restrictedRefIds,
    rule: 'Fail-closed gate blocking any SII Polymarket download or monthly slice overlapping or within 24h (86400s) purge margin of 2026-09..2026-12 protected windows.',
  });
}

/**
 * Computes exact UTC bounds `[YYYY-MM-01T00:00:00.000Z, nextMonth-01T00:00:00.000Z)` for a `YYYY-MM` period.
 */
export function resolveMonthlyPartitionBoundsUtc(partitionPeriod) {
  const norm = String(partitionPeriod ?? '').trim();
  if (!/^\d{4}-\d{2}$/.test(norm)) {
    throw new Error(`Invalid monthly partitionPeriod '${partitionPeriod}': expected YYYY-MM`);
  }
  const [yrStr, moStr] = norm.split('-');
  const yr = Number(yrStr);
  const mo = Number(moStr);
  if (!Number.isSafeInteger(yr) || !Number.isSafeInteger(mo) || mo < 1 || mo > 12) {
    throw new Error(`Invalid calendar month in partitionPeriod '${partitionPeriod}'`);
  }
  const startUtc = new Date(Date.UTC(yr, mo - 1, 1, 0, 0, 0, 0)).toISOString();
  const endUtc = new Date(Date.UTC(mo === 12 ? yr + 1 : yr, mo === 12 ? 0 : mo, 1, 0, 0, 0, 0)).toISOString();
  return { partitionStartUtc: startUtc, partitionEndUtc: endUtc };
}

/**
 * Fail-closed pre-download gate verifying active `ProtectedWindowBoundary` projections
 * for `monday.polymarket_onchain.v1` BEFORE any network fetch or local slice materialization.
 */
export function assertSiiDownloadAllowed({
  rangeStartUtc,
  rangeEndUtc,
  boundaryProjections,
  datasetFamily = SII_POLYMARKET_DATASET_FAMILY,
  purgeGapSeconds = SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS,
  nowMs = Date.now(),
} = {}) {
  if (
    typeof purgeGapSeconds !== 'number'
    || !Number.isSafeInteger(purgeGapSeconds)
    || purgeGapSeconds < SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS
  ) {
    return {
      ok: false,
      errorCode: 'purge_margin_below_minimum_floor',
      httpRequestsAllowed: false,
      detail: {
        requestedPurgeSeconds: purgeGapSeconds,
        minimumRequiredPurgeSeconds: SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS,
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
    purgeGapSeconds: Math.max(SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS, Number(w.purgeGapSeconds ?? 0)),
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

const FORBIDDEN_RECEIPT_RAW_KEYS = new Set([
  'rows', 'bars', 'candles', 'ohlcv', 'rawPayload', 'rawBytes', 'parquetBase64',
  'parquetBytes', 'blob', 'klines', 'ticks', 'quotes', 'trades', 'records', 'seriesData',
]);

/**
 * Builds a strictly metadata-only `RecordHistoricalBackfillReceipt` payload (SHA-256 receipts,
 * ZERO raw market rows) for a governed monthly slice of `gov:hist-src:sii-polymarket-data`.
 *
 * When `boundaryProjections` is provided, fails closed immediately if the target monthly partition
 * violates any active `ProtectedWindowBoundary` window or 24h purge margin.
 */
export function buildSiiBackfillReceiptPayload(params = {}) {
  if (!params || typeof params !== 'object' || Array.isArray(params)) {
    throw new Error('Fail-closed: buildSiiBackfillReceiptPayload requires a parameters object');
  }
  for (const key of Object.keys(params)) {
    if (FORBIDDEN_RECEIPT_RAW_KEYS.has(key)) {
      throw new Error(`Fail-closed: raw data field '${key}' is forbidden in Ontology backfill receipts (ADR-0005 / §7.3)`);
    }
  }

  const {
    sourceId = SII_POLYMARKET_SOURCE_ID,
    receiptId,
    seriesPath = 'sii-monthly/quant',
    venue = 'polymarket',
    symbol = 'POLYMARKET',
    granularity = seriesPath === 'sii-monthly/markets' ? '1d' : '2s',
    partitionPeriod,
    partitionStartUtc: explicitPartStart,
    partitionEndUtc: explicitPartEnd,
    purgeGapSeconds = SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS,
    sourceUri: explicitSourceUri,
    partitionSha256,
    indexSha256 = SII_POLYMARKET_AUDITED_INDEX_SHA256,
    changelogRevision = `${SII_POLYMARKET_RELEASE_TAG} (release ${SII_POLYMARKET_RELEASE_DATE}, block ${SII_POLYMARKET_LAST_BLOCK})`,
    gapStartUtc,
    gapEndUtc,
    filledSlotCount = 0,
    conflictCount = 0,
    preservedAuthoritativeCount = conflictCount,
    quarantinedAnomalyCount = 0,
    conflictTimestamps = [],
    remainingGaps = [],
    stagedOutputSha256,
    simulatedGap = false,
    recordedAt,
    boundaryProjections = null,
    nowMs = Date.now(),
  } = params;

  const venueNorm = String(venue ?? '').trim().toLowerCase();
  if (venueNorm !== 'polymarket') {
    throw new Error(`Fail-closed: unsupported venue '${venue}' for sii-polymarket-data (only 'polymarket' allowed; zero cross-market substitution)`);
  }

  const symCheck = parseQuoteAwareHistoricalSymbol(symbol, 'USDC', null);
  if (!symCheck.ok) {
    throw new Error(`Fail-closed: invalid Polymarket receipt symbol '${symbol}' (${symCheck.errorCode})`);
  }

  const sourcePayload = buildSiiPolymarketSourcePayload({ sourceId, indexSha256, changelogRevision });
  const declaredSeries = JSON.parse(sourcePayload.supportedSeriesJson);
  const matchedSeries = declaredSeries.find(
    (s) => s.seriesPath === seriesPath
      && s.venue === venueNorm
      && s.granularity === String(granularity).trim().toLowerCase()
      && s.partitionUnit === 'month',
  );
  if (!matchedSeries) {
    throw new Error(
      `Fail-closed: seriesPath '${seriesPath}' (granularity '${granularity}') is not a governed monthly backfill series on ${sourceId}`,
    );
  }

  const periodNorm = String(partitionPeriod ?? '').trim();
  if (!matchedSeries.periods.includes(periodNorm)) {
    throw new Error(`Fail-closed: partitionPeriod '${partitionPeriod}' is not indexed in ${seriesPath}`);
  }

  const derivedBounds = resolveMonthlyPartitionBoundsUtc(periodNorm);
  const partitionStartUtc = explicitPartStart ?? derivedBounds.partitionStartUtc;
  const partitionEndUtc = explicitPartEnd ?? derivedBounds.partitionEndUtc;

  if (
    typeof purgeGapSeconds !== 'number'
    || !Number.isSafeInteger(purgeGapSeconds)
    || purgeGapSeconds < SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS
  ) {
    throw new Error(`Fail-closed: purgeGapSeconds (${purgeGapSeconds}) must be >= ${SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS}s`);
  }

  if (boundaryProjections !== null && boundaryProjections !== undefined) {
    const gate = assertSiiDownloadAllowed({
      rangeStartUtc: partitionStartUtc,
      rangeEndUtc: partitionEndUtc,
      boundaryProjections,
      purgeGapSeconds,
      nowMs,
    });
    if (!gate.ok) {
      throw new Error(`Fail-closed: partition ${periodNorm} blocked by ProtectedWindowBoundary (${gate.errorCode})`);
    }
  }

  for (const [label, digest] of [
    ['partitionSha256', partitionSha256],
    ['indexSha256', indexSha256],
    ['stagedOutputSha256', stagedOutputSha256],
  ]) {
    if (typeof digest !== 'string' || !SII_POLYMARKET_SHA256_RE.test(digest)) {
      throw new Error(`Fail-closed: ${label} must be a 64-character lowercase SHA-256 hex digest`);
    }
  }

  if (preservedAuthoritativeCount !== conflictCount) {
    throw new Error('Fail-closed: preservedAuthoritativeCount must equal conflictCount (never overwrite authoritative values)');
  }
  for (const [label, val] of [
    ['filledSlotCount', filledSlotCount],
    ['conflictCount', conflictCount],
    ['preservedAuthoritativeCount', preservedAuthoritativeCount],
    ['quarantinedAnomalyCount', quarantinedAnomalyCount],
  ]) {
    if (typeof val !== 'number' || !Number.isSafeInteger(val) || val < 0) {
      throw new Error(`Fail-closed: ${label} must be a non-negative integer`);
    }
  }

  const effGapStart = gapStartUtc ?? partitionStartUtc;
  const effGapEnd = gapEndUtc ?? partitionEndUtc;
  const partStartMs = Date.parse(partitionStartUtc);
  const partEndMs = Date.parse(partitionEndUtc);
  const gapStartMs = Date.parse(effGapStart);
  const gapEndMs = Date.parse(effGapEnd);
  if (!Number.isFinite(gapStartMs) || !Number.isFinite(gapEndMs) || gapStartMs >= gapEndMs || gapStartMs < partStartMs || gapEndMs > partEndMs) {
    throw new Error('Fail-closed: gap bounds [gapStartUtc, gapEndUtc] must lie inside [partitionStartUtc, partitionEndUtc]');
  }

  const effRecordedAt = recordedAt ?? new Date(Math.max(Date.now(), Date.parse(SII_POLYMARKET_DEFAULT_KNOWN_AT))).toISOString();
  const recMs = Date.parse(effRecordedAt);
  if (!Number.isFinite(recMs) || recMs < Math.max(partEndMs, gapEndMs)) {
    throw new Error('Fail-closed: recordedAt must be a valid UTC timestamp >= partitionEndUtc and gapEndUtc');
  }

  const expectedUri = matchedSeries.urlTemplate
    .replace('{seriesPath}', matchedSeries.seriesPath)
    .replace('{period}', periodNorm);
  const sourceUri = explicitSourceUri ?? expectedUri;
  if (sourceUri !== expectedUri) {
    throw new Error(`Fail-closed: sourceUri '${sourceUri}' must match declared catalog template '${expectedUri}'`);
  }

  const effReceiptId = receiptId
    ?? `gov:bf-rcpt:${SII_POLYMARKET_SOURCE_SLUG}:${seriesPath.replace(/[^a-z0-9]+/gi, '-')}:${symCheck.coin.toLowerCase()}:${periodNorm}`;
  if (/^(?:src|sync|ledger|rollup|mirror):/i.test(effReceiptId)) {
    throw new Error(`Fail-closed: receiptId '${effReceiptId}' must be in governance namespace (gov:*)`);
  }

  return {
    source: { type: 'HistoricalDataSource', id: sourceId },
    receiptId: effReceiptId,
    seriesPath,
    venue: venueNorm,
    symbol: symCheck.coin,
    granularity: String(granularity).trim().toLowerCase(),
    partitionPeriod: periodNorm,
    partitionStartUtc: new Date(partStartMs).toISOString(),
    partitionEndUtc: new Date(partEndMs).toISOString(),
    purgeGapSeconds,
    sourceUri,
    partitionSha256,
    indexSha256,
    changelogRevision,
    gapStartUtc: new Date(gapStartMs).toISOString(),
    gapEndUtc: new Date(gapEndMs).toISOString(),
    filledSlotCount,
    conflictCount,
    preservedAuthoritativeCount,
    quarantinedAnomalyCount,
    conflictTimestampsJson: JSON.stringify(conflictTimestamps),
    remainingGapsJson: JSON.stringify(remainingGaps),
    stagedOutputSha256,
    simulatedGap: Boolean(simulatedGap),
    recordedAt: new Date(recMs).toISOString(),
  };
}
