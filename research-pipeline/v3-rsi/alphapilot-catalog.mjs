// Official AlphaPilot (`https://data.alphapilot.tech/index.json` + `AlphaPilotHQ/apilot`)
// MondayV3 HistoricalDataSource metadata builder & real research consumer adapter.
//
// Enforces:
//   1. Exact registered crypto venue allowlist (`binance`, `crypto`, `hyperliquid`, `hyperliquid-spot`)
//      and explicit `excludedVenues: ['bybit']` — ZERO cross-market substitution!
//   2. Paginated multi-projection ProtectedWindowBoundary union verification BEFORE any HTTP request!
//   3. Non-overwriting conflict preservation (`preservedAuthoritativeCount === conflictCount`)!
//   4. Strictly temp-dir (`/tmp`) staging & download — ZERO raw data inside git repository!
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  HISTORICAL_FUNDING_LAKE_PROTECTED_WINDOWS,
  buildProtectedWindowBoundaryPayload,
  parseQuoteAwareHistoricalSymbol,
  resolveDatasetBoundaryProjection,
  resolveQuoteAwareHistoricalCoin,
} from './protected-window-boundary.mjs';
import { HISTORICAL_PROTECTED_WINDOWS } from './quarantine.mjs';

const THIS_DIR = fileURLToPath(new URL('.', import.meta.url));
const BACKFILL_PY_PATH = resolve(THIS_DIR, 'alphapilot_backfill.py');

export const ALPHAPILOT_SOURCE_ID = 'gov:hist-src:alphapilot';
export const ALPHAPILOT_SOURCE_SLUG = 'alphapilot';
export const ALPHAPILOT_DATASET_FAMILY = 'monday.alphapilot_historical.v1';
export const ALPHAPILOT_OFFICIAL_INDEX_URL = 'https://data.alphapilot.tech/index.json';
export const ALPHAPILOT_OFFICIAL_DOCS_URL = 'https://www.alphapilot.tech/data';
export const ALPHAPILOT_OFFICIAL_REPO_URL = 'https://github.com/AlphaPilotHQ/apilot';
export const ALPHAPILOT_AUDITED_INDEX_SHA256 = '0912836549893eda340fb11f0c8eb43e08d5b39a3ed7ba23eea94a9693fea74f';
export const ALPHAPILOT_AUDITED_CHANGELOG_REVISION = '2026-12-26';
export const ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS = 86_400; // Non-downgradeable 24h (86,400s) purge isolation floor
export const ALPHAPILOT_DEFAULT_PURGE_GAP_SECONDS = ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS;

/**
 * Full live MondayV3 protected windows covering Sep/Oct/Nov/Dec 2026 (earliest 2026-09-01T00:00:00.000Z)
 * + 24h purge margin so ANY partition touching 2026-08 end (2026-09-01T00:00:00Z) or 2026-09..2026-12 fails closed.
 */
export const MONDAY_V3_LIVE_PROTECTED_WINDOWS = Object.freeze([
  {
    windowId: 'src:split:r28-blind-oos-2026-09-to-2026-11',
    role: 'validation',
    rangeFrom: '2026-09-01T00:00:00.000Z',
    rangeTo: '2026-12-01T00:00:00.000Z',
    purgeGapSeconds: ALPHAPILOT_DEFAULT_PURGE_GAP_SECONDS,
  },
  {
    windowId: 'src:split:r8-r10-val-test-2026-09-to-2026-12',
    role: 'validation',
    rangeFrom: '2026-09-02T00:00:00.000Z',
    rangeTo: '2026-12-01T00:00:00.000Z',
    purgeGapSeconds: ALPHAPILOT_DEFAULT_PURGE_GAP_SECONDS,
  },
  ...HISTORICAL_PROTECTED_WINDOWS.map((w) => ({
    windowId: w.splitId,
    role: ['holdout', 'sealed_holdout', 'validation'].includes(w.role) ? w.role : 'contaminated_overlap',
    rangeFrom: w.rangeFrom,
    rangeTo: w.rangeTo,
    purgeGapSeconds: ALPHAPILOT_DEFAULT_PURGE_GAP_SECONDS,
  })),
  ...HISTORICAL_FUNDING_LAKE_PROTECTED_WINDOWS.map((w) => ({
    ...w,
    purgeGapSeconds: Math.max(w.purgeGapSeconds ?? 28_800, ALPHAPILOT_DEFAULT_PURGE_GAP_SECONDS),
  })),
]);

export function buildAlphaPilotBoundaryProjection({
  boundaryId = `gov:boundary:${ALPHAPILOT_DATASET_FAMILY}`,
  datasetFamily = ALPHAPILOT_DATASET_FAMILY,
  boundaryAuthorityProducer = 'independent-evaluator',
  boundaryGeneratedAt = new Date(Date.now() - 60_000).toISOString(),
  boundaryExpiresAt = new Date(Date.now() + 30 * 86_400_000).toISOString(),
  restrictedRefIds = [],
} = {}) {
  const dedupMap = new Map();
  for (const w of MONDAY_V3_LIVE_PROTECTED_WINDOWS) {
    if (!dedupMap.has(w.windowId)) dedupMap.set(w.windowId, w);
  }
  return buildProtectedWindowBoundaryPayload({
    boundaryId,
    title: `Authoritative Protected-Window Boundary Projection (${datasetFamily}, earliest 2026-09-01T00:00:00Z + 24h purge)`,
    datasetFamily,
    boundaryAuthorityProducer,
    boundaryGeneratedAt,
    boundaryExpiresAt,
    protectedWindows: [...dedupMap.values()],
    restrictedRefIds,
    rule: 'Blocks any whole monthly/yearly partition overlapping or within 24h purge margin of 2026-09..2026-12 protected windows before HTTP download.',
  });
}

export const ALPHAPILOT_OFFICIAL_KNOWN_ISSUES = Object.freeze([
  {
    issueId: 'APILOT-ABSENT-BYBIT',
    scope: 'global',
    severity: 'high',
    summary: 'AlphaPilot 官方 index.json 不包含任何 Bybit 市场或合约序列（bybit 出现次数为 0）。',
    caveatRule: '请求 venue=bybit 时必须零 HTTP 请求直接 fail-closed 拒绝，严禁以 Binance、Hyperliquid 或 crypto 聚合序列替代 Bybit。',
  },
  {
    issueId: 'APILOT-BINANCE-PERP-SYNTHESIS-AND-5X-LEVERAGE',
    scope: 'kline/1h/binance,kline/1d/binance',
    severity: 'warning',
    summary: 'DATA_KNOWN_ISSUES.zh-CN.md & DATA_CHANGELOG (2026-12-25)：Binance 永续最高杠杆因需登录接口，在 index.json 中统一记为 5 倍（其中哈基米实际仅 3 倍）；kline/1d/binance 由 1h 合成，价格与 Hyperliquid 永续同读综合行情并按合约单位换算，仅下架时间、杠杆与成分池按 Binance 自有口径。',
    caveatRule: '仅限在 Binance 自身研究缺口回补且不覆盖 Monday 自采权威值的前提下使用；严禁用于实盘保证金/杠杆参数或跨所基差微观套利定价。',
  },
  {
    issueId: 'APILOT-FUNDING-SETTLEMENT-SPARSE-TIMESTAMPS',
    scope: 'funding/1h/binance,funding/1h/hyperliquid,funding/1h/crypto',
    severity: 'caveat',
    summary: 'funding/1h/binance 虽路径名为 1h，但物理 Parquet 仅在真实资金费结算整点（如 8h 周期合约每日 00:00/08:00/16:00 UTC，带 interval_hours 列）产出记录；Hyperliquid 为每小时结算（funding_rate + premium）。',
    caveatRule: '消费资金费率时必须显式读取 interval_hours 列并按真实结算周期换算，不可将非结算整点的缺失误判为 0 费率或连续每小时扣费。',
  },
  {
    issueId: 'APILOT-NAIVE-UTC-BAR-OPEN-TIMESTAMPS',
    scope: 'all',
    severity: 'info',
    summary: 'docs/reference.md：K 线与资金费 Parquet 的 datetime 列为 timestamp[us] 无时区标记的 UTC K 线开盘时刻（naive UTC bar open）；指数/国债/基本面表的 datetime 为数据可用时点（PIT available），观测日在 trade_date/end_date。',
    caveatRule: '回补解析必须按严格 UTC bar-open 对齐时间网格，并拒绝任何超出分区边界或对齐粒度异常的时间戳。',
  },
  {
    issueId: 'APILOT-DELISTED-AND-MULTIPLIER-SYMBOLS',
    scope: 'kline/1h/binance,kline/1h/hyperliquid,kline/1h/crypto',
    severity: 'caveat',
    summary: '合约使用 coin 基础代号（如 BTC、ETH、1000PEPE、1000BONK），每个系列在 index.json 中单独维护 delisted 已下架列表（Binance 169 个、Hyperliquid 58 个）。',
    caveatRule: '符号映射只剥离同市场报价后缀（如 BTCUSDT -> BTC），保留 1000PEPE 等合约乘数前缀精确匹配，严禁跨场所猜测映射。',
  },
  {
    issueId: 'APILOT-US-CN-EQUITY-SURVIVORSHIP-AND-SPLITS',
    scope: 'kline/1d/us,kline/1h/us,kline/1d/cn',
    severity: 'caveat',
    summary: 'DATA_KNOWN_ISSUES.zh-CN.md：美股原始 K 线未复权且历史默认挂在最新代码下（缺 16 只曾入选指数成分股，退市股无场外 OTC 跌幅，分拆前成交量偏大）；A 股停牌日无日线且深市成交量含盘后定价交易。',
    caveatRule: '美股/A股回测须配合 splits/* 与 dividends/* 表处理复权与除息，不可直接用原始未复权 close 计算跨拆股动量。',
  },
]);

/**
 * Builds the canonical `RegisterHistoricalDataSource` action payload for `MondayV3`.
 * When `rawIndexObject` (parsed `index.json`) is supplied, extracts live symbol lists & periods directly from it;
 * otherwise builds deterministic offline-safe metadata matching the audited 2026-12-26 official index.
 */
export function buildAlphaPilotHistoricalSourceRegistration({
  sourceId = ALPHAPILOT_SOURCE_ID,
  datasetFamily = ALPHAPILOT_DATASET_FAMILY,
  indexSha256 = ALPHAPILOT_AUDITED_INDEX_SHA256,
  changelogRevision = ALPHAPILOT_AUDITED_CHANGELOG_REVISION,
  knownAt = '2026-12-26T03:22:38.000Z',
  createdAt = '2026-12-26T03:22:38.000Z',
  rawIndexObject = null,
} = {}) {
  const defaultMonths2020To2026 = [];
  for (let yr = 2020; yr <= 2026; yr += 1) {
    for (let mo = 1; mo <= 12; mo += 1) {
      defaultMonths2020To2026.push(`${yr}-${String(mo).padStart(2, '0')}`);
    }
  }
  const defaultHlMonths = [];
  for (let yr = 2025; yr <= 2026; yr += 1) {
    const startMo = yr === 2025 ? 3 : 1;
    for (let mo = startMo; mo <= 12; mo += 1) {
      defaultHlMonths.push(`${yr}-${String(mo).padStart(2, '0')}`);
    }
  }
  const defaultHlFundingMonths = [];
  for (let yr = 2023; yr <= 2026; yr += 1) {
    const startMo = yr === 2023 ? 5 : 1;
    for (let mo = startMo; mo <= 12; mo += 1) {
      defaultHlFundingMonths.push(`${yr}-${String(mo).padStart(2, '0')}`);
    }
  }

  const knownMsCap = Number.isFinite(Date.parse(knownAt)) ? Date.parse(knownAt) : Number.POSITIVE_INFINITY;
  const clampToKnownAt = (iso) => {
    const ms = Date.parse(iso);
    if (!Number.isFinite(ms)) return iso;
    return ms > knownMsCap ? new Date(knownMsCap).toISOString() : new Date(ms).toISOString();
  };

  const pickSeriesMeta = (seriesPath, fallback) => {
    const clampedFallback = {
      ...fallback,
      coverageEndUtc: clampToKnownAt(fallback.coverageEndUtc),
      syncedUntilUtc: clampToKnownAt(fallback.syncedUntilUtc),
    };
    const live = rawIndexObject?.series?.[seriesPath];
    if (!live) return clampedFallback;
    const coinsObj = live.coins ?? {};
    const allCoins = Object.keys(coinsObj).sort();
    let minStart = clampedFallback.coverageStartUtc;
    let maxEnd = clampedFallback.coverageEndUtc;
    if (allCoins.length > 0) {
      const starts = Object.values(coinsObj)
        .filter((v) => Array.isArray(v) && v[0])
        .map((v) => `${v[0]}Z`.replace(/ZZ$/, 'Z'))
        .sort();
      const ends = Object.values(coinsObj)
        .filter((v) => Array.isArray(v) && v[1])
        .map((v) => `${v[1]}Z`.replace(/ZZ$/, 'Z'))
        .sort();
      if (starts[0]) minStart = new Date(Date.parse(starts[0])).toISOString();
      if (ends.at(-1)) maxEnd = new Date(Date.parse(ends.at(-1))).toISOString();
    }
    const synced = live.synced_until
      ? new Date(Date.parse(`${live.synced_until}Z`.replace(/ZZ$/, 'Z'))).toISOString()
      : clampedFallback.syncedUntilUtc;
    return {
      ...clampedFallback,
      periods: Array.isArray(live.periods) ? live.periods : clampedFallback.periods,
      symbolCount: allCoins.length || clampedFallback.symbolCount,
      delistedCount: Array.isArray(live.delisted) ? live.delisted.length : clampedFallback.delistedCount,
      symbols: allCoins.length <= 900 ? allCoins : undefined,
      sampleSymbols: allCoins.length > 0 ? allCoins.filter((c) => ['BTC', 'ETH', 'SOL', 'BNB', 'XRP', 'DOGE', '1000PEPE', 'AAPL', 'NVDA'].includes(c)).concat(allCoins.slice(0, 8)).filter((v, i, a) => a.indexOf(v) === i).slice(0, 16) : clampedFallback.sampleSymbols,
      coverageStartUtc: minStart,
      coverageEndUtc: clampToKnownAt(maxEnd),
      syncedUntilUtc: clampToKnownAt(synced),
    };
  };

  const seriesDefinitions = [
    pickSeriesMeta('kline/1h/binance', {
      seriesPath: 'kline/1h/binance',
      seriesKind: 'kline',
      venue: 'binance',
      marketKind: 'PERP',
      quote: 'USDT',
      granularity: '1h',
      partitionUnit: 'month',
      periods: defaultMonths2020To2026,
      urlTemplate: 'https://data.alphapilot.tech/kline/1h/binance/{period}.parquet',
      columns: ['datetime', 'coin', 'open', 'high', 'low', 'close', 'volume', 'trade_count', 'vwap', 'taker_buy_volume'],
      physicalUnits: {
        datetime: 'utc_timestamp_us_bar_open',
        coin: 'canonical_base_symbol',
        open: 'quote_usdt_per_contract',
        high: 'quote_usdt_per_contract',
        low: 'quote_usdt_per_contract',
        close: 'quote_usdt_per_contract',
        volume: 'base_contract_qty',
        trade_count: 'count',
        vwap: 'quote_usdt_per_contract',
        taker_buy_volume: 'base_contract_qty',
      },
      symbolCount: 684,
      delistedCount: 169,
      sampleSymbols: ['BTC', 'ETH', 'SOL', 'BNB', 'XRP', 'DOGE', '1000PEPE', '1000BONK'],
      coverageStartUtc: '2020-01-01T00:00:00.000Z',
      coverageEndUtc: '2026-12-26T02:00:00.000Z',
      syncedUntilUtc: '2026-12-26T03:00:00.000Z',
    }),
    pickSeriesMeta('funding/1h/binance', {
      seriesPath: 'funding/1h/binance',
      seriesKind: 'funding',
      venue: 'binance',
      marketKind: 'PERP',
      quote: 'USDT',
      granularity: '1h',
      settlementIntervalHours: 8,
      partitionUnit: 'month',
      periods: defaultMonths2020To2026,
      urlTemplate: 'https://data.alphapilot.tech/funding/1h/binance/{period}.parquet',
      columns: ['datetime', 'coin', 'funding_rate', 'interval_hours'],
      physicalUnits: {
        datetime: 'utc_timestamp_us_settlement',
        coin: 'canonical_base_symbol',
        funding_rate: 'decimal_ratio_per_settlement_interval',
        interval_hours: 'hours',
      },
      symbolCount: 684,
      delistedCount: 169,
      sampleSymbols: ['BTC', 'ETH', 'SOL', 'BNB', 'XRP', 'DOGE', '1000PEPE'],
      coverageStartUtc: '2020-01-01T08:00:00.000Z',
      coverageEndUtc: '2026-12-26T03:00:00.000Z',
      syncedUntilUtc: '2026-12-26T03:00:00.000Z',
    }),
    pickSeriesMeta('kline/1d/binance', {
      seriesPath: 'kline/1d/binance',
      seriesKind: 'kline',
      venue: 'binance',
      marketKind: 'PERP',
      quote: 'USDT',
      granularity: '1d',
      partitionUnit: 'year',
      periods: ['2020', '2021', '2022', '2023', '2024', '2025', '2026'],
      urlTemplate: 'https://data.alphapilot.tech/kline/1d/binance/{period}.parquet',
      columns: ['datetime', 'coin', 'open', 'high', 'low', 'close', 'volume', 'trade_count', 'vwap', 'taker_buy_volume'],
      physicalUnits: {
        datetime: 'utc_timestamp_us_bar_open',
        coin: 'canonical_base_symbol',
        open: 'quote_usdt_per_contract',
        high: 'quote_usdt_per_contract',
        low: 'quote_usdt_per_contract',
        close: 'quote_usdt_per_contract',
        volume: 'base_contract_qty',
        trade_count: 'count',
        vwap: 'quote_usdt_per_contract',
        taker_buy_volume: 'base_contract_qty',
      },
      symbolCount: 684,
      delistedCount: 169,
      sampleSymbols: ['BTC', 'ETH', 'SOL', '1000PEPE'],
      coverageStartUtc: '2020-01-01T00:00:00.000Z',
      coverageEndUtc: '2026-12-25T00:00:00.000Z',
      syncedUntilUtc: '2026-12-26T00:00:00.000Z',
    }),
    pickSeriesMeta('kline/1h/hyperliquid', {
      seriesPath: 'kline/1h/hyperliquid',
      seriesKind: 'kline',
      venue: 'hyperliquid',
      marketKind: 'PERP',
      quote: 'USDC',
      granularity: '1h',
      partitionUnit: 'month',
      periods: defaultHlMonths,
      urlTemplate: 'https://data.alphapilot.tech/kline/1h/hyperliquid/{period}.parquet',
      columns: ['datetime', 'coin', 'open', 'high', 'low', 'close', 'volume', 'trade_count'],
      physicalUnits: {
        datetime: 'utc_timestamp_us_bar_open',
        coin: 'canonical_base_symbol',
        open: 'quote_usdc_per_contract',
        high: 'quote_usdc_per_contract',
        low: 'quote_usdc_per_contract',
        close: 'quote_usdc_per_contract',
        volume: 'base_contract_qty',
        trade_count: 'count',
      },
      symbolCount: 222,
      delistedCount: 58,
      sampleSymbols: ['BTC', 'ETH', 'SOL', 'HYPE'],
      coverageStartUtc: '2025-03-23T00:00:00.000Z',
      coverageEndUtc: '2026-12-26T02:00:00.000Z',
      syncedUntilUtc: '2026-12-26T03:00:00.000Z',
    }),
    pickSeriesMeta('funding/1h/hyperliquid', {
      seriesPath: 'funding/1h/hyperliquid',
      seriesKind: 'funding',
      venue: 'hyperliquid',
      marketKind: 'PERP',
      quote: 'USDC',
      granularity: '1h',
      settlementIntervalHours: 1,
      partitionUnit: 'month',
      periods: defaultHlFundingMonths,
      urlTemplate: 'https://data.alphapilot.tech/funding/1h/hyperliquid/{period}.parquet',
      columns: ['datetime', 'coin', 'funding_rate', 'premium'],
      physicalUnits: {
        datetime: 'utc_timestamp_us_settlement',
        coin: 'canonical_base_symbol',
        funding_rate: 'decimal_ratio_per_hour',
        premium: 'decimal_ratio',
      },
      symbolCount: 235,
      delistedCount: 58,
      sampleSymbols: ['BTC', 'ETH', 'SOL', 'HYPE'],
      coverageStartUtc: '2023-05-12T00:00:00.000Z',
      coverageEndUtc: '2026-12-26T03:00:00.000Z',
      syncedUntilUtc: '2026-12-26T03:00:00.000Z',
    }),
    pickSeriesMeta('kline/1h/hyperliquid-spot', {
      seriesPath: 'kline/1h/hyperliquid-spot',
      seriesKind: 'kline',
      venue: 'hyperliquid-spot',
      marketKind: 'SPOT',
      quote: 'USDC',
      granularity: '1h',
      partitionUnit: 'month',
      periods: defaultHlMonths,
      urlTemplate: 'https://data.alphapilot.tech/kline/1h/hyperliquid-spot/{period}.parquet',
      columns: ['datetime', 'coin', 'open', 'high', 'low', 'close', 'volume', 'trade_count'],
      physicalUnits: {
        datetime: 'utc_timestamp_us_bar_open',
        coin: 'canonical_base_symbol',
        open: 'quote_usdc_per_unit',
        high: 'quote_usdc_per_unit',
        low: 'quote_usdc_per_unit',
        close: 'quote_usdc_per_unit',
        volume: 'base_asset_qty',
        trade_count: 'count',
      },
      symbolCount: 333,
      delistedCount: 0,
      sampleSymbols: ['PURR', 'HYPE', 'UBTC'],
      coverageStartUtc: '2025-03-23T00:00:00.000Z',
      coverageEndUtc: '2026-12-26T02:00:00.000Z',
      syncedUntilUtc: '2026-12-26T03:00:00.000Z',
    }),
    pickSeriesMeta('oi/1h/crypto', {
      seriesPath: 'oi/1h/crypto',
      seriesKind: 'oi',
      venue: 'crypto',
      marketKind: 'PERP',
      quote: 'USD',
      granularity: '1h',
      partitionUnit: 'month',
      periods: defaultMonths2020To2026.slice(7),
      urlTemplate: 'https://data.alphapilot.tech/oi/1h/crypto/{period}.parquet',
      columns: ['datetime', 'coin', 'open_interest', 'top_account_ratio', 'top_position_ratio', 'account_ratio'],
      physicalUnits: {
        datetime: 'utc_timestamp_us_snapshot',
        coin: 'canonical_base_symbol',
        open_interest: 'usd_notional_or_contract_oi',
        top_account_ratio: 'long_short_ratio',
        top_position_ratio: 'long_short_ratio',
        account_ratio: 'long_short_ratio',
      },
      symbolCount: 681,
      delistedCount: 0,
      sampleSymbols: ['BTC', 'ETH', 'SOL'],
      coverageStartUtc: '2020-08-31T23:00:00.000Z',
      coverageEndUtc: '2026-12-26T02:00:00.000Z',
      syncedUntilUtc: '2026-12-26T03:00:00.000Z',
    }),
  ];

  const partitioningSpec = {
    partitionedUrlTemplate: 'https://data.alphapilot.tech/{seriesPath}/{period}.parquet',
    unpartitionedUrlTemplate: 'https://data.alphapilot.tech/{tablePath}.parquet',
    monthBoundsRule: '[YYYY-MM-01T00:00:00.000Z, nextMonth-01T00:00:00.000Z)',
    yearBoundsRule: '[YYYY-01-01T00:00:00.000Z, (YYYY+1)-01-01T00:00:00.000Z)',
    forbidMixedProtectedBundle: true,
    crossMarketSubstitutionAllowed: false,
    minPurgeGapSeconds: ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
    minimumProtectedPurgeGapSeconds: ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
  };

  const maxSeriesCovEnd = seriesDefinitions
    .map((s) => s.coverageEndUtc)
    .filter(Boolean)
    .sort()
    .at(-1) ?? '2026-12-26T03:00:00.000Z';
  const maxSeriesSynced = seriesDefinitions
    .map((s) => s.syncedUntilUtc)
    .filter(Boolean)
    .sort()
    .at(-1) ?? maxSeriesCovEnd;

  return {
    sourceId,
    title: 'AlphaPilot 官方历史市场数据源目录 (Apache-2.0, 无 Bybit)',
    sourceSlug: ALPHAPILOT_SOURCE_SLUG,
    providerName: 'AlphaPilot (AlphaPilotHQ)',
    status: 'active',
    indexUrl: ALPHAPILOT_OFFICIAL_INDEX_URL,
    docsUrl: ALPHAPILOT_OFFICIAL_DOCS_URL,
    repositoryUrl: ALPHAPILOT_OFFICIAL_REPO_URL,
    indexSha256,
    changelogRevision,
    datasetFamily,
    supportedVenues: ['binance', 'crypto', 'hyperliquid', 'hyperliquid-spot'],
    excludedVenues: ['bybit'],
    supportedGranularities: ['1h', '1d'],
    supportedSeriesJson: JSON.stringify(seriesDefinitions),
    partitioningSpecJson: JSON.stringify(partitioningSpec),
    coverageStartUtc: '2020-01-01T00:00:00.000Z',
    coverageEndUtc: clampToKnownAt(maxSeriesCovEnd),
    upstreamUpdatedAt: clampToKnownAt(maxSeriesSynced),
    licenseSpdx: 'Apache-2.0',
    attributionTerms: 'Licensed under Apache License 2.0 (AlphaPilotHQ/apilot). Preserve attribution notices; stage raw Parquet partitions strictly in /tmp and never commit raw downloaded data to git.',
    knownIssuesJson: JSON.stringify(ALPHAPILOT_OFFICIAL_KNOWN_ISSUES),
    createdAt,
    knownAt,
    sourceSystem: 'alphapilot:official-index-v1',
  };
}

/**
 * Real research consumption entrypoint:
 *   1. Queries `MondayV3` `QueryHistoricalDataSources` with explicit PIT `asOf` to discover capabilities & known issues.
 *   2. Refuses unsupported venues (`bybit`) or broken boundary gates fail-closed with `httpRequestsSent === 0`.
 *   3. Fetches active unmarked `ProtectedWindowBoundary` from `MondayV3` (`ValidationSplit`, unmarked filter).
 *   4. Executes Python `alphapilot_backfill.py` (whole-partition pre-download gate, SHA-256 check, anomaly quarantine,
 *      non-overwriting authoritative conflict preservation, `/tmp` atomic staging).
 *   5. Records governed provenance receipt via `RecordHistoricalBackfillReceipt` (idempotent, 0 raw rows in Ontology)
 *      and reads back updated provenance from `MondayV3`.
 */
export async function consumeHistoricalSeriesWithBackfill({
  researchClient,
  venue,
  symbol,
  granularity = '1h',
  seriesKind = 'kline',
  rangeStartUtc,
  rangeEndUtc,
  asOf,
  authoritativeRows = [],
  stagingDir,
  purgeGapSeconds = ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
  purgeMarginSeconds = undefined,
  maxBoundaryPages = 1000,
  expectedStepHours = null,
  settlementIntervalHours = null,
  simulatedGap = false,
  localFixtureUriMap = null,
  offlineOnly = false,
  useDiskPartitionCache = false,
  recordedAt = null,
}) {
  // 0. Pre-flight fail-closed validation of non-downgradeable 24h purge floor & pagination cap (0 HTTP / 0 Python calls!)
  if (typeof maxBoundaryPages !== 'number' || !Number.isSafeInteger(maxBoundaryPages) || maxBoundaryPages < 1) {
    return {
      ok: false,
      errorCode: 'incomplete_boundary_projection_pagination',
      errorDetails: { reason: 'invalid_max_boundary_pages', maxBoundaryPages },
      httpRequestsSent: 0,
      requestedUrls: [],
      rawFileWritten: false,
    };
  }
  const purgeCandidates = purgeMarginSeconds !== undefined ? [purgeGapSeconds, purgeMarginSeconds] : [purgeGapSeconds];
  for (const candPurge of purgeCandidates) {
    if (typeof candPurge !== 'number' || !Number.isSafeInteger(candPurge) || candPurge < ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS) {
      return {
        ok: false,
        errorCode: 'purge_margin_below_minimum_floor',
        errorDetails: {
          requestedPurgeSeconds: candPurge,
          minimumRequiredPurgeSeconds: ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
        },
        httpRequestsSent: 0,
        requestedUrls: [],
        rawFileWritten: false,
      };
    }
  }
  const effectivePurgeGapSeconds = Math.max(...purgeCandidates);

  // 1. Discover registered ACTIVE AlphaPilot capabilities & caveats via MondayV3 QueryHistoricalDataSources
  const catalogResp = await researchClient.call('QueryHistoricalDataSources', {
    asOf,
    sourceSlug: ALPHAPILOT_SOURCE_SLUG,
    venue,
    symbol,
    granularity,
    seriesKind,
    status: 'active',
  });

  if (!catalogResp?.boundaryGate?.ok) {
    return {
      ok: false,
      errorCode: catalogResp?.boundaryGate?.reason ?? 'boundary_gate_blocked',
      httpRequestsSent: 0,
      requestedUrls: [],
      catalogQuery: catalogResp,
    };
  }

  if ((catalogResp.unsupportedVenueRejections ?? []).length > 0 || catalogResp.matchingCount === 0) {
    const rej = catalogResp.unsupportedVenueRejections?.[0];
    if (!rej && symbol) {
      const unscopedSymResp = await researchClient.call('QueryHistoricalDataSources', {
        asOf,
        sourceSlug: ALPHAPILOT_SOURCE_SLUG,
        venue,
        granularity,
        seriesKind,
        status: 'active',
      });
      const candidateSeries = unscopedSymResp?.sources?.[0]?.matchingSeries ?? [];
      for (const s of candidateSeries) {
        const verdict = parseQuoteAwareHistoricalSymbol(symbol, s?.quote ?? null, s?.symbols ?? null);
        if (!verdict.ok && verdict.errorCode === 'symbol_quote_mismatch') {
          return {
            ok: false,
            errorCode: 'symbol_quote_mismatch',
            errorDetails: {
              requestedSymbol: symbol,
              explicitQuote: verdict.explicitQuote,
              expectedQuote: verdict.expectedQuote,
              seriesPath: s.seriesPath,
            },
            crossMarketSubstitutionAllowed: false,
            httpRequestsSent: 0,
            requestedUrls: [],
            rawFileWritten: false,
            catalogQuery: catalogResp,
          };
        }
      }
    }
    return {
      ok: false,
      errorCode: rej?.reason ?? 'no_matching_historical_data_source',
      errorDetails: rej ?? { venue, symbol, granularity, seriesKind },
      crossMarketSubstitutionAllowed: false,
      httpRequestsSent: 0,
      requestedUrls: [],
      catalogQuery: catalogResp,
    };
  }

  const catalogSource = catalogResp.sources[0];
  if (catalogSource.status !== 'active') {
    return {
      ok: false,
      errorCode: 'inactive_historical_data_source',
      httpRequestsSent: 0,
      requestedUrls: [],
      catalogQuery: catalogResp,
    };
  }

  // 2. Enforce wall-clock HEAD source status & venue kill-switch (`P1-R2-1`: 0 HTTP requests if quarantined/deprecated after historical asOf!),
  //    AND paginate ALL unmarked ProtectedWindowBoundary rows for this source's datasetFamily BEFORE invoking Python!
  const headSourcePage = await researchClient.query({
    type: 'HistoricalDataSource',
    where: { sourceId: catalogSource.sourceId },
    limit: 1,
  });
  const headProps = headSourcePage?.items?.[0]?.properties ?? null;
  const reqVenueNorm = String(venue ?? '').trim().toLowerCase();
  const headSupportedVenues = new Set((headProps?.supportedVenues ?? []).map((v) => String(v).trim().toLowerCase()));
  const headExcludedVenues = new Set((headProps?.excludedVenues ?? []).map((v) => String(v).trim().toLowerCase()));
  if (
    !headProps
    || headProps.status !== 'active'
    || (reqVenueNorm && (!headSupportedVenues.has(reqVenueNorm) || headExcludedVenues.has(reqVenueNorm)))
  ) {
    return {
      ok: false,
      errorCode: 'inactive_or_quarantined_historical_data_source',
      httpRequestsSent: 0,
      requestedUrls: [],
      rawFileWritten: false,
      catalogQuery: catalogResp,
    };
  }

  const unmarkedFilter = {
    op: 'all',
    predicates: [
      { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'SEALED_HOLDOUT' } },
      { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'FOLD_VALIDATION' } },
    ],
  };
  const allBoundaryRows = [];
  const seenBoundaryCursors = new Set();
  let splitCursor;
  let paginationComplete = false;
  for (let page = 0; page < maxBoundaryPages; page += 1) {
    const splitPage = await researchClient.query({
      type: 'ValidationSplit',
      where: { role: 'boundary_projection', datasetFamily: catalogSource.datasetFamily },
      filter: unmarkedFilter,
      limit: 100,
      ...(splitCursor !== undefined ? { cursor: splitCursor } : {}),
    });
    if (!splitPage || typeof splitPage !== 'object' || Array.isArray(splitPage) || !Array.isArray(splitPage.items)) {
      return {
        ok: false,
        errorCode: 'incomplete_boundary_projection_pagination',
        errorDetails: { reason: 'malformed_boundary_page_response', page },
        httpRequestsSent: 0,
        requestedUrls: [],
        rawFileWritten: false,
        catalogQuery: catalogResp,
      };
    }
    allBoundaryRows.push(...splitPage.items);
    const nextCursor = splitPage.cursor !== undefined ? splitPage.cursor : splitPage.nextCursor;
    if (nextCursor === undefined || nextCursor === null) {
      paginationComplete = true;
      break;
    }
    if (typeof nextCursor !== 'string' || nextCursor.trim().length === 0) {
      return {
        ok: false,
        errorCode: 'incomplete_boundary_projection_pagination',
        errorDetails: { reason: 'invalid_boundary_cursor_type', page },
        httpRequestsSent: 0,
        requestedUrls: [],
        rawFileWritten: false,
        catalogQuery: catalogResp,
      };
    }
    if (seenBoundaryCursors.has(nextCursor)) {
      return {
        ok: false,
        errorCode: 'incomplete_boundary_projection_pagination',
        errorDetails: { reason: 'cyclic_boundary_cursor', page, cursor: nextCursor },
        httpRequestsSent: 0,
        requestedUrls: [],
        rawFileWritten: false,
        catalogQuery: catalogResp,
      };
    }
    seenBoundaryCursors.add(nextCursor);
    splitCursor = nextCursor;
  }
  if (!paginationComplete) {
    return {
      ok: false,
      errorCode: 'incomplete_boundary_projection_pagination',
      errorDetails: { reason: 'boundary_page_cap_reached_with_next_cursor', maxBoundaryPages },
      httpRequestsSent: 0,
      requestedUrls: [],
      rawFileWritten: false,
      catalogQuery: catalogResp,
    };
  }
  if (allBoundaryRows.length === 0) {
    return {
      ok: false,
      errorCode: 'missing_boundary_projection',
      httpRequestsSent: 0,
      requestedUrls: [],
      rawFileWritten: false,
      catalogQuery: catalogResp,
    };
  }
  const jsBoundaryVerdict = resolveDatasetBoundaryProjection(catalogSource.datasetFamily, allBoundaryRows);
  if (!jsBoundaryVerdict.ok) {
    return {
      ok: false,
      errorCode: jsBoundaryVerdict.reason ?? 'invalid_boundary_projection',
      httpRequestsSent: 0,
      requestedUrls: [],
      rawFileWritten: false,
      catalogQuery: catalogResp,
    };
  }

  // 3. Execute Python governed backfill engine in /tmp passing ALL boundary projections for independent SHA-256 + union verification
  const ioTmpDir = mkdtempSync(join(tmpdir(), 'monday-v3-apilot-ipc-'));
  try {
    const reqPath = join(ioTmpDir, 'req.json');
    const boundaryProjectionsPath = join(ioTmpDir, 'boundaries.json');
    const outPath = join(ioTmpDir, 'out.json');
    const effStepHours = expectedStepHours ?? settlementIntervalHours ?? null;
    writeFileSync(boundaryProjectionsPath, JSON.stringify(allBoundaryRows));
    writeFileSync(reqPath, JSON.stringify({
      authoritativeRows,
      catalogSource,
      boundaryProjections: allBoundaryRows,
      venue,
      symbol,
      granularity,
      seriesKind,
      rangeStartUtc,
      rangeEndUtc,
      stagingDir,
      purgeGapSeconds: effectivePurgeGapSeconds,
      ...(effStepHours !== null ? { expectedStepHours: effStepHours } : {}),
      simulatedGap,
      ...(localFixtureUriMap ? { localFixtureUriMap } : {}),
      offlineOnly,
      useDiskPartitionCache,
    }));

    const pythonBin = process.env.ALPHAPILOT_PYTHON_BIN || process.env.PYTHON_BIN || 'python3';
    try {
      execFileSync(pythonBin, [
        '-B', BACKFILL_PY_PATH,
        '--request-json', reqPath,
        '--boundary-projections-json', boundaryProjectionsPath,
        '--output-json', outPath,
      ], {
        env: { ...process.env, PYTHONDONTWRITEBYTECODE: '1' },
        stdio: ['ignore', 'pipe', 'pipe'],
      });
    } catch (pyErr) {
      // Exit code 2 indicates a clean fail-closed BackfillGateError written to outPath
      try {
        const failRes = JSON.parse(readFileSync(outPath, 'utf8'));
        return { ...failRes, catalogQuery: catalogResp };
      } catch {
        throw new Error(`alphapilot_backfill.py execution failed: ${pyErr.stderr?.toString('utf8') || pyErr.message}`);
      }
    }

    const backfillRes = JSON.parse(readFileSync(outPath, 'utf8'));
    if (!backfillRes.ok) {
      return { ...backfillRes, catalogQuery: catalogResp };
    }

    // 4. Record governed backfill provenance receipt(s) into MondayV3 (idempotent: preserves existing receipt recordedAt on retry when all non-timestamp payload fields match!)
    const existingReceiptsById = new Map();
    if (typeof headProps?.backfillReceiptsJson === 'string' && headProps.backfillReceiptsJson.trim().length >= 2) {
      try {
        const parsedExisting = JSON.parse(headProps.backfillReceiptsJson);
        if (Array.isArray(parsedExisting)) {
          for (const r of parsedExisting) {
            if (r && typeof r.receiptId === 'string' && r.receiptId.trim()) {
              existingReceiptsById.set(r.receiptId.trim(), r);
            }
          }
        }
      } catch {
        // Defer malformed stored receipt handling to MondayV3 guard fail-closed validation
      }
    }
    const seriesByPath = new Map((catalogSource.matchingSeries ?? []).map((s) => [String(s?.seriesPath ?? '').trim(), s]));
    const normalizeReceiptSubstantive = (r) => {
      const sPath = String(r?.seriesPath ?? '').trim();
      const sMeta = seriesByPath.get(sPath);
      const rawConflicts = Array.isArray(r?.conflictTimestamps)
        ? r.conflictTimestamps
        : (typeof r?.conflictTimestampsJson === 'string' ? JSON.parse(r.conflictTimestampsJson) : []);
      const rawRemaining = Array.isArray(r?.remainingGaps)
        ? r.remainingGaps
        : (typeof r?.remainingGapsJson === 'string' ? JSON.parse(r.remainingGapsJson) : []);
      return {
        receiptId: String(r?.receiptId ?? '').trim(),
        seriesPath: sPath,
        venue: String(r?.venue ?? '').trim().toLowerCase(),
        symbol: resolveQuoteAwareHistoricalCoin(r?.symbol, sMeta?.quote ?? null, sMeta?.symbols ?? null)
          || String(r?.symbol ?? '').trim().toUpperCase(),
        granularity: String(r?.granularity ?? '').trim().toLowerCase(),
        partitionPeriod: String(r?.partitionPeriod ?? '').trim(),
        partitionStartUtc: new Date(Date.parse(r?.partitionStartUtc)).toISOString(),
        partitionEndUtc: new Date(Date.parse(r?.partitionEndUtc)).toISOString(),
        purgeGapSeconds: Number(r?.purgeGapSeconds ?? ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS),
        sourceUri: String(r?.sourceUri ?? '').trim(),
        partitionSha256: String(r?.partitionSha256 ?? ''),
        indexSha256: String(r?.indexSha256 ?? ''),
        changelogRevision: String(r?.changelogRevision ?? '').trim(),
        gapStartUtc: new Date(Date.parse(r?.gapStartUtc)).toISOString(),
        gapEndUtc: new Date(Date.parse(r?.gapEndUtc)).toISOString(),
        filledSlotCount: Number(r?.filledSlotCount),
        conflictCount: Number(r?.conflictCount),
        preservedAuthoritativeCount: Number(r?.preservedAuthoritativeCount),
        quarantinedAnomalyCount: Number(r?.quarantinedAnomalyCount),
        conflictTimestamps: rawConflicts.map((ts) => new Date(Date.parse(ts)).toISOString()),
        remainingGaps: rawRemaining.map((rg) => ({
          startUtc: new Date(Date.parse(rg?.startUtc)).toISOString(),
          endUtc: new Date(Date.parse(rg?.endUtc)).toISOString(),
          missingSlots: Number(rg?.missingSlots),
        })),
        stagedOutputSha256: String(r?.stagedOutputSha256 ?? ''),
        simulatedGap: Boolean(r?.simulatedGap),
      };
    };

    const explicitCallerRecordedAt = recordedAt !== null && recordedAt !== undefined
      ? new Date(Date.parse(recordedAt)).toISOString()
      : null;
    const defaultBatchRecordedAt = explicitCallerRecordedAt ?? new Date().toISOString();
    const recordedReceipts = [];
    const appliedRecordedTimestamps = [];
    for (const rcptInput of backfillRes.ontologyReceiptInputs ?? []) {
      const rcptIdNorm = String(rcptInput?.receiptId ?? '').trim();
      const existingRcpt = existingReceiptsById.get(rcptIdNorm);
      let rcptRecordedAt = defaultBatchRecordedAt;
      if (
        existingRcpt
        && typeof existingRcpt.recordedAt === 'string'
        && (explicitCallerRecordedAt === null || explicitCallerRecordedAt === existingRcpt.recordedAt)
      ) {
        let substantiveMatches = false;
        try {
          substantiveMatches = JSON.stringify(normalizeReceiptSubstantive(rcptInput))
            === JSON.stringify(normalizeReceiptSubstantive(existingRcpt));
        } catch {
          substantiveMatches = false;
        }
        if (substantiveMatches) {
          rcptRecordedAt = existingRcpt.recordedAt;
        }
      }
      await researchClient.apply('RecordHistoricalBackfillReceipt', {
        ...rcptInput,
        recordedAt: rcptRecordedAt,
      });
      recordedReceipts.push(rcptInput.receiptId);
      appliedRecordedTimestamps.push(rcptRecordedAt);
    }

    // 5. Read back updated HistoricalDataSource object & catalog query from MondayV3
    const maxRecordedMs = Math.max(
      Date.parse(asOf),
      Date.parse(defaultBatchRecordedAt),
      ...appliedRecordedTimestamps.map((ts) => Date.parse(ts)).filter(Number.isFinite),
    );
    const readbackAsOf = new Date(maxRecordedMs).toISOString();
    const [sourceQueryAfter, catalogAfter] = await Promise.all([
      researchClient.query({ type: 'HistoricalDataSource', where: { sourceId: catalogSource.sourceId }, limit: 1 }),
      researchClient.call('QueryHistoricalDataSources', {
        asOf: readbackAsOf,
        sourceSlug: ALPHAPILOT_SOURCE_SLUG,
        venue,
        symbol,
        granularity,
        seriesKind,
      }),
    ]);
    const sourceObjAfter = sourceQueryAfter?.items?.[0] ?? null;

    return {
      ...backfillRes,
      recordedReceiptIds: recordedReceipts,
      ontologySourceRevisionAfter: sourceObjAfter?.revision ?? null,
      ontologyBackfillReceiptCountAfter: sourceObjAfter?.properties?.backfillReceiptCount ?? 0,
      ontologyCatalogReadback: catalogAfter.sources?.[0] ?? null,
    };
  } finally {
    rmSync(ioTmpDir, { recursive: true, force: true });
  }
}
