// Metadata only. Registration never publishes GCS objects or creates an empty
// boundary projection. Backfills still need Monday's authoritative boundaries.
import { createHash } from 'node:crypto';
import { canonicalJsonBoundary } from '../../solution-v3/handlers/protected-window-boundary.mjs';

const RAW = 'monday-cex-market-raw';
const FUNDING = 'monday-cex-funding-lake';
const NBA = 'monday-nba-quote-archive-v1';
const TOKYO = 'gs://monday-market-raw-tyo-2026/market_raw/';
const HISTORICAL = 'gs://monday-oi-research-2026/market_raw/';
const FUNDING_ROOT = 'gs://monday-oi-research-2026/funding_lake/';
const CUTOVER = '2026-12-28T00:00:00.000Z'; // ADR-0009, Tokyo addendum
const SHA256 = /^[a-f0-9]{64}$/;
const https = uri => uri.replace(/^gs:\/\//, 'https://storage.googleapis.com/');

const lakes = {
  [RAW]: {
    title: 'Monday CEX trades, L2, liquidations and open interest',
    family: 'monday.market_raw.v1',
    venues: ['binance', 'bitget', 'bybit', 'okx'],
    kind: 'market_raw', granularity: 'tick',
    units: { r: 'collector receive time, Unix ms', d: 'venue-native event envelope' },
    layout: '{day}/{venue}_{stream}_{hour}.ndjson.{codec}',
    issue: 'Before 2026-12-28 UTC use ' + HISTORICAL + ' then ' + TOKYO + '.',
    rule: 'Select hourly files from the manifest. Tokyo uses Zstd except gzip bybit_ob1. Preserve venue-specific units and gaps.',
  },
  [FUNDING]: {
    title: 'Monday five-venue perpetual funding, basis and top-of-book NDJSON snapshots',
    family: 'monday.funding_lake.v1',
    kind: 'funding_basis_top_of_book', granularity: 'snapshot',
    units: { funding: 'rate per native settlement interval', basis: 'relative to index', bid: 'quote per base', ask: 'quote per base' },
    layout: '{day}.ndjson.gz',
    issue: 'Venue settlement intervals and observation times can differ.',
    rule: 'Use the recorded interval and capture time. A snapshot does not establish a funding payment.',
  },
  [NBA]: {
    title: 'Monday NBA cross-market daily Zstd Parquet quote archive v1',
    family: 'monday.nba_quote_archive.v1',
    venues: ['kalshi', 'polymarket', 'sportsbook-consensus'],
    kind: 'nba_quote_archive', granularity: 'snapshot',
    units: {
      frame_no: 'ordinal', captured_ms: 'Unix ms', frame_sha256: 'SHA-256 hex', status: 'capture state',
      game_index: 'ordinal', market_ref: 'Monday market key', token_id: 'Polymarket token ID',
      clock_window: 'game phase', accepting_orders: 'boolean', settled: 'boolean',
      bid: 'probability', ask: 'probability', mid: 'probability', kalshi_event: 'event ticker',
      kalshi_mid: 'probability', sportsbook_prob: 'probability',
    },
    layout: '{day}/{sha256}.parquet',
    issue: 'Capture time does not establish Foundry availability. Failed, empty or ambiguous frames are gaps.',
    rule: 'Use only the nominated manifest and verify daily digests. Join frame_sha256 to the original index receipt.',
  },
};

export const INTERNAL_GCS_SOURCES = Object.keys(lakes).map(sourceSlug => ({
  sourceSlug, sourceId: 'gov:hist-src:' + sourceSlug, datasetFamily: lakes[sourceSlug].family,
}));

function timestamp(value, key) {
  if (typeof value !== 'string' || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,3})?Z$/.test(value)
      || !Number.isFinite(Date.parse(value)) || new Date(value).toISOString().slice(0, 19) !== value.slice(0, 19)) {
    throw new Error('Missing or invalid UTC ' + key);
  }
  return new Date(value).toISOString();
}

// 04073afdf: the manifest hash covers exact bytes (including whitespace), not
// the parsed JSON or any individual Parquet partition or frame digest.
function nbaCoverage(manifest) {
  if (manifest?.schema !== lakes[NBA].family || !Array.isArray(manifest.parts) || !manifest.parts.length) {
    throw new Error('Invalid NBA quote archive manifest');
  }
  let previousDay = '';
  for (const { day, first_ms, last_ms, sha256 } of manifest.parts) {
    if (!SHA256.test(sha256) || !Number.isSafeInteger(first_ms) || !Number.isSafeInteger(last_ms)
        || first_ms <= 0 || first_ms > last_ms || day <= previousDay
        || [first_ms, last_ms].some(ms => new Date(ms).toISOString().slice(0, 10) !== day)) {
      throw new Error('Invalid NBA manifest partition');
    }
    previousDay = day;
  }
  return {
    coverageStartUtc: new Date(manifest.parts[0].first_ms).toISOString(),
    coverageEndUtc: new Date(manifest.parts.at(-1).last_ms).toISOString(),
  };
}

export function buildInternalGcsCatalog(input, manifestBytes) {
  const { sourceSlug, manifestUri, manifestSha256 } = input;
  if (!Object.hasOwn(lakes, sourceSlug)) throw new Error('Unknown internal GCS source');
  const lake = lakes[sourceSlug];
  const indexSha256 = manifestBytes === undefined ? manifestSha256
    : createHash('sha256').update(manifestBytes).digest('hex');
  if (typeof indexSha256 !== 'string' || !SHA256.test(indexSha256)
      || (manifestSha256 !== undefined && manifestSha256 !== indexSha256)) {
    throw new Error('Missing, invalid or mismatched manifest SHA-256');
  }
  const root = sourceSlug === NBA
    ? manifestUri?.match(/^gs:\/\/monday-[a-z0-9-]+\/nba_prediction_lake\/quote_archive\/v1\//)?.[0]
    : sourceSlug === FUNDING ? FUNDING_ROOT : [TOKYO, HISTORICAL].find(r => manifestUri?.startsWith(r));
  const name = manifestUri?.slice(root?.length);
  if (!root || !manifestUri?.startsWith(root) || !/^[a-zA-Z0-9_-][a-zA-Z0-9._-]*\.json$/.test(name)
      || (sourceSlug === NBA && name !== indexSha256 + '.json')
      || (/^[a-f0-9]{64}\.json$/.test(name) && name !== indexSha256 + '.json')) {
    throw new Error('Invalid GCS manifest URI or digest filename for ' + sourceSlug);
  }

  const manifest = manifestBytes === undefined ? null : JSON.parse(manifestBytes.toString('utf8'));
  const metadata = manifest && sourceSlug === NBA ? nbaCoverage(manifest) : manifest;
  function time(key) {
    const value = timestamp(input[key] ?? metadata?.[key], key);
    if (metadata?.[key] !== undefined && timestamp(metadata[key], key) !== value) {
      throw new Error('Manifest disagrees with ' + key);
    }
    return value;
  }
  const coverageStartUtc = time('coverageStartUtc');
  const coverageEndUtc = time('coverageEndUtc');
  const upstreamUpdatedAt = time('upstreamUpdatedAt');
  const knownAt = time('knownAt');
  if (coverageStartUtc > coverageEndUtc || coverageEndUtc > upstreamUpdatedAt
      || upstreamUpdatedAt > knownAt || Date.parse(knownAt) > Date.now() + 300_000) {
    throw new Error('Invalid manifest coverage or observation chronology');
  }

  // The funding writer's venue set is manifest evidence, not a guess about a fifth CEX.
  const venues = lake.venues ?? metadata?.venues ?? input.venues;
  if (!lake.venues && (!Array.isArray(venues) || venues.length !== 5 || new Set(venues).size !== 5
      || venues.some(v => typeof v !== 'string' || !/^[a-z0-9][a-z0-9_-]{0,63}$/.test(v)))) {
    throw new Error('Funding requires five distinct manifest venue slugs');
  }
  const supportedVenues = [...venues].sort();
  const ranges = sourceSlug !== RAW ? [[root, coverageStartUtc, coverageEndUtc]] : [
    [HISTORICAL, coverageStartUtc, coverageEndUtc < CUTOVER ? coverageEndUtc : '2026-12-27T23:59:59.999Z'],
    [TOKYO, coverageStartUtc < CUTOVER ? CUTOVER : coverageStartUtc, coverageEndUtc],
  ].filter(([, start, end]) => start <= end);
  const series = ranges.flatMap(([prefix, start, end]) => supportedVenues.map(venue => ({
    seriesPath: prefix + lake.layout.replace('{venue}', venue) + '#' + venue,
    seriesKind: lake.kind, venue, granularity: lake.granularity,
    marketKind: sourceSlug === NBA ? 'prediction_market' : 'perpetual',
    // The action only models month/year bundles. The manifest selects exact days/hours.
    partitionUnit: 'none', urlTemplate: https(prefix) + lake.layout.replace('{venue}', venue),
    columns: Object.keys(lake.units), physicalUnits: lake.units,
    coverageStartUtc: start, coverageEndUtc: end,
  })));
  return {
    sourceId: 'gov:hist-src:' + sourceSlug, sourceSlug, title: lake.title, providerName: 'Monday',
    sourceSystem: 'monday:gcs', status: 'active', datasetFamily: lake.family,
    indexUrl: https(manifestUri), indexSha256, changelogRevision: lake.family + '@' + indexSha256,
    supportedVenues, excludedVenues: [], supportedGranularities: [lake.granularity],
    supportedSeriesJson: canonicalJsonBoundary(series),
    partitioningSpecJson: canonicalJsonBoundary({
      partitionedUrlTemplate: https(sourceSlug === RAW ? 'gs://{bucket}/market_raw/' : root) + lake.layout,
      forbidMixedProtectedBundle: true, crossMarketSubstitutionAllowed: false, minPurgeGapSeconds: 86_400,
    }),
    coverageStartUtc, coverageEndUtc, upstreamUpdatedAt, createdAt: knownAt, knownAt,
    licenseSpdx: 'LicenseRef-Monday-Internal',
    attributionTerms: 'Private GCS manifest ' + manifestUri + '. Internal research only. Verify access and protected windows before reading.',
    knownIssuesJson: canonicalJsonBoundary([{
      issueId: sourceSlug + '-layout', scope: 'all', severity: 'caveat', summary: lake.issue, caveatRule: lake.rule,
    }]),
  };
}
