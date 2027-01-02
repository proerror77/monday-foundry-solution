// Metadata only. Registration never publishes GCS objects or creates an empty
// boundary projection. Backfills still need Monday's authoritative boundaries.
import { createHash } from 'node:crypto';
import { z } from 'zod';
import { canonicalJsonBoundary } from '../../solution-v3/handlers/protected-window-boundary.mjs';

const RAW = 'monday-cex-market-raw';
const FUNDING = 'monday-cex-funding-lake';
const NBA = 'monday-nba-quote-archive-v1';
const TOKYO = 'gs://monday-market-raw-tyo-2026/market_raw/';
const HISTORICAL = 'gs://monday-oi-research-2026/market_raw/';
const FUNDING_ROOT = 'gs://monday-oi-research-2026/funding_lake/';
const CUTOVER = '2026-12-28T00:00:00.000Z'; // ADR-0009, Tokyo addendum
const sha256 = bytes => createHash('sha256').update(bytes).digest('hex');
const sentinels = new Set(['', '{}', '[]', 'null', 'placeholder', 'test', 'synthetic', 'unknown', 'dummy'].map(sha256));
const digest = z.string().regex(/^[a-f0-9]{64}$/).refine(value =>
  new Set(value).size >= 8 && !/^(.{1,32})\1+$/.test(value) && !sentinels.has(value));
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

// The CEX indexes declare UTC coverage and observation clocks. Each part
// binds those claims to a specific venue set, GCS location and byte digest.
const venuesSchema = z.array(z.string().regex(/^[a-z0-9][a-z0-9_-]{0,63}$/)).min(1).max(5)
  .refine(v => new Set(v).size === v.length);
const milliseconds = z.int().positive().max(253402300799999);
const part = { sha256: digest, first_ms: milliseconds, last_ms: milliseconds };
const cexIndex = z.strictObject({
  schema: z.enum([lakes[RAW].family, lakes[FUNDING].family]),
  coverageStartUtc: z.string(), coverageEndUtc: z.string(), upstreamUpdatedAt: z.string(), knownAt: z.string(),
  venues: venuesSchema,
  parts: z.array(z.strictObject({ ...part, uri: z.string(), venues: venuesSchema })).min(1),
});
// 04073afdf, python/nba_backtest/quote_archive.py::seal
const nbaIndex = z.strictObject({
  schema: z.literal(lakes[NBA].family), tail_sha256: digest, frame_count: z.int().positive(),
  parts: z.array(z.strictObject({
    ...part, day: z.iso.date(), frames: z.int().positive(), market_rows: z.int().nonnegative(),
    acquisition_errors: z.int().nonnegative(), empty_frames: z.int().nonnegative(), ambiguous_rows: z.int().nonnegative(),
  })).min(1),
});

const iso = ms => new Date(ms).toISOString();
const sameVenues = (a, b) => Array.isArray(a) && a.length === b.length && b.every(v => a.includes(v));

function nbaCoverage(manifest) {
  let previousDay = '';
  let frames = 0;
  for (const p of manifest.parts) {
    const observed = p.frames - p.acquisition_errors - p.empty_frames;
    if (p.first_ms > p.last_ms || (p.frames === 1 && p.first_ms !== p.last_ms) || p.day <= previousDay
        || [p.first_ms, p.last_ms].some(ms => iso(ms).slice(0, 10) !== p.day)
        || observed < 0 || p.market_rows < observed * 2 || p.market_rows % 2
        || (!observed && p.market_rows) || p.ambiguous_rows > p.market_rows) {
      throw new Error('Invalid NBA manifest partition');
    }
    previousDay = p.day;
    frames += p.frames;
  }
  if (frames !== manifest.frame_count || !manifest.parts.some(p => p.market_rows > 0)) {
    throw new Error('Invalid NBA manifest frame count or empty quote coverage');
  }
  return { coverageStartUtc: iso(manifest.parts[0].first_ms), coverageEndUtc: iso(manifest.parts.at(-1).last_ms) };
}

function cexCoverage(slug, manifest) {
  const raw = slug === RAW;
  if (raw ? !sameVenues(manifest.venues, lakes[RAW].venues) : manifest.venues.length !== 5) {
    throw new Error('Invalid CEX manifest venue set');
  }
  const ranges = new Map();
  const seen = new Set();
  for (const { uri, venues, first_ms, last_ms } of manifest.parts) {
    const start = iso(first_ms), end = iso(last_ms), day = start.slice(0, 10);
    const prefix = raw ? (start < CUTOVER ? HISTORICAL : TOKYO) : FUNDING_ROOT;
    if (seen.has(uri) || start > end || end.slice(0, 10) !== day || !venues.every(v => manifest.venues.includes(v))) {
      throw new Error('Invalid CEX manifest partition or venue coverage');
    }
    seen.add(uri);
    if (raw) {
      const hour = start.slice(11, 13);
      const base = prefix + day + '/' + venues[0] + '_';
      const stream = uri.slice(base.length).match(/^([a-z0-9][a-z0-9_-]*)_\d{2}\.ndjson\.(?:gz|zst)$/)?.[1];
      const codec = prefix === HISTORICAL || (venues[0] === 'bybit' && stream === 'ob1') ? 'gz' : 'zst';
      if (venues.length !== 1 || !stream || hour !== end.slice(11, 13)
          || uri !== base + stream + '_' + hour + '.ndjson.' + codec) {
        throw new Error('Invalid market_raw manifest partition');
      }
    } else if (uri !== prefix + day + '.ndjson.gz') {
      throw new Error('Invalid funding_lake manifest partition');
    }
    for (const venue of venues) {
      const key = prefix + venue;
      const range = ranges.get(key) ?? { prefix, venue, start, end };
      if (start < range.start) range.start = start;
      if (end > range.end) range.end = end;
      ranges.set(key, range);
    }
  }
  // At the regional cutover do not extend one venue's coverage using another's clocks.
  const series = [...ranges.values()];
  if (!manifest.venues.every(v => series.some(s => s.venue === v))
      || timestamp(manifest.coverageStartUtc, 'coverageStartUtc') !== series.map(s => s.start).sort()[0]
      || timestamp(manifest.coverageEndUtc, 'coverageEndUtc') !== series.map(s => s.end).sort().at(-1)) {
    throw new Error('CEX manifest coverage disagrees with partitions');
  }
  return series.sort((a, b) => a.start.localeCompare(b.start) || a.venue.localeCompare(b.venue));
}

export function buildInternalGcsCatalog(input, manifestBytes) {
  const { sourceSlug, manifestUri, manifestSha256 } = input;
  if (typeof sourceSlug !== 'string' || !Object.hasOwn(lakes, sourceSlug)) throw new Error('Invalid --source');
  const lake = lakes[sourceSlug];
  if (!Buffer.isBuffer(manifestBytes) || !manifestBytes.length) throw new Error('A nonempty manifest file is required');
  if (typeof manifestUri !== 'string') throw new Error('Invalid GCS manifest URI');
  const root = sourceSlug === NBA
    ? manifestUri.match(/^gs:\/\/monday-[a-z0-9-]+\/nba_prediction_lake\/quote_archive\/v1\//)?.[0]
    : sourceSlug === FUNDING ? FUNDING_ROOT : [TOKYO, HISTORICAL].find(r => manifestUri.startsWith(r));
  const name = manifestUri.slice(root?.length);
  const namedDigest = name.match(/^([a-fA-F0-9]{64})\.json$/)?.[1];
  if (!root || !manifestUri.startsWith(root) || !/^[a-zA-Z0-9_-][a-zA-Z0-9._-]*\.json$/.test(name)
      || (sourceSlug === NBA && !namedDigest)) throw new Error('Invalid GCS manifest URI or digest filename');

  // Hash the original bytes, including whitespace. Require a separately supplied
  // digest or content-addressed GCS filename, and check both when present.
  const indexSha256 = sha256(manifestBytes);
  if (!digest.safeParse(indexSha256).success || (manifestSha256 ?? namedDigest) !== indexSha256) {
    throw new Error('Missing, invalid or mismatched manifest SHA-256');
  }
  if (namedDigest && namedDigest !== indexSha256) throw new Error('Invalid GCS manifest digest filename');
  let parsed;
  try { parsed = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(manifestBytes)); }
  catch { throw new Error('Invalid --manifest-file JSON'); }
  const result = (sourceSlug === NBA ? nbaIndex : cexIndex).safeParse(parsed);
  if (!result.success || result.data.schema !== lake.family) throw new Error('Invalid manifest schema or partition metadata');
  const manifest = result.data;
  const metadata = sourceSlug === NBA ? nbaCoverage(manifest) : manifest;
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

  const supportedVenues = [...(lake.venues ?? manifest.venues)].sort();
  if (input.venues !== undefined && !sameVenues(input.venues, supportedVenues)) {
    throw new Error('Manifest disagrees with --venues');
  }
  const ranges = sourceSlug === NBA
    ? supportedVenues.map(venue => ({ prefix: root, venue, start: coverageStartUtc, end: coverageEndUtc }))
    : cexCoverage(sourceSlug, manifest);
  const series = ranges.map(({ prefix, venue, start, end }) => ({
    seriesPath: prefix + lake.layout.replace('{venue}', venue) + '#' + venue,
    seriesKind: lake.kind, venue, granularity: lake.granularity,
    marketKind: sourceSlug === NBA ? 'prediction_market' : 'perpetual',
    // The action only models month/year bundles. The manifest selects exact days/hours.
    partitionUnit: 'none', urlTemplate: https(prefix) + lake.layout.replace('{venue}', venue),
    columns: Object.keys(lake.units), physicalUnits: lake.units,
    coverageStartUtc: start, coverageEndUtc: end,
  }));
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
