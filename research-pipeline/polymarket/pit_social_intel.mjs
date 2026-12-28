// Forward-Only Point-In-Time (PIT) Social Intelligence Normalizer, Inline Source
// Attribution Validator, Red-Team Risk Critique Builder, and MondayV3 Opportunity /
// ForecastAssessmentSpec / OpenOperationalReview Payload Builder for active Polymarket markets.
//
// Architectural boundaries (ADR-0005 / §7.3):
//   - Strictly forward-only: FAILS CLOSED on resolved/closed/expired markets or any
//     historical backfill / backdated asOf attempt (prevents look-ahead bias in backtests).
//   - Immutable content-addressed evidence: stamps `knownAt = captureUtc` (never market event
//     time or post publish time) and computes deterministic canonical SHA-256 `evidenceDigest`.
//   - Mandatory inline source attribution (`TauricResearch/TradingAgents` discipline) +
//     multi-source social signal normalization (`mvanhorn/last30days-skill` concepts).
//   - Mandatory Red-Team / Devil's Advocate `riskCritique` with deterministic veto gating and
//     `OpenOperationalReview` payload emission on veto or sharp social-vs-odds conflict.
//   - Execution airgap: `executable: false` is hard-coded, non-writable, and enforced fail-closed.
//   - Zero raw persistence inside git repositories by default; zero secrets/API keys stored.
import { createHash } from 'node:crypto';
import {
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const THIS_DIR = fileURLToPath(new URL('.', import.meta.url));
export const DEFAULT_AWESOME_TOOLS_RADAR_PATH = resolve(THIS_DIR, 'awesome_tools_radar.json');

export const PIT_SOCIAL_INTEL_SCHEMA_VERSION = 'monday.polymarket.pit_social_intel.v1';
export const PIT_SOCIAL_INTEL_MODEL_ID = 'monday.pm_pit_social_intel.v1';
export const PIT_SOCIAL_INTEL_SOURCE_SYSTEM = 'monday.polymarket.pit_social_intel.v1';

export const ALLOWED_ACTIVE_MARKET_STATUSES = Object.freeze(['active', 'open', 'trading']);
export const ALLOWED_CAPTURE_MODES = Object.freeze(['forward_only', 'forward_live']);
export const ALLOWED_HORIZON_KINDS = Object.freeze(['multi_day', 'until_resolution']);
export const ALLOWED_OPPORTUNITY_FAMILIES = Object.freeze(['market_making', 'prediction_arb']);
export const ALLOWED_DOMAIN_ARCHETYPES = Object.freeze([
  'sports_inplay',
  'weather_ensemble',
  'hierarchical_tally',
  'catalyst_actor',
  'pre_event_parity',
]);
export const ALLOWED_WINDOW_REGIMES = Object.freeze([
  'quiescent_safe',
  'live_latency_exposed',
  'frozen',
]);
export const ALLOWED_PLATFORMS = Object.freeze([
  'reddit',
  'x',
  'youtube',
  'hackernews',
  'polymarket',
  'news',
  'github',
  'arxiv',
  'techmeme',
  'digg',
  'bluesky',
  'stocktwits',
  'linkedin',
  'tiktok',
  'threads',
  'web',
  'other',
]);

export const DEFAULT_MAX_SKEW_SECONDS = 300;
export const HARD_MAX_SKEW_SECONDS = 3600;
export const DEFAULT_MAX_OBSERVATION_LAG_SECONDS = 86_400;
export const DEFAULT_SHARP_CONFLICT_BPS = 1500;
export const DEFAULT_POLYMARKET_V2_TAKER_FEE_RATE = 0.02;

const STRICT_ISO_UTC_RE = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(Z|([+-])(\d{2}):(\d{2}))$/;
const SHA256_HEX_RE = /^[a-f0-9]{64}$/;
const ENTITY_KEY_RE = /^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$/;
const SOURCE_MIRROR_KEY_RE = /^(?:src|sync|ledger|rollup|mirror):/i;
const SECRET_KEY_RE = /^(?:.*_)?(?:api_?key|secret|password|passwd|private_?key|bearer_?token|access_?token|refresh_?token|session_?cookie|cookies?|auth_?header|authorization|x_?bearer_?token)$/i;
const SECRET_VALUE_RE = /^(?:sk-[A-Za-z0-9_-]{16,}|ghp_[A-Za-z0-9]{20,}|gho_[A-Za-z0-9]{20,}|xai-[A-Za-z0-9_-]{16,}|Bearer\s+\S{12,})/;

const PLATFORM_ALIASES = Object.freeze({
  reddit: 'reddit',
  r: 'reddit',
  x: 'x',
  twitter: 'x',
  youtube: 'youtube',
  yt: 'youtube',
  hackernews: 'hackernews',
  hacker_news: 'hackernews',
  hn: 'hackernews',
  polymarket: 'polymarket',
  polymarket_odds: 'polymarket',
  news: 'news',
  github: 'github',
  arxiv: 'arxiv',
  techmeme: 'techmeme',
  digg: 'digg',
  bluesky: 'bluesky',
  bsky: 'bluesky',
  stocktwits: 'stocktwits',
  linkedin: 'linkedin',
  tiktok: 'tiktok',
  threads: 'threads',
  web: 'web',
  other: 'other',
});

const DEFAULT_ENGAGEMENT_METRIC_NAME = Object.freeze({
  reddit: 'upvotes',
  x: 'likes',
  youtube: 'views',
  hackernews: 'points',
  polymarket: 'volume_usd',
  github: 'stars',
  digg: 'digg_score',
  tiktok: 'views',
  bluesky: 'likes',
  stocktwits: 'likes',
  linkedin: 'reactions',
  threads: 'likes',
  news: 'shares',
  arxiv: 'citations',
  techmeme: 'cluster_rank',
  web: 'engagement_score',
  other: 'engagement_score',
});

const PLATFORM_WEIGHTS = Object.freeze({
  polymarket: 1.35,
  news: 1.15,
  arxiv: 1.15,
  techmeme: 1.10,
  hackernews: 1.05,
  github: 1.05,
  x: 0.95,
  reddit: 0.90,
  youtube: 0.85,
  digg: 0.85,
  bluesky: 0.85,
  linkedin: 0.85,
  stocktwits: 0.75,
  threads: 0.75,
  tiktok: 0.70,
  web: 0.75,
  other: 0.65,
});

const LAST30DAYS_BUCKET_KEYS = Object.freeze([
  'reddit',
  'x',
  'twitter',
  'youtube',
  'hackernews',
  'hn',
  'polymarket',
  'news',
  'github',
  'arxiv',
  'techmeme',
  'digg',
  'bluesky',
  'stocktwits',
  'linkedin',
  'tiktok',
  'threads',
  'web',
]);

export class PitAntiLookaheadError extends Error {
  constructor(code, message, details = {}) {
    super(`PIT_ANTI_LOOKAHEAD [${code}]: ${message}`);
    this.name = 'PitAntiLookaheadError';
    this.code = code;
    this.details = details;
  }
}

export class ExecutionAirgapViolationError extends Error {
  constructor(message, details = {}) {
    super(`EXECUTION_AIRGAP_VIOLATION [EXECUTABLE_TRUE_FORBIDDEN]: ${message}`);
    this.name = 'ExecutionAirgapViolationError';
    this.code = 'EXECUTABLE_TRUE_FORBIDDEN';
    this.details = details;
  }
}

export class SourceAttributionError extends Error {
  constructor(code, message, details = {}) {
    super(`SOURCE_ATTRIBUTION [${code}]: ${message}`);
    this.name = 'SourceAttributionError';
    this.code = code;
    this.details = details;
  }
}

export class PersistenceBoundaryError extends Error {
  constructor(code, message, details = {}) {
    super(`PERSISTENCE_BOUNDARY [${code}]: ${message}`);
    this.name = 'PersistenceBoundaryError';
    this.code = code;
    this.details = details;
  }
}

function cmpCodepoint(left, right) {
  if (left < right) return -1;
  if (left > right) return 1;
  return 0;
}

export function canonicalJson(value) {
  const normalize = (item) => {
    if (Array.isArray(item)) return item.map(normalize);
    if (item && typeof item === 'object') {
      return Object.fromEntries(
        Object.entries(item)
          .filter(([, v]) => v !== undefined)
          .sort(([a], [b]) => cmpCodepoint(a, b))
          .map(([k, v]) => [k, normalize(v)]),
      );
    }
    return item;
  };
  return JSON.stringify(normalize(value));
}

export function sha256Hex(value) {
  const payload = typeof value === 'string' ? value : canonicalJson(value);
  return createHash('sha256').update(payload, 'utf8').digest('hex');
}

export function computeExcerptDigest(excerpt) {
  if (typeof excerpt !== 'string' || !excerpt.trim()) {
    throw new SourceAttributionError(
      'MISSING_OR_INVALID_ATTRIBUTION',
      'excerpt must be a non-empty string when computing excerptDigest',
    );
  }
  const normalized = excerpt.replace(/\s+/g, ' ').trim();
  return sha256Hex(normalized);
}

function isValidCalendarDate(year, month, day, hour, minute, second) {
  if (month < 1 || month > 12) return false;
  if (hour < 0 || hour > 23 || minute < 0 || minute > 59 || second < 0 || second > 59) return false;
  const maxDay = new Date(Date.UTC(year, month, 0)).getUTCDate();
  return day >= 1 && day <= maxDay;
}

export function parseStrictUtcTimestamp(fieldName, raw) {
  if (typeof raw !== 'string') {
    throw new PitAntiLookaheadError(
      'INVALID_TIMESTAMP',
      `${fieldName} must be a strict ISO-8601 UTC timestamp string, got ${typeof raw}`,
      { fieldName, raw },
    );
  }
  const trimmed = raw.trim();
  const match = STRICT_ISO_UTC_RE.exec(trimmed);
  if (!match) {
    throw new PitAntiLookaheadError(
      'INVALID_TIMESTAMP',
      `${fieldName} must be an ISO-8601 timestamp with explicit UTC offset (Z or +/-HH:MM), got ${JSON.stringify(raw)}`,
      { fieldName, raw },
    );
  }
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  if (!isValidCalendarDate(year, month, day, hour, minute, second)) {
    throw new PitAntiLookaheadError(
      'INVALID_TIMESTAMP',
      `${fieldName} contains an invalid calendar date/time: ${JSON.stringify(raw)}`,
      { fieldName, raw },
    );
  }
  if (match[8] !== 'Z') {
    const offH = Number(match[10]);
    const offM = Number(match[11]);
    if (offH > 23 || offM > 59) {
      throw new PitAntiLookaheadError(
        'INVALID_TIMESTAMP',
        `${fieldName} contains an invalid UTC offset: ${JSON.stringify(raw)}`,
        { fieldName, raw },
      );
    }
  }
  const ms = Date.parse(trimmed);
  if (!Number.isFinite(ms)) {
    throw new PitAntiLookaheadError(
      'INVALID_TIMESTAMP',
      `${fieldName} failed Date.parse: ${JSON.stringify(raw)}`,
      { fieldName, raw },
    );
  }
  return { iso: new Date(ms).toISOString(), ms };
}

export function assertNoSecrets(value, pathLabel = 'root') {
  if (value === null || value === undefined) return;
  if (typeof value === 'string') {
    if (SECRET_VALUE_RE.test(value.trim())) {
      throw new SourceAttributionError(
        'SECRET_LEAK_DETECTED',
        `Potential secret/credential value detected at ${pathLabel}; credentials must never enter PIT evidence snapshots`,
        { path: pathLabel },
      );
    }
    return;
  }
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i += 1) {
      assertNoSecrets(value[i], `${pathLabel}[${i}]`);
    }
    return;
  }
  if (typeof value === 'object') {
    for (const [k, v] of Object.entries(value)) {
      if (SECRET_KEY_RE.test(k) && v !== undefined && v !== null && String(v).trim() !== '') {
        throw new SourceAttributionError(
          'SECRET_LEAK_DETECTED',
          `Secret/credential field "${k}" detected at ${pathLabel}.${k}; credentials must never enter PIT evidence snapshots`,
          { path: `${pathLabel}.${k}` },
        );
      }
      assertNoSecrets(v, `${pathLabel}.${k}`);
    }
  }
}

export function assertNonExecutableFlag(candidate, fieldPath = 'executable') {
  if (candidate !== undefined && candidate !== false) {
    throw new ExecutionAirgapViolationError(
      `${fieldPath} must remain false (ADR-0005 / §7.3 execution airgap); received ${JSON.stringify(candidate)}`,
      { fieldPath, value: candidate },
    );
  }
}

function roundTo(num, decimals = 2) {
  const factor = 10 ** decimals;
  return Math.round(num * factor) / factor;
}

function clamp(num, min, max) {
  return Math.min(max, Math.max(min, num));
}

function logit(p) {
  const c = clamp(p, 1e-4, 1 - 1e-4);
  return Math.log(c / (1 - c));
}

function invLogit(x) {
  return 1 / (1 + Math.exp(-x));
}

function formatDecimalString(value, decimals = 2) {
  if (!Number.isFinite(value) || value < 0) {
    throw new Error(`Expected non-negative finite number for DecimalString, got ${value}`);
  }
  const fixed = value.toFixed(decimals);
  return fixed.replace(/(\.\d*?[1-9])0+$/, '$1').replace(/\.0+$/, '') || '0';
}

function sanitizeKeySegment(raw, maxLen = 48) {
  const cleaned = String(raw ?? '')
    .trim()
    .replace(/[^A-Za-z0-9._-]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, maxLen);
  return cleaned || 'market';
}

function normalizePlatform(raw) {
  if (typeof raw !== 'string' || !raw.trim()) {
    throw new SourceAttributionError(
      'MISSING_OR_INVALID_ATTRIBUTION',
      'platform must be a non-empty string',
    );
  }
  const key = raw.trim().toLowerCase();
  const mapped = PLATFORM_ALIASES[key];
  if (!mapped || !ALLOWED_PLATFORMS.includes(mapped)) {
    throw new SourceAttributionError(
      'MISSING_OR_INVALID_ATTRIBUTION',
      `Unsupported platform ${JSON.stringify(raw)}; expected one of ${ALLOWED_PLATFORMS.join(', ')}`,
      { platform: raw },
    );
  }
  return mapped;
}

function normalizeHttpUrl(rawUrl, fieldName = 'url') {
  if (typeof rawUrl !== 'string' || !rawUrl.trim()) {
    throw new SourceAttributionError(
      'MISSING_OR_INVALID_ATTRIBUTION',
      `${fieldName} must be a non-empty http(s) URL`,
    );
  }
  let parsed;
  try {
    parsed = new URL(rawUrl.trim());
  } catch {
    throw new SourceAttributionError(
      'MISSING_OR_INVALID_ATTRIBUTION',
      `${fieldName} is not a valid URL: ${JSON.stringify(rawUrl)}`,
      { url: rawUrl },
    );
  }
  if (!['http:', 'https:'].includes(parsed.protocol)) {
    throw new SourceAttributionError(
      'MISSING_OR_INVALID_ATTRIBUTION',
      `${fieldName} must use http: or https: protocol, got ${parsed.protocol}`,
      { url: rawUrl },
    );
  }
  if (parsed.username || parsed.password) {
    throw new SourceAttributionError(
      'SECRET_LEAK_DETECTED',
      `${fieldName} must not contain embedded URL credentials`,
    );
  }
  return parsed.toString();
}

function normalizeEngagementMetric(rawMetric, platform) {
  if (typeof rawMetric === 'number') {
    if (!Number.isFinite(rawMetric) || rawMetric < 0) {
      throw new SourceAttributionError(
        'MISSING_OR_INVALID_ATTRIBUTION',
        `engagementMetric must be a finite non-negative number, got ${rawMetric}`,
      );
    }
    return {
      name: DEFAULT_ENGAGEMENT_METRIC_NAME[platform] ?? 'engagement_score',
      value: roundTo(rawMetric, 4),
    };
  }
  if (rawMetric && typeof rawMetric === 'object' && !Array.isArray(rawMetric)) {
    const metricName = String(
      rawMetric.name ?? rawMetric.metric ?? rawMetric.kind ?? rawMetric.type
      ?? DEFAULT_ENGAGEMENT_METRIC_NAME[platform] ?? '',
    ).trim();
    const numericVal = Number(rawMetric.value);
    if (!metricName || !Number.isFinite(numericVal) || numericVal < 0) {
      throw new SourceAttributionError(
        'MISSING_OR_INVALID_ATTRIBUTION',
        `engagementMetric object must have non-empty name/metric and finite non-negative value, got ${JSON.stringify(rawMetric)}`,
      );
    }
    return {
      name: metricName,
      value: roundTo(numericVal, 4),
      ...(rawMetric.unit ? { unit: String(rawMetric.unit).trim() } : {}),
    };
  }
  throw new SourceAttributionError(
    'MISSING_OR_INVALID_ATTRIBUTION',
    `engagementMetric is required and must be a finite non-negative number or { name, value }, got ${JSON.stringify(rawMetric)}`,
  );
}

/**
 * Hard fail-closed PIT anti-lookahead guard for active/unresolved Polymarket markets.
 * Rejects resolved/closed/past markets, historical backfill modes, and backdated asOf/capture skew.
 */
export function assertPitForwardOnlyGuard({
  market,
  captureUtc,
  asOfUtc,
  nowUtc,
  mode = 'forward_only',
  maxSkewSeconds = DEFAULT_MAX_SKEW_SECONDS,
} = {}) {
  if (typeof mode !== 'string' || !ALLOWED_CAPTURE_MODES.includes(mode)) {
    throw new PitAntiLookaheadError(
      'HISTORICAL_BACKFILL_FORBIDDEN',
      `Forward-only PIT collector rejects mode=${JSON.stringify(mode)}; allowed modes: ${ALLOWED_CAPTURE_MODES.join(', ')}`,
      { mode },
    );
  }
  if (
    typeof maxSkewSeconds !== 'number'
    || !Number.isFinite(maxSkewSeconds)
    || maxSkewSeconds < 0
    || maxSkewSeconds > HARD_MAX_SKEW_SECONDS
  ) {
    throw new PitAntiLookaheadError(
      'INVALID_SKEW_BOUND',
      `maxSkewSeconds must be in [0, ${HARD_MAX_SKEW_SECONDS}], got ${JSON.stringify(maxSkewSeconds)}`,
      { maxSkewSeconds },
    );
  }

  const effectiveNowRaw = (nowUtc !== undefined && nowUtc !== null) ? nowUtc : new Date().toISOString();
  const now = parseStrictUtcTimestamp('nowUtc', effectiveNowRaw);
  const effectiveCaptureRaw = captureUtc ?? now.iso;
  const capture = parseStrictUtcTimestamp('captureUtc', effectiveCaptureRaw);

  const skewMs = maxSkewSeconds * 1000;
  if (capture.ms < now.ms - skewMs) {
    throw new PitAntiLookaheadError(
      'HISTORICAL_BACKFILL_FORBIDDEN',
      `captureUtc (${capture.iso}) trails nowUtc (${now.iso}) by more than maxSkewSeconds (${maxSkewSeconds}s); historical backfill is forbidden`,
      { captureUtc: capture.iso, nowUtc: now.iso, maxSkewSeconds },
    );
  }
  if (capture.ms > now.ms + skewMs) {
    throw new PitAntiLookaheadError(
      'CLOCK_SKEW_VIOLATION',
      `captureUtc (${capture.iso}) exceeds nowUtc (${now.iso}) by more than maxSkewSeconds (${maxSkewSeconds}s)`,
      { captureUtc: capture.iso, nowUtc: now.iso, maxSkewSeconds },
    );
  }

  let asOf = capture;
  if (asOfUtc !== undefined && asOfUtc !== null) {
    asOf = parseStrictUtcTimestamp('asOfUtc', asOfUtc);
    const skewMs = maxSkewSeconds * 1000;
    if (asOf.ms < capture.ms - skewMs) {
      throw new PitAntiLookaheadError(
        'AS_OF_SKEW_VIOLATION',
        `asOfUtc (${asOf.iso}) is earlier than captureUtc - maxSkewSeconds (${capture.iso} - ${maxSkewSeconds}s); historical backfill is forbidden`,
        { asOfUtc: asOf.iso, captureUtc: capture.iso, maxSkewSeconds },
      );
    }
    if (asOf.ms > capture.ms + skewMs) {
      throw new PitAntiLookaheadError(
        'AS_OF_SKEW_VIOLATION',
        `asOfUtc (${asOf.iso}) exceeds captureUtc + maxSkewSeconds (${capture.iso} + ${maxSkewSeconds}s)`,
        { asOfUtc: asOf.iso, captureUtc: capture.iso, maxSkewSeconds },
      );
    }
  }

  if (!market || typeof market !== 'object' || Array.isArray(market)) {
    throw new PitAntiLookaheadError('MARKET_NOT_ACTIVE', 'market metadata object is required');
  }

  const marketId = typeof market.marketId === 'string' ? market.marketId.trim() : '';
  const conditionId = typeof market.conditionId === 'string' ? market.conditionId.trim() : '';
  const question = typeof market.question === 'string' ? market.question.trim() : '';
  if (!marketId || marketId.length > 200) {
    throw new PitAntiLookaheadError('MARKET_NOT_ACTIVE', 'market.marketId must be a non-empty string (<=200 chars)');
  }
  if (!conditionId || conditionId.length > 200) {
    throw new PitAntiLookaheadError('MARKET_NOT_ACTIVE', 'market.conditionId must be a non-empty string (<=200 chars)');
  }
  if (!question || question.length > 1000) {
    throw new PitAntiLookaheadError('MARKET_NOT_ACTIVE', 'market.question must be a non-empty string (<=1000 chars)');
  }

  // Fail closed on any resolution timestamp or closed/resolved boolean indicator.
  if (market.resolvedAtUtc !== undefined && market.resolvedAtUtc !== null && String(market.resolvedAtUtc).trim() !== '') {
    throw new PitAntiLookaheadError(
      'MARKET_ALREADY_RESOLVED',
      `Market ${marketId} already has resolvedAtUtc=${JSON.stringify(market.resolvedAtUtc)}; social intel cannot run on resolved markets`,
      { marketId, resolvedAtUtc: market.resolvedAtUtc },
    );
  }
  if (market.resolved === true || market.closed === true || market.active === false) {
    throw new PitAntiLookaheadError(
      'MARKET_ALREADY_RESOLVED',
      `Market ${marketId} flags indicate resolved/closed/inactive state`,
      { marketId, resolved: market.resolved, closed: market.closed, active: market.active },
    );
  }

  const normalizedStatus = typeof market.status === 'string' ? market.status.trim().toLowerCase() : '';
  if (!ALLOWED_ACTIVE_MARKET_STATUSES.includes(normalizedStatus)) {
    throw new PitAntiLookaheadError(
      'MARKET_NOT_ACTIVE',
      `Market ${marketId} status=${JSON.stringify(market.status)} is not active/open/trading`,
      { marketId, status: market.status },
    );
  }

  const endDate = parseStrictUtcTimestamp('market.endDateUtc', market.endDateUtc);
  if (endDate.ms <= capture.ms) {
    throw new PitAntiLookaheadError(
      'MARKET_END_DATE_PASSED',
      `Market ${marketId} endDateUtc (${endDate.iso}) <= captureUtc (${capture.iso}); past or expiring markets are rejected fail-closed`,
      { marketId, endDateUtc: endDate.iso, captureUtc: capture.iso },
    );
  }

  const hoursToEnd = roundTo((endDate.ms - capture.ms) / 3_600_000, 4);

  return {
    marketId,
    conditionId,
    question,
    status: normalizedStatus,
    endDateUtc: endDate.iso,
    resolvedAtUtc: null,
    captureUtc: capture.iso,
    captureMs: capture.ms,
    asOfUtc: asOf.iso,
    knownAt: capture.iso,
    mode,
    maxSkewSeconds,
    hoursToEnd,
  };
}

/**
 * Normalizes a `last30days --emit=json` multi-source payload (or explicit evidence array)
 * into raw evidence items ready for strict attribution validation.
 */
export function normalizeLast30DaysPayload(rawInput, { captureUtc } = {}) {
  if (Array.isArray(rawInput)) {
    return rawInput;
  }
  if (!rawInput || typeof rawInput !== 'object') {
    throw new SourceAttributionError(
      'EMPTY_EVIDENCE_SET',
      'Evidence input must be an array of items or a last30days JSON object',
    );
  }

  const defaultObservedAt = rawInput.observedAtUtc
    ?? rawInput.capturedAtUtc
    ?? rawInput.generated_at
    ?? rawInput.captured_at
    ?? captureUtc;

  const collected = [];
  const adaptItem = (item, fallbackPlatform, idx) => {
    if (!item || typeof item !== 'object' || Array.isArray(item)) {
      throw new SourceAttributionError(
        'MISSING_OR_INVALID_ATTRIBUTION',
        `Evidence item #${idx} (${fallbackPlatform ?? 'unknown'}) must be an object`,
      );
    }
    const platform = item.platform ?? item.source ?? fallbackPlatform;
    const url = item.url ?? item.permalink ?? item.link;
    const rawId = item.sourceId ?? item.id ?? item.post_id ?? item.tweet_id ?? item.video_id ?? item.slug;
    const sourceId = rawId !== undefined && rawId !== null && String(rawId).trim() !== ''
      ? String(rawId).trim()
      : (platform && url ? `${String(platform).toLowerCase()}:${sha256Hex(String(url)).slice(0, 12)}` : '');

    const publishedAtUtc = item.publishedAtUtc ?? item.published_at ?? item.created_at ?? item.createdAtUtc;
    const observedAtUtc = item.observedAtUtc ?? item.observed_at ?? item.fetched_at ?? defaultObservedAt;

    let engagementMetric = item.engagementMetric;
    if (engagementMetric === undefined) {
      if (item.upvotes !== undefined) engagementMetric = { name: 'upvotes', value: Number(item.upvotes) };
      else if (item.likes !== undefined) engagementMetric = { name: 'likes', value: Number(item.likes) };
      else if (item.views !== undefined) engagementMetric = { name: 'views', value: Number(item.views) };
      else if (item.points !== undefined) engagementMetric = { name: 'points', value: Number(item.points) };
      else if (item.volume_usd !== undefined) engagementMetric = { name: 'volume_usd', value: Number(item.volume_usd) };
      else if (item.volume24hUsd !== undefined) engagementMetric = { name: 'volume_usd', value: Number(item.volume24hUsd) };
      else if (item.digg_score !== undefined) engagementMetric = { name: 'digg_score', value: Number(item.digg_score) };
      else if (item.stars !== undefined) engagementMetric = { name: 'stars', value: Number(item.stars) };
      else if (item.score !== undefined) engagementMetric = Number(item.score);
    }

    const excerptText = item.excerpt ?? item.snippet ?? item.quote ?? item.text ?? item.title;
    const excerptDigest = item.excerptDigest
      ?? (typeof excerptText === 'string' && excerptText.trim() ? computeExcerptDigest(excerptText) : undefined);

    return {
      sourceId,
      platform,
      url,
      publishedAtUtc,
      observedAtUtc,
      engagementMetric,
      excerptDigest,
      ...(typeof excerptText === 'string' && excerptText.trim()
        ? { excerptPreview: excerptText.replace(/\s+/g, ' ').trim().slice(0, 240) }
        : {}),
      ...(item.impliedProb !== undefined ? { impliedProb: item.impliedProb } : {}),
      ...(item.odds !== undefined && item.impliedProb === undefined ? { impliedProb: item.odds } : {}),
      ...(item.sentimentScore !== undefined ? { sentimentScore: item.sentimentScore } : {}),
      ...(item.oddsDeltaBps !== undefined ? { oddsDeltaBps: item.oddsDeltaBps } : {}),
      ...(item.claims !== undefined ? { claims: item.claims } : {}),
    };
  };

  if (Array.isArray(rawInput.items)) {
    rawInput.items.forEach((it, idx) => collected.push(adaptItem(it, it?.platform ?? it?.source, idx)));
  } else if (Array.isArray(rawInput.evidenceItems)) {
    rawInput.evidenceItems.forEach((it, idx) => collected.push(adaptItem(it, it?.platform ?? it?.source, idx)));
  } else if (Array.isArray(rawInput.sources)) {
    rawInput.sources.forEach((it, idx) => collected.push(adaptItem(it, it?.platform ?? it?.source, idx)));
  } else {
    for (const bucketKey of LAST30DAYS_BUCKET_KEYS) {
      if (Array.isArray(rawInput[bucketKey])) {
        rawInput[bucketKey].forEach((it, idx) => collected.push(adaptItem(it, bucketKey, idx)));
      }
    }
  }

  return collected;
}

/**
 * Validates one source evidence item against inline attribution + PIT timestamp invariants.
 */
export function validateSourceAttribution(
  item,
  {
    captureUtc,
    maxSkewSeconds = DEFAULT_MAX_SKEW_SECONDS,
    maxObservationLagSeconds = DEFAULT_MAX_OBSERVATION_LAG_SECONDS,
  } = {},
) {
  if (!item || typeof item !== 'object' || Array.isArray(item)) {
    throw new SourceAttributionError('MISSING_OR_INVALID_ATTRIBUTION', 'Evidence item must be an object');
  }
  const capture = parseStrictUtcTimestamp('captureUtc', captureUtc);
  const skewMs = maxSkewSeconds * 1000;

  const sourceId = typeof item.sourceId === 'string' ? item.sourceId.trim() : '';
  if (!sourceId || sourceId.length > 200) {
    throw new SourceAttributionError(
      'MISSING_OR_INVALID_ATTRIBUTION',
      'sourceId is required and must be a non-empty string (<=200 chars)',
    );
  }

  const platform = normalizePlatform(item.platform);
  const url = normalizeHttpUrl(item.url, `evidence[${sourceId}].url`);
  const published = parseStrictUtcTimestamp(`evidence[${sourceId}].publishedAtUtc`, item.publishedAtUtc);
  const observed = parseStrictUtcTimestamp(`evidence[${sourceId}].observedAtUtc`, item.observedAtUtc);

  if (published.ms > capture.ms + skewMs) {
    throw new PitAntiLookaheadError(
      'FUTURE_EVIDENCE_TIMESTAMP',
      `Evidence ${sourceId} publishedAtUtc (${published.iso}) exceeds captureUtc (${capture.iso}) + skew`,
      { sourceId, publishedAtUtc: published.iso, captureUtc: capture.iso },
    );
  }
  if (observed.ms > capture.ms + skewMs) {
    throw new PitAntiLookaheadError(
      'FUTURE_EVIDENCE_TIMESTAMP',
      `Evidence ${sourceId} observedAtUtc (${observed.iso}) exceeds captureUtc (${capture.iso}) + skew`,
      { sourceId, observedAtUtc: observed.iso, captureUtc: capture.iso },
    );
  }
  if (published.ms > observed.ms + skewMs) {
    throw new PitAntiLookaheadError(
      'FUTURE_EVIDENCE_TIMESTAMP',
      `Evidence ${sourceId} publishedAtUtc (${published.iso}) is later than observedAtUtc (${observed.iso})`,
      { sourceId, publishedAtUtc: published.iso, observedAtUtc: observed.iso },
    );
  }
  if (Number.isFinite(maxObservationLagSeconds) && maxObservationLagSeconds >= 0) {
    if (observed.ms < capture.ms - maxObservationLagSeconds * 1000) {
      throw new PitAntiLookaheadError(
        'STALE_OBSERVATION_TIMESTAMP',
        `Evidence ${sourceId} observedAtUtc (${observed.iso}) is older than captureUtc - ${maxObservationLagSeconds}s; archived backfill items are rejected`,
        { sourceId, observedAtUtc: observed.iso, captureUtc: capture.iso, maxObservationLagSeconds },
      );
    }
  }

  const engagementMetric = normalizeEngagementMetric(item.engagementMetric, platform);

  let excerptDigest = item.excerptDigest;
  const rawExcerpt = item.excerpt ?? item.excerptPreview ?? item.text;
  if (excerptDigest === undefined || excerptDigest === null) {
    if (typeof rawExcerpt === 'string' && rawExcerpt.trim()) {
      excerptDigest = computeExcerptDigest(rawExcerpt);
    }
  } else if (typeof rawExcerpt === 'string' && rawExcerpt.trim()) {
    const computed = computeExcerptDigest(rawExcerpt);
    if (excerptDigest !== computed) {
      throw new SourceAttributionError(
        'EXCERPT_DIGEST_MISMATCH',
        `Evidence ${sourceId} excerptDigest (${excerptDigest}) does not match SHA-256 of excerpt (${computed})`,
        { sourceId, excerptDigest, expectedDigest: computed },
      );
    }
  }
  if (typeof excerptDigest !== 'string' || !SHA256_HEX_RE.test(excerptDigest)) {
    throw new SourceAttributionError(
      'MISSING_OR_INVALID_ATTRIBUTION',
      `Evidence ${sourceId} requires a valid lowercase 64-hex SHA-256 excerptDigest (or non-empty excerpt)`,
      { sourceId, excerptDigest },
    );
  }

  let impliedProb = null;
  if (item.impliedProb !== undefined && item.impliedProb !== null) {
    const val = Number(item.impliedProb);
    if (!Number.isFinite(val) || val <= 0 || val >= 1) {
      throw new SourceAttributionError(
        'MISSING_OR_INVALID_ATTRIBUTION',
        `Evidence ${sourceId} impliedProb must be strictly in (0, 1), got ${item.impliedProb}`,
      );
    }
    impliedProb = roundTo(val, 6);
  }

  let sentimentScore = null;
  if (item.sentimentScore !== undefined && item.sentimentScore !== null) {
    const val = Number(item.sentimentScore);
    if (!Number.isFinite(val) || val < -1 || val > 1) {
      throw new SourceAttributionError(
        'MISSING_OR_INVALID_ATTRIBUTION',
        `Evidence ${sourceId} sentimentScore must be in [-1, 1], got ${item.sentimentScore}`,
      );
    }
    sentimentScore = roundTo(val, 4);
  }

  let oddsDeltaBps = null;
  if (item.oddsDeltaBps !== undefined && item.oddsDeltaBps !== null) {
    const val = Number(item.oddsDeltaBps);
    if (!Number.isFinite(val)) {
      throw new SourceAttributionError(
        'MISSING_OR_INVALID_ATTRIBUTION',
        `Evidence ${sourceId} oddsDeltaBps must be finite, got ${item.oddsDeltaBps}`,
      );
    }
    oddsDeltaBps = roundTo(val, 2);
  }

  return {
    sourceId,
    platform,
    url,
    publishedAtUtc: published.iso,
    observedAtUtc: observed.iso,
    engagementMetric,
    excerptDigest,
    ...(impliedProb !== null ? { impliedProb } : {}),
    ...(sentimentScore !== null ? { sentimentScore } : {}),
    ...(oddsDeltaBps !== null ? { oddsDeltaBps } : {}),
  };
}

function validateAndStampQuantitativeClaims(rawClaims, citationsById, { knownAt, evidenceDigest }) {
  if (rawClaims === undefined || rawClaims === null) return [];
  if (!Array.isArray(rawClaims)) {
    throw new SourceAttributionError('UNATTRIBUTED_CLAIM', 'quantitativeClaims must be an array');
  }
  return rawClaims.map((claim, idx) => {
    if (!claim || typeof claim !== 'object' || Array.isArray(claim)) {
      throw new SourceAttributionError('UNATTRIBUTED_CLAIM', `quantitativeClaims[${idx}] must be an object`);
    }
    const claimId = typeof claim.claimId === 'string' && claim.claimId.trim()
      ? claim.claimId.trim()
      : `claim-${idx + 1}`;
    const metric = typeof claim.metric === 'string' ? claim.metric.trim() : '';
    const value = Number(claim.value);
    if (!metric || !Number.isFinite(value)) {
      throw new SourceAttributionError(
        'UNATTRIBUTED_CLAIM',
        `quantitativeClaims[${idx}] (${claimId}) must have non-empty metric and finite numeric value`,
      );
    }
    const sourceId = typeof claim.sourceId === 'string' ? claim.sourceId.trim() : '';
    const citation = citationsById.get(sourceId);
    if (!sourceId || !citation) {
      throw new SourceAttributionError(
        'UNATTRIBUTED_CLAIM',
        `Quantitative claim "${claimId}" (${metric}=${value}) lacks a valid inline source citation matching collected evidence`,
        { claimId, sourceId },
      );
    }
    return {
      claimId,
      metric,
      value: roundTo(value, 6),
      ...(claim.unit ? { unit: String(claim.unit).trim() } : {}),
      ...(claim.statement ? { statement: String(claim.statement).trim().slice(0, 500) } : {}),
      sourceId: citation.sourceId,
      platform: citation.platform,
      url: citation.url,
      publishedAtUtc: citation.publishedAtUtc,
      observedAtUtc: citation.observedAtUtc,
      knownAt,
      engagementMetric: citation.engagementMetric,
      excerptDigest: citation.excerptDigest,
      evidenceDigest,
    };
  });
}

function aggregateSignals(citations, { marketAnchorProb, captureMs, posteriorProbOverride }) {
  const anchor = Number(marketAnchorProb);
  if (!Number.isFinite(anchor) || anchor <= 0 || anchor >= 1) {
    throw new Error(`marketAnchorProb must be strictly in (0, 1), got ${marketAnchorProb}`);
  }
  const anchorLogit = logit(anchor);

  const platformSignals = new Map();
  let weightedLogitShiftSum = 0;
  let totalWeight = 0;
  let polymarketMaxAbsDeltaBps = 0;
  let polymarketSignedDeltaBps = 0;

  for (const c of citations) {
    const ageDays = Math.max(0, (captureMs - Date.parse(c.publishedAtUtc)) / 86_400_000);
    const freshness = Math.exp(-ageDays / 10);
    const engagementWeight = Math.min(8, Math.log1p(c.engagementMetric.value) + 0.5);
    const platformWeight = PLATFORM_WEIGHTS[c.platform] ?? 0.7;
    const weight = freshness * engagementWeight * platformWeight;

    let itemShift = 0;
    let hasSignal = false;
    if (typeof c.impliedProb === 'number') {
      itemShift = clamp(logit(c.impliedProb) - anchorLogit, -2.5, 2.5);
      hasSignal = true;
    } else if (typeof c.sentimentScore === 'number') {
      itemShift = clamp(c.sentimentScore * 0.65, -0.65, 0.65);
      hasSignal = true;
    }

    if (c.platform === 'polymarket' && typeof c.oddsDeltaBps === 'number') {
      if (Math.abs(c.oddsDeltaBps) >= Math.abs(polymarketMaxAbsDeltaBps)) {
        polymarketMaxAbsDeltaBps = c.oddsDeltaBps;
        polymarketSignedDeltaBps = c.oddsDeltaBps;
      }
    }

    if (hasSignal) {
      weightedLogitShiftSum += itemShift * weight;
      totalWeight += weight;
      const bucket = platformSignals.get(c.platform) ?? { sum: 0, w: 0 };
      bucket.sum += itemShift * weight;
      bucket.w += weight;
      platformSignals.set(c.platform, bucket);
    }
  }

  const distinctPlatforms = [...new Set(citations.map((c) => c.platform))].sort(cmpCodepoint);
  const rawMeanShift = totalWeight > 0 ? weightedLogitShiftSum / totalWeight : 0;
  const socialConsensusProb = roundTo(clamp(invLogit(anchorLogit + rawMeanShift), 0.01, 0.99), 6);

  // Cross-platform disagreement measured on logit shift means across distinct platforms.
  const platformMeans = [...platformSignals.values()].filter((b) => b.w > 0).map((b) => b.sum / b.w);
  let crossPlatformStd = 0;
  if (platformMeans.length >= 2) {
    const avg = platformMeans.reduce((a, b) => a + b, 0) / platformMeans.length;
    const variance = platformMeans.reduce((acc, v) => acc + (v - avg) ** 2, 0) / platformMeans.length;
    crossPlatformStd = Math.sqrt(variance);
  }
  const sourceConflictScore = roundTo(clamp(crossPlatformStd / 1.2, 0, 1), 4);

  // L2 weak-signal shrinkage toward market anchor: shrinks harder with fewer platforms or higher conflict.
  const diversityFactor = Math.min(1, distinctPlatforms.length / 3);
  const shrinkageLambda = 0.65 * diversityFactor * (1 - 0.5 * sourceConflictScore);
  let posteriorProb = roundTo(clamp(invLogit(anchorLogit + rawMeanShift * shrinkageLambda), 0.01, 0.99), 6);

  if (posteriorProbOverride !== undefined && posteriorProbOverride !== null) {
    const overrideNum = Number(posteriorProbOverride);
    if (!Number.isFinite(overrideNum) || overrideNum <= 0 || overrideNum >= 1) {
      throw new Error(`posteriorProb override must be strictly in (0, 1), got ${posteriorProbOverride}`);
    }
    posteriorProb = roundTo(overrideNum, 6);
  }

  const posteriorShiftBps = roundTo((posteriorProb - anchor) * 10_000, 2);
  const socialMarketDivergenceBps = roundTo(Math.abs(socialConsensusProb - anchor) * 10_000, 2);
  const oddsDivergenceBps = roundTo(
    Math.max(Math.abs(posteriorShiftBps), socialMarketDivergenceBps),
    2,
  );
  const uncertaintyProb = roundTo(
    clamp(0.04 + 0.14 * sourceConflictScore + (0.06 / Math.sqrt(Math.max(1, citations.length))), 0.02, 0.40),
    4,
  );

  // Real-money Polymarket odds moving sharply opposite to social consensus signals adverse selection.
  const polymarketOddsDisagrees = (
    Math.abs(polymarketSignedDeltaBps) >= 300
    && Math.abs(rawMeanShift) >= 0.12
    && Math.sign(polymarketSignedDeltaBps) !== Math.sign(rawMeanShift)
  );

  return {
    marketAnchorProb: roundTo(anchor, 6),
    socialConsensusProb,
    posteriorProb,
    uncertaintyProb,
    posteriorShiftBps,
    socialMarketDivergenceBps,
    oddsDivergenceBps,
    sourceConflictScore,
    distinctPlatforms,
    platformCount: distinctPlatforms.length,
    citationCount: citations.length,
    polymarketOddsDeltaBps: polymarketSignedDeltaBps,
    polymarketOddsDisagrees,
  };
}

function scoreToRiskLevel(score) {
  if (score >= 0.8) return 'critical';
  if (score >= 0.55) return 'high';
  if (score >= 0.3) return 'medium';
  return 'low';
}

/**
 * Builds a structured Red-Team / Devil's Advocate Risk Critique (`TradingAgents` Risk Analysis
 * discipline adapted for Polymarket microstructure & adverse selection).
 */
export function buildRiskCritique({
  market,
  pitContext,
  signalSummary,
  marketMicrostructure = {},
  redTeamInput = {},
  sharpConflictBps = DEFAULT_SHARP_CONFLICT_BPS,
} = {}) {
  const spreadBps = marketMicrostructure.spreadBps !== undefined ? Number(marketMicrostructure.spreadBps) : null;
  const depthUsd = marketMicrostructure.depthUsd !== undefined ? Number(marketMicrostructure.depthUsd) : null;
  const principalUsd = Number(marketMicrostructure.principalUsd ?? 100);
  const ruleBasisRiskLevel = String(
    marketMicrostructure.ruleBasisRiskLevel ?? market?.ruleBasisRiskLevel ?? 'unknown',
  ).toLowerCase();

  // 1. Adverse Selection Risk evaluation
  let adverseScore = 0.15;
  const adverseDrivers = [];
  if (signalSummary.platformCount < 2) {
    adverseScore += 0.35;
    adverseDrivers.push(`single_platform_echo_chamber:${signalSummary.distinctPlatforms.join(',')}`);
  }
  if (signalSummary.citationCount < 3) {
    adverseScore += 0.15;
    adverseDrivers.push(`low_source_count:${signalSummary.citationCount}`);
  }
  if (signalSummary.polymarketOddsDisagrees) {
    adverseScore += 0.45;
    adverseDrivers.push(`polymarket_real_money_opposes_social_narrative:${signalSummary.polymarketOddsDeltaBps}bps`);
  }
  if (signalSummary.sourceConflictScore >= 0.5) {
    adverseScore += 0.25;
    adverseDrivers.push(`cross_platform_contradiction:${signalSummary.sourceConflictScore}`);
  }
  if (pitContext.hoursToEnd <= 24) {
    adverseScore += 0.25;
    adverseDrivers.push(`imminent_resolution_latency_risk:${pitContext.hoursToEnd}h`);
  }
  if (redTeamInput.informedFlowWarning === true) {
    adverseScore += 0.40;
    adverseDrivers.push('explicit_informed_flow_warning');
  }
  adverseScore = roundTo(clamp(adverseScore, 0, 1), 4);
  const adverseLevel = scoreToRiskLevel(adverseScore);

  const adverseSelectionRisk = {
    level: adverseLevel,
    score: adverseScore,
    drivers: adverseDrivers,
    rationale: adverseDrivers.length > 0
      ? `Informed-flow / narrative-lag risk elevated by: ${adverseDrivers.join('; ')}`
      : 'Multi-platform corroboration with aligned real-money orderflow; residual informed-flow risk remains bounded.',
  };

  // 2. Liquidity Trap Risk evaluation
  let liquidityScore = 0.15;
  const liquidityDrivers = [];
  if (spreadBps === null || !Number.isFinite(spreadBps)) {
    liquidityScore += 0.20;
    liquidityDrivers.push('unverified_orderbook_spread');
  } else if (spreadBps >= 500) {
    liquidityScore += 0.65;
    liquidityDrivers.push(`extreme_spread:${spreadBps}bps`);
  } else if (spreadBps >= 300) {
    liquidityScore += 0.45;
    liquidityDrivers.push(`wide_spread:${spreadBps}bps`);
  } else if (spreadBps >= 150) {
    liquidityScore += 0.20;
    liquidityDrivers.push(`moderate_spread:${spreadBps}bps`);
  }

  let depthToPrincipalRatio = null;
  if (depthUsd === null || !Number.isFinite(depthUsd)) {
    liquidityScore += 0.20;
    liquidityDrivers.push('unverified_book_depth');
  } else {
    depthToPrincipalRatio = principalUsd > 0 ? roundTo(depthUsd / principalUsd, 4) : 0;
    if (depthUsd < principalUsd) {
      liquidityScore += 0.65;
      liquidityDrivers.push(`depth_below_principal:${depthUsd}<${principalUsd}`);
    } else if (depthUsd < principalUsd * 2) {
      liquidityScore += 0.45;
      liquidityDrivers.push(`thin_exit_depth:${depthUsd}usd`);
    } else if (depthUsd < principalUsd * 5) {
      liquidityScore += 0.15;
      liquidityDrivers.push(`limited_exit_cushion:${depthUsd}usd`);
    }
  }
  if (ruleBasisRiskLevel === 'high') {
    liquidityScore += 0.30;
    liquidityDrivers.push('high_oracle_rule_basis_risk');
  }
  liquidityScore = roundTo(clamp(liquidityScore, 0, 1), 4);
  const liquidityLevel = scoreToRiskLevel(liquidityScore);

  const liquidityTrapRisk = {
    level: liquidityLevel,
    score: liquidityScore,
    spreadBps: Number.isFinite(spreadBps) ? spreadBps : null,
    depthUsd: Number.isFinite(depthUsd) ? depthUsd : null,
    principalUsd,
    depthToPrincipalRatio,
    drivers: liquidityDrivers,
    rationale: liquidityDrivers.length > 0
      ? `Exit/fill trap risk driven by: ${liquidityDrivers.join('; ')}`
      : 'Observed orderbook spread and depth support staged exit without severe impact.',
  };

  // 3. Red-Team Veto & Sharp Conflict determination
  const vetoReasons = [];
  if (redTeamInput.invalidationShock === true || redTeamInput.forceVeto === true) {
    vetoReasons.push(
      redTeamInput.vetoReason
        ? `red_team_shock_veto:${String(redTeamInput.vetoReason).trim()}`
        : 'red_team_invalidation_shock_veto',
    );
  }
  if (['high', 'critical'].includes(adverseLevel)) {
    vetoReasons.push(`adverse_selection_${adverseLevel}`);
  }
  if (['high', 'critical'].includes(liquidityLevel)) {
    vetoReasons.push(`liquidity_trap_${liquidityLevel}`);
  }
  if (ruleBasisRiskLevel === 'high') {
    vetoReasons.push('oracle_rule_basis_high_risk');
  }
  if (signalSummary.polymarketOddsDisagrees) {
    vetoReasons.push('polymarket_odds_opposes_social_signal');
  }
  if (signalSummary.oddsDivergenceBps >= sharpConflictBps && signalSummary.platformCount < 2) {
    vetoReasons.push(`uncorroborated_sharp_odds_conflict:${signalSummary.oddsDivergenceBps}bps`);
  }

  const vetoTriggered = vetoReasons.length > 0;
  const sharpConflictWithMarketOdds = (
    signalSummary.oddsDivergenceBps >= sharpConflictBps
    || signalSummary.polymarketOddsDisagrees
  );

  // 4. Mandatory Devil's Advocate Counter-Thesis
  const callerCounterThesis = typeof redTeamInput.counterThesis === 'string'
    ? redTeamInput.counterThesis.trim()
    : '';
  const autoCounterParts = [
    `Market anchor (${(signalSummary.marketAnchorProb * 100).toFixed(1)}%) reflects real-money Polymarket positioning and may already price informed private information absent from public social chatter.`,
  ];
  if (adverseDrivers.length > 0) {
    autoCounterParts.push(`Adverse selection exposure (${adverseLevel}): ${adverseDrivers.join(', ')}.`);
  }
  if (liquidityDrivers.length > 0) {
    autoCounterParts.push(`Liquidity/exit constraint (${liquidityLevel}): ${liquidityDrivers.join(', ')}.`);
  }
  if (ruleBasisRiskLevel === 'high' || ruleBasisRiskLevel === 'unknown') {
    autoCounterParts.push(`Resolution wording / UMA oracle basis risk is ${ruleBasisRiskLevel}; headline truth can diverge from contract settlement criteria.`);
  }
  const counterThesis = callerCounterThesis
    ? `${callerCounterThesis} | Structural red-team check: ${autoCounterParts.join(' ')}`
    : autoCounterParts.join(' ');

  // 5. Mandatory Early Falsification Signals
  const callerSignals = Array.isArray(redTeamInput.earlyFalsificationSignals)
    ? redTeamInput.earlyFalsificationSignals
    : [];
  const normalizedCallerSignals = callerSignals
    .map((sig) => {
      if (typeof sig === 'string' && sig.trim()) {
        return {
          indicator: sig.trim(),
          triggerCondition: 'Explicit red-team invalidation criterion observed prior to resolution',
          observableSource: 'multi_source_pit_monitor',
          checkBeforeResolution: true,
        };
      }
      if (sig && typeof sig === 'object' && typeof sig.indicator === 'string' && sig.indicator.trim()) {
        return {
          indicator: sig.indicator.trim(),
          triggerCondition: String(sig.triggerCondition ?? 'Threshold breached before resolution').trim(),
          observableSource: String(sig.observableSource ?? 'multi_source_pit_monitor').trim(),
          checkBeforeResolution: true,
        };
      }
      return null;
    })
    .filter(Boolean);

  const structuralFalsificationSignals = [
    {
      indicator: 'polymarket_informed_repricing_against_thesis',
      triggerCondition: `Polymarket midpoint moves >= 300 bps against social posterior (${(signalSummary.posteriorProb * 100).toFixed(1)}%) on elevated volume`,
      observableSource: 'polymarket_clob',
      checkBeforeResolution: true,
    },
    {
      indicator: 'primary_source_retraction_or_official_denial',
      triggerCondition: 'Primary official filing/statement contradicts cited Reddit/X/YouTube narrative prior to market close',
      observableSource: 'official_primary_sources',
      checkBeforeResolution: true,
    },
    {
      indicator: 'orderbook_spread_widening_or_lp_withdrawal',
      triggerCondition: 'Top-of-book spread widens >= 250 bps or exit depth falls below 2x reference principal',
      observableSource: 'polymarket_l2_book',
      checkBeforeResolution: true,
    },
  ];

  const dedupSignals = [];
  const seenIndicators = new Set();
  for (const sig of [...normalizedCallerSignals, ...structuralFalsificationSignals]) {
    const key = sig.indicator.toLowerCase();
    if (!seenIndicators.has(key)) {
      seenIndicators.add(key);
      dedupSignals.push(sig);
    }
  }

  return {
    counterThesis,
    earlyFalsificationSignals: dedupSignals,
    adverseSelectionRisk,
    liquidityTrapRisk,
    sourceConflictScore: signalSummary.sourceConflictScore,
    oddsDivergenceBps: signalSummary.oddsDivergenceBps,
    sharpConflictWithMarketOdds,
    vetoTriggered,
    vetoReasons,
  };
}

/**
 * Computes Polymarket V2 fee in basis points: f * p * (1 - p) * 10000.
 */
export function computePolymarketV2FeeBps(prob, feeRate = DEFAULT_POLYMARKET_V2_TAKER_FEE_RATE) {
  const p = clamp(Number(prob), 0, 1);
  const f = Math.max(0, Number(feeRate));
  return roundTo(f * p * (1 - p) * 10_000, 2);
}

/**
 * Builds a MondayV3 `Opportunity` + `ForecastAssessmentSpec` payload with strict
 * `executable: false`, `paradigm: 'prediction_parity'`, and `horizonKind: 'multi_day' | 'until_resolution'`.
 */
export function buildMondayV3Opportunity({
  market,
  pitContext,
  evidenceDigest,
  citations,
  signalSummary,
  riskCritique,
  options = {},
} = {}) {
  // Fail-closed execution airgap check on every possible override slot.
  assertNonExecutableFlag(options.executable, 'options.executable');
  assertNonExecutableFlag(options.opportunityOverrides?.executable, 'options.opportunityOverrides.executable');
  assertNonExecutableFlag(market?.executable, 'market.executable');

  const paradigm = options.paradigm ?? 'prediction_parity';
  if (paradigm !== 'prediction_parity') {
    throw new Error(`PIT social intelligence Opportunity paradigm must be "prediction_parity", got ${JSON.stringify(paradigm)}`);
  }

  const opportunityFamily = options.opportunityFamily ?? 'market_making';
  if (!ALLOWED_OPPORTUNITY_FAMILIES.includes(opportunityFamily)) {
    throw new Error(
      `opportunityFamily must be one of ${ALLOWED_OPPORTUNITY_FAMILIES.join(', ')}, got ${JSON.stringify(opportunityFamily)}`,
    );
  }

  const defaultHorizonKind = pitContext.hoursToEnd > 7 * 24 ? 'multi_day' : 'until_resolution';
  const horizonKind = options.horizonKind ?? defaultHorizonKind;
  if (!ALLOWED_HORIZON_KINDS.includes(horizonKind)) {
    throw new Error(
      `PIT social intelligence horizonKind must be one of ${ALLOWED_HORIZON_KINDS.join(', ')}, got ${JSON.stringify(horizonKind)}`,
    );
  }

  const domainArchetype = options.domainArchetype ?? 'catalyst_actor';
  if (!ALLOWED_DOMAIN_ARCHETYPES.includes(domainArchetype)) {
    throw new Error(
      `ForecastAssessmentSpec domainArchetype must be one of ${ALLOWED_DOMAIN_ARCHETYPES.join(', ')}, got ${JSON.stringify(domainArchetype)}`,
    );
  }

  const principalUsd = Number(options.principalUsd ?? 100);
  if (!Number.isFinite(principalUsd) || principalUsd <= 0) {
    throw new Error(`principalUsd must be a positive finite number, got ${options.principalUsd}`);
  }

  const estimatedEdgeBps = roundTo(signalSummary.posteriorShiftBps, 2);

  // Cost accounting: fail closed to 'partial' unless all cost components were explicitly verified.
  const costInput = options.costBreakdown ?? {};
  const isTakerFamily = opportunityFamily === 'prediction_arb';
  const venueFeeBps = costInput.venueFeeBps !== undefined
    ? Number(costInput.venueFeeBps)
    : (isTakerFamily ? computePolymarketV2FeeBps(signalSummary.marketAnchorProb) : 0);
  const networkFeeBps = costInput.networkFeeBps !== undefined ? Number(costInput.networkFeeBps) : 2;
  const slippageBps = costInput.slippageBps !== undefined
    ? Number(costInput.slippageBps)
    : (Number.isFinite(riskCritique.liquidityTrapRisk.spreadBps)
      ? roundTo(riskCritique.liquidityTrapRisk.spreadBps * 0.5, 2)
      : 50);
  const financingBps = costInput.financingBps !== undefined ? Number(costInput.financingBps) : 0;
  const rebalanceAmortizedBps = costInput.rebalanceAmortizedBps !== undefined ? Number(costInput.rebalanceAmortizedBps) : 0;
  const totalCostBps = roundTo(venueFeeBps + networkFeeBps + slippageBps + financingBps + rebalanceAmortizedBps, 2);

  const explicitComplete = costInput.coverage === 'complete'
    && costInput.venueFeeBps !== undefined
    && costInput.slippageBps !== undefined
    && Number.isFinite(riskCritique.liquidityTrapRisk.spreadBps)
    && Number.isFinite(riskCritique.liquidityTrapRisk.depthUsd);
  const costCoverage = explicitComplete ? 'complete' : (costInput.coverage === 'unknown' ? 'unknown' : 'partial');

  const costBreakdown = {
    venueFeeBps: roundTo(venueFeeBps, 2),
    networkFeeBps: roundTo(networkFeeBps, 2),
    slippageBps: roundTo(slippageBps, 2),
    financingBps: roundTo(financingBps, 2),
    rebalanceAmortizedBps: roundTo(rebalanceAmortizedBps, 2),
    totalCostBps,
    coverage: costCoverage,
    ...(costCoverage !== 'complete'
      ? { unverifiedNotes: 'Forward-only social intel snapshot without full live L2 execution & queue-fill calibration; costCoverage marked partial.' }
      : {}),
  };

  const netEdgeBps = roundTo(estimatedEdgeBps - totalCostBps, 2);

  const ruleBasisRiskLevel = String(options.ruleBasisRiskLevel ?? market?.ruleBasisRiskLevel ?? 'unknown').toLowerCase();
  let windowRegime = options.windowRegime;
  if (!windowRegime) {
    if (riskCritique.vetoTriggered) windowRegime = 'frozen';
    else if (pitContext.hoursToEnd <= 24 || riskCritique.sharpConflictWithMarketOdds) windowRegime = 'live_latency_exposed';
    else windowRegime = 'quiescent_safe';
  }
  if (!ALLOWED_WINDOW_REGIMES.includes(windowRegime)) {
    throw new Error(`Invalid windowRegime ${JSON.stringify(windowRegime)}`);
  }

  let recommendedExecutionTier = 'no_trade';
  if (riskCritique.vetoTriggered || windowRegime !== 'quiescent_safe') {
    recommendedExecutionTier = 'blocked_by_gate';
  } else if (costCoverage !== 'complete') {
    recommendedExecutionTier = 'no_trade';
  } else if (netEdgeBps > 0) {
    if (isTakerFamily) {
      recommendedExecutionTier = netEdgeBps >= 180 ? 'taker_shock_snipe' : 'blocked_by_gate';
    } else {
      recommendedExecutionTier = 'maker_zero_fee_bid';
    }
  }

  let riskState = 'partial_cost_unverified';
  let rejectionReason = 'none';
  if (ruleBasisRiskLevel === 'high') {
    riskState = 'rule_basis_exposed';
    rejectionReason = 'rule_basis_mismatch';
  } else if (riskCritique.vetoTriggered) {
    riskState = 'rejected';
    rejectionReason = ['high', 'critical'].includes(riskCritique.liquidityTrapRisk.level)
      ? 'thin_liquidity'
      : (estimatedEdgeBps <= 0 ? 'no_gross_edge' : 'stale_quote');
  } else if (costCoverage !== 'complete') {
    riskState = 'partial_cost_unverified';
    rejectionReason = 'none';
  } else if (estimatedEdgeBps <= 0) {
    riskState = 'rejected';
    rejectionReason = 'no_gross_edge';
  } else if (netEdgeBps <= 0 || (isTakerFamily && netEdgeBps < 180)) {
    riskState = 'rejected';
    rejectionReason = 'cost_exceeds_edge';
  } else if (windowRegime !== 'quiescent_safe') {
    riskState = 'rejected';
    rejectionReason = 'stale_quote';
  } else {
    riskState = 'bounded';
    rejectionReason = 'none';
  }

  // Compact JSON strings for MondayV3 v3.12.0 ForecastAssessmentSpec optional fields.
  const compactCitations = citations.map((c) => ({
    sourceId: c.sourceId,
    platform: c.platform,
    url: c.url,
    publishedAtUtc: c.publishedAtUtc,
    observedAtUtc: c.observedAtUtc,
    knownAt: pitContext.knownAt,
    engagementMetric: c.engagementMetric,
    excerptDigest: c.excerptDigest,
    evidenceDigest,
  }));
  const sourceCitationsJson = canonicalJson(compactCitations);
  const riskCritiqueJson = canonicalJson(riskCritique);

  const modelId = String(options.modelId ?? PIT_SOCIAL_INTEL_MODEL_ID).slice(0, 160);
  const modelArtifactDigest = sha256Hex({
    modelId,
    schemaVersion: PIT_SOCIAL_INTEL_SCHEMA_VERSION,
    evidenceDigest,
  });

  const causalSummaryRaw = [
    `[PIT Forward-Only | ${citations.length} cited sources across ${signalSummary.platformCount} platforms | digest=${evidenceDigest.slice(0, 12)}]`,
    `Anchor=${(signalSummary.marketAnchorProb * 100).toFixed(1)}% -> Posterior=${(signalSummary.posteriorProb * 100).toFixed(1)}% (${signalSummary.posteriorShiftBps >= 0 ? '+' : ''}${signalSummary.posteriorShiftBps}bps).`,
    `Red-Team veto=${riskCritique.vetoTriggered} (${riskCritique.vetoReasons.join(', ') || 'none'}).`,
    `Counter-thesis: ${riskCritique.counterThesis}`,
  ].join(' ');
  const causalSummary = causalSummaryRaw.slice(0, 1000);

  const forecastAssessment = {
    domainArchetype,
    modelId,
    modelArtifactDigest,
    marketAnchorProb: signalSummary.marketAnchorProb,
    posteriorProb: signalSummary.posteriorProb,
    uncertaintyProb: signalSummary.uncertaintyProb,
    posteriorShiftBps: signalSummary.posteriorShiftBps,
    windowRegime,
    invalidationShockVeto: Boolean(riskCritique.vetoTriggered),
    recommendedExecutionTier,
    cancelBeforeLiveResume: true,
    causalSummary,
    assessedAt: pitContext.knownAt,
    // MondayV3 v3.12.0 backward-compatible extensions
    pitForwardOnly: true,
    sourceCitationsJson,
    riskCritiqueJson,
  };

  const slug = sanitizeKeySegment(pitContext.marketId, 48);
  const opportunityId = options.opportunityId
    ? String(options.opportunityId).trim()
    : `src:opp:pm-pit:${slug}:${evidenceDigest.slice(0, 12)}`;
  if (!ENTITY_KEY_RE.test(opportunityId)) {
    throw new Error(`Invalid opportunityId "${opportunityId}" (must match MondayV3 EntityKey)`);
  }

  const triageNotes = [
    `knownAt=${pitContext.knownAt}`,
    `evidenceDigest=${evidenceDigest}`,
    `platforms=${signalSummary.distinctPlatforms.join(',')}`,
    `vetoTriggered=${riskCritique.vetoTriggered}`,
    `adverseSelection=${riskCritique.adverseSelectionRisk.level}`,
    `liquidityTrap=${riskCritique.liquidityTrapRisk.level}`,
    `counterThesis=${riskCritique.counterThesis}`,
  ].join(' | ').slice(0, 4000);

  const opportunity = {
    opportunityId,
    title: `[PM-PIT] ${pitContext.question}`.slice(0, 4000),
    paradigm: 'prediction_parity',
    opportunityFamily,
    horizonKind,
    principal: {
      assetId: 'USDC',
      amount: formatDecimalString(principalUsd, 2),
      decimals: 6,
    },
    estimatedEdgeBps,
    estimatedCostBps: totalCostBps,
    costCoverage,
    forecastAssessment,
    costBreakdown,
    riskState,
    rejectionReason,
    triageNotes,
    atomicRequired: false,
    isBenchmark: false,
    detectedAt: pitContext.captureUtc,
    knownAt: pitContext.knownAt,
    sourceSystem: PIT_SOCIAL_INTEL_SOURCE_SYSTEM,
    evidenceDigest,
  };

  // Hard-lock executable: false as enumerable, non-writable, non-configurable.
  Object.defineProperty(opportunity, 'executable', {
    value: false,
    enumerable: true,
    writable: false,
    configurable: false,
  });

  return { opportunity, forecastAssessment };
}

/**
 * Determines whether a Red-Team veto or sharp social-vs-market-odds conflict requires
 * opening a MondayV3 `OperationalReview` ticket.
 */
export function shouldTriggerOperationalReview(
  riskCritique,
  { sharpConflictBps = DEFAULT_SHARP_CONFLICT_BPS } = {},
) {
  if (!riskCritique || typeof riskCritique !== 'object') return false;
  if (riskCritique.vetoTriggered === true) return true;
  if (riskCritique.sharpConflictWithMarketOdds === true) return true;
  if (Number.isFinite(riskCritique.oddsDivergenceBps) && riskCritique.oddsDivergenceBps >= sharpConflictBps) {
    return true;
  }
  return false;
}

/**
 * Emits a payload strictly matching MondayV3 `OpenOperationalReview` (`OPEN_REVIEW_INTERFACE_PARAMS`,
 * `additionalProperties: false`: `{ reviewId, target: { type, id }, reason, recommendations }`)
 * whenever `vetoTriggered === true` or sources conflict sharply with market odds.
 */
export function buildOperationalReviewPayload({
  opportunity,
  riskCritique,
  evidenceDigest,
  knownAt,
  citations = [],
  sharpConflictBps = DEFAULT_SHARP_CONFLICT_BPS,
  force = false,
  reviewIdPrefix,
} = {}) {
  if (!force && !shouldTriggerOperationalReview(riskCritique, { sharpConflictBps })) {
    return null;
  }
  if (!opportunity?.opportunityId || !ENTITY_KEY_RE.test(opportunity.opportunityId)) {
    throw new Error('opportunity.opportunityId is required to build an OpenOperationalReview payload');
  }
  const digestHex = String(evidenceDigest ?? opportunity.evidenceDigest ?? '');
  if (!SHA256_HEX_RE.test(digestHex)) {
    throw new Error('Valid 64-hex evidenceDigest is required for OpenOperationalReview payload');
  }

  const triggerKind = riskCritique?.vetoTriggered ? 'pm-pit-toxic' : 'pm-pit-conflict';
  const prefix = reviewIdPrefix ?? `gov:review:${triggerKind}:`;
  if (SOURCE_MIRROR_KEY_RE.test(prefix)) {
    throw new Error(`OperationalReview reviewId must reside in governance namespace (never src:/sync:/ledger:/rollup:/mirror:), got ${prefix}`);
  }
  const oppTail = sanitizeKeySegment(opportunity.opportunityId.replace(/^src:opp:/, ''), 64);
  const rawReviewId = `${prefix}${oppTail}:${digestHex.slice(0, 12)}`;
  const reviewId = rawReviewId.length <= 200 ? rawReviewId : `${prefix}${digestHex.slice(0, 24)}`;

  const citedUrls = citations.slice(0, 5).map((c) => `${c.sourceId}=${c.url}`).join('; ');
  const vetoSummary = Array.isArray(riskCritique?.vetoReasons) && riskCritique.vetoReasons.length > 0
    ? riskCritique.vetoReasons.join(', ')
    : `sharp_odds_conflict_${riskCritique?.oddsDivergenceBps ?? 0}bps`;

  const reason = [
    `Forward-only PIT social intelligence triggered review on ${opportunity.opportunityId}.`,
    `knownAt=${knownAt ?? opportunity.knownAt}`,
    `evidenceDigest=${digestHex}`,
    `vetoTriggered=${Boolean(riskCritique?.vetoTriggered)}`,
    `triggers=[${vetoSummary}]`,
    `oddsDivergenceBps=${riskCritique?.oddsDivergenceBps ?? 'unknown'}`,
    `adverseSelection=${riskCritique?.adverseSelectionRisk?.level ?? 'unknown'}`,
    `liquidityTrap=${riskCritique?.liquidityTrapRisk?.level ?? 'unknown'}`,
    `counterThesis=${riskCritique?.counterThesis ?? 'missing'}`,
    citedUrls ? `citations=[${citedUrls}]` : '',
  ].filter(Boolean).join(' | ').slice(0, 4000);

  const falsificationSummary = Array.isArray(riskCritique?.earlyFalsificationSignals)
    ? riskCritique.earlyFalsificationSignals
      .slice(0, 4)
      .map((s) => `${s.indicator} (${s.triggerCondition})`)
      .join('; ')
    : 'Verify primary official sources and L2 depth.';

  const recommendations = [
    'Keep executable=false (ADR-0005 / §7.3 airgap).',
    'Do NOT backfill historical research datasets with social intelligence.',
    'Audit orderbook depth, UMA resolution wording, and informed-flow repricing before shadow triage.',
    `Early falsification indicators to monitor: ${falsificationSummary}`,
  ].join(' ').slice(0, 4000);

  return {
    reviewId,
    target: {
      type: 'Opportunity',
      id: opportunity.opportunityId,
    },
    reason,
    recommendations,
  };
}

/**
 * Fail-closed guard preventing snapshot persistence inside any git repository worktree.
 */
export function assertOutsideGitRepo(targetDir) {
  if (typeof targetDir !== 'string' || !targetDir.trim()) {
    throw new PersistenceBoundaryError('INVALID_OUTPUT_DIR', 'outputDir must be a non-empty directory path');
  }
  let cursor = resolve(targetDir);
  while (true) {
    const gitMarker = join(cursor, '.git');
    if (existsSync(gitMarker)) {
      throw new PersistenceBoundaryError(
        'GIT_REPO_PERSISTENCE_FORBIDDEN',
        `Refusing to persist PIT social snapshot inside git repository (${cursor}); supply an external directory such as /tmp/...`,
        { targetDir: resolve(targetDir), gitRoot: cursor },
      );
    }
    const parent = dirname(cursor);
    if (parent === cursor) break;
    cursor = parent;
  }
  return resolve(targetDir);
}

/**
 * Persists immutable content-addressed snapshot metadata cleanly outside git repositories.
 */
export function persistPitSnapshot(bundle, outputDir) {
  assertNoSecrets(bundle, 'snapshotBundle');
  const safeDir = assertOutsideGitRepo(outputDir);
  mkdirSync(safeDir, { recursive: true });
  const digest = bundle?.evidenceDigest;
  if (!SHA256_HEX_RE.test(String(digest ?? ''))) {
    throw new PersistenceBoundaryError('INVALID_DIGEST', 'Snapshot bundle requires a valid 64-hex evidenceDigest');
  }
  const slug = sanitizeKeySegment(bundle?.market?.marketId ?? 'market', 40);
  const filePath = join(safeDir, `${digest.slice(0, 16)}-${slug}.pit-snapshot.json`);
  const { persistence: _ignoredPersistence, ...immutableRecord } = bundle;
  const serialized = `${JSON.stringify(immutableRecord, null, 2)}\n`;

  if (existsSync(filePath)) {
    const st = statSync(filePath);
    if (!st.isFile()) {
      throw new PersistenceBoundaryError('TARGET_NOT_FILE', `Target snapshot path exists and is not a file: ${filePath}`);
    }
    const existing = JSON.parse(readFileSync(filePath, 'utf8'));
    if (existing.evidenceDigest !== digest) {
      throw new PersistenceBoundaryError(
        'IMMUTABILITY_CONFLICT',
        `Existing snapshot at ${filePath} has conflicting digest ${existing.evidenceDigest} != ${digest}`,
      );
    }
    return { persisted: true, idempotentReuse: true, path: filePath, evidenceDigest: digest };
  }

  const tmpPath = `${filePath}.${process.pid}.${Date.now()}.tmp`;
  writeFileSync(tmpPath, serialized, { encoding: 'utf8', mode: 0o600 });
  renameSync(tmpPath, filePath);
  return { persisted: true, idempotentReuse: false, path: filePath, evidenceDigest: digest };
}

/**
 * End-to-end forward-only PIT social intelligence collector/normalizer for active Polymarket markets.
 */
export function buildPitSocialIntelBundle({
  market,
  rawEvidence,
  quantitativeClaims = [],
  captureUtc,
  asOfUtc,
  nowUtc,
  mode = 'forward_only',
  maxSkewSeconds = DEFAULT_MAX_SKEW_SECONDS,
  maxObservationLagSeconds = DEFAULT_MAX_OBSERVATION_LAG_SECONDS,
  sharpConflictBps = DEFAULT_SHARP_CONFLICT_BPS,
  marketMicrostructure = {},
  redTeamInput = {},
  opportunityOptions = {},
  outputDir = null,
  executable,
} = {}) {
  // 1. Execution airgap check (fail-closed immediately).
  assertNonExecutableFlag(executable, 'executable');
  assertNonExecutableFlag(opportunityOptions?.executable, 'opportunityOptions.executable');
  assertNonExecutableFlag(opportunityOptions?.opportunityOverrides?.executable, 'opportunityOptions.opportunityOverrides.executable');
  assertNonExecutableFlag(market?.executable, 'market.executable');

  // 2. Hard PIT anti-lookahead guard (fail-closed on resolved/closed/expired or backfill).
  const pitContext = assertPitForwardOnlyGuard({
    market,
    captureUtc,
    asOfUtc,
    nowUtc,
    mode,
    maxSkewSeconds,
  });

  // 3. Secret hygiene check on all raw inputs.
  assertNoSecrets(market, 'market');
  assertNoSecrets(rawEvidence, 'rawEvidence');
  assertNoSecrets(quantitativeClaims, 'quantitativeClaims');
  assertNoSecrets(redTeamInput, 'redTeamInput');

  // 4. Normalize `last30days` JSON or explicit source items & validate inline attribution.
  const rawItems = normalizeLast30DaysPayload(rawEvidence, { captureUtc: pitContext.captureUtc });
  if (!Array.isArray(rawItems) || rawItems.length === 0) {
    throw new SourceAttributionError(
      'EMPTY_EVIDENCE_SET',
      'At least one attributed evidence item is required to build a PIT social intelligence bundle',
    );
  }

  const validatedItems = rawItems.map((item) => validateSourceAttribution(item, {
    captureUtc: pitContext.captureUtc,
    maxSkewSeconds,
    maxObservationLagSeconds,
  }));

  // Deterministic ordering by (platform, sourceId, publishedAtUtc, excerptDigest) for canonical digest.
  validatedItems.sort((a, b) => (
    cmpCodepoint(a.platform, b.platform)
    || cmpCodepoint(a.sourceId, b.sourceId)
    || cmpCodepoint(a.publishedAtUtc, b.publishedAtUtc)
    || cmpCodepoint(a.excerptDigest, b.excerptDigest)
  ));

  // 5. Immutable content-addressed snapshot digest (stamps knownAt = captureUtc).
  const canonicalSnapshotCore = {
    schemaVersion: PIT_SOCIAL_INTEL_SCHEMA_VERSION,
    knownAt: pitContext.knownAt,
    market: {
      marketId: pitContext.marketId,
      conditionId: pitContext.conditionId,
      question: pitContext.question,
      status: pitContext.status,
      endDateUtc: pitContext.endDateUtc,
      resolvedAtUtc: null,
    },
    evidenceItems: validatedItems,
  };
  const evidenceDigest = sha256Hex(canonicalSnapshotCore);

  // Stamp immutable knownAt + evidenceDigest onto every inline citation.
  const citations = validatedItems.map((item) => ({
    ...item,
    knownAt: pitContext.knownAt,
    evidenceDigest,
  }));
  const citationsById = new Map(citations.map((c) => [c.sourceId, c]));

  // Validate inline claims (both top-level quantitativeClaims and per-item embedded claims).
  const embeddedClaims = rawItems.flatMap((it) => (
    Array.isArray(it?.claims)
      ? it.claims.map((cl) => ({ ...cl, sourceId: cl?.sourceId ?? it.sourceId }))
      : []
  ));
  const stampedClaims = validateAndStampQuantitativeClaims(
    [...embeddedClaims, ...quantitativeClaims],
    citationsById,
    { knownAt: pitContext.knownAt, evidenceDigest },
  );

  // 6. Aggregate signals using damped logit-offset shrinkage anchored to market odds.
  const marketAnchorProb = market.marketAnchorProb ?? market.currentYesProb ?? marketMicrostructure.marketAnchorProb;
  const signalSummary = aggregateSignals(citations, {
    marketAnchorProb,
    captureMs: pitContext.captureMs,
    posteriorProbOverride: opportunityOptions.posteriorProb,
  });

  // 7. Build mandatory Red-Team / Devil's Advocate Risk Critique.
  const riskCritique = buildRiskCritique({
    market,
    pitContext,
    signalSummary,
    marketMicrostructure: {
      ...marketMicrostructure,
      principalUsd: opportunityOptions.principalUsd ?? marketMicrostructure.principalUsd ?? 100,
    },
    redTeamInput,
    sharpConflictBps,
  });

  // 8. Build MondayV3 Opportunity + ForecastAssessmentSpec (`executable: false` hard-enforced).
  const { opportunity, forecastAssessment } = buildMondayV3Opportunity({
    market,
    pitContext,
    evidenceDigest,
    citations,
    signalSummary,
    riskCritique,
    options: opportunityOptions,
  });

  // 9. Build OpenOperationalReview payload if vetoTriggered or sharp conflict with market odds.
  const operationalReview = buildOperationalReviewPayload({
    opportunity,
    riskCritique,
    evidenceDigest,
    knownAt: pitContext.knownAt,
    citations,
    sharpConflictBps,
  });

  const bundle = {
    schemaVersion: PIT_SOCIAL_INTEL_SCHEMA_VERSION,
    pitForwardOnly: true,
    executable: false,
    captureUtc: pitContext.captureUtc,
    knownAt: pitContext.knownAt,
    evidenceDigest,
    market: canonicalSnapshotCore.market,
    citations,
    quantitativeClaims: stampedClaims,
    signalSummary,
    riskCritique,
    forecastAssessment,
    opportunity,
    operationalReview,
    persistence: { persisted: false, path: null },
  };

  Object.defineProperty(bundle, 'executable', {
    value: false,
    enumerable: true,
    writable: false,
    configurable: false,
  });

  // 10. Optional immutable external persistence (strictly outside git repos).
  if (outputDir !== undefined && outputDir !== null && String(outputDir).trim() !== '') {
    bundle.persistence = persistPitSnapshot(bundle, outputDir);
  }

  return bundle;
}

/**
 * Read-only loader and schema validator for `awesome_tools_radar.json`
 * (consumed by `MarketIntelligenceAgent` for ecosystem discovery).
 */
export function loadAwesomeToolsRadar(radarPath = DEFAULT_AWESOME_TOOLS_RADAR_PATH, { category, signalPriority } = {}) {
  const raw = readFileSync(radarPath, 'utf8');
  const parsed = JSON.parse(raw);

  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('awesome_tools_radar.json must be a JSON object');
  }
  assertNonExecutableFlag(parsed.executable, 'radar.executable');
  if (parsed.executable !== false || parsed.readOnlyForAgents !== true) {
    throw new Error('awesome_tools_radar.json must explicitly declare executable: false and readOnlyForAgents: true');
  }
  if (!Array.isArray(parsed.tools) || parsed.tools.length === 0) {
    throw new Error('awesome_tools_radar.json must contain a non-empty tools array');
  }

  const requiredFields = ['category', 'name', 'url', 'relevanceToMondayV3', 'airgapBoundaryNote'];
  for (const [idx, tool] of parsed.tools.entries()) {
    for (const fieldName of requiredFields) {
      if (typeof tool?.[fieldName] !== 'string' || !tool[fieldName].trim()) {
        throw new Error(`awesome_tools_radar.json tools[${idx}] missing required non-empty string field "${fieldName}"`);
      }
    }
    normalizeHttpUrl(tool.url, `radar.tools[${idx}].url`);
  }

  let tools = parsed.tools;
  if (category) {
    tools = tools.filter((t) => t.category === category);
  }
  if (signalPriority) {
    tools = tools.filter((t) => t.signalPriority === signalPriority);
  }

  return {
    ...parsed,
    tools,
    digest: sha256Hex(parsed),
  };
}
