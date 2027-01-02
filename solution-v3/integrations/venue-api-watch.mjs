// Batch-1 Multi-Venue External API Change & Announcement Watcher (Polymarket, Binance, Bybit).
// Strictly read-only external discovery -> deterministic MondayV3 `VenueApiSurface` + `VenueApiChangeNotice` records.
// Zero hot-path trading calls, zero WAF/CAPTCHA bypasses, zero fabricated rows:
// upstream HTTP failures honestly report `driftStatus: 'probe_failed'`.
import { createHash } from 'node:crypto';
import { GOVERNANCE_RESERVED_KEY_RE } from '../resources/sources.mjs';
import { sha256Canonical } from './seam-v3.mjs';
import { relateV3DomainRecords } from './relate.mjs';

const DEFAULT_USER_AGENT = 'monday-foundry-venue-api-watch/3.20.3';
const DEFAULT_TIMEOUT_MS = 15_000;
const DEFAULT_LOOKBACK_DAYS = 45;
const ENTITY_KEY_SAFE_RE = /[^A-Za-z0-9._:/-]+/g;

// Protocols/products Monday does NOT consume; notices exclusively about these stay out of MondayV3 Operations domain.
const UNRELATED_PROTOCOL_RE = /\b(?:fix api|quickfix|sbe\s+\d+:\d+|sbe schema|binance alpha|simple earn|vip loan|crypto loan|dual investment|launchpool|launchpad|p2p|copy trading|nft|mining pool|web3 wallet|binance pay|gift card|binance card|margin loan|normal loan|crypto-loan-common|broker program|sub-account broker)\b/i;
const CORE_TRADING_OVERRIDE_RE = /\b(?:usds?-?m|usdⓈ-m|perpetual|futures api|fapi|spot api|clob|polybolt|order book|\/v5\/order|\/v5\/market|\/v5\/position|\/v5\/execution|unified trading|deposits? and withdrawals?|network upgrade|cease support for deposits)\b/i;

export const BATCH1_VENUE_API_SURFACES = Object.freeze([
  // --- Polymarket (4 authoritative surfaces) ---
  {
    venueSlug: 'polymarket',
    venueRef: 'src:market:polymarket',
    venueCode: 'polymarket',
    surfaceKey: 'predictions-changelog',
    title: 'Polymarket Predictions 官方变更日志',
    sourceKind: 'changelog_md',
    impactScope: 'prediction_clob',
    sourceUrl: 'https://docs.polymarket.com/changelog/predictions.md',
    contractVersion: 'protocol-v2-nex-2026-12',
    consumerCrates: ['hft-data-adapter-polymarket', 'hft-execution-adapter-polymarket', 'hft-collector'],
    consumerServices: ['polymarket-market-recorder', 'polymarket-raw-ops', 'hft-live'],
    parser: 'polymarket_changelog',
  },
  {
    venueSlug: 'polymarket',
    venueRef: 'src:market:polymarket',
    venueCode: 'polymarket',
    surfaceKey: 'data-api-v2-openapi',
    title: 'Polymarket Data API v2 OpenAPI 规范',
    sourceKind: 'openapi_json',
    impactScope: 'prediction_clob',
    sourceUrl: 'https://data-api.polymarket.com/v2/openapi.json',
    contractVersion: 'data-api-v2',
    consumerCrates: ['hft-execution-adapter-polymarket', 'hft-collector'],
    consumerServices: ['polymarket-raw-ops'],
    parser: 'openapi_spec',
  },
  {
    venueSlug: 'polymarket',
    venueRef: 'src:market:polymarket',
    venueCode: 'polymarket',
    surfaceKey: 'polybolt-ws-asyncapi',
    title: 'Polymarket PolyBolt WS AsyncAPI 规范',
    sourceKind: 'asyncapi_json',
    impactScope: 'prediction_clob',
    sourceUrl: 'https://ws-live-v2.polymarket.com/asyncapi.json',
    contractVersion: 'polybolt-ws-2.0.0',
    consumerCrates: ['hft-collector'],
    consumerServices: ['polymarket-market-recorder'],
    parser: 'asyncapi_spec',
  },
  {
    venueSlug: 'polymarket',
    venueRef: 'src:market:polymarket',
    venueCode: 'polymarket',
    surfaceKey: 'rs-clob-client-v2-releases',
    title: 'Polymarket Rust SDK (rs-clob-client-v2) Release',
    sourceKind: 'github_releases',
    impactScope: 'prediction_clob',
    sourceUrl: 'https://api.github.com/repos/Polymarket/rs-clob-client-v2/releases?per_page=10',
    contractVersion: '0.10.0',
    consumerCrates: ['hft-data-adapter-polymarket', 'hft-execution-adapter-polymarket'],
    consumerServices: ['hft-live'],
    parser: 'github_releases',
  },

  // --- Binance (4 authoritative surfaces) ---
  {
    venueSlug: 'binance',
    venueRef: 'src:market:binance',
    venueCode: 'binance',
    surfaceKey: 'announcements-api-updates',
    title: 'Binance 官方公告：API Updates (catalogId=51)',
    sourceKind: 'announcement_api',
    impactScope: 'all_venue',
    sourceUrl: 'https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&catalogId=51&pageNo=1&pageSize=20',
    contractVersion: 'binance-spot-v3-usdm-fapi-v1',
    consumerCrates: ['hft-data-adapter-binance', 'hft-execution-adapter-binance', 'hft-collector'],
    consumerServices: ['binance-usdm-reference-collector', 'binance-usdm-account-archiver', 'binance-fee-snapshot', 'hft-live'],
    parser: 'binance_bapi_api_updates',
  },
  {
    venueSlug: 'binance',
    venueRef: 'src:market:binance',
    venueCode: 'binance',
    surfaceKey: 'announcements-delisting',
    title: 'Binance 官方公告：现货与合约下架 (catalogId=161)',
    sourceKind: 'announcement_api',
    impactScope: 'all_venue',
    sourceUrl: 'https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&catalogId=161&pageNo=1&pageSize=20',
    contractVersion: 'binance-spot-v3-usdm-fapi-v1',
    consumerCrates: ['hft-data-adapter-binance', 'hft-execution-adapter-binance', 'hft-collector'],
    consumerServices: ['binance-usdm-reference-collector', 'hft-live'],
    parser: 'binance_bapi_delisting',
  },
  {
    venueSlug: 'binance',
    venueRef: 'src:market:binance',
    venueCode: 'binance',
    surfaceKey: 'announcements-maintenance',
    title: 'Binance 官方公告：系统维护与充提升级 (catalogId=157)',
    sourceKind: 'announcement_api',
    impactScope: 'funding_transfer',
    sourceUrl: 'https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&catalogId=157&pageNo=1&pageSize=20',
    contractVersion: 'binance-spot-v3-usdm-fapi-v1',
    consumerCrates: ['hft-data-adapter-binance', 'hft-execution-adapter-binance'],
    consumerServices: ['binance-usdm-account-archiver', 'hft-live'],
    parser: 'binance_bapi_maintenance',
  },
  {
    venueSlug: 'binance',
    venueRef: 'src:market:binance',
    venueCode: 'binance',
    surfaceKey: 'spot-api-changelog',
    title: 'Binance Spot REST/WS 官方 GitHub Changelog',
    sourceKind: 'github_changelog',
    impactScope: 'spot',
    sourceUrl: 'https://raw.githubusercontent.com/binance/binance-spot-api-docs/master/CHANGELOG.md',
    contractVersion: 'binance-spot-ws-api-v3',
    consumerCrates: ['hft-data-adapter-binance', 'hft-execution-adapter-binance'],
    consumerServices: ['hft-live'],
    parser: 'binance_spot_changelog',
  },

  // --- Bybit (3 authoritative surfaces) ---
  {
    venueSlug: 'bybit',
    venueRef: 'src:market:bybit',
    venueCode: 'bybit',
    surfaceKey: 'v5-api-changelog',
    title: 'Bybit V5 REST/WebSocket 官方 GitHub Changelog',
    sourceKind: 'github_changelog',
    impactScope: 'all_venue',
    sourceUrl: 'https://raw.githubusercontent.com/bybit-exchange/docs/master/docs/changelog/v5.mdx',
    contractVersion: 'bybit-v5',
    consumerCrates: ['hft-data-adapter-bybit', 'hft-execution-adapter-bybit', 'hft-collector'],
    consumerServices: ['bybit-options-archiver', 'hft-live'],
    parser: 'bybit_v5_changelog',
  },
  {
    venueSlug: 'bybit',
    venueRef: 'src:market:bybit',
    venueCode: 'bybit',
    surfaceKey: 'v5-announcements-maintenance',
    title: 'Bybit V5 官方公告：维护与网络升级 (maintenance_updates)',
    sourceKind: 'announcement_api',
    impactScope: 'all_venue',
    sourceUrl: 'https://api.bybit.com/v5/announcements/index?locale=en-US&type=maintenance_updates&limit=20',
    contractVersion: 'bybit-v5',
    consumerCrates: ['hft-data-adapter-bybit', 'hft-execution-adapter-bybit'],
    consumerServices: ['hft-live'],
    parser: 'bybit_announcements_maintenance',
  },
  {
    venueSlug: 'bybit',
    venueRef: 'src:market:bybit',
    venueCode: 'bybit',
    surfaceKey: 'v5-announcements-delistings',
    title: 'Bybit V5 官方公告：合约与现货下架 (delistings)',
    sourceKind: 'announcement_api',
    impactScope: 'all_venue',
    sourceUrl: 'https://api.bybit.com/v5/announcements/index?locale=en-US&type=delistings&limit=20',
    contractVersion: 'bybit-v5',
    consumerCrates: ['hft-data-adapter-bybit', 'hft-execution-adapter-bybit', 'hft-collector'],
    consumerServices: ['bybit-options-archiver', 'hft-live'],
    parser: 'bybit_announcements_delistings',
  },
]);

function inferImpactScopeFromText(text, fallback = 'all_venue') {
  const lower = String(text ?? '').toLowerCase();
  if (/polymarket|clob|polybolt|ctf|conditional token|exchangev3/.test(lower)) return 'prediction_clob';
  const mentionsTransfer = /deposits? and withdrawals?|wallet maintenance|network upgrade|hard fork|cease support for deposits|suspend deposits|suspend withdrawals/.test(lower);
  const mentionsPerp = /futures|perpetual|usd[sⓈ]-?m|coin-m|fapi|dapi|linear|inverse|derivative|funding rate/.test(lower);
  const mentionsSpot = /\bspot\b|\/api\/v3\/|public\/spot/.test(lower);
  const mentionsGlobal = /unified trading|matching engine|system upgrade|rate limit|api key|authentication|gateway/.test(lower);
  if (mentionsTransfer && !mentionsGlobal && !mentionsPerp && !mentionsSpot) return 'funding_transfer';
  if (mentionsPerp && !mentionsSpot && !mentionsGlobal) return 'perp_futures';
  if (mentionsSpot && !mentionsPerp && !mentionsGlobal) return 'spot';
  return fallback;
}

export function isUnrelatedProtocolNotice(text) {
  const str = String(text ?? '');
  if (!UNRELATED_PROTOCOL_RE.test(str)) return false;
  if (CORE_TRADING_OVERRIDE_RE.test(str)) return false;
  return true;
}

export function filterHighSnrNotices(notices, { nowIso, lookbackDays = DEFAULT_LOOKBACK_DAYS, excludeUnrelatedProtocols = true } = {}) {
  const nowMs = Date.parse(nowIso);
  const cutoffMs = Number.isFinite(lookbackDays) && lookbackDays > 0
    ? nowMs - (lookbackDays * 86_400_000)
    : Number.NEGATIVE_INFINITY;
  const kept = [];
  const filteredOut = { staleHistorical: 0, unrelatedProtocol: 0 };

  for (const notice of notices) {
    if (notice.noticeKind !== 'schema_drift' && Number.isFinite(cutoffMs)) {
      const pubMs = Date.parse(notice.publishedAt);
      const effMs = notice.effectiveAt ? Date.parse(notice.effectiveAt) : Number.NaN;
      const isUpcomingEffective = Number.isFinite(effMs) && effMs >= nowMs;
      if (Number.isFinite(pubMs) && pubMs < cutoffMs && !isUpcomingEffective) {
        filteredOut.staleHistorical += 1;
        continue;
      }
    }
    if (excludeUnrelatedProtocols && notice.noticeKind !== 'schema_drift') {
      if (isUnrelatedProtocolNotice(`${notice.title}\n${notice.summary}`)) {
        filteredOut.unrelatedProtocol += 1;
        continue;
      }
    }
    kept.push(notice);
  }
  return { kept, filteredOut };
}

function sha256Text(str) {
  return createHash('sha256').update(String(str)).digest('hex');
}

function cleanEntityKey(raw, fallback = 'notice') {
  const cleaned = String(raw ?? '')
    .trim()
    .replace(ENTITY_KEY_SAFE_RE, '-')
    .replace(/^[^A-Za-z0-9]+/, '')
    .slice(0, 180);
  return cleaned || fallback;
}

function assertPipelineKey(type, id) {
  if (!id || GOVERNANCE_RESERVED_KEY_RE.test(id)) {
    throw new Error(`Single-writer violation: ${type} key "${id}" must not enter governance-reserved namespace`);
  }
}

export function buildSurfaceId(venueSlug, surfaceKey) {
  const id = `src:api-surface:${cleanEntityKey(venueSlug, 'venue')}:${cleanEntityKey(surfaceKey, 'surface')}`;
  assertPipelineKey('VenueApiSurface', id);
  return id;
}

export function buildNoticeId(venueSlug, surfaceKey, externalNoticeId) {
  const digest = sha256Text(`${venueSlug}\0${surfaceKey}\0${externalNoticeId}`).slice(0, 16);
  const id = `src:api-notice:${cleanEntityKey(venueSlug, 'venue')}:${digest}`;
  assertPipelineKey('VenueApiChangeNotice', id);
  return id;
}

const MONTH_MAP = {
  jan: 0, january: 0,
  feb: 1, february: 1,
  mar: 2, march: 2,
  apr: 3, april: 3,
  may: 4,
  jun: 5, june: 5,
  jul: 6, july: 6,
  aug: 7, august: 7,
  sep: 8, sept: 8, september: 8,
  oct: 9, october: 9,
  nov: 10, november: 10,
  dec: 11, december: 11,
};

function parseLooseUtcDate(raw, fallbackYear) {
  if (!raw) return null;
  const trimmed = String(raw).trim();
  const isoMatch = trimmed.match(/\b(20\d{2}-\d{2}-\d{2})(?:[T ](\d{2}:\d{2}(?::\d{2})?)Z?)?\b/);
  if (isoMatch) {
    const time = isoMatch[2] ? (isoMatch[2].length === 5 ? `${isoMatch[2]}:00` : isoMatch[2]) : '00:00:00';
    return `${isoMatch[1]}T${time}Z`;
  }
  const monthDayYear = trimmed.match(
    /\b(Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|Jul(?:y)?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)\s+(\d{1,2})(?:,\s*(20\d{2}))?(?:,\s*(\d{1,2}):(\d{2})\s*(AM|PM)\s*UTC)?/i,
  );
  if (monthDayYear) {
    const month = MONTH_MAP[monthDayYear[1].toLowerCase()];
    const day = Number(monthDayYear[2]);
    const year = monthDayYear[3] ? Number(monthDayYear[3]) : fallbackYear;
    if (month !== undefined && Number.isInteger(year) && day >= 1 && day <= 31) {
      let hour = 0;
      let minute = 0;
      if (monthDayYear[4] && monthDayYear[5]) {
        hour = Number(monthDayYear[4]);
        minute = Number(monthDayYear[5]);
        const ampm = (monthDayYear[6] ?? '').toUpperCase();
        if (ampm === 'PM' && hour < 12) hour += 12;
        if (ampm === 'AM' && hour === 12) hour = 0;
      }
      return new Date(Date.UTC(year, month, day, hour, minute, 0)).toISOString();
    }
  }
  return null;
}

function truncateText(text, maxLen = 1600) {
  const clean = String(text ?? '').replace(/\s+/g, ' ').trim();
  if (clean.length <= maxLen) return clean;
  return `${clean.slice(0, maxLen - 3)}...`;
}

function classifyPolymarketImpact(title, body, publishedAt, nowMs) {
  const combined = `${title}\n${body}`;
  const lower = combined.toLowerCase();

  const crates = new Set();
  const services = new Set();
  if (/data api|\/v2\/positions|\/v2\/trades|\/v2\/prices-history|\/v2\/status|\/v2\/tokens/.test(lower)) {
    crates.add('hft-execution-adapter-polymarket');
    crates.add('hft-collector');
    services.add('polymarket-raw-ops');
  }
  if (/clob|order book|hash|sequence|nex|taker delay|approval|pusd|protocol v2|exchangev3|ctf|conditional/.test(lower)) {
    crates.add('hft-data-adapter-polymarket');
    crates.add('hft-execution-adapter-polymarket');
    services.add('hft-live');
  }
  if (/polybolt|rtds|ws-live|websocket|gamma|positionids/.test(lower)) {
    crates.add('hft-collector');
    services.add('polymarket-market-recorder');
    services.add('polymarket-raw-ops');
  }

  const pubYear = Number(String(publishedAt).slice(0, 4)) || new Date(nowMs).getUTCFullYear();
  let effectiveAt = null;
  const subDateMatch = body.match(/###\s+([A-Z][a-z]{2,8}\s+\d{1,2}(?:,\s*20\d{2})?):/)
    ?? body.match(/Maintenance window:\s*([A-Z][a-z]+\s+\d{1,2},\s*20\d{2})/i)
    ?? body.match(/(?:effective|before|starting|on|moved from .* to)\s+([A-Z][a-z]+\s+\d{1,2}(?:,\s*20\d{2})?)/i);
  if (subDateMatch) {
    effectiveAt = parseLooseUtcDate(subDateMatch[1], pubYear);
  }

  const isDocOnly = /documentation update only|api behavior is unchanged|docs:/i.test(combined)
    && !/\b410 gone\b|\bwill be removed\b|\bswitch to sequence\b|\bmust migrate\b/.test(lower);
  const isAlreadyRemoved = !isDocOnly && /\b410 gone\b|\bnow returns?\s+(?:`?410|`?404|an?\s+error)|\bremoved\b|\bretired\b|\bdiscontinued\b/.test(lower);
  const isBreakingSignal = !isDocOnly && /\bbreaking\b|\bwill be removed\b|\bsunset\b|\bonly maximum\b|\bswitch to sequence\b|\bskip hash verification\b|\bmust migrate\b|\bprotocol v2 rollout\b|\bexchangev3\b/.test(lower);

  let noticeKind = 'api_update';
  let severity = 'minor';
  if (isDocOnly) {
    noticeKind = 'api_update';
    severity = 'info';
  } else if (isAlreadyRemoved) {
    noticeKind = 'api_breaking';
    severity = 'breaking_live';
  } else if (isBreakingSignal) {
    noticeKind = 'api_breaking';
    const effMs = effectiveAt ? Date.parse(effectiveAt) : Number.NaN;
    severity = Number.isFinite(effMs) && effMs <= nowMs ? 'breaking_live' : 'breaking_upcoming';
  } else if (/fee|rebate|web application|mobile app/.test(lower) && crates.size === 0) {
    severity = 'info';
  }

  return {
    noticeKind,
    severity,
    effectiveAt,
    affectedCrates: [...crates].sort(),
    affectedServices: [...services].sort(),
  };
}

export function parsePolymarketChangelog(markdown, surface, { nowIso, maxEntries = 10 } = {}) {
  const nowMs = Date.parse(nowIso);
  const lines = String(markdown ?? '').split(/\r?\n/);
  const blocks = [];
  let current = null;

  for (const line of lines) {
    const dateMatch = line.match(/^\*\*([A-Z][a-z]{2,8}\s+\d{1,2},\s*20\d{2})\*\*\s*$/);
    if (dateMatch) {
      if (current) blocks.push(current);
      current = { dateStr: dateMatch[1], lines: [] };
      continue;
    }
    if (current) current.lines.push(line);
  }
  if (current) blocks.push(current);

  const surfaceId = buildSurfaceId(surface.venueSlug, surface.surfaceKey);
  const notices = [];
  for (const block of blocks.slice(0, maxEntries)) {
    const publishedAt = parseLooseUtcDate(block.dateStr, new Date(nowMs).getUTCFullYear()) ?? nowIso;
    const nonEmpty = block.lines.map((l) => l.trim()).filter(Boolean);
    if (!nonEmpty.length) continue;
    const rawHeadline = nonEmpty[0].replace(/^#+\s*/, '').replace(/\*\*/g, '').trim();
    const body = block.lines.join('\n').trim();
    const slugHead = cleanEntityKey(rawHeadline.toLowerCase().replace(/\s+/g, '-'), 'entry').slice(0, 72);
    const externalNoticeId = cleanEntityKey(`pm-cl:${publishedAt.slice(0, 10)}:${slugHead}`, 'pm-cl');
    const impact = classifyPolymarketImpact(rawHeadline, body, publishedAt, nowMs);

    notices.push({
      noticeId: buildNoticeId(surface.venueSlug, surface.surfaceKey, externalNoticeId),
      title: `Polymarket: ${rawHeadline}`.slice(0, 240),
      venueRef: surface.venueRef,
      surfaceRef: surfaceId,
      externalNoticeId,
      noticeKind: impact.noticeKind,
      impactScope: surface.impactScope ?? 'prediction_clob',
      severity: impact.severity,
      mitigationStatus: 'open',
      publishedAt,
      detectedAt: nowIso,
      ...(impact.effectiveAt ? { effectiveAt: impact.effectiveAt } : {}),
      sourceUrl: surface.sourceUrl,
      evidenceDigest: sha256Text(`${block.dateStr}\n${body}`),
      sourceSystem: 'venue-api-watch:polymarket',
      summary: truncateText(`${block.dateStr} — ${rawHeadline}. ${nonEmpty.slice(1).join(' ')}`, 1800),
      affectedCrates: impact.affectedCrates.length ? impact.affectedCrates : [...surface.consumerCrates],
      affectedServices: impact.affectedServices.length ? impact.affectedServices : [...surface.consumerServices],
    });
  }
  return notices;
}

export function parseBinanceBapiAnnouncements(payload, surface, { nowIso, maxEntries = 10 } = {}) {
  const nowMs = Date.parse(nowIso);
  const catalogs = payload?.data?.catalogs ?? [];
  const articles = catalogs.flatMap((cat) =>
    (cat.articles ?? []).map((a) => ({ ...a, catalogId: cat.catalogId, catalogName: cat.catalogName })),
  );
  const surfaceId = buildSurfaceId(surface.venueSlug, surface.surfaceKey);
  const notices = [];

  for (const article of articles.slice(0, maxEntries)) {
    const title = String(article.title ?? '').trim();
    if (!title) continue;
    const lower = title.toLowerCase();
    const publishedAt = Number.isFinite(Number(article.releaseDate))
      ? new Date(Number(article.releaseDate)).toISOString()
      : nowIso;
    const effectiveAt = parseLooseUtcDate(title, Number(publishedAt.slice(0, 4)));
    const externalNoticeId = cleanEntityKey(`bn-bapi:${article.catalogId ?? '0'}:${article.code ?? article.id}`, 'bn-bapi');
    const sourceUrl = article.code
      ? `https://www.binance.com/en/support/announcement/detail/${article.code}`
      : surface.sourceUrl;

    let noticeKind = 'api_update';
    let severity = 'minor';
    const crates = new Set(surface.consumerCrates);
    const services = new Set(surface.consumerServices);

    if (surface.parser === 'binance_bapi_api_updates') {
      const isNewFeatureIntro = /^introducing\b|^binance launches\b|^new feature\b/.test(lower)
        && !/deprecat|remov|discontinu|breaking|retir/.test(lower);
      const touchesBreaking = !isNewFeatureIntro
        && /api update|deprecat|remov|discontinu|breaking|retir|sbe|ws-fapi|futures api|spot api|margin api|rate limit|endpoint/.test(lower);
      noticeKind = touchesBreaking ? 'api_breaking' : 'api_update';
      const effMs = effectiveAt ? Date.parse(effectiveAt) : Number.NaN;
      if (touchesBreaking) {
        severity = Number.isFinite(effMs) && effMs <= nowMs ? 'breaking_live' : 'breaking_upcoming';
      }
      if (/futures|usd[sⓈ]-?m|coin-m|fapi/.test(lower) && !/spot/.test(lower)) {
        crates.clear();
        crates.add('hft-data-adapter-binance');
        crates.add('hft-execution-adapter-binance');
        crates.add('hft-collector');
      }
    } else if (surface.parser === 'binance_bapi_delisting') {
      noticeKind = 'delisting';
      if (/binance alpha|earn|loan|convert|p2p/.test(lower) && !/spot|futures|perpetual|margin/.test(lower)) {
        severity = 'info';
      } else if (/usd[sⓈ]-?m|perpetual|futures|spot trading pairs|will delist/.test(lower)) {
        severity = 'minor';
      } else {
        severity = 'info';
      }
    } else if (surface.parser === 'binance_bapi_maintenance') {
      noticeKind = 'maintenance_upgrade';
      if (/api|spot|futures|perpetual|wallet|deposits? and withdrawals?|system upgrade/.test(lower)) {
        severity = /cease support|system upgrade|api/.test(lower) ? 'breaking_upcoming' : 'minor';
      } else {
        severity = 'info';
      }
    }

    notices.push({
      noticeId: buildNoticeId(surface.venueSlug, surface.surfaceKey, externalNoticeId),
      title: `Binance (${article.catalogName ?? 'Announcement'}): ${title}`.slice(0, 240),
      venueRef: surface.venueRef,
      surfaceRef: surfaceId,
      externalNoticeId,
      noticeKind,
      impactScope: inferImpactScopeFromText(title, surface.impactScope ?? 'all_venue'),
      severity,
      mitigationStatus: 'open',
      publishedAt,
      detectedAt: nowIso,
      ...(effectiveAt ? { effectiveAt } : {}),
      sourceUrl,
      evidenceDigest: sha256Canonical({
        id: article.id ?? null,
        code: article.code ?? null,
        catalogId: article.catalogId ?? null,
        title,
        releaseDate: article.releaseDate ?? null,
      }),
      sourceSystem: 'venue-api-watch:binance',
      summary: truncateText(`[${article.catalogName ?? 'Binance'}] ${title} (code=${article.code ?? article.id})`, 1800),
      affectedCrates: [...crates].sort(),
      affectedServices: [...services].sort(),
    });
  }
  return notices;
}

export function parseBinanceSpotChangelog(markdown, surface, { nowIso, maxEntries = 6 } = {}) {
  const nowMs = Date.parse(nowIso);
  const lines = String(markdown ?? '').split(/\r?\n/);
  const sections = [];
  let current = null;
  for (const line of lines) {
    const m = line.match(/^###\s+(20\d{2}-\d{2}-\d{2})\s*$/);
    if (m) {
      if (current) sections.push(current);
      current = { dateStr: m[1], lines: [] };
      continue;
    }
    if (current) current.lines.push(line);
  }
  if (current) sections.push(current);

  const surfaceId = buildSurfaceId(surface.venueSlug, surface.surfaceKey);
  const notices = [];
  for (const sec of sections.slice(0, maxEntries)) {
    const body = sec.lines.join('\n').trim();
    if (!body) continue;
    const lower = body.toLowerCase();
    const publishedAt = `${sec.dateStr}T00:00:00.000Z`;
    const externalNoticeId = cleanEntityKey(`bn-spot-cl:${sec.dateStr}`, 'bn-spot-cl');
    const isDocOnly = /documentation correction|error code documentation correction|api behavior is unchanged|typo|clarification/.test(lower)
      && !/\bbreaking\b|\bwill be removed\b|\bwill be retired\b|\bdiscontinued\b|\bdeprecated\b/.test(lower);
    const isBreaking = !isDocOnly
      && /\bbreaking\b|\bremoved\b|\bdeprecated\b|\bwill be removed\b|\bwill be retired\b|\bretired\b|\bdiscontinued\b|\bws-api\b.*remov|\bsbe\b.*(?:breaking|retir)/.test(lower);
    const effectiveAt = parseLooseUtcDate(body, Number(sec.dateStr.slice(0, 4)));
    const effMs = effectiveAt ? Date.parse(effectiveAt) : Number.NaN;

    let noticeKind = 'api_update';
    let severity = 'minor';
    if (isBreaking) {
      noticeKind = 'api_breaking';
      severity = Number.isFinite(effMs) && effMs <= nowMs ? 'breaking_live' : 'breaking_upcoming';
    } else if (isDocOnly) {
      severity = 'info';
    }

    const firstBullet = sec.lines.map((l) => l.trim()).find((l) => l.startsWith('- '))?.replace(/^-\s+/, '') ?? `Binance Spot API Changelog ${sec.dateStr}`;
    notices.push({
      noticeId: buildNoticeId(surface.venueSlug, surface.surfaceKey, externalNoticeId),
      title: `Binance Spot Changelog (${sec.dateStr}): ${firstBullet}`.slice(0, 240),
      venueRef: surface.venueRef,
      surfaceRef: surfaceId,
      externalNoticeId,
      noticeKind,
      impactScope: surface.impactScope ?? 'spot',
      severity,
      mitigationStatus: 'open',
      publishedAt,
      detectedAt: nowIso,
      ...(effectiveAt && effectiveAt !== publishedAt ? { effectiveAt } : {}),
      sourceUrl: 'https://github.com/binance/binance-spot-api-docs/blob/master/CHANGELOG.md',
      evidenceDigest: sha256Text(`${sec.dateStr}\n${body}`),
      sourceSystem: 'venue-api-watch:binance',
      summary: truncateText(body, 1800),
      affectedCrates: [...surface.consumerCrates],
      affectedServices: [...surface.consumerServices],
    });
  }
  return notices;
}

export function parseBybitV5Changelog(mdx, surface, { nowIso, maxEntries = 6 } = {}) {
  const nowMs = Date.parse(nowIso);
  const lines = String(mdx ?? '').split(/\r?\n/);
  const sections = [];
  let current = null;
  for (const line of lines) {
    const m = line.match(/^##\s+(20\d{2}-\d{2}-\d{2})\s*$/);
    if (m) {
      if (current) sections.push(current);
      current = { dateStr: m[1], lines: [] };
      continue;
    }
    if (current) current.lines.push(line);
  }
  if (current) sections.push(current);

  const surfaceId = buildSurfaceId(surface.venueSlug, surface.surfaceKey);
  const notices = [];
  for (const sec of sections.slice(0, maxEntries)) {
    const body = sec.lines.join('\n').trim();
    if (!body) continue;
    const lower = body.toLowerCase();
    const publishedAt = `${sec.dateStr}T00:00:00.000Z`;
    const externalNoticeId = cleanEntityKey(`bybit-v5-cl:${sec.dateStr}`, 'bybit-v5-cl');

    const touchesCoreTrading = /\/v5\/market|\/v5\/order|\/v5\/position|\/v5\/account|\/v5\/execution|websocket api|public\/linear|public\/spot|public\/option|v5\/private|orderbook|tickers|instrument/.test(lower);
    const hasBreakingMarker = /\[deprecated\]|\[remove\]|\[breaking\]|\bdeprecated\b|\bremoved\b|\bwill be offline\b|\bdecommissioned\b|\bbreaking\b/.test(lower);
    const effectiveAt = parseLooseUtcDate(body, Number(sec.dateStr.slice(0, 4)));
    const effMs = effectiveAt ? Date.parse(effectiveAt) : Number.NaN;

    let noticeKind = 'api_update';
    let severity = 'info';
    if (touchesCoreTrading && hasBreakingMarker) {
      noticeKind = 'api_breaking';
      severity = Number.isFinite(effMs) && effMs <= nowMs ? 'breaking_live' : 'breaking_upcoming';
    } else if (touchesCoreTrading) {
      severity = 'minor';
    } else if (hasBreakingMarker) {
      noticeKind = 'api_update';
      severity = 'info';
    }

    const crates = new Set();
    const services = new Set();
    if (/\/v5\/market|orderbook|tickers|public\/linear|public\/spot|public\/option/.test(lower)) {
      crates.add('hft-data-adapter-bybit');
      services.add('hft-live');
    }
    if (/\/v5\/order|\/v5\/position|\/v5\/account|\/v5\/execution|v5\/private/.test(lower)) {
      crates.add('hft-execution-adapter-bybit');
      services.add('hft-live');
    }
    if (/option/.test(lower)) {
      crates.add('hft-collector');
      services.add('bybit-options-archiver');
    }

    const firstBullet = sec.lines.map((l) => l.trim()).find((l) => l.startsWith('- '))?.replace(/^-\s+/, '') ?? `Bybit V5 Changelog ${sec.dateStr}`;
    notices.push({
      noticeId: buildNoticeId(surface.venueSlug, surface.surfaceKey, externalNoticeId),
      title: `Bybit V5 Changelog (${sec.dateStr}): ${firstBullet}`.slice(0, 240),
      venueRef: surface.venueRef,
      surfaceRef: surfaceId,
      externalNoticeId,
      noticeKind,
      impactScope: inferImpactScopeFromText(body, surface.impactScope ?? 'all_venue'),
      severity,
      mitigationStatus: 'open',
      publishedAt,
      detectedAt: nowIso,
      ...(effectiveAt && effectiveAt !== publishedAt ? { effectiveAt } : {}),
      sourceUrl: 'https://bybit-exchange.github.io/docs/changelog/v5',
      evidenceDigest: sha256Text(`${sec.dateStr}\n${body}`),
      sourceSystem: 'venue-api-watch:bybit',
      summary: truncateText(body, 1800),
      affectedCrates: crates.size ? [...crates].sort() : [...surface.consumerCrates],
      affectedServices: services.size ? [...services].sort() : [...surface.consumerServices],
    });
  }
  return notices;
}

export function parseBybitAnnouncements(payload, surface, { nowIso, maxEntries = 10 } = {}) {
  const items = payload?.result?.list ?? [];
  const surfaceId = buildSurfaceId(surface.venueSlug, surface.surfaceKey);
  const notices = [];

  for (const item of items.slice(0, maxEntries)) {
    const title = String(item.title ?? '').trim();
    if (!title) continue;
    const desc = String(item.description ?? '').trim();
    const combined = `${title} ${desc}`.toLowerCase();
    const publishedAt = Number.isFinite(Number(item.dateTimestamp))
      ? new Date(Number(item.dateTimestamp)).toISOString()
      : nowIso;
    const effectiveAt = parseLooseUtcDate(`${title} ${desc}`, Number(publishedAt.slice(0, 4)));
    const urlSlug = String(item.url ?? '').split('/').filter(Boolean).at(-1) ?? sha256Text(title).slice(0, 12);
    const externalNoticeId = cleanEntityKey(`bybit-ann:${item.type?.key ?? 'ann'}:${urlSlug}`, 'bybit-ann');

    const isDelisting = surface.parser === 'bybit_announcements_delistings' || item.type?.key === 'delistings';
    const noticeKind = isDelisting ? 'delisting' : 'maintenance_upgrade';
    let severity = 'minor';
    if (!isDelisting && /api|websocket|system upgrade|matching engine|trading suspension|unified trading/.test(combined)) {
      severity = 'breaking_upcoming';
    } else if (!isDelisting && !/upgrade|maintenance|deposit|withdrawal|api/.test(combined)) {
      severity = 'info';
    }

    notices.push({
      noticeId: buildNoticeId(surface.venueSlug, surface.surfaceKey, externalNoticeId),
      title: `Bybit (${item.type?.title ?? 'Announcement'}): ${title}`.slice(0, 240),
      venueRef: surface.venueRef,
      surfaceRef: surfaceId,
      externalNoticeId,
      noticeKind,
      impactScope: inferImpactScopeFromText(`${title} ${desc}`, surface.impactScope ?? 'all_venue'),
      severity,
      mitigationStatus: 'open',
      publishedAt,
      detectedAt: nowIso,
      ...(effectiveAt ? { effectiveAt } : {}),
      sourceUrl: item.url || surface.sourceUrl,
      evidenceDigest: sha256Canonical({
        title,
        description: desc,
        dateTimestamp: item.dateTimestamp ?? null,
        type: item.type?.key ?? null,
        url: item.url ?? null,
      }),
      sourceSystem: 'venue-api-watch:bybit',
      summary: truncateText(desc ? `${title} — ${desc}` : title, 1800),
      affectedCrates: [...surface.consumerCrates],
      affectedServices: [...surface.consumerServices],
    });
  }
  return notices;
}

export function parseGithubReleases(releases, surface, { nowIso, maxEntries = 6 } = {}) {
  const list = Array.isArray(releases) ? releases : [];
  const surfaceId = buildSurfaceId(surface.venueSlug, surface.surfaceKey);
  const notices = [];

  for (const rel of list.slice(0, maxEntries)) {
    const tag = String(rel.tag_name ?? '').trim();
    if (!tag) continue;
    const body = String(rel.body ?? '').trim();
    const title = String(rel.name || tag).trim();
    const combined = `${tag}\n${title}\n${body}`.toLowerCase();
    const publishedAt = rel.published_at || nowIso;
    const externalNoticeId = cleanEntityKey(`gh-rel:${surface.surfaceKey}:${tag}`, 'gh-rel');
    const isAdditiveOptionalOnly = /###\s*added\b/i.test(body)
      && /\boptional\b/i.test(body)
      && !/\bbreaking\b|\bremoved\b|\bprotocol v2\b|\bexchangev3\b|\bmigration\b/.test(combined);
    const isBreaking = !isAdditiveOptionalOnly
      && /\bbreaking\b|\bprotocol v2\b|\bremoved\b|\bdeprecated\b|\bmigration\b|\bexchangev3\b/.test(combined);

    notices.push({
      noticeId: buildNoticeId(surface.venueSlug, surface.surfaceKey, externalNoticeId),
      title: `${surface.venueCode.toUpperCase()} SDK Release ${tag}: ${title}`.slice(0, 240),
      venueRef: surface.venueRef,
      surfaceRef: surfaceId,
      externalNoticeId,
      noticeKind: 'sdk_release',
      impactScope: surface.impactScope ?? 'all_venue',
      severity: isBreaking ? 'breaking_upcoming' : 'minor',
      mitigationStatus: 'open',
      publishedAt,
      detectedAt: nowIso,
      sourceUrl: rel.html_url || surface.sourceUrl,
      evidenceDigest: sha256Canonical({ tag, name: title, published_at: publishedAt, body }),
      sourceSystem: `venue-api-watch:${surface.venueSlug}`,
      summary: truncateText(`${tag}: ${body || title}`, 1800),
      affectedCrates: [...surface.consumerCrates],
      affectedServices: [...surface.consumerServices],
    });
  }
  return notices;
}

export function extractContractFingerprint(spec, kind) {
  if (kind === 'openapi_json') {
    const paths = {};
    for (const [pathKey, methods] of Object.entries(spec?.paths ?? {}).sort(([a], [b]) => a.localeCompare(b))) {
      paths[pathKey] = Object.keys(methods ?? {})
        .filter((m) => ['get', 'post', 'put', 'patch', 'delete', 'head', 'options'].includes(m.toLowerCase()))
        .sort();
    }
    const schemas = {};
    for (const [name, schema] of Object.entries(spec?.components?.schemas ?? {}).sort(([a], [b]) => a.localeCompare(b))) {
      schemas[name] = {
        required: [...(schema?.required ?? [])].sort(),
        properties: Object.keys(schema?.properties ?? {}).sort(),
      };
    }
    return {
      specKind: 'openapi',
      openapi: spec?.openapi ?? null,
      version: spec?.info?.version ?? null,
      paths,
      schemas,
    };
  }
  const channels = {};
  for (const [ch, def] of Object.entries(spec?.channels ?? {}).sort(([a], [b]) => a.localeCompare(b))) {
    channels[ch] = {
      address: def?.address ?? null,
      messages: Object.keys(def?.messages ?? {}).sort(),
    };
  }
  const operations = Object.keys(spec?.operations ?? {}).sort();
  const messages = Object.keys(spec?.components?.messages ?? {}).sort();
  return {
    specKind: 'asyncapi',
    asyncapi: spec?.asyncapi ?? null,
    version: spec?.info?.version ?? null,
    channels,
    operations,
    messages,
  };
}

function diffFingerprintKeys(prevFp, nextFp) {
  if (!prevFp || !nextFp) return 'initial_baseline_changed';
  const parts = [];
  if (prevFp.version !== nextFp.version) {
    parts.push(`version: ${prevFp.version ?? 'none'} -> ${nextFp.version ?? 'none'}`);
  }
  const prevKeys = new Set(Object.keys(prevFp.paths ?? prevFp.channels ?? {}));
  const nextKeys = new Set(Object.keys(nextFp.paths ?? nextFp.channels ?? {}));
  const added = [...nextKeys].filter((k) => !prevKeys.has(k));
  const removed = [...prevKeys].filter((k) => !nextKeys.has(k));
  if (added.length) parts.push(`added: ${added.slice(0, 8).join(', ')}`);
  if (removed.length) parts.push(`removed: ${removed.slice(0, 8).join(', ')}`);
  if (!parts.length) parts.push('schema/message fields modified');
  return parts.join('; ');
}

export async function collectVenueApiWatch({
  venues = ['polymarket', 'binance', 'bybit'],
  surfaces = BATCH1_VENUE_API_SURFACES,
  previousState = {},
  fetchImpl = globalThis.fetch,
  nowIso = new Date().toISOString(),
  timeoutMs = DEFAULT_TIMEOUT_MS,
  maxEntriesPerSurface = 10,
  lookbackDays = DEFAULT_LOOKBACK_DAYS,
  excludeUnrelatedProtocols = true,
} = {}) {
  if (typeof fetchImpl !== 'function') {
    throw new Error('collectVenueApiWatch requires a fetch implementation');
  }
  const allowedVenues = new Set(venues.map((v) => String(v).toLowerCase()));
  const selected = surfaces.filter((s) => allowedVenues.has(s.venueSlug.toLowerCase()));

  const surfaceRecords = [];
  const noticeRecords = [];
  const nextState = {};
  const probeErrors = [];
  const filteredOutTotal = { staleHistorical: 0, unrelatedProtocol: 0 };

  for (const surface of selected) {
    const surfaceId = buildSurfaceId(surface.venueSlug, surface.surfaceKey);
    const prev = previousState[surfaceId] ?? null;

    let rawText;
    let statusCode = 0;
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), timeoutMs);
      try {
        const resp = await fetchImpl(surface.sourceUrl, {
          method: 'GET',
          headers: {
            'User-Agent': DEFAULT_USER_AGENT,
            Accept: 'application/json, text/markdown, text/plain, */*',
          },
          signal: controller.signal,
        });
        statusCode = resp.status;
        rawText = await resp.text();
        if (resp.status !== 200) {
          throw new Error(`HTTP ${resp.status} from ${surface.sourceUrl}`);
        }
      } finally {
        clearTimeout(timer);
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      probeErrors.push({ surfaceId, venueCode: surface.venueCode, sourceUrl: surface.sourceUrl, statusCode, error: msg });
      const errDigest = sha256Canonical({ surfaceId, error: msg, statusCode, at: nowIso });
      surfaceRecords.push({
        surfaceId,
        title: surface.title,
        venueRef: surface.venueRef,
        surfaceKey: surface.surfaceKey,
        sourceKind: surface.sourceKind,
        impactScope: surface.impactScope ?? 'all_venue',
        sourceUrl: surface.sourceUrl,
        contractVersion: surface.contractVersion,
        consumerCrates: [...surface.consumerCrates],
        consumerServices: [...surface.consumerServices],
        driftStatus: 'probe_failed',
        lastObservedDigest: errDigest,
        lastCheckedAt: nowIso,
        sourceSystem: `venue-api-watch:${surface.venueSlug}`,
      });
      if (prev) nextState[surfaceId] = prev;
      continue;
    }

    let parsedNotices = [];
    let observedDigest = sha256Text(rawText);
    let fingerprint = null;
    let driftStatus = 'current';

    if (surface.parser === 'openapi_spec' || surface.parser === 'asyncapi_spec') {
      const spec = JSON.parse(rawText);
      fingerprint = extractContractFingerprint(spec, surface.sourceKind);
      observedDigest = sha256Canonical(fingerprint);
      if (prev?.lastObservedDigest && prev.lastObservedDigest !== observedDigest) {
        driftStatus = 'schema_drifted';
        const diffSummary = diffFingerprintKeys(prev.fingerprint, fingerprint);
        const externalNoticeId = cleanEntityKey(`drift:${surface.surfaceKey}:${observedDigest.slice(0, 12)}`, 'drift');
        parsedNotices.push({
          noticeId: buildNoticeId(surface.venueSlug, surface.surfaceKey, externalNoticeId),
          title: `${surface.venueCode.toUpperCase()} 契约规范漂移: ${surface.surfaceKey}`,
          venueRef: surface.venueRef,
          surfaceRef: surfaceId,
          externalNoticeId,
          noticeKind: 'schema_drift',
          impactScope: surface.impactScope ?? 'all_venue',
          severity: 'breaking_upcoming',
          mitigationStatus: 'open',
          publishedAt: nowIso,
          detectedAt: nowIso,
          sourceUrl: surface.sourceUrl,
          evidenceDigest: observedDigest,
          sourceSystem: `venue-api-watch:${surface.venueSlug}`,
          summary: truncateText(`Detected ${surface.sourceKind} schema digest change (${prev.lastObservedDigest.slice(0, 12)} -> ${observedDigest.slice(0, 12)}): ${diffSummary}`, 1800),
          affectedCrates: [...surface.consumerCrates],
          affectedServices: [...surface.consumerServices],
        });
      }
    } else if (surface.parser === 'polymarket_changelog') {
      parsedNotices = parsePolymarketChangelog(rawText, surface, { nowIso, maxEntries: maxEntriesPerSurface });
    } else if (surface.parser.startsWith('binance_bapi_')) {
      parsedNotices = parseBinanceBapiAnnouncements(JSON.parse(rawText), surface, { nowIso, maxEntries: maxEntriesPerSurface });
    } else if (surface.parser === 'binance_spot_changelog') {
      parsedNotices = parseBinanceSpotChangelog(rawText, surface, { nowIso, maxEntries: maxEntriesPerSurface });
    } else if (surface.parser === 'bybit_v5_changelog') {
      parsedNotices = parseBybitV5Changelog(rawText, surface, { nowIso, maxEntries: maxEntriesPerSurface });
    } else if (surface.parser.startsWith('bybit_announcements_')) {
      parsedNotices = parseBybitAnnouncements(JSON.parse(rawText), surface, { nowIso, maxEntries: maxEntriesPerSurface });
    } else if (surface.parser === 'github_releases') {
      parsedNotices = parseGithubReleases(JSON.parse(rawText), surface, { nowIso, maxEntries: maxEntriesPerSurface });
    }

    const { kept: filteredNotices, filteredOut } = filterHighSnrNotices(parsedNotices, {
      nowIso,
      lookbackDays,
      excludeUnrelatedProtocols,
    });
    filteredOutTotal.staleHistorical += filteredOut.staleHistorical;
    filteredOutTotal.unrelatedProtocol += filteredOut.unrelatedProtocol;

    if (driftStatus === 'current') {
      const hasBreaking = filteredNotices.some((n) => ['breaking_upcoming', 'breaking_live'].includes(n.severity));
      if (hasBreaking) {
        driftStatus = 'breaking_pending';
      } else if (prev?.lastObservedDigest && prev.lastObservedDigest !== observedDigest) {
        driftStatus = 'notice_detected';
      }
    }

    surfaceRecords.push({
      surfaceId,
      title: surface.title,
      venueRef: surface.venueRef,
      surfaceKey: surface.surfaceKey,
      sourceKind: surface.sourceKind,
      impactScope: surface.impactScope ?? 'all_venue',
      sourceUrl: surface.sourceUrl,
      contractVersion: surface.contractVersion,
      consumerCrates: [...surface.consumerCrates],
      consumerServices: [...surface.consumerServices],
      driftStatus,
      lastObservedDigest: observedDigest,
      lastCheckedAt: nowIso,
      sourceSystem: `venue-api-watch:${surface.venueSlug}`,
    });
    noticeRecords.push(...filteredNotices);
    nextState[surfaceId] = {
      lastObservedDigest: observedDigest,
      lastCheckedAt: nowIso,
      ...(fingerprint ? { fingerprint } : {}),
    };
  }

  const byVenue = {};
  for (const s of surfaceRecords) {
    const k = s.venueRef;
    byVenue[k] = byVenue[k] ?? { surfaces: 0, notices: 0, breakingNotices: 0, probeFailed: 0 };
    byVenue[k].surfaces += 1;
    if (s.driftStatus === 'probe_failed') byVenue[k].probeFailed += 1;
  }
  for (const n of noticeRecords) {
    const k = n.venueRef;
    byVenue[k] = byVenue[k] ?? { surfaces: 0, notices: 0, breakingNotices: 0, probeFailed: 0 };
    byVenue[k].notices += 1;
    if (['breaking_upcoming', 'breaking_live'].includes(n.severity)) byVenue[k].breakingNotices += 1;
  }

  return {
    schemaVersion: 'monday.venue_api_watch.v1',
    observedAt: nowIso,
    venues: [...allowedVenues].sort(),
    surfaces: surfaceRecords,
    notices: noticeRecords,
    probeErrors,
    nextState,
    summary: {
      surfaceCount: surfaceRecords.length,
      noticeCount: noticeRecords.length,
      breakingNoticeCount: noticeRecords.filter((n) => ['breaking_upcoming', 'breaking_live'].includes(n.severity)).length,
      probeFailureCount: probeErrors.length,
      filteredOut: filteredOutTotal,
      byVenue,
    },
  };
}

async function waitForIndexApplied(client, txId, { timeoutMs = 30_000, pollMs = 200 } = {}) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const st = await client.service('index_status', { id: txId });
    if (st.state === 'applied') return st;
    if (st.state === 'failed' || st.state === 'canceled') {
      throw new Error(`Foundry index transaction ${txId} ended in state=${st.state}: ${st.error ?? 'unknown error'}`);
    }
    await new Promise((r) => setTimeout(r, pollMs));
  }
  throw new Error(`Timed out waiting for Foundry index transaction ${txId} to reach applied state`);
}

async function listExistingNoticesById(client) {
  const existing = new Map();
  if (typeof client.query !== 'function') return existing;
  let cursor;
  for (let page = 0; page < 50; page += 1) {
    const res = await client.query({
      type: 'VenueApiChangeNotice',
      limit: 100,
      ...(cursor ? { cursor } : {}),
    });
    for (const item of res?.items ?? []) {
      const id = item.ref?.id ?? item.properties?.noticeId;
      if (id) existing.set(id, item.properties ?? {});
    }
    cursor = res?.cursor;
    if (!cursor) break;
  }
  return existing;
}

async function listLiveVenues(client) {
  const byId = new Map();
  const byCode = new Map();
  if (typeof client.query !== 'function') return { byId, byCode };
  let cursor;
  for (let page = 0; page < 20; page += 1) {
    const res = await client.query({
      type: 'ExecutionVenue',
      limit: 100,
      ...(cursor ? { cursor } : {}),
    });
    for (const item of res?.items ?? []) {
      const id = item.ref?.id ?? item.properties?.venueId;
      if (!id) continue;
      byId.set(id, id);
      const code = String(item.properties?.venueCode ?? '').trim().toLowerCase();
      if (code) byCode.set(code, id);
    }
    cursor = res?.cursor;
    if (!cursor) break;
  }
  return { byId, byCode };
}

function resolveCanonicalVenueId(rawVenueRef, liveVenues) {
  if (!rawVenueRef) return null;
  if (liveVenues.byId.has(rawVenueRef)) return liveVenues.byId.get(rawVenueRef);
  const slug = String(rawVenueRef).split(':').at(-1)?.trim().toLowerCase();
  if (slug && liveVenues.byCode.has(slug)) return liveVenues.byCode.get(slug);
  return null;
}

/**
 * Streams collected `VenueApiSurface` and `VenueApiChangeNotice` records into MondayV3 via Foundry's
 * native `submit_stream_batch` service, waits for indexing to commit, and reconciles Market domain links.
 * Resolves live `ExecutionVenue` IDs by exact ID or `venueCode` (fail-closed if missing) and preserves
 * existing human/agent triage state (`mitigationStatus`, `remediationRef`, `triageNotes`) for unchanged digests.
 */
export async function syncVenueApiWatchToFoundry(
  client,
  watchReport,
  {
    streamPrefix = 'venue-api-watch',
    waitForIndex = true,
    timeoutMs = 30_000,
    strictVenueResolution = true,
    relateOperationsDomain = true,
    relateMarketDomain,
    pruneFilteredNotices = false,
  } = {},
) {
  const shouldRelateDomain = relateMarketDomain !== undefined ? relateMarketDomain : relateOperationsDomain;
  const observedAt = watchReport.observedAt ?? new Date().toISOString();
  const liveVenues = await listLiveVenues(client);
  const existingNotices = await listExistingNoticesById(client);

  const missingVenues = new Set();
  const resolvedVenueMap = {};
  const mapVenueRef = (rawVenueRef) => {
    const hit = resolveCanonicalVenueId(rawVenueRef, liveVenues);
    if (hit) {
      resolvedVenueMap[rawVenueRef] = hit;
      return hit;
    }
    if (strictVenueResolution) {
      missingVenues.add(rawVenueRef);
    }
    return rawVenueRef;
  };

  const mappedSurfaces = (watchReport.surfaces ?? []).map((s) => ({
    ...s,
    venueRef: mapVenueRef(s.venueRef),
  }));
  const mappedNotices = (watchReport.notices ?? []).map((n) => ({
    ...n,
    venueRef: mapVenueRef(n.venueRef),
  }));

  if (missingVenues.size > 0) {
    throw new Error(
      `Fail-closed: target ExecutionVenue missing in live Foundry (${[...missingVenues].sort().join(', ')}); refusing to write dangling VenueApiSurface/VenueApiChangeNotice rows`,
    );
  }

  const surfaceRows = mappedSurfaces.map((s) => ({
    key: s.surfaceId,
    properties: s,
  }));

  let noticesSkippedUnchanged = 0;
  const noticeRows = [];
  const currentNoticeIds = new Set();
  for (const n of mappedNotices) {
    currentNoticeIds.add(n.noticeId);
    const prior = existingNotices.get(n.noticeId);
    if (
      prior
      && prior.evidenceDigest === n.evidenceDigest
      && prior.venueRef === n.venueRef
      && (prior.impactScope ?? 'all_venue') === (n.impactScope ?? 'all_venue')
      && prior.severity === n.severity
    ) {
      noticesSkippedUnchanged += 1;
      continue;
    }
    const merged = prior
      ? {
          ...n,
          ...(prior.mitigationStatus ? { mitigationStatus: prior.mitigationStatus } : {}),
          ...(prior.remediationRef ? { remediationRef: prior.remediationRef } : {}),
          ...(prior.triageNotes ? { triageNotes: prior.triageNotes } : {}),
        }
      : n;
    noticeRows.push({
      key: merged.noticeId,
      properties: merged,
    });
  }

  // Optional cleanup: prune filtered-out legacy noise notices without deleting verified/mitigated/acknowledged audit records.
  const PRESERVED_AUDIT_STATES = new Set(['verified', 'mitigated', 'acknowledged', 'action_required']);
  const deletedNoticeIds = [];
  if (pruneFilteredNotices) {
    for (const [existingId, prior] of existingNotices.entries()) {
      if (currentNoticeIds.has(existingId)) continue;
      if (PRESERVED_AUDIT_STATES.has(prior?.mitigationStatus)) continue;
      deletedNoticeIds.push(existingId);
    }
  }

  let surfaceBatch = null;
  let surfaceIndexStatus = null;
  if (surfaceRows.length > 0) {
    const batchId = `vas:${sha256Canonical({ observedAt, rows: surfaceRows }).slice(0, 24)}`;
    surfaceBatch = await client.service('submit_stream_batch', {
      source: 'VenueApiSurfaceSource',
      stream: `${streamPrefix}-surfaces`,
      observedAt,
      batchId,
      mode: 'stream',
      rows: surfaceRows,
    });
    if (waitForIndex && surfaceBatch?.id) {
      surfaceIndexStatus = await waitForIndexApplied(client, surfaceBatch.id, { timeoutMs });
    }
  }

  let noticeBatch = null;
  let noticeIndexStatus = null;
  if (noticeRows.length > 0 || deletedNoticeIds.length > 0) {
    const batchId = `van:${sha256Canonical({ observedAt, rows: noticeRows, deleted: deletedNoticeIds }).slice(0, 24)}`;
    noticeBatch = await client.service('submit_stream_batch', {
      source: 'VenueApiChangeNoticeSource',
      stream: `${streamPrefix}-notices`,
      observedAt,
      batchId,
      mode: 'stream',
      rows: noticeRows,
      ...(deletedNoticeIds.length > 0 ? { deleted: deletedNoticeIds } : {}),
    });
    if (waitForIndex && noticeBatch?.id) {
      noticeIndexStatus = await waitForIndexApplied(client, noticeBatch.id, { timeoutMs });
    }
  }

  const shouldRelate = shouldRelateDomain && (surfaceRows.length > 0 || noticeRows.length > 0);
  const relationDiagnostics = shouldRelate ? await relateV3DomainRecords(client, { domain: 'Operations' }) : null;
  return {
    surfacesSubmitted: surfaceRows.length,
    noticesSubmitted: noticeRows.length,
    noticesPruned: deletedNoticeIds.length,
    noticesSkippedUnchanged,
    resolvedVenueMap,
    surfaceBatch,
    surfaceIndexStatus,
    noticeBatch,
    noticeIndexStatus,
    relatedDomain: shouldRelate ? 'Operations' : null,
    relationDiagnostics,
  };
}
