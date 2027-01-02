#!/usr/bin/env node
// Polymarket Combinatorial & Logical-Constraint L2 Snapshot -> MondayV3 3.9.0 Ontology Projector.
//
// Strictly read-only/Shadow (`SHADOW_ONLY_ZERO_REAL_MONEY`), zero real-money authority:
//   1. Verifies RFC-8785 canonical SHA-256 hash-chained `snapshots.jsonl` from
//      `polymarket_combinatorial_l2_scanner.py` fail-closed.
//   2. Projects ONLY schema-valid objective market/event graph objects (`ExecutionVenue`,
//      `SettlementUnit`, `Underlying` with `eventOutcomeSpace` / `mutuallyExclusiveRefs` /
//      `impliesRefs`, `Instrument` with canonical `PredictionSpec`, `Market` with per-market
//      `feePpm` & `MarketPrecisionSpec`, `MarketRegime` with validated per-book `eventAt`,
//      and `PlaybookProgram`), strictly excluding simulated `MarginAccountSource`/`BalanceSource`.
//   3. Evaluates the projected graph directly through MondayV3's native
//      `ScanCombinatorialPredictionOpportunities` query (in-process or live Foundry) and
//      persists raw shadow audit snapshots to append-only Research ETL. Publishing L1 quotes or
//      market-mid-price points to the control plane requires a separate opt-in for each.
import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import {
  SIMULATED_LEDGER_FORBIDDEN_SOURCES,
  pushSanitizedControlPlaneToV3,
  resolveShadowSinkMode,
  writeShadowResearchEtlSnapshot,
} from './shadow_etl_boundary.mjs';
import { queries as v3Queries } from '../../solution-v3/handlers/queries.mjs';

export const STREAM_NAME = 'monday-polymarket-combinatorial-l2-v390';
export const EXPECTED_SCHEMA = 'monday.polymarket_combinatorial_l2.v1';

const FORBIDDEN_LEDGER_SET = new Set(SIMULATED_LEDGER_FORBIDDEN_SOURCES);

export function canonicalJson(value) {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  const keys = Object.keys(value).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalJson(value[k])}`).join(',')}}`;
}

export function sha256Canonical(value) {
  return createHash('sha256').update(canonicalJson(value)).digest('hex');
}

function slug(raw, maxLen = 64) {
  return String(raw || 'unknown')
    .toLowerCase()
    .replace(/[^a-z0-9._:-]+/g, '-')
    .replace(/^[^a-z0-9]+|[^a-z0-9]+$/g, '')
    .slice(0, maxLen) || 'unknown';
}

function decUnsigned(val, fallback = '0') {
  const n = Number(val);
  if (!Number.isFinite(n) || n < 0) return fallback;
  const s = n.toFixed(6).replace(/\.?0+$/, '');
  return /^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$/.test(s) ? s : fallback;
}

function trimOutcomeLabel(raw, uniqueKey = '') {
  const base = String(raw || '').trim() || String(uniqueKey || 'UNKNOWN_OUTCOME');
  if (!uniqueKey) {
    if (base.length <= 120) return base;
    const digest = createHash('sha256').update(base).digest('hex').slice(0, 8);
    const tag = ` [${digest}]`;
    return `${base.slice(0, 120 - tag.length).trimEnd()}${tag}`;
  }
  const digest = createHash('sha256').update(`${uniqueKey}|${base}`).digest('hex').slice(0, 8);
  const tag = ` [${digest}]`;
  if (base.length + tag.length <= 120) {
    return `${base}${tag}`;
  }
  return `${base.slice(0, 120 - tag.length).trimEnd()}${tag}`;
}

function resolveBookEventIso(leg) {
  const rawTs = leg?.book_timestamp_ms;
  if (rawTs === null || rawTs === undefined || rawTs === '') {
    return null;
  }
  const ms = Number(rawTs);
  if (!Number.isFinite(ms) || ms <= 0) {
    return null;
  }
  // Normalize seconds-precision timestamps (< 1e11) to ms if encountered
  const normMs = ms < 1e11 ? ms * 1000 : ms;
  const d = new Date(normMs);
  return Number.isNaN(d.getTime()) ? null : d.toISOString();
}

export function loadVerifiedCombinatorialSnapshots(stateDir) {
  const snapPath = join(stateDir, 'snapshots.jsonl');
  if (!existsSync(snapPath)) {
    throw new Error(`Missing snapshots.jsonl in ${stateDir}`);
  }
  const lines = readFileSync(snapPath, 'utf8')
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter(Boolean);
  if (!lines.length) {
    throw new Error(`Empty snapshots.jsonl in ${stateDir}`);
  }
  let expectedPrev = '0'.repeat(64);
  let latest = null;
  for (const line of lines) {
    const parsed = JSON.parse(line);
    const { frame_sha256: recordedHash, ...body } = parsed;
    if (typeof recordedHash !== 'string' || !/^[a-f0-9]{64}$/.test(recordedHash)) {
      throw new Error('Invalid or missing 64-hex frame_sha256 in snapshots.jsonl');
    }
    if (body.prev_frame_sha256 !== expectedPrev) {
      throw new Error(`Hash-chain break in snapshots.jsonl: expected prev=${expectedPrev.slice(0, 12)}`);
    }
    const recomputed = sha256Canonical(body);
    if (recomputed !== recordedHash) {
      throw new Error(`Digest mismatch in snapshots.jsonl: expected ${recomputed.slice(0, 12)}, got ${recordedHash.slice(0, 12)}`);
    }
    if (body.schema_version !== EXPECTED_SCHEMA) {
      throw new Error(`Unexpected combinatorial snapshot schema: ${body.schema_version}`);
    }
    if (body.mode !== 'SHADOW_ONLY_ZERO_REAL_MONEY') {
      throw new Error(`Refusing non-shadow snapshot mode: ${body.mode}`);
    }
    expectedPrev = recordedHash;
    latest = parsed;
  }
  return { frameCount: lines.length, latestFrame: latest };
}

/**
 * Pure builder converting a verified Polymarket combinatorial L2 snapshot into schema-valid
 * MondayV3 3.9.0 market-graph + bounded control-plane batches (ZERO simulated MarginAccount/Balance rows).
 */
export function buildCombinatorialV3Batches(frame, nowMs = Date.now()) {
  const observedMs = Number(frame?.captured_utc_ms);
  if (!Number.isFinite(observedMs)) {
    throw new Error('Combinatorial frame missing finite captured_utc_ms');
  }
  const observedIso = new Date(observedMs).toISOString();
  const nowIso = new Date(Math.max(nowMs, observedMs)).toISOString();
  const frameSha256 = String(frame.frame_sha256 || sha256Canonical(frame));

  const venueId = 'src:market:polymarket';
  const usdcUnderlyingId = 'src:underlying:USDC';
  const settlementUnitId = 'src:unit:polygon:usdc.e';
  const programId = 'src:program:polymarket-combinatorial-coherence-v1';

  const venues = [{
    key: venueId,
    properties: {
      title: 'Polymarket CLOB + Polygon CTF',
      venueCode: 'polymarket',
      kind: 'prediction_clob',
      exchangeModel: 'hybrid',
      status: 'active',
      timeRegime: 'continuous_clob',
      settlementModel: 'on_chain',
      custodyModel: 'smart_contract',
      capabilities: {
        supportsPostOnly: true,
        supportsBatchOrders: true,
        supportsCtfSplitMerge: true,
      },
    },
  }];

  const underlyingMap = new Map();
  underlyingMap.set(usdcUnderlyingId, {
    key: usdcUnderlyingId,
    properties: {
      title: 'USD Coin (Polygon USDC.e)',
      symbol: 'USDC',
      kind: 'crypto_asset',
      assetClass: 'crypto',
    },
  });

  const settlementUnits = [{
    key: settlementUnitId,
    properties: {
      title: 'Polygon CTF USDC.e Collateral',
      underlyingRef: usdcUnderlyingId,
      custodyVenueRef: venueId,
      custodyModel: 'ctf_conditional_token',
      decimals: 6,
      chainId: 'eip155:137',
    },
  }];

  const instrumentMap = new Map();
  const marketMap = new Map();
  const regimeMap = new Map();
  const timeSeriesPoints = [];
  let skippedMissingBookTimestampCount = 0;

  const upsertLegMarket = ({ eventId, underlyingId, leg, outcomeId, ruleBasisRiskLevel = 'low' }) => {
    const instId = `src:inst:poly:${slug(leg.market_id, 48)}`;
    const mktId = `src:market:poly:${slug(leg.market_id, 48)}`;
    const regId = `src:regime:poly:${slug(leg.market_id, 48)}:latest`;
    const cleanOutcomeId = trimOutcomeLabel(outcomeId);

    const feeRate = Number.isFinite(Number(leg.fee_rate)) && Number(leg.fee_rate) >= 0
      ? Math.min(1.0, Number(leg.fee_rate))
      : 0.05;
    const feePpm = Math.min(1_000_000, Math.max(0, Math.round(feeRate * 1_000_000)));

    if (!instrumentMap.has(instId)) {
      instrumentMap.set(instId, {
        key: instId,
        properties: {
          title: String(leg.question || instId),
          underlyingRef: underlyingId,
          productKind: 'prediction_outcome',
          payoffShape: 'binary_event',
          status: 'trading',
          predictionSpec: {
            eventId: String(eventId || underlyingId),
            marketId: String(leg.market_id || mktId),
            outcomeId: cleanOutcomeId,
            ...(leg.condition_id ? { conditionId: String(leg.condition_id) } : {}),
            ...(leg.yes_token_id ? { tokenId: String(leg.yes_token_id) } : {}),
            resolutionOracle: 'uma_optimistic_oracle',
            ruleBasisRiskLevel,
            rulesDigest: sha256Canonical({ market_id: leg.market_id, question: leg.question }),
            resolutionState: 'open',
          },
        },
      });
    }
    if (!marketMap.has(mktId)) {
      const tickSizeStr = decUnsigned(leg.tick_size ?? 0.01, '0.01');
      const minQtyStr = decUnsigned(leg.min_order_size ?? 5.0, '5');
      marketMap.set(mktId, {
        key: mktId,
        properties: {
          title: String(leg.question || mktId),
          instrumentRef: instId,
          venueRef: venueId,
          baseUnitRef: settlementUnitId,
          quoteUnitRef: settlementUnitId,
          venueSymbol: String(leg.yes_token_id || leg.market_id),
          status: 'trading',
          marketMechanism: 'ctf_clob',
          timeRegime: 'continuous_clob',
          feePpm,
          priceSeriesRef: {
            sync: 'market-mid-price',
            seriesId: mktId,
            valueKind: 'numeric',
            unit: 'quote_price',
          },
          precisionSpec: {
            tickSize: tickSizeStr,
            lotSize: '0.01',
            minOrderQty: minQtyStr,
            minNotional: minQtyStr,
            priceFloor: '0.001',
            priceCeiling: '0.999',
          },
        },
      });
    }

    // Retain validated per-book CLOB timestamp for eventAt so stale books are NEVER
    // refreshed with captured_utc_ms; keep arrival time separate in knownAt.
    const bookEventIso = resolveBookEventIso(leg);
    if (!bookEventIso) {
      skippedMissingBookTimestampCount += 1;
      return { instId, mktId };
    }

    const bidNum = Number(leg.best_bid);
    const askNum = Number(leg.best_ask);
    const midNum = Number(leg.mid);
    const spreadBps = Number.isFinite(bidNum) && Number.isFinite(askNum) && askNum > bidNum
      ? Number(((askNum - bidNum) * 10_000).toFixed(2))
      : 0;

    regimeMap.set(regId, {
      key: regId,
      properties: {
        title: `Polymarket L2 Regime ${slug(leg.market_id, 32)}`,
        marketRef: mktId,
        regimeState: 'normal',
        bidPrice: decUnsigned(bidNum, '0'),
        askPrice: decUnsigned(askNum, '0'),
        midPrice: decUnsigned(midNum, '0'),
        spreadBps,
        pricingSurface: {
          markPrice: decUnsigned(midNum, '0'),
          volume24hUsd: Math.max(0, Number(leg.volume_24h_usd || 0)),
        },
        eventAt: bookEventIso,
        knownAt: nowIso,
        sourceSystem: STREAM_NAME,
        evidenceDigest: frameSha256,
      },
    });
    timeSeriesPoints.push({
      sync: 'market-mid-price',
      datasource: 'MarketSource',
      seriesId: mktId,
      ts: bookEventIso,
      value: midNum,
    });
    return { instId, mktId };
  };

  // 1. Project NegRisk multi-outcome mutually exclusive events
  for (const basket of frame.negrisk_baskets || []) {
    const slugDigest8 = createHash('sha256').update(String(basket.event_slug || '')).digest('hex').slice(0, 8);
    const uId = `src:underlying:poly:negrisk:${slug(basket.event_slug, 39)}-${slugDigest8}`;
    const outcomeSpace = (basket.legs || []).map((l) => trimOutcomeLabel(l.question, l.market_id));
    if (basket.missing_leg_count > 0) {
      for (let i = 0; i < basket.missing_leg_count; i += 1) {
        outcomeSpace.push(`UNQUOTED_OUTCOME_${i + 1}`);
      }
    }
    if (basket.neg_risk_augmented) {
      outcomeSpace.push('PLACEHOLDER_AUGMENTED_OUTCOME');
    }
    underlyingMap.set(uId, {
      key: uId,
      properties: {
        title: String(basket.event_title || basket.event_slug),
        symbol: slug(basket.event_slug, 32).toUpperCase(),
        kind: 'world_event',
        assetClass: 'prediction_market',
        eventOutcomeSpace: outcomeSpace,
        ...(basket.end_date ? { expectedResolutionAt: basket.end_date } : {}),
      },
    });
    const riskLevel = basket.complete_exhaustive ? 'low' : 'high';
    for (const leg of basket.legs || []) {
      upsertLegMarket({
        eventId: basket.event_slug,
        underlyingId: uId,
        leg,
        outcomeId: trimOutcomeLabel(leg.question, leg.market_id),
        ruleBasisRiskLevel: riskLevel,
      });
    }
  }

  // 2. Project Implication Ladder events (Underlying.impliesRefs: child => parent)
  for (const pair of frame.implication_pairs || []) {
    const cId = `src:underlying:poly:thresh:${slug(pair.child_market.market_id, 48)}`;
    const pId = `src:underlying:poly:thresh:${slug(pair.parent_market.market_id, 48)}`;

    if (!underlyingMap.has(pId)) {
      underlyingMap.set(pId, {
        key: pId,
        properties: {
          title: String(pair.parent_market.question || pId),
          symbol: `${slug(pair.event_slug, 20).toUpperCase()}_${pair.direction.toUpperCase()}_${pair.parent_threshold}`,
          kind: 'world_event',
          assetClass: 'prediction_market',
          expectedResolutionAt: pair.end_date,
          impliesRefs: [],
        },
      });
    }
    const existingChild = underlyingMap.get(cId);
    const childImplies = new Set(existingChild?.properties?.impliesRefs || []);
    childImplies.add(pId);
    underlyingMap.set(cId, {
      key: cId,
      properties: {
        title: String(pair.child_market.question || cId),
        symbol: `${slug(pair.event_slug, 20).toUpperCase()}_${pair.direction.toUpperCase()}_${pair.child_threshold}`,
        kind: 'world_event',
        assetClass: 'prediction_market',
        expectedResolutionAt: pair.end_date,
        impliesRefs: [...childImplies],
      },
    });
    upsertLegMarket({ eventId: pair.event_slug, underlyingId: cId, leg: pair.child_market, outcomeId: 'YES' });
    upsertLegMarket({ eventId: pair.event_slug, underlyingId: pId, leg: pair.parent_market, outcomeId: 'YES' });
  }

  const programs = [{
    key: programId,
    properties: {
      title: 'Polymarket Combinatorial & Logical Constraint Coherence Scanner (Route A)',
      archetype: 'SynchronizedMultiLeg',
      paradigm: 'prediction_parity',
      objective: 'Detect complete NegRisk mutual-exclusion basket mispricings (CTF split/merge & 0-fee maker coherence) and monotonic implication ladder violations under strict PIT and V2 parabolic fee accounting (SHADOW_ONLY_ZERO_REAL_MONEY)',
      applicableRegimes: ['normal'],
      executionRules: {
        toxicityGuardMode: 'halt_mandate',
        legFailurePolicy: 'passive_flatten',
        maxLegUnhedgedMs: 2000,
      },
      codeDigest: frameSha256,
      knownAt: nowIso,
    },
  }];

  const orderedBatches = [
    ['ExecutionVenueSource', venues],
    ['SettlementUnitSource', settlementUnits],
    ['UnderlyingSource', [...underlyingMap.values()]],
    ['InstrumentSource', [...instrumentMap.values()]],
    ['MarketSource', [...marketMap.values()]],
    ['MarketRegimeSource', [...regimeMap.values()]],
    ['PlaybookProgramSource', programs],
  ];

  // Defense-in-depth: guarantee ZERO simulated ledger sources ever enter orderedBatches
  for (const [src] of orderedBatches) {
    if (FORBIDDEN_LEDGER_SET.has(src)) {
      throw new Error(`Ontology storage boundary violation [${STREAM_NAME}]: forbidden ledger source ${src}`);
    }
  }

  return {
    ontologyVersion: '3.9.0',
    nowIso,
    observedIso,
    updatedAt: observedIso,
    frameSha256,
    programId,
    skippedMissingBookTimestampCount,
    orderedBatches,
    timeSeriesPoints,
  };
}

/**
 * Evaluate projected batches in-process directly through MondayV3's native
 * `ScanCombinatorialPredictionOpportunities` query (zero mocks, real V3 logic).
 */
export async function evaluateCombinatorialInLocalV3Engine(built, scanOptions = {}) {
  const byType = {
    ExecutionVenue: [],
    Underlying: [],
    Instrument: [],
    Market: [],
    MarketRegime: [],
  };
  const srcToType = {
    ExecutionVenueSource: 'ExecutionVenue',
    UnderlyingSource: 'Underlying',
    InstrumentSource: 'Instrument',
    MarketSource: 'Market',
    MarketRegimeSource: 'MarketRegime',
  };
  for (const [src, rows] of built.orderedBatches || []) {
    const type = srcToType[src];
    if (!type) continue;
    for (const r of rows) {
      byType[type].push({ ref: { type, id: r.key }, properties: r.properties });
    }
  }
  const objects = {
    async query({ type }) {
      return { items: byType[type] || [], nextCursor: null };
    },
  };
  return v3Queries.ScanCombinatorialPredictionOpportunities(
    {
      asOf: built.nowIso,
      executionVenueCode: 'polymarket',
      includeRejected: true,
      ...scanOptions,
    },
    { objects },
  );
}

export async function main(argv = process.argv.slice(2), env = process.env) {
  const { sink, etlDir } = resolveShadowSinkMode(argv, env);
  let stateDir = env.MONDAY_POLY_COMB_STATE_DIR || '';
  for (let i = 0; i < argv.length; i += 1) {
    if (argv[i] === '--state-dir') stateDir = argv[++i];
  }
  if (!stateDir) {
    throw new Error('Usage: node polymarket_combinatorial_to_v3.mjs --state-dir <dir> [--sink=research-etl|control-plane-v3] [--etl-dir=<dir>] [--push-foundry-timeseries] [--push-foundry-market-quotes]');
  }
  const { frameCount, latestFrame } = loadVerifiedCombinatorialSnapshots(stateDir);
  const built = buildCombinatorialV3Batches(latestFrame, Date.now());
  const localScan = await evaluateCombinatorialInLocalV3Engine(built);

  if (sink === 'control-plane-v3') {
    const foundryUrl = env.MONDAY_FOUNDRY_URL || 'http://127.0.0.1:4780';
    const token = env.FOUNDRY_TOKEN_FILE
      ? readFileSync(env.FOUNDRY_TOKEN_FILE, 'utf8').trim()
      : (env.FOUNDRY_TOKEN || '');
    if (!token) {
      throw new Error('FOUNDRY_TOKEN_FILE or FOUNDRY_TOKEN is required for --sink=control-plane-v3');
    }
    const pushed = await pushSanitizedControlPlaneToV3({
      foundryUrl,
      token,
      built,
      stream: STREAM_NAME,
      etlDir,
      host: 'gcp-tyo-control-plane',
      org: env.FOUNDRY_ORG || 'monday',
      ontology: env.FOUNDRY_ONTOLOGY || 'MondayV3',
      pushFoundryTimeSeries: argv.includes('--push-foundry-timeseries'),
      pushFoundryMarketQuotes: argv.includes('--push-foundry-market-quotes'),
    });
    console.log(JSON.stringify({ ok: true, frameCount, ...pushed, localScan }, null, 2));
    return;
  }

  if (sink !== 'research-etl') {
    throw new Error(`Ontology storage boundary violation [${STREAM_NAME}]: unsupported sink '${sink}'`);
  }
  const etlReceipt = writeShadowResearchEtlSnapshot(built, {
    stream: STREAM_NAME,
    etlDir,
    host: 'local-research-probe',
  });
  console.log(JSON.stringify({
    ok: true,
    mode: 'local_v3_combinatorial_scan_and_etl',
    frameCount,
    frameSha256: built.frameSha256,
    skippedMissingBookTimestampCount: built.skippedMissingBookTimestampCount,
    batchSummary: Object.fromEntries(built.orderedBatches.map(([s, rows]) => [s, rows.length])),
    etlReceipt,
    localScan,
  }, null, 2));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((err) => {
    console.error(err instanceof Error ? err.stack || err.message : String(err));
    process.exit(1);
  });
}
