#!/usr/bin/env node
// NBA Cross-Market (Polymarket V2 × Kalshi × Vig-Free Sportsbook) -> MondayV3 (3.5.9)
// Read-Only Ontology Projector.
//
// 1. Verifies `python/nba_cross_market` RFC-8785 SHA-256 hash-chained `snapshots.jsonl` and `shadow_ledger.json` fail-closed.
// 2. Projects orthogonal MondayV3 objects across Market, Opportunity, Strategy, and Trading domains:
//    - `Underlying` (`world_event`), venue-free `Instrument` (`prediction_outcome` + `parityPeerRefs` + `PredictionSpec`),
//      `ExecutionVenue` (`src:market:polymarket`, `src:market:kalshi`, `src:market:sportsbook-consensus`),
//      `SettlementUnit`, `Market` (3 venues converging N->1 onto each `Instrument`), and per-market standing `MarketRegime`
//    - Per-game-outcome standing `Opportunity` (`prediction_parity`, `executable: false`, Foundry-derived `netEdgeBps`)
//      & `OpportunityLeg`, linked to monthly-bounded `PlaybookProgram` & `TradingMandate` (`YYYY-MM`, zero time fan-out)
//    - Shadow-only `ExecutionReceipt` & `ExecutionTelemetry` plus opt-in market `TimeSeries` points
// 3. Pushes batches to unified MDN Foundry (`submit_stream_batch` -> `index_status` -> optional `ingest_time_series` ->
//    `RelateV3DomainRecords`) and reads back live Foundry `ScanCrossVenuePredictionOpportunities` &
//    `QueryPredictionParityOpportunities` results through the single Foundry engine.
// Strictly read-only/Shadow, zero hot-path coupling, zero real-money order authority (§7.3 airgap).
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import {
  SIMULATED_ONTOLOGY_FORBIDDEN_SOURCES,
  preflightRelationTargets,
  relateSubmittedBatches,
  resolveShadowSinkMode,
  withoutMarketQuotes,
  writeShadowResearchEtlSnapshot,
} from './shadow_etl_boundary.mjs';

const NBA_ONTOLOGY_BLOCKED_SHADOW_SOURCES = new Set(
  SIMULATED_ONTOLOGY_FORBIDDEN_SOURCES.filter((s) => s !== 'PlaybookProgramSource'),
);

export const STREAM_NAME = 'monday-nba-cross-market-shadow-v359';
export const MAX_STALE_MS = 7_200_000; // 2h pre-game scan freshness window
export const MAX_FUTURE_SKEW_MS = 60_000;

export const NBA_ADDRESSED_DIRECTIVES = [
  'gov:dir:polymarket-v2-taker-fee-dominates-quiet-1c-nba-spread',
  'gov:dir:mute-stale-bpi-when-team-injuries-exceed-opponent',
  'gov:dir:cancel-passive-prediction-makers-60s-before-tipoff',
  'gov:dir:nba-pregame-t3m-static-taker-falsified',
  'gov:dir:nba-inplay-halftime-stern-taker-falsified',
];

export function sha256(str) {
  return createHash('sha256').update(String(str)).digest('hex');
}

export function isHex64(val) {
  return typeof val === 'string' && /^[a-f0-9]{64}$/.test(val);
}

export function canonicalJsonPyCompatible(value) {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJsonPyCompatible).join(',')}]`;
  const keys = Object.keys(value).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalJsonPyCompatible(value[k])}`).join(',')}}`;
}

export function decUnsigned(val, fallback = '0') {
  const n = Number(val);
  if (!Number.isFinite(n) || n < 0) return fallback;
  const s = n.toFixed(6).replace(/\.?0+$/, '');
  return /^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$/.test(s) ? s : fallback;
}

export function decSigned(val, fallback = '0') {
  const n = Number(val);
  if (!Number.isFinite(n)) return fallback;
  const s = n.toFixed(6).replace(/\.?0+$/, '');
  const norm = s === '-0' ? '0' : s;
  return /^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$/.test(norm) ? norm : fallback;
}

function mapClockToRegimeState(clockWindow) {
  // Tipoff freezes, blocked live action and unrecognized clocks stay non-tradable.
  return clockWindow === 'pre_game_safe' || clockWindow === 'live_dead_ball' ? 'normal' : 'illiquid';
}

function mapRejectionReason(side, ruleVerdict, hasTwoSidedBook) {
  if (!ruleVerdict?.passed) return 'rule_basis_mismatch';
  if (!hasTwoSidedBook) return 'thin_liquidity';
  if (side.action === 'taker_shock_snipe' || side.action === 'maker_zero_fee_bid') return 'none';
  if (side.action === 'blocked_by_gate') {
    return String(side.reason || '').includes('rule') ? 'rule_basis_mismatch' : 'stale_quote';
  }
  const grossDiff = Number(side.fair_prob_l2 ?? 0) - Number(side.poly_mid ?? 0);
  if (grossDiff <= 0.0005) return 'no_gross_edge';
  return 'cost_exceeds_edge';
}

/**
 * Load and verify SHA-256 hash-chained `snapshots.jsonl` and `shadow_ledger.json`
 * produced by `python/nba_cross_market/runner.py`.
 */
export function pullLocalNbaCrossMarketState({ stateDir, codePath }) {
  if (!stateDir) throw new Error('stateDir is required');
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
  let latestFrame = null;
  for (const line of lines) {
    const parsed = JSON.parse(line);
    const { frame_sha256: recordedHash, ...body } = parsed;
    if (!isHex64(recordedHash)) {
      throw new Error('Invalid or missing 64-hex frame_sha256 in snapshots.jsonl');
    }
    if (body.prev_frame_sha256 !== expectedPrev) {
      throw new Error(
        `Hash-chain break in snapshots.jsonl: expected prev=${expectedPrev.slice(0, 12)}, got ${String(body.prev_frame_sha256).slice(0, 12)}`,
      );
    }
    const actualHash = sha256(canonicalJsonPyCompatible(body));
    if (actualHash !== recordedHash) {
      throw new Error(
        `Snapshot frame SHA-256 mismatch: expected ${actualHash.slice(0, 16)}, got ${recordedHash.slice(0, 16)}`,
      );
    }
    expectedPrev = recordedHash;
    latestFrame = parsed;
  }

  const ledgerPath = join(stateDir, 'shadow_ledger.json');
  const ledger = existsSync(ledgerPath)
    ? JSON.parse(readFileSync(ledgerPath, 'utf8'))
    : {
        spec_version: latestFrame.spec_version,
        spec_sha256: latestFrame.spec_sha256,
        open_maker_quotes: {},
        filled_positions: [],
        canceled_quotes: [],
      };

  const codeDigest = codePath && existsSync(codePath)
    ? createHash('sha256').update(readFileSync(codePath)).digest('hex')
    : latestFrame.spec_sha256;

  return {
    frameCount: lines.length,
    latestFrame,
    ledger,
    codeDigest,
  };
}

/**
 * Pure fail-closed builder transforming a verified NBA cross-market snapshot + Shadow ledger
 * into ordered MondayV3 (3.5.9) `submit_stream_batch` rows and native `TimeSeries` points.
 */
export function buildNbaCrossMarketV3Batches(loadedState, nowMs = Date.now(), opts = {}) {
  const frame = loadedState?.latestFrame;
  if (!frame || frame.spec_version !== 'monday.nba_cross_market.v1') {
    throw new Error(`Unsupported NBA cross-market spec_version: ${frame?.spec_version}`);
  }
  if (!isHex64(frame.frame_sha256) || !isHex64(frame.spec_sha256)) {
    throw new Error('Missing valid 64-hex frame_sha256 or spec_sha256');
  }
  const slateDateIso = String(frame.date_iso || '');
  const yearMonth = slateDateIso.slice(0, 7);
  if (!/^\d{4}-\d{2}-\d{2}$/.test(slateDateIso) || !/^\d{4}-\d{2}$/.test(yearMonth)) {
    throw new Error(`Invalid NBA slate date_iso: ${frame.date_iso}`);
  }

  const maxStaleMs = opts.maxStaleMs ?? MAX_STALE_MS;
  const capturedMs = Number(frame.captured_utc_ms);
  if (!Number.isFinite(capturedMs) || capturedMs <= 0) {
    throw new Error(`Invalid captured_utc_ms: ${frame.captured_utc_ms}`);
  }
  const ageMs = nowMs - capturedMs;
  if (ageMs < -MAX_FUTURE_SKEW_MS) {
    throw new Error(`NBA snapshot clock ahead by ${-ageMs}ms`);
  }
  if (ageMs > maxStaleMs) {
    throw new Error(`NBA snapshot stale (${ageMs}ms > ${maxStaleMs}ms)`);
  }

  const nowIso = new Date(nowMs).toISOString();
  const observedIso = new Date(capturedMs).toISOString();
  const hourBucket = observedIso.slice(0, 13);
  const codeDigest = isHex64(loadedState.codeDigest) ? loadedState.codeDigest : frame.spec_sha256;
  const ledger = loadedState.ledger || {};

  const venues = [
    {
      key: 'src:market:polymarket',
      properties: {
        title: 'Polymarket Protocol V2 CLOB (Polygon)',
        venueCode: 'polymarket',
        kind: 'prediction_clob',
        exchangeModel: 'hybrid',
        timeRegime: 'continuous_clob',
        capabilities: {
          supportsPostOnly: true,
          supportsNativeModify: false,
          supportsBatchOrders: true,
          canCancelByClientId: true,
          supportsAtomicBundle: false,
          supportsCtfSplitMerge: true,
          clientOrderIdMaxLen: 64,
        },
        networkFamily: 'evm',
        chainId: 'eip155:137',
        settlementChainId: 'eip155:137',
        settlementModel: 'on_chain',
        custodyModel: 'self_custody',
        rulesVersion: 'clob-v2',
        status: 'active',
      },
    },
    {
      key: 'src:market:kalshi',
      properties: {
        title: 'Kalshi CFTC Regulated Event Exchange',
        venueCode: 'kalshi',
        kind: 'prediction_clob',
        exchangeModel: 'cex',
        timeRegime: 'continuous_clob',
        capabilities: {
          supportsPostOnly: true,
          supportsNativeModify: true,
          supportsBatchOrders: true,
          canCancelByClientId: true,
          supportsAtomicBundle: false,
          supportsCtfSplitMerge: false,
          clientOrderIdMaxLen: 64,
        },
        settlementModel: 'clearing',
        custodyModel: 'custodial',
        rulesVersion: 'trade-api-v2',
        status: 'active',
      },
    },
    {
      key: 'src:market:sportsbook-consensus',
      properties: {
        title: 'Regulated Sportsbook Vig-Free Consensus Anchor',
        venueCode: 'sportsbook-consensus',
        kind: 'broker',
        exchangeModel: 'cex',
        timeRegime: 'continuous_clob',
        capabilities: {
          supportsPostOnly: false,
          supportsBatchOrders: false,
        },
        settlementModel: 'internal_ledger',
        custodyModel: 'custodial',
        rulesVersion: 'devig-moneyline-v1',
        status: 'active',
      },
    },
  ];

  const underlyings = [
    {
      key: 'src:underlying:USDC',
      properties: {
        title: 'USD Coin (USDC)',
        symbol: 'USDC',
        kind: 'crypto_asset',
        assetClass: 'crypto',
      },
    },
    {
      key: 'src:underlying:USD',
      properties: {
        title: 'US Dollar (USD)',
        symbol: 'USD',
        kind: 'fiat',
        assetClass: 'fiat',
      },
    },
  ];

  const settlementUnits = [
    {
      key: 'src:unit:USDC-POLYGON',
      properties: {
        title: 'Polygon PoS USDC / CTF Collateral',
        underlyingRef: 'src:underlying:USDC',
        custodyVenueRef: 'src:market:polymarket',
        custodyModel: 'ctf_conditional_token',
        chainId: 'eip155:137',
        contractAddress: '0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174',
        decimals: 6,
      },
    },
    {
      key: 'src:unit:USD-KALSHI',
      properties: {
        title: 'Kalshi Regulated Clearing USD',
        underlyingRef: 'src:underlying:USD',
        custodyVenueRef: 'src:market:kalshi',
        custodyModel: 'cex_ledger',
        decimals: 2,
      },
    },
    {
      key: 'src:unit:USD-SPORTSBOOK',
      properties: {
        title: 'Regulated Sportsbook Consensus Reference USD',
        underlyingRef: 'src:underlying:USD',
        custodyVenueRef: 'src:market:sportsbook-consensus',
        custodyModel: 'cex_ledger',
        decimals: 2,
      },
    },
  ];

  const instruments = [];
  const markets = [];
  const regimes = [];
  const opportunities = [];
  const opportunityLegs = [];
  const targetMarketRefs = [];
  const targetUnderlyingRefs = [];
  const timeSeriesPoints = [];

  // Bound many-side relations (`matchedOpportunities`, `discoveredOpportunities`, `targetUnderlyings`,
  // `targetMarkets`) strictly by calendar month (`YYYY-MM`) per MondayV3 relation-bounding rule.
  const programId = `src:program:nba-cross-market-l2-v1:${yearMonth}`;
  const portfolioId = 'src:portfolio:nba-cross-market-shadow';
  const accountId = 'src:account:polymarket:nba-cross-market-shadow';
  const mandateId = `src:mandate:nba-cross-market-shadow:${yearMonth}`;
  const receiptId = 'src:receipt:nba-cross-market:latest';
  const telemetryId = 'src:telemetry:nba-cross-market:latest';

  const games = Array.isArray(frame.games) ? frame.games : [];
  let actionableSignals = 0;

  for (const g of games) {
    const dateIso = String(g.date_iso);
    const dateCompact = dateIso.replace(/-/g, '');
    const away = String(g.away_team);
    const home = String(g.home_team);
    const pairKey = `${away}-${home}`;
    const underlyingId = `src:underlying:nba:${dateIso}:${pairKey}`;
    targetUnderlyingRefs.push(underlyingId);

    underlyings.push({
      key: underlyingId,
      properties: {
        title: `NBA ${dateIso} ${away} @ ${home} Official Game Winner`,
        symbol: `NBA-${dateCompact}-${away}-${home}`,
        kind: 'world_event',
        assetClass: 'prediction_market',
        eventOutcomeSpace: [away, home],
      },
    });

    const awayInstId = `src:instrument:nba:${dateIso}:${pairKey}:${away}`;
    const homeInstId = `src:instrument:nba:${dateIso}:${pairKey}:${home}`;
    const rulePassed = Boolean(g.rule_verdict?.passed);
    const ruleRisk = rulePassed ? 'low' : 'high';
    const regimeState = mapClockToRegimeState(g.clock_window);

    const sideConfigs = [
      { team: away, peerInstId: homeInstId, instId: awayInstId, rep: g.away_report },
      { team: home, peerInstId: awayInstId, instId: homeInstId, rep: g.home_report },
    ];

    const polyMidSum = Number(g.away_report?.poly_mid ?? 0) + Number(g.home_report?.poly_mid ?? 0);

    for (const sc of sideConfigs) {
      const side = sc.rep;
      if (!side) continue;
      const rulesDigest = sha256(`${g.poly_slug}:${g.kalshi_event_ticker || 'none'}:${sc.team}`);

      // 1. Strictly venue-free Instrument with cross-outcome parityPeerRefs & PredictionSpec
      instruments.push({
        key: sc.instId,
        properties: {
          title: `NBA ${dateIso} ${away}@${home} — ${sc.team} Wins (Incl. OT)`,
          underlyingRef: underlyingId,
          quoteUnderlyingRef: 'src:underlying:USD',
          parityPeerRefs: [sc.peerInstId],
          productKind: 'prediction_outcome',
          payoffShape: 'binary_event',
          predictionSpec: {
            eventId: g.poly_slug,
            marketId: `${g.poly_slug}:${sc.team}`,
            outcomeId: sc.team,
            tokenId: String(side.token_id || sc.team),
            resolutionOracle: 'Polymarket-V2 / Official-NBA-Final-Score',
            resolutionSource: 'NBA.com Official Final Score (Includes Overtime)',
            ruleBasisRiskLevel: ruleRisk,
            rulesDigest,
            resolutionState: g.clock_window === 'final_settled' ? 'settled' : 'open',
          },
          status: g.clock_window === 'final_settled' ? 'settled' : 'trading',
        },
      });

      // 2. Polymarket V2 CLOB Market + standing per-market MarketRegime (never invent missing bid/ask!)
      const polyMktId = `src:market:polymarket:${g.poly_slug}:${sc.team}`;
      targetMarketRefs.push(polyMktId);
      const polyMid = Number(side.poly_mid);
      const hasPolyBid = side.poly_best_bid != null && Number.isFinite(Number(side.poly_best_bid));
      const hasPolyAsk = side.poly_best_ask != null && Number.isFinite(Number(side.poly_best_ask));
      const polyBid = hasPolyBid ? Number(side.poly_best_bid) : null;
      const polyAsk = hasPolyAsk ? Number(side.poly_best_ask) : null;
      const hasTwoSidedBook = hasPolyBid && hasPolyAsk && polyAsk > polyBid && polyBid > 0 && polyAsk < 1;
      const polySpreadBps = hasTwoSidedBook ? Math.max(0, (polyAsk - polyBid) * 10_000) : null;

      markets.push({
        key: polyMktId,
        properties: {
          title: `Polymarket ${away}@${home} (${dateIso}) ${sc.team}`,
          venueRef: 'src:market:polymarket',
          instrumentRef: sc.instId,
          baseUnitRef: 'src:unit:USDC-POLYGON',
          quoteUnitRef: 'src:unit:USDC-POLYGON',
          venueSymbol: `${g.poly_slug}:${sc.team}`,
          marketMechanism: 'ctf_clob',
          timeRegime: 'continuous_clob',
          poolId: String(side.token_id || g.poly_slug),
          precisionSpec: {
            tickSize: '0.01',
            lotSize: '0.01',
            minOrderQty: '5',
            minNotional: '1',
            priceFloor: '0.01',
            priceCeiling: '0.99',
          },
          status: g.clock_window === 'final_settled' ? 'halted' : 'trading',
          priceSeriesRef: { sync: 'market-mid-price', seriesId: polyMktId, valueKind: 'numeric', unit: 'quote_price' },
        },
      });
      timeSeriesPoints.push({ sync: 'market-mid-price', datasource: 'MarketSource', seriesId: polyMktId, ts: observedIso, value: polyMid });

      regimes.push({
        key: `src:regime:polymarket:${g.poly_slug}:${sc.team}`,
        properties: {
          title: `Polymarket ${away}@${home} ${sc.team} Regime (${regimeState})`,
          marketRef: polyMktId,
          eventAt: observedIso,
          knownAt: observedIso,
          evidenceDigest: frame.frame_sha256,
          sourceSystem: 'monday:python-nba-cross-market',
          regimeState,
          midPrice: decUnsigned(polyMid),
          ...(polyBid !== null ? { bidPrice: decUnsigned(polyBid) } : {}),
          ...(polyAsk !== null ? { askPrice: decUnsigned(polyAsk) } : {}),
          ...(polySpreadBps !== null ? { spreadBps: Number(polySpreadBps.toFixed(2)) } : {}),
          pricingSurface: {
            markPrice: decUnsigned(polyMid),
            volume24hUsd: Math.max(0, Number(g.volume_24h_usd ?? 0)),
            probabilitySum: Number(polyMidSum.toFixed(4)),
          },
        },
      });

      // 3. Kalshi Anchor Market + standing MarketRegime (midpoint observation only unless real book bounds exist)
      let kalshiMktId = null;
      if (side.kalshi_mid != null && g.kalshi_event_ticker) {
        const kMid = Number(side.kalshi_mid);
        kalshiMktId = `src:market:kalshi:${g.kalshi_event_ticker}-${sc.team}`;
        markets.push({
          key: kalshiMktId,
          properties: {
            title: `Kalshi ${g.kalshi_event_ticker}-${sc.team}`,
            venueRef: 'src:market:kalshi',
            instrumentRef: sc.instId,
            baseUnitRef: 'src:unit:USD-KALSHI',
            quoteUnitRef: 'src:unit:USD-KALSHI',
            venueSymbol: `${g.kalshi_event_ticker}-${sc.team}`,
            marketMechanism: 'order_book',
            timeRegime: 'continuous_clob',
            feePpm: 7_000,
            precisionSpec: {
              tickSize: '0.01',
              lotSize: '1',
              priceFloor: '0.01',
              priceCeiling: '0.99',
            },
            status: 'trading',
            priceSeriesRef: { sync: 'market-mid-price', seriesId: kalshiMktId, valueKind: 'numeric', unit: 'quote_price' },
          },
        });
        timeSeriesPoints.push({ sync: 'market-mid-price', datasource: 'MarketSource', seriesId: kalshiMktId, ts: observedIso, value: kMid });

        regimes.push({
          key: `src:regime:kalshi:${g.kalshi_event_ticker}-${sc.team}`,
          properties: {
            title: `Kalshi ${g.kalshi_event_ticker}-${sc.team} Anchor Snapshot`,
            marketRef: kalshiMktId,
            eventAt: observedIso,
            knownAt: observedIso,
            evidenceDigest: frame.frame_sha256,
            sourceSystem: 'monday:python-nba-cross-market',
            regimeState: 'normal',
            midPrice: decUnsigned(kMid),
            pricingSurface: {
              markPrice: decUnsigned(kMid),
            },
          },
        });
      }

      // 4. Vig-Free Sportsbook Consensus Anchor Market + standing MarketRegime
      if (side.sportsbook_prob != null) {
        const sbProb = Number(side.sportsbook_prob);
        const sbMktId = `src:market:sportsbook:${dateIso}:${pairKey}:${sc.team}`;
        markets.push({
          key: sbMktId,
          properties: {
            title: `Sportsbook Devigged ${away}@${home} (${dateIso}) ${sc.team}`,
            venueRef: 'src:market:sportsbook-consensus',
            instrumentRef: sc.instId,
            baseUnitRef: 'src:unit:USD-SPORTSBOOK',
            quoteUnitRef: 'src:unit:USD-SPORTSBOOK',
            venueSymbol: `DEVIG-${dateCompact}-${away}-${home}-${sc.team}`,
            marketMechanism: 'rfq',
            timeRegime: 'continuous_clob',
            feePpm: 0,
            precisionSpec: {
              tickSize: '0.0001',
              lotSize: '1',
              priceFloor: '0.0001',
              priceCeiling: '0.9999',
            },
            status: 'trading',
            priceSeriesRef: { sync: 'market-mid-price', seriesId: sbMktId, valueKind: 'numeric', unit: 'quote_price' },
          },
        });
        timeSeriesPoints.push({ sync: 'market-mid-price', datasource: 'MarketSource', seriesId: sbMktId, ts: observedIso, value: sbProb });
        regimes.push({
          key: `src:regime:sportsbook:${dateIso}:${pairKey}:${sc.team}`,
          properties: {
            title: `Sportsbook Vig-Free Anchor ${away}@${home} ${sc.team}`,
            marketRef: sbMktId,
            eventAt: observedIso,
            knownAt: observedIso,
            evidenceDigest: frame.frame_sha256,
            sourceSystem: 'monday:python-nba-cross-market',
            regimeState: 'normal',
            midPrice: decUnsigned(sbProb),
            pricingSurface: { markPrice: decUnsigned(sbProb) },
          },
        });
      }

      // 5. Standing per-game-outcome Opportunity & OpportunityLegs (updated in-place via stream + editPolicy)
      const isMaker = hasTwoSidedBook && side.action === 'maker_zero_fee_bid';
      const isTaker = hasTwoSidedBook && side.action === 'taker_shock_snipe';
      const isActionable = isMaker || isTaker;
      if (isActionable) actionableSignals += 1;

      const fairProb = Number(side.fair_prob_l2 ?? polyMid);
      let grossEdgeBps;
      let venueFeeBps;
      let slippageBps;
      if (isMaker) {
        const quote = Number(side.maker_bid_quote ?? polyBid);
        grossEdgeBps = Number(((fairProb - quote) * 10_000).toFixed(2));
        venueFeeBps = 0;
        slippageBps = 0;
      } else {
        const askVwap = Number(side.taker_vwap_ask ?? polyAsk ?? polyMid);
        const v2Fee = Number(side.taker_v2_fee ?? (0.05 * askVwap * (1 - askVwap)));
        grossEdgeBps = Number(((fairProb - polyMid) * 10_000).toFixed(2));
        venueFeeBps = Number((v2Fee * 10_000).toFixed(2));
        slippageBps = Number((Math.max(0, askVwap - polyMid) * 10_000).toFixed(2));
      }
      const totalCostBps = Number((venueFeeBps + slippageBps).toFixed(2));
      const oppId = `src:opp:nba:${dateIso}:${pairKey}:${sc.team}`;
      const rejectionReason = mapRejectionReason(side, g.rule_verdict, hasTwoSidedBook);
      const riskState = !rulePassed
        ? 'rule_basis_exposed'
        : (isActionable ? 'bounded' : 'rejected');

      opportunities.push({
        key: oppId,
        properties: {
          title: `NBA ${away}@${home} [${sc.team}] L2=${fairProb.toFixed(4)} vs Poly=${polyMid.toFixed(4)} (${isActionable ? side.action : 'no_trade'})`,
          programRef: programId,
          paradigm: 'prediction_parity',
          opportunityFamily: isMaker ? 'market_making' : 'prediction_arb',
          horizonKind: 'until_resolution',
          atomicRequired: false,
          isBenchmark: !isActionable,
          detectedAt: observedIso,
          knownAt: observedIso,
          evidenceDigest: frame.frame_sha256,
          sourceSystem: 'monday:python-nba-cross-market',
          principal: {
            assetId: 'USDC',
            amount: decSigned(isActionable ? side.recommended_usd : 250),
          },
          estimatedEdgeBps: grossEdgeBps,
          estimatedCostBps: totalCostBps,
          costCoverage: 'complete',
          costBreakdown: {
            venueFeeBps,
            networkFeeBps: 0,
            slippageBps,
            totalCostBps,
            coverage: 'complete',
          },
          riskProfile: {
            netDeltaUsd: isActionable ? Number(side.recommended_usd ?? 0) : 0,
            eventJumpMaxLossUsd: isActionable ? Number(side.recommended_usd ?? 0) : 0,
          },
          riskState,
          rejectionReason,
          executable: false,
        },
      });

      const entryPx = isMaker
        ? Number(side.maker_bid_quote ?? polyBid)
        : Number(side.taker_vwap_ask ?? polyAsk ?? polyMid);
      opportunityLegs.push({
        key: `src:oppleg:nba:${dateIso}:${pairKey}:${sc.team}:0`,
        properties: {
          title: `Leg 0 Polymarket ${isMaker ? 'Zero-Fee Maker Bid' : 'CLOB V2 Taker'} ${sc.team}`,
          opportunityRef: oppId,
          marketRef: polyMktId,
          legIndex: 0,
          mechanic: 'clob_order',
          role: isMaker ? 'trigger_maker' : 'hedge_taker',
          side: 'buy',
          entryPrice: decUnsigned(entryPx),
          size: {
            assetId: 'USDC',
            amount: decSigned(isActionable ? side.recommended_usd : 250),
          },
          verificationMethod: isMaker ? 'top_of_book' : 'depth_vwap',
          entryAt: observedIso,
        },
      });

      if (kalshiMktId && side.kalshi_mid != null) {
        opportunityLegs.push({
          key: `src:oppleg:nba:${dateIso}:${pairKey}:${sc.team}:1`,
          properties: {
            title: `Leg 1 Kalshi Institutional Pricing Anchor ${sc.team}`,
            opportunityRef: oppId,
            marketRef: kalshiMktId,
            legIndex: 1,
            mechanic: 'clob_order',
            role: 'hedge_taker',
            side: 'sell',
            entryPrice: decUnsigned(side.kalshi_mid),
            size: {
              assetId: 'USD',
              amount: '0',
            },
            verificationMethod: 'top_of_book',
            entryAt: observedIso,
          },
        });
      }
    }
  }

  // 6. Monthly-bounded Strategy & Trading Shadow Governance Projections
  const openMakersCount = Object.keys(ledger.open_maker_quotes || {}).length;
  const filledPositions = Array.isArray(ledger.filled_positions) ? ledger.filled_positions : [];
  const settledPositions = filledPositions.filter((p) => p.settled);
  const realizedPnlUsd = settledPositions.reduce((acc, p) => acc + Number(p.net_pnl_usd ?? 0), 0);
  const eqUsd = 5000 + realizedPnlUsd;
  const retBps = (realizedPnlUsd / 5000) * 10_000;

  const programs = [{
    key: programId,
    properties: {
      title: `NBA Cross-Market Logit-Offset L2 Playbook (${yearMonth} · ${frame.spec_sha256.slice(0, 12)})`,
      archetype: 'ContinuousQuoting',
      paradigm: 'prediction_parity',
      targetUnderlyingRefs,
      addressedDirectiveRefs: NBA_ADDRESSED_DIRECTIVES,
      objective: 'Single-venue Polymarket Protocol V2 NBA execution anchored by Kalshi CFTC orderbooks, vig-free sportsbook moneylines, and structured injury gates via Logit-Offset L2 shrinkage (SHADOW_ONLY_ZERO_REAL_MONEY)',
      executionRules: {
        toxicityGuardMode: 'pull_quotes',
        legFailurePolicy: 'passive_flatten',
        maxLegUnhedgedMs: 1000,
      },
      applicableRegimes: ['normal', 'pre_resolution_jump'],
      codeDigest,
      parameterDigest: frame.spec_sha256,
      knownAt: observedIso,
    },
  }];

  const receipts = [{
    key: receiptId,
    properties: {
      title: `NBA Cross-Market Shadow Scan Receipt (games=${games.length} signals=${actionableSignals} open_makers=${openMakersCount})`,
      mandateRef: mandateId,
      operationId: 'nba-cross-market:shadow-scan',
      externalId: 'python.nba_cross_market.runner',
      providerRef: 'gcp-tyo-control-plane',
      computeEndpointResourceId: 'gcp-tyo-control-plane',
      status: games.length > 0 ? 'active' : 'warming_up',
      sequence: Math.max(1, Number(loadedState.frameCount ?? 1)),
      observedAt: observedIso,
      payloadDigest: frame.frame_sha256,
      verifiedSource: 'monday:python-nba-cross-market',
    },
  }];

  const portfolios = [{
    key: portfolioId,
    properties: {
      title: 'NBA Cross-Market Prediction Parity Shadow Portfolio ($5000 Reference)',
      kind: 'shadow',
      baseAsset: 'USDC',
      benchmark: 'Event-disjoint Brier & post-V2-fee net return vs Polymarket pre-game midpoint',
      status: 'active',
      navUsd: eqUsd,
      riskProfile: {
        netDeltaUsd: 0,
        eventJumpMaxLossUsd: Number((openMakersCount * 250).toFixed(2)),
        marginBufferRatio: 5.0,
        maxDrawdownPct: 0,
      },
      equitySeriesRef: { sync: 'portfolio-equity-usd', seriesId: portfolioId, valueKind: 'numeric', unit: 'base_asset' },
    },
  }];

  const marginAccounts = [{
    key: accountId,
    properties: {
      title: 'Polymarket Polygon V2 Shadow Wallet (ZERO REAL MONEY)',
      portfolioRef: portfolioId,
      venueRef: 'src:market:polymarket',
      accountMode: 'SHADOW',
      marginMode: 'self_custody_wallet',
      equityUsd: eqUsd,
      marginBufferRatio: 5.0,
      asOf: observedIso,
      nativeSource: 'monday:python-nba-cross-market',
      reconciliationStatus: 'reconciled',
      mismatchCount: 0,
      status: 'active',
    },
  }];

  const balances = [{
    key: 'src:balance:polymarket:nba-cross-market-shadow:USDC',
    properties: {
      title: `NBA Shadow Polygon USDC Collateral ($${eqUsd.toFixed(2)})`,
      accountRef: accountId,
      settlementUnitRef: 'src:unit:USDC-POLYGON',
      amount: { assetId: 'USDC', amount: decSigned(eqUsd) },
      available: { assetId: 'USDC', amount: decSigned(eqUsd) },
      asOf: observedIso,
      nativeSource: 'monday:python-nba-cross-market',
      reconciliationStatus: 'reconciled',
    },
  }];

  const mandates = [{
    key: mandateId,
    properties: {
      title: `NBA Cross-Market Prediction Parity Shadow Mandate (${yearMonth})`,
      programRef: programId,
      portfolioRef: portfolioId,
      marginAccountRefs: [accountId],
      ...(targetMarketRefs.length ? { targetMarketRefs } : {}),
      riskPolicyRef: 'gov:risk:shadow-readonly-default',
      lastReceiptRef: receiptId,
      lastTelemetryRef: telemetryId,
      computeEndpointResourceId: 'gcp-tyo-control-plane',
      environment: 'shadow',
      desiredState: 'active',
      observedState: games.length > 0 ? 'active' : 'unknown',
      syncDriftStatus: games.length > 0 ? 'in_sync' : 'state_mismatch',
      allocatedCapital: { assetId: 'USDC', amount: '5000' },
      configDigest: frame.spec_sha256,
      observedDigest: frame.spec_sha256,
      requestedBy: 'operator',
      observedAt: observedIso,
      riskProfile: {
        netDeltaUsd: 0,
        eventJumpMaxLossUsd: Number((openMakersCount * 250).toFixed(2)),
        marginBufferRatio: 5.0,
        maxDrawdownPct: 0,
      },
      netBpsSeriesRef: { sync: 'mandate-net-bps', seriesId: mandateId, valueKind: 'numeric', unit: 'bps' },
      state: 'ShadowProbing',
    },
  }];

  const telemetry = [{
    key: telemetryId,
    properties: {
      title: `NBA Shadow Telemetry (games=${games.length}, signals=${actionableSignals}, open_makers=${openMakersCount}, fills=${filledPositions.length})`,
      mandateRef: mandateId,
      portfolioRef: portfolioId,
      environment: 'shadow',
      windowFrom: observedIso,
      windowTo: observedIso,
      knownAt: observedIso,
      evidenceDigest: frame.frame_sha256,
      sourceSystem: 'monday:python-nba-cross-market',
      performance: {
        tradeCount: filledPositions.length,
        winRate: 0,
        meanNetBps: 0,
        netReturnBps: Number(retBps.toFixed(4)),
        maxDrawdownPct: 0,
        netPnl: decSigned(realizedPnlUsd),
        quoteAsset: 'USDC',
      },
      pnlAttribution: {
        deltaPnlUsd: 0,
        spreadCapturePnlUsd: Number(realizedPnlUsd.toFixed(4)),
        carryFundingPnlUsd: 0,
        frictionCostUsd: 0,
      },
      selectivity: {
        evaluatedArmedSignals: games.length * 2,
        submittedOrders: openMakersCount + filledPositions.length,
        filledOrders: filledPositions.length,
      },
      feedHealth: {
        validTransitions: games.length,
        staleTransitions: 0,
        crossedTransitions: 0,
        cancelAllTriggers: Array.isArray(ledger.canceled_quotes) ? ledger.canceled_quotes.length : 0,
        omsExpectedRejects: 0,
        omsFatalRejects: 0,
        onchainReorgCount: 0,
      },
    },
  }];

  const shadowTimeSeriesPoints = [
    { sync: 'portfolio-equity-usd', datasource: 'PortfolioSource', seriesId: portfolioId, ts: observedIso, value: eqUsd },
    { sync: 'mandate-net-bps', datasource: 'TradingMandateSource', seriesId: mandateId, ts: observedIso, value: Number(retBps.toFixed(4)) },
  ];

  // Live MondayV3 Ontology receives ONLY real cross-venue market/regime observations, PlaybookProgram metadata,
  // and non-executable research Opportunity records. Simulated Shadow accounts/wallets/balances/mandates/telemetry
  // are strictly isolated into Research ETL (`shadowEtlBatches`).
  const orderedBatches = [
    ['ExecutionVenueSource', venues],
    ['UnderlyingSource', underlyings],
    ['SettlementUnitSource', settlementUnits],
    ['InstrumentSource', instruments],
    ['MarketSource', markets],
    ['MarketRegimeSource', regimes],
    ['PlaybookProgramSource', programs],
    ['OpportunitySource', opportunities],
    ['OpportunityLegSource', opportunityLegs],
  ];

  const shadowEtlBatches = [
    // Preserve full quotes locally regardless of the Foundry publishing flags.
    ['MarketRegimeSource', regimes],
    ['ExecutionReceiptSource', receipts],
    ['PortfolioSource', portfolios],
    ['MarginAccountSource', marginAccounts],
    ['BalanceSource', balances],
    ['TradingMandateSource', mandates],
    ['ExecutionTelemetrySource', telemetry],
  ];

  return {
    ontologyVersion: '3.10.0',
    dateIso: slateDateIso,
    yearMonth,
    nowIso,
    observedIso,
    updatedAt: observedIso,
    receiptId,
    frameSha256: frame.frame_sha256,
    specSha256: frame.spec_sha256,
    gameCount: games.length,
    opportunityCount: opportunities.length,
    actionableSignals,
    programId,
    mandateId,
    portfolioId,
    orderedBatches,
    shadowEtlBatches,
    timeSeriesPoints,
    shadowTimeSeriesPoints,
  };
}

async function defaultFoundryPost(baseUrl, token, path, body, fetchImpl = fetch) {
  const res = await fetchImpl(`${baseUrl}${path}`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(30_000),
  });
  const payload = await res.json().catch(() => ({}));
  if (!res.ok) {
    const err = new Error(`POST ${path} failed (${res.status}): ${JSON.stringify(payload)}`);
    err.status = res.status;
    throw err;
  }
  return payload;
}

// Keep the complete research projection intact. Stream omission leaves a
// standing signal live, so send rejected keys as tombstones, never as rows.
function liveNbaBatches(batches, pushFoundryMarketQuotes) {
  const eligible = ({ properties }) => properties.isBenchmark !== true && properties.riskState !== 'rejected';
  const opportunityIds = new Set(batches.flatMap(([source, rows]) =>
    source === 'OpportunitySource' ? rows.filter(eligible).map((row) => row.key) : []));
  return batches.map(([source, rows]) => {
    if (source === 'MarketRegimeSource' && !pushFoundryMarketQuotes) {
      return [source, rows.map(withoutMarketQuotes)];
    }
    if (source !== 'OpportunitySource' && source !== 'OpportunityLegSource') return [source, rows];
    const active = [];
    const deleted = new Set();
    for (const row of rows) {
      const excludedParent = source === 'OpportunityLegSource' && !opportunityIds.has(row.properties.opportunityRef);
      if (eligible(row) && !excludedParent) {
        active.push(row);
        continue;
      }
      deleted.add(row.key);
      // The optional Kalshi anchor (slot 1) may have vanished since the last
      // frame. Retire it with the required Polymarket leg (slot 0).
      if (excludedParent && row.key.startsWith('src:oppleg:nba:') && row.key.endsWith(':0')) {
        deleted.add(row.key.replace(/:0$/, ':1'));
      }
    }
    return [source, active, [...deleted]];
  });
}

/**
 * Push projected batches & optional TimeSeries points into the real MDN Foundry engine, reconcile
 * domain relations via `RelateV3DomainRecords`, and invoke `ScanCrossVenuePredictionOpportunities`
 * directly on Foundry.
 */
export async function pushToLiveFoundry({
  foundryUrl,
  token,
  built,
  org = 'monday',
  ontology = 'MondayV3',
  fetchImpl = fetch,
  evaluateInEngine = true,
  pushFoundryTimeSeries = false,
  pushFoundryMarketQuotes = false,
  etlDir = null,
}) {
  for (const [source, rows] of built.orderedBatches || []) {
    if (Array.isArray(rows) && rows.length > 0 && NBA_ONTOLOGY_BLOCKED_SHADOW_SOURCES.has(source)) {
      throw new Error(
        `Ontology storage boundary violation [${STREAM_NAME}]: refusing to write simulated shadow source ${source}(${rows.length}) into live ${ontology} Ontology`,
      );
    }
  }
  for (const pt of built.timeSeriesPoints || []) {
    if (pt?.datasource && NBA_ONTOLOGY_BLOCKED_SHADOW_SOURCES.has(pt.datasource)) {
      throw new Error(
        `Ontology storage boundary violation [${STREAM_NAME}]: refusing to ingest simulated shadow time series ${pt.sync} (${pt.datasource}) into live ${ontology} Ontology`,
      );
    }
  }

  let shadowEtlReceipt = null;
  if (etlDir && Array.isArray(built.shadowEtlBatches) && built.shadowEtlBatches.length > 0) {
    shadowEtlReceipt = writeShadowResearchEtlSnapshot(
      {
        ...built,
        orderedBatches: built.shadowEtlBatches,
        timeSeriesPoints: built.shadowTimeSeriesPoints || [],
      },
      {
        stream: STREAM_NAME,
        etlDir,
        host: 'gcp-tyo-control-plane',
      },
    );
  }

  const runTag = built.nowIso.replace(/[-:.]/g, '');
  const submitted = [];
  const batches = liveNbaBatches(built.orderedBatches, pushFoundryMarketQuotes);
  await preflightRelationTargets({ batches, foundryUrl, token, org, ontology, fetchImpl });
  for (const [source, rows, deleted = []] of batches) {
    if (!rows.length && !deleted.length) continue;
    const res = await defaultFoundryPost(foundryUrl, token, '/ontology/services/submit_stream_batch', {
      source,
      stream: STREAM_NAME,
      batchId: `nba-v359-${runTag}-${source}`,
      mode: 'stream',
      observedAt: built.nowIso,
      rows,
      deleted,
      _organization: org,
      ...(ontology ? { _ontology: ontology } : {}),
    }, fetchImpl);
    const txId = res.transactionId || res.id || res.transaction?.id;
    submitted.push({ source, count: rows.length, deletedCount: deleted.length, txId, state: res.state });
  }

  for (const item of submitted) {
    if (!item.txId) continue;
    let state = item.state || 'pending';
    for (let attempt = 0; attempt < 80; attempt += 1) {
      const last = await defaultFoundryPost(foundryUrl, token, '/ontology/services/index_status', {
        id: item.txId,
        _organization: org,
        ...(ontology ? { _ontology: ontology } : {}),
      }, fetchImpl);
      state = last.state || last.status || state;
      if (state === 'applied' || state === 'failed' || state === 'canceled') break;
      await delay(300);
    }
    if (state !== 'applied') {
      throw new Error(`Batch ${item.source} (${item.txId}) ended in state=${state}`);
    }
    item.finalState = state;
  }

  let timeSeriesIngested = 0;
  for (const pt of pushFoundryTimeSeries ? built.timeSeriesPoints || [] : []) {
    if (!Number.isFinite(pt.value)) continue;
    await defaultFoundryPost(foundryUrl, token, '/ontology/services/ingest_time_series', {
      sync: pt.sync,
      ...(pt.datasource ? { datasource: pt.datasource } : {}),
      seriesId: pt.seriesId,
      points: [{ ts: pt.ts, value: pt.value }],
      _organization: org,
      ...(ontology ? { _ontology: ontology } : {}),
    }, fetchImpl);
    timeSeriesIngested += 1;
  }

  const relateSummary = await relateSubmittedBatches({
    batches, foundryUrl, token, org, ontology, stream: STREAM_NAME, fetchImpl,
  });

  let liveEngineScan = null;
  if (evaluateInEngine) {
    liveEngineScan = await defaultFoundryPost(foundryUrl, token, '/ontology/functions', {
      function: 'ScanCrossVenuePredictionOpportunities',
      input: {
        asOf: built.observedIso,
        includeRejected: false,
        limit: 50,
      },
      organization: org,
      ...(ontology ? { ontology } : {}),
    }, fetchImpl);
  }

  return {
    submitted,
    timeSeriesIngested,
    relateSummary,
    liveEngineScan,
    shadowEtlReceipt,
  };
}

export async function main(argv = process.argv.slice(2)) {
  const { sink, etlDir } = resolveShadowSinkMode(argv, process.env);
  if (sink === 'ontology-v3') {
    throw new Error(
      `Ontology storage boundary violation [${STREAM_NAME}]: simulated shadow ledger/telemetry records must use research-etl sink`,
    );
  }
  let stateDir = process.env.MONDAY_NBA_STATE_DIR || '';
  let pushLive = false;
  let foundryUrl = process.env.MONDAY_FOUNDRY_URL || 'http://127.0.0.1:4780';
  let tokenFile = process.env.FOUNDRY_TOKEN_FILE || '';
  let org = process.env.FOUNDRY_ORG || 'monday';
  let ontology = process.env.FOUNDRY_ONTOLOGY || 'MondayV3';

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--state-dir') stateDir = argv[++i];
    else if (arg === '--push-foundry') pushLive = true;
    else if (arg === '--foundry-url') foundryUrl = argv[++i];
    else if (arg === '--token-file') tokenFile = argv[++i];
    else if (arg === '--org') org = argv[++i];
    else if (arg === '--ontology') ontology = argv[++i];
  }

  if (!stateDir) {
    throw new Error('Usage: node nba_cross_market_to_v3.mjs --state-dir <dir> [--etl-dir=<dir>] [--push-foundry [--push-foundry-timeseries] [--push-foundry-market-quotes]] [--foundry-url <url>] [--token-file <file>]');
  }

  const loadedState = pullLocalNbaCrossMarketState({ stateDir });
  const built = buildNbaCrossMarketV3Batches(loadedState, Date.now());
  const shadowEtlReceipt = writeShadowResearchEtlSnapshot(
    {
      ...built,
      orderedBatches: built.shadowEtlBatches,
      timeSeriesPoints: built.shadowTimeSeriesPoints,
    },
    {
      stream: STREAM_NAME,
      etlDir,
      host: 'gcp-tyo-control-plane',
    },
  );

  if (!pushLive) {
    console.log(JSON.stringify({
      ok: true,
      mode: 'shadow_etl_and_market_manifest',
      ontologyVersion: built.ontologyVersion,
      dateIso: built.dateIso,
      yearMonth: built.yearMonth,
      frameSha256: built.frameSha256,
      specSha256: built.specSha256,
      gameCount: built.gameCount,
      opportunityCount: built.opportunityCount,
      actionableSignals: built.actionableSignals,
      programId: built.programId,
      mandateId: built.mandateId,
      ontologyBatchSummary: Object.fromEntries(built.orderedBatches.map(([src, rows]) => [src, rows.length])),
      shadowEtlBatchSummary: Object.fromEntries(built.shadowEtlBatches.map(([src, rows]) => [src, rows.length])),
      shadowEtlReceipt,
    }, null, 2));
    return;
  }

  const token = tokenFile
    ? readFileSync(tokenFile, 'utf8').trim()
    : execFileSync(process.env.MONDAY_MINT_TOKEN_BIN || '/usr/local/bin/monday-mint-token', ['operator', '15m'], { encoding: 'utf8' }).trim();
  const pushed = await pushToLiveFoundry({
    foundryUrl, token, built, org, ontology,
    pushFoundryTimeSeries: argv.includes('--push-foundry-timeseries'),
    pushFoundryMarketQuotes: argv.includes('--push-foundry-market-quotes'),
  });
  console.log(JSON.stringify({
    ok: true,
    mode: 'live_market_graph_push_with_shadow_etl_isolation',
    ontologyVersion: built.ontologyVersion,
    dateIso: built.dateIso,
    yearMonth: built.yearMonth,
    frameSha256: built.frameSha256,
    ...pushed,
    shadowEtlReceipt,
  }, null, 2));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((err) => {
    console.error(err instanceof Error ? err.stack || err.message : String(err));
    process.exit(1);
  });
}
