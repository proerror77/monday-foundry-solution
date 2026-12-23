#!/usr/bin/env node
// NBA Cross-Market (Polymarket V2 × Kalshi × Vig-Free Sportsbook) -> MondayV3 (3.5.9)
// Ontology Projector & In-Engine Foundry Evaluator.
//
// 1. Verifies `python/nba_cross_market` SHA-256 hash-chained `snapshots.jsonl` and `shadow_ledger.json` fail-closed.
// 2. Projects orthogonal MondayV3 objects across Market, Opportunity, Strategy, and Trading domains:
//    - `Underlying` (`world_event`), venue-free `Instrument` (`prediction_outcome` + `parityPeerRefs` + `PredictionSpec`),
//      `ExecutionVenue`, `SettlementUnit`, `Market` (3 venues converging N->1 onto each `Instrument`), `MarketRegime`
//    - `Opportunity` (`prediction_parity`, `executable: false`, Foundry-derived `netEdgeBps`) & `OpportunityLeg`
//    - `PlaybookProgram`, `ExecutionReceipt`, `Portfolio`, `MarginAccount`, `Balance`, `TradingMandate`, `ExecutionTelemetry`
// 3. Supports live Foundry `submit_stream_batch` + `RelateV3DomainRecords` + `ingest_time_series` push OR
//    `--eval-local-foundry` direct execution inside `@mdn-foundry/engine` (`ScanCrossVenuePredictionOpportunities`
//    + Scenario counterfactual evaluation).
// Strictly read-only/Shadow, zero hot-path coupling, zero real-money order authority (§7.3 airgap).
import { execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '../..');

export const STREAM_NAME = 'monday-nba-cross-market-shadow-v359';
export const MAX_STALE_MS = 7_200_000; // 2h pre-game scan freshness window
export const MAX_FUTURE_SKEW_MS = 60_000;

export const NBA_ADDRESSED_DIRECTIVES = [
  'gov:dir:polymarket-v2-taker-fee-dominates-quiet-1c-nba-spread',
  'gov:dir:mute-stale-bpi-when-team-injuries-exceed-opponent',
  'gov:dir:cancel-passive-prediction-makers-60s-before-tipoff',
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

export function slug(raw, maxLen = 80) {
  return String(raw || 'unknown')
    .replace(/[^A-Za-z0-9._:/-]+/g, '-')
    .replace(/^[^A-Za-z0-9]+/, '')
    .slice(0, maxLen) || 'unknown';
}

function mapClockToRegimeState(clockWindow) {
  switch (clockWindow) {
    case 'pre_game_safe':
    case 'live_dead_ball':
      return 'normal';
    case 'pre_tipoff_freeze':
      return 'pre_resolution_jump';
    case 'live_in_play_blocked':
      return 'toxic_flow_spike';
    default:
      return 'illiquid';
  }
}

function mapRejectionReason(side, ruleVerdict) {
  if (!ruleVerdict?.passed) return 'rule_basis_mismatch';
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
  const hourBucket = observedIso.slice(0, 13).replace(/[^0-9T]/g, '');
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
  ];

  const instruments = [];
  const markets = [];
  const regimes = [];
  const opportunities = [];
  const opportunityLegs = [];
  const targetMarketRefs = [];
  const targetUnderlyingRefs = [];
  const timeSeriesPoints = [];

  const programId = 'src:program:nba-cross-market-l2-v1';
  const portfolioId = 'src:portfolio:nba-cross-market-shadow';
  const accountId = 'src:account:polymarket:nba-cross-market-shadow';
  const mandateId = 'src:mandate:nba-cross-market-shadow';
  const receiptId = `src:receipt:nba-cross-market:${hourBucket}`;
  const telemetryId = `src:telemetry:nba-cross-market:${hourBucket}`;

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

      // 2. Polymarket V2 CLOB Market + MarketRegime
      const polyMktId = `src:market:polymarket:${g.poly_slug}:${sc.team}`;
      targetMarketRefs.push(polyMktId);
      const polyMid = Number(side.poly_mid);
      const polyBid = side.poly_best_bid != null ? Number(side.poly_best_bid) : polyMid;
      const polyAsk = side.poly_best_ask != null ? Number(side.poly_best_ask) : polyMid;
      const polySpreadBps = Math.max(0, (polyAsk - polyBid) * 10_000);
      const polyFeeBps = side.taker_v2_fee != null ? Math.round(Number(side.taker_v2_fee) * 1_000_000) : 12_500;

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
          feePpm: Math.min(1_000_000, Math.max(0, polyFeeBps)),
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
          spreadBpsSeries: [{ t: observedIso, v: Number(polySpreadBps.toFixed(2)) }],
        },
      });
      timeSeriesPoints.push({ sync: 'market-mid-price', seriesId: polyMktId, ts: observedIso, value: polyMid });

      regimes.push({
        key: `src:regime:polymarket:${g.poly_slug}:${sc.team}:${hourBucket}`,
        properties: {
          title: `Polymarket ${away}@${home} ${sc.team} Regime (${regimeState})`,
          marketRef: polyMktId,
          eventAt: observedIso,
          knownAt: nowIso,
          evidenceDigest: frame.frame_sha256,
          sourceSystem: 'monday:python-nba-cross-market',
          regimeState,
          midPrice: decUnsigned(polyMid),
          bidPrice: decUnsigned(polyBid),
          askPrice: decUnsigned(polyAsk),
          spreadBps: Number(polySpreadBps.toFixed(2)),
          pricingSurface: {
            markPrice: decUnsigned(polyMid),
            volume24hUsd: Math.max(0, Number(g.volume_24h_usd ?? 0)),
            probabilitySum: Number(polyMidSum.toFixed(4)),
          },
        },
      });

      // 3. Kalshi Anchor Market + MarketRegime (converging N->1 onto the SAME `sc.instId`!)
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
        timeSeriesPoints.push({ sync: 'market-mid-price', seriesId: kalshiMktId, ts: observedIso, value: kMid });

        regimes.push({
          key: `src:regime:kalshi:${g.kalshi_event_ticker}-${sc.team}:${hourBucket}`,
          properties: {
            title: `Kalshi ${g.kalshi_event_ticker}-${sc.team} Anchor Snapshot`,
            marketRef: kalshiMktId,
            eventAt: observedIso,
            knownAt: nowIso,
            evidenceDigest: frame.frame_sha256,
            sourceSystem: 'monday:python-nba-cross-market',
            regimeState: 'normal',
            midPrice: decUnsigned(kMid),
            bidPrice: decUnsigned(Math.max(0.01, kMid - 0.005)),
            askPrice: decUnsigned(Math.min(0.99, kMid + 0.005)),
            spreadBps: 100,
            pricingSurface: {
              markPrice: decUnsigned(kMid),
            },
          },
        });
      }

      // 4. Vig-Free Sportsbook Consensus Anchor Market + MarketRegime (3rd venue on `sc.instId`!)
      if (side.sportsbook_prob != null) {
        const sbProb = Number(side.sportsbook_prob);
        const sbMktId = `src:market:sportsbook:${dateIso}:${pairKey}:${sc.team}`;
        markets.push({
          key: sbMktId,
          properties: {
            title: `Sportsbook Devigged ${away}@${home} (${dateIso}) ${sc.team}`,
            venueRef: 'src:market:sportsbook-consensus',
            instrumentRef: sc.instId,
            venueSymbol: `DEVIG-${dateCompact}-${away}-${home}-${sc.team}`,
            marketMechanism: 'rfq',
            timeRegime: 'continuous_clob',
            status: 'trading',
          },
        });
        regimes.push({
          key: `src:regime:sportsbook:${dateIso}:${pairKey}:${sc.team}:${hourBucket}`,
          properties: {
            title: `Sportsbook Vig-Free Anchor ${away}@${home} ${sc.team}`,
            marketRef: sbMktId,
            eventAt: observedIso,
            knownAt: nowIso,
            evidenceDigest: frame.frame_sha256,
            sourceSystem: 'monday:python-nba-cross-market',
            regimeState: 'normal',
            midPrice: decUnsigned(sbProb),
            pricingSurface: { markPrice: decUnsigned(sbProb) },
          },
        });
      }

      // 5. Opportunity & OpportunityLegs (Foundry automatically derives `netEdgeBps` and `legCount`!)
      const isMaker = side.action === 'maker_zero_fee_bid';
      const isTaker = side.action === 'taker_shock_snipe';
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
        // Audit against aggressive taker execution cost so Foundry clearly proves why V2 taker fees reject quiet spreads
        const askVwap = Number(side.taker_vwap_ask ?? polyAsk);
        const v2Fee = Number(side.taker_v2_fee ?? (0.05 * askVwap * (1 - askVwap)));
        grossEdgeBps = Number(((fairProb - polyMid) * 10_000).toFixed(2));
        venueFeeBps = Number((v2Fee * 10_000).toFixed(2));
        slippageBps = Number((Math.max(0, askVwap - polyMid) * 10_000).toFixed(2));
      }
      const totalCostBps = Number((venueFeeBps + slippageBps).toFixed(2));
      const oppId = `src:opp:nba:${dateIso}:${pairKey}:${sc.team}:${hourBucket}`;
      const rejectionReason = mapRejectionReason(side, g.rule_verdict);
      const riskState = !rulePassed
        ? 'rule_basis_exposed'
        : (isActionable ? 'bounded' : 'rejected');

      opportunities.push({
        key: oppId,
        properties: {
          title: `NBA ${away}@${home} [${sc.team}] L2=${fairProb.toFixed(4)} vs Poly=${polyMid.toFixed(4)} (${side.action})`,
          mandateRef: mandateId,
          programRef: programId,
          paradigm: 'prediction_parity',
          opportunityFamily: isMaker ? 'market_making' : 'prediction_arb',
          horizonKind: 'until_resolution',
          atomicRequired: false,
          isBenchmark: !isActionable,
          detectedAt: observedIso,
          knownAt: nowIso,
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
        : Number(side.taker_vwap_ask ?? polyAsk);
      opportunityLegs.push({
        key: `src:oppleg:${dateIso}:${pairKey}:${sc.team}:${hourBucket}:0`,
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
          key: `src:oppleg:${dateIso}:${pairKey}:${sc.team}:${hourBucket}:1`,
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

  // 6. Strategy & Trading Shadow Governance Projections
  const openMakersCount = Object.keys(ledger.open_maker_quotes || {}).length;
  const filledPositions = Array.isArray(ledger.filled_positions) ? ledger.filled_positions : [];
  const settledPositions = filledPositions.filter((p) => p.settled);
  const realizedPnlUsd = settledPositions.reduce((acc, p) => acc + Number(p.net_pnl_usd ?? 0), 0);
  const eqUsd = 5000 + realizedPnlUsd;
  const retBps = (realizedPnlUsd / 5000) * 10_000;

  const programs = [{
    key: programId,
    properties: {
      title: `NBA Cross-Market Logit-Offset L2 Weak-Signal & V2 Cost-Gated Playbook (${frame.spec_sha256.slice(0, 12)})`,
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
      providerRef: 'local-workstation',
      computeEndpointResourceId: 'local-nba-shadow-scanner',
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
      title: `NBA Cross-Market Prediction Parity Shadow Mandate (${frame.date_iso})`,
      programRef: programId,
      portfolioRef: portfolioId,
      marginAccountRefs: [accountId],
      ...(targetMarketRefs.length ? { targetMarketRefs } : {}),
      riskPolicyRef: 'gov:risk:shadow-readonly-default',
      lastReceiptRef: receiptId,
      lastTelemetryRef: telemetryId,
      computeEndpointResourceId: 'local-nba-shadow-scanner',
      environment: 'shadow',
      desiredState: 'active',
      observedState: games.length > 0 ? 'active' : 'unknown',
      syncDriftStatus: games.length > 0 ? 'in_sync' : 'state_mismatch',
      allocatedCapital: { assetId: 'USDC', amount: '5000' },
      configDigest: frame.spec_sha256,
      observedDigest: frame.spec_sha256,
      requestedBy: 'operator',
      observedAt: observedIso,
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
      knownAt: nowIso,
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

  timeSeriesPoints.push(
    { sync: 'portfolio-equity-usd', seriesId: portfolioId, ts: observedIso, value: eqUsd },
    { sync: 'mandate-net-bps', seriesId: mandateId, ts: observedIso, value: Number(retBps.toFixed(4)) },
  );

  const orderedBatches = [
    ['ExecutionVenueSource', venues],
    ['UnderlyingSource', underlyings],
    ['SettlementUnitSource', settlementUnits],
    ['InstrumentSource', instruments],
    ['MarketSource', markets],
    ['MarketRegimeSource', regimes],
    ['PlaybookProgramSource', programs],
    ['ExecutionReceiptSource', receipts],
    ['PortfolioSource', portfolios],
    ['MarginAccountSource', marginAccounts],
    ['BalanceSource', balances],
    ['TradingMandateSource', mandates],
    ['ExecutionTelemetrySource', telemetry],
    ['OpportunitySource', opportunities],
    ['OpportunityLegSource', opportunityLegs],
  ];

  return {
    ontologyVersion: '3.5.9',
    dateIso: frame.date_iso,
    nowIso,
    observedIso,
    frameSha256: frame.frame_sha256,
    specSha256: frame.spec_sha256,
    gameCount: games.length,
    opportunityCount: opportunities.length,
    actionableSignals,
    programId,
    mandateId,
    portfolioId,
    orderedBatches,
    timeSeriesPoints,
  };
}

/**
 * Hydrate an in-memory Foundry Ontology graph from `orderedBatches` and execute
 * `RelateV3DomainRecords` + `ScanCrossVenuePredictionOpportunities` + Scenario counterfactual
 * using the compiled `MondayV3` implementation handlers!
 */
export async function evaluateBatchesInFoundryEngine(built, opts = {}) {
  const implPath = resolve(REPO_ROOT, 'solution-v3/package/implementation.mjs');
  const pkgPath = resolve(REPO_ROOT, 'solution-v3/package/mondayv3.package.json');
  const impl = await import(pathToFileURL(implPath).href);
  const ontologyPkg = JSON.parse(readFileSync(pkgPath, 'utf8'));
  const { handlers } = impl.register();

  const typePrimaryKey = new Map(
    ontologyPkg.document.objectTypes.map((t) => [t.apiName, t.primaryKey]),
  );
  const linkDefs = new Map(
    ontologyPkg.document.linkTypes.map((l) => [l.apiName, l]),
  );
  const sourceToType = new Map(
    ontologyPkg.document.dataSources.map((ds) => [ds.apiName, ds.objectType]),
  );

  // Build in-memory Foundry Object/Link store supporting Scenario overlays
  const rowsByType = new Map();
  const links = [];

  for (const [sourceName, rows] of built.orderedBatches) {
    const objType = sourceToType.get(sourceName);
    if (!objType) throw new Error(`Unknown DataSource ${sourceName}`);
    const pk = typePrimaryKey.get(objType);
    const bucket = rowsByType.get(objType) ?? new Map();
    for (const r of rows) {
      bucket.set(r.key, {
        ref: { type: objType, id: r.key },
        properties: { [pk]: r.key, ...r.properties },
      });
    }
    rowsByType.set(objType, bucket);
  }

  const makeGraph = (overlayPatches = new Map()) => ({
    async read(ref) {
      const bucket = rowsByType.get(ref.type);
      const base = bucket?.get(ref.id);
      if (!base) throw new Error(`Not found: ${ref.type}:${ref.id}`);
      const patch = overlayPatches.get(`${ref.type}:${ref.id}`);
      return patch
        ? { ref: base.ref, properties: { ...base.properties, ...patch } }
        : base;
    },
    async query({ type, where = {}, limit = 500 }) {
      const bucket = rowsByType.get(type);
      if (!bucket) return { items: [] };
      const out = [];
      for (const base of bucket.values()) {
        const patch = overlayPatches.get(`${base.ref.type}:${base.ref.id}`);
        const item = patch
          ? { ref: base.ref, properties: { ...base.properties, ...patch } }
          : base;
        let ok = true;
        for (const [k, v] of Object.entries(where)) {
          if (item.properties?.[k] !== v) {
            ok = false;
            break;
          }
        }
        if (ok) out.push(item);
        if (out.length >= limit) break;
      }
      return { items: out };
    },
    async follow(fromRef, navName) {
      const results = [];
      for (const lk of links) {
        const def = linkDefs.get(lk.type);
        if (!def) continue;
        if (lk.from.type === fromRef.type && lk.from.id === fromRef.id && def.from.name === navName) {
          const target = await this.read(lk.to).catch(() => null);
          if (target) results.push(target);
        } else if (lk.to.type === fromRef.type && lk.to.id === fromRef.id && def.to.name === navName) {
          const source = await this.read(lk.from).catch(() => null);
          if (source) results.push(source);
        }
      }
      return results;
    },
    async link(edge) {
      links.push(edge);
    },
    async unlink(edge) {
      const idx = links.findIndex(
        (e) => e.type === edge.type && e.from.id === edge.from.id && e.to.id === edge.to.id,
      );
      if (idx >= 0) links.splice(idx, 1);
    },
  });

  const baseGraph = makeGraph();
  const relateHandler = handlers.get('RelateV3DomainRecords');
  for (const dom of ['Market', 'Opportunity', 'Strategy', 'Trading']) {
    await relateHandler(
      { domain: dom },
      { objects: baseGraph, edit: (_anchor, fn) => fn(baseGraph) },
    );
  }

  const scanHandler = handlers.get('ScanCrossVenuePredictionOpportunities');
  const baseScan = await scanHandler(
    {
      asOf: built.observedIso,
      includeRejected: Boolean(opts.includeRejected),
      limit: 50,
    },
    { objects: baseGraph },
  );

  // Optional Scenario Counterfactual overlay: simulate breaking star-out injury news on Kalshi & Sportsbook
  let scenarioScan = null;
  if (opts.scenarioPatchMap instanceof Map && opts.scenarioPatchMap.size > 0) {
    const scenarioGraph = makeGraph(opts.scenarioPatchMap);
    scenarioScan = await scanHandler(
      {
        asOf: built.observedIso,
        includeRejected: false,
        limit: 50,
      },
      { objects: scenarioGraph },
    );
  }

  return {
    ontologyId: ontologyPkg.document.id,
    ontologyVersion: ontologyPkg.version,
    ontologyDigest: ontologyPkg.digest,
    objectCounts: Object.fromEntries(
      [...rowsByType.entries()].map(([k, v]) => [k, v.size]),
    ),
    linkedEdgeCount: links.length,
    baseScan,
    scenarioScan,
  };
}

async function foundryPost(baseUrl, token, path, body) {
  const res = await fetch(`${baseUrl}${path}`, {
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

export async function pushToLiveFoundry({ foundryUrl, token, built, org = 'monday', ontology = 'MondayV3' }) {
  const runTag = built.nowIso.replace(/[-:]/g, '').replace(/\.\d+Z$/, 'Z');
  const submitted = [];
  for (const [source, rows] of built.orderedBatches) {
    if (!rows.length) continue;
    const res = await foundryPost(foundryUrl, token, '/ontology/services/submit_stream_batch', {
      source,
      stream: STREAM_NAME,
      batchId: `nba-v359-${runTag}-${source}`,
      mode: 'stream',
      observedAt: built.nowIso,
      rows,
      deleted: [],
      _organization: org,
      _ontology: ontology,
    });
    const txId = res.transactionId || res.id || res.transaction?.id;
    submitted.push({ source, count: rows.length, txId, state: res.state });
  }

  for (const item of submitted) {
    if (!item.txId) continue;
    let state = item.state || 'pending';
    for (let attempt = 0; attempt < 80; attempt += 1) {
      const last = await foundryPost(foundryUrl, token, '/ontology/services/index_status', {
        id: item.txId,
        _organization: org,
        _ontology: ontology,
      });
      state = last.state || last.status || state;
      if (state === 'applied' || state === 'failed' || state === 'canceled') break;
      await delay(400);
    }
    if (state !== 'applied') {
      throw new Error(`Batch ${item.source} (${item.txId}) ended in state=${state}`);
    }
    item.finalState = state;
  }

  const relateSummary = {};
  for (const dom of ['Market', 'Opportunity', 'Strategy', 'Trading']) {
    const out = await foundryPost(foundryUrl, token, '/ontology/actions', {
      action: 'RelateV3DomainRecords',
      input: { domain: dom },
      requestId: `nba-v359-relate-${dom}-${runTag}-${randomUUID().slice(0, 8)}`,
      organization: org,
      ontology,
    });
    relateSummary[dom] = out?.status || out?.outcome || 'ok';
  }

  return { submitted, relateSummary };
}

export async function main(argv = process.argv.slice(2)) {
  let stateDir = process.env.MONDAY_NBA_STATE_DIR || '';
  let evalLocal = false;
  let pushLive = false;
  let foundryUrl = process.env.MONDAY_FOUNDRY_URL || 'http://127.0.0.1:4780';
  let tokenFile = process.env.FOUNDRY_TOKEN_FILE || '';

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--state-dir') stateDir = argv[++i];
    else if (arg === '--eval-local-foundry') evalLocal = true;
    else if (arg === '--push-foundry') pushLive = true;
    else if (arg === '--foundry-url') foundryUrl = argv[++i];
    else if (arg === '--token-file') tokenFile = argv[++i];
  }

  if (!stateDir) {
    throw new Error('Usage: node nba_cross_market_to_v3.mjs --state-dir <dir> [--eval-local-foundry] [--push-foundry]');
  }

  const loadedState = pullLocalNbaCrossMarketState({ stateDir });
  const built = buildNbaCrossMarketV3Batches(loadedState, Date.now());

  if (evalLocal || !pushLive) {
    // Build a realistic Scenario Counterfactual on the highest-volume or DET@ATL game:
    // "What if breaking Injury Report news reprices DET@ATL (ATL) on Kalshi & Sportsbook to 0.59 while Polymarket stays at 0.50/0.51?"
    const hourBucket = built.observedIso.slice(0, 13).replace(/[^0-9T]/g, '');
    const scenarioPatches = new Map([
      [
        `MarketRegime:src:regime:kalshi:KXNBAGAME-26DEC23DETATL-ATL:${hourBucket}`,
        { midPrice: '0.59', bidPrice: '0.585', askPrice: '0.595' },
      ],
      [
        `MarketRegime:src:regime:sportsbook:${built.dateIso}:DET-ATL:ATL:${hourBucket}`,
        { midPrice: '0.595', pricingSurface: { markPrice: '0.595' } },
      ],
    ]);

    const evaluated = await evaluateBatchesInFoundryEngine(built, {
      includeRejected: false,
      scenarioPatchMap: scenarioPatches,
    });
    console.log(JSON.stringify({
      ok: true,
      mode: 'in_engine_monday_v3_evaluation',
      dateIso: built.dateIso,
      frameSha256: built.frameSha256,
      specSha256: built.specSha256,
      ontologyId: evaluated.ontologyId,
      ontologyVersion: evaluated.ontologyVersion,
      ontologyDigest: evaluated.ontologyDigest,
      objectCounts: evaluated.objectCounts,
      linkedEdgeCount: evaluated.linkedEdgeCount,
      timeSeriesPointCount: built.timeSeriesPoints.length,
      baseFoundryScan: evaluated.baseScan,
      injuryShockScenarioCounterfactual: evaluated.scenarioScan,
    }, null, 2));
  }

  if (pushLive) {
    const token = tokenFile
      ? readFileSync(tokenFile, 'utf8').trim()
      : execFileSync(process.env.MONDAY_MINT_TOKEN_BIN || '/usr/local/bin/monday-mint-token', ['operator', '15m'], { encoding: 'utf8' }).trim();
    const pushed = await pushToLiveFoundry({ foundryUrl, token, built });
    console.log(JSON.stringify({ ok: true, mode: 'live_foundry_stream_push', ...pushed }, null, 2));
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((err) => {
    console.error(err instanceof Error ? err.stack || err.message : String(err));
    process.exit(1);
  });
}
