#!/usr/bin/env node
// Cloud-native Aliyun Tokyo (bybit-paper-tyo) -> GCP Tokyo (MondayV3 3.2.0)
// Read-only RSI-R31 6-Book Regime-Conditioned Sizing A/B Shadow projector (`ssh ... r31-shadow`).
// Verifies SHA-256 frozen Strategy B v2 model digest and heartbeat freshness fail-closed,
// projects canonical MondayV3 Meta-Ontology objects (`PlaybookProgram`, `ExecutionReceipt`,
// `Portfolio`, `MarginAccount`, `Balance`, `TradingMandate`, `ExecutionTelemetry`) via
// Foundry `submit_stream_batch`, waits for terminal indexer application, and reconciles
// graph links via `RelateV3DomainRecords`.
// Strictly read-only, zero hot-path coupling, zero real-money authority.
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import {
  assertShadowOntologyWriteBlocked,
  pushSanitizedControlPlaneToV3,
  resolveShadowSinkMode,
  writeShadowResearchEtlSnapshot,
} from './shadow_etl_boundary.mjs';

export const STREAM_NAME = 'aliyun-tokyo-r31-shadow-v32';
export const MAX_STALE_MS = 600_000;
export const MAX_FUTURE_SKEW_MS = 60_000;
export const PINNED_STRATEGY_B_V2_SHA256 = '409dbab56900f6d5d5ff0d982baedb0107f7ce83a64da2bc2a9b85aa91cd01da';
export const HOST_PROVENANCE = {
  'bybit-paper-tyo': {
    label: 'Aliyun Tokyo',
    shortLabel: 'Tokyo',
    providerRef: 'aliyun-tyo-ecs',
    computeEndpointResourceId: 'aliyun-tyo-ecs-edge',
    externalId: 'bybit-r31-regime-shadow.service',
    sourceSystem: 'aliyun-tokyo:bybit-r31-regime-shadow',
  },
  'monday-control-plane-gcp': {
    label: 'GCP Tokyo',
    shortLabel: 'GCP Tokyo',
    providerRef: 'gcp-tyo-control-plane',
    computeEndpointResourceId: 'gcp-tyo-control-plane',
    externalId: 'monday-r31-regime-shadow.service',
    sourceSystem: 'gcp-tokyo:monday-r31-regime-shadow',
  },
};
export const ALLOWED_R31_HOSTS = new Set(Object.keys(HOST_PROVENANCE));

export const R31_ADDRESSED_DIRECTIVES = [
  'gov:dir:deep-wick-sync-liquidity-fee-vs-isolated-knife',
];

export const R31_BOOK_METADATA = {
  book0_ctrl_sb_200bp_1x: {
    slug: 'book0-ctrl-sb-200bp-1x',
    label: 'Book 0 Control (Strategy B v2 200bp, Uniform 1.0x)',
    benchmark: 'Frozen Strategy B v2 200bp uniform 1.0x control ($1000 book)',
  },
  book1_r31_200bp_p4_sync1_other05: {
    slug: 'book1-r31-200bp-p4',
    label: 'Book 1 R31 200bp P4 (1.0x Broad-Sync / 0.5x Partial & Isolated)',
    benchmark: 'R31 Phase 3 200bp winner vs Book 0 control ($1000 book)',
  },
  book2_ctrl_sb_comb_120_200_1x: {
    slug: 'book2-ctrl-sb-comb-1x',
    label: 'Book 2 Control (Strategy B v2 120+200bp, Uniform 1.0x)',
    benchmark: 'Frozen Strategy B v2 combined {120,200}bp uniform control ($1000 book)',
  },
  book3_r31_comb_p7_deep_iso025: {
    slug: 'book3-r31-comb-p7',
    label: 'Book 3 R31 Champion P7 (120+200bp 1.0x/0.5x; Isolated 200bp-Only 0.25x)',
    benchmark: 'R31 Phase 3 overall champion P7 vs Book 2 control ($1000 book)',
  },
  book4_r31_comb_p2_soft: {
    slug: 'book4-r31-comb-p2',
    label: 'Book 4 R31 Sealed Winner P2 (120+200bp Continuous Soft 1.0x/0.5x/0.25x)',
    benchmark: 'R31 sealed-holdout winner P2 continuous soft sizing vs Book 2 control ($1000 book)',
  },
  book5_r31_comb_p6_depth_route: {
    slug: 'book5-r31-comb-p6',
    label: 'Book 5 R31 Sealed Champion P6 (Broad-Sync 120+200bp 1.0x; Partial/Isolated 200bp-Only 0.5x/0.25x)',
    benchmark: 'R31 sealed-holdout #1 champion P6 depth routing + soft sizing vs Book 2 control ($1000 book)',
  },
};

export const R31_RETIRED_BOOK_METADATA = {
  book4_r31_120bp_p1_anti_knife: {
    slug: 'book4-r31-120bp-p1',
    label: 'Book 4 R31 120bp P1 Anti-Knife (Retired after sealed-holdout falsification)',
    benchmark: 'Retired R31 120bp hard-drop P1 candidate ($1000 book)',
    retiredAt: '2026-12-17T00:00:00.000Z',
  },
};

export function sha256(str) {
  return createHash('sha256').update(String(str)).digest('hex');
}

export function isHex64(val) {
  return typeof val === 'string' && /^[a-f0-9]{64}$/.test(val);
}

export function decSigned(val, fallback = '0') {
  if (val === null || val === undefined) return fallback;
  const n = Number(val);
  if (!Number.isFinite(n)) return fallback;
  const s = n.toFixed(10).replace(/\.?0+$/, '');
  const norm = s === '-0' ? '0' : s;
  return /^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$/.test(norm) ? norm : fallback;
}

export function isoOr(raw, fallback) {
  if (typeof raw === 'string' && !Number.isNaN(Date.parse(raw))) {
    return new Date(Date.parse(raw)).toISOString();
  }
  return fallback;
}

export function slug(raw, maxLen = 72) {
  return String(raw || 'unknown')
    .replace(/[^A-Za-z0-9._:/-]+/g, '-')
    .replace(/^[^A-Za-z0-9]+/, '')
    .slice(0, maxLen) || 'unknown';
}

export function resolveBybitTargetMarkets(symbols, existingMarketIds = null) {
  const out = [];
  const seen = new Set();
  for (const rawSym of Array.isArray(symbols) ? symbols : []) {
    const sym = slug(rawSym, 40);
    if (!sym || sym === 'unknown') continue;
    const perpId = `src:market:mkt:bybit:perp:${sym}`;
    const perpetualId = `src:market:mkt:bybit:perpetual:${sym}`;
    let chosen = null;
    if (existingMarketIds instanceof Set) {
      if (existingMarketIds.has(perpId)) chosen = perpId;
      else if (existingMarketIds.has(perpetualId)) chosen = perpetualId;
    } else {
      chosen = perpId;
    }
    if (chosen && !seen.has(chosen)) {
      seen.add(chosen);
      out.push(chosen);
    }
  }
  return out;
}

/**
 * Pure fail-closed builder turning the Tokyo forced-command `r31-shadow` export
 * payload into ordered MondayV3 3.2.0 `submit_stream_batch` rows.
 */
export function buildR31ShadowV3Batches(remote, nowMs = Date.now(), opts = {}) {
  const nowIso = new Date(nowMs).toISOString();
  if (!ALLOWED_R31_HOSTS.has(remote?.host)) {
    throw new Error(`Unexpected remote host: ${remote?.host}`);
  }
  const hostProv = HOST_PROVENANCE[remote.host];
  const r31 = remote?.r31Shadow;
  const st = r31?.status;
  if (!st || typeof st !== 'object') {
    throw new Error('Missing r31Shadow.status in Tokyo export payload');
  }
  if (st.schema !== 'monday.r31_regime_sizing_shadow_status.v1') {
    throw new Error(`Unexpected R31 status schema: ${st.schema}`);
  }
  if (st.mode !== 'SHADOW_ONLY_ZERO_REAL_MONEY') {
    throw new Error(`Refusing non-shadow R31 mode: ${st.mode}`);
  }
  if (st.service !== 'bybit-r31-regime-shadow') {
    throw new Error(`Unexpected R31 service identity: ${st.service}`);
  }
  if (!isHex64(st.model_sha256)) {
    throw new Error('Missing or invalid SHA-256 model digest in R31 status');
  }
  const expectedModelSha = opts.expectedModelSha256 || PINNED_STRATEGY_B_V2_SHA256;
  if (st.model_sha256 !== expectedModelSha) {
    throw new Error(`Unexpected Strategy B v2 model digest: got=${st.model_sha256.slice(0, 12)} expected=${expectedModelSha.slice(0, 12)}`);
  }
  if (r31.modelSha256 && r31.modelSha256 !== st.model_sha256) {
    throw new Error(`Live model digest drift: disk=${r31.modelSha256.slice(0, 12)} != status=${st.model_sha256.slice(0, 12)}`);
  }

  const updatedMs = Date.parse(st.updated_at);
  if (!Number.isFinite(updatedMs)) {
    throw new Error(`Invalid R31 updated_at timestamp: ${st.updated_at}`);
  }
  const ageMs = nowMs - updatedMs;
  if (ageMs < -MAX_FUTURE_SKEW_MS) {
    throw new Error(`R31 heartbeat clock ahead by ${-ageMs}ms`);
  }
  if (ageMs > MAX_STALE_MS) {
    throw new Error(`R31 heartbeat stale (${ageMs}ms > ${MAX_STALE_MS}ms)`);
  }

  const updatedAt = new Date(updatedMs).toISOString();
  const startedAt = isoOr(st.started_at, updatedAt);
  const statusDigest = isHex64(r31.statusSha256) ? r31.statusSha256 : sha256(JSON.stringify(st));
  const codeDigest = isHex64(r31.codeSha256) ? r31.codeSha256 : statusDigest;

  const books = st.books || {};
  const paramDigest = sha256(JSON.stringify({
    study_id: st.study_id,
    model_sha256: st.model_sha256,
    circuit_breaker_mode: st.circuit_breaker_mode,
    catastrophic_sl_bps: st.catastrophic_sl_bps,
    books_config: Object.fromEntries(
      Object.entries(books).sort(([a], [b]) => a.localeCompare(b)).map(([k, v]) => [k, {
        depths_bps: v.depths_bps,
        slot_mult: v.slot_mult,
        min_depth_by_regime: v.min_depth_by_regime,
      }]),
    ),
  }));

  const ws = st.ws_health || {};
  const bybitUp = Boolean(ws.bybit_connected);
  const validBbo = Math.max(0, Math.trunc(Number(ws.valid_bbo_syms ?? 0)));
  const minBars = Math.max(0, Math.trunc(Number(ws.min_bars_ready ?? 0)));
  const reqCount = Math.max(0, Math.trunc(Number(ws.requote_count ?? 0)));
  const armed = Boolean(ws.armed);
  const wsAgeMs = Number(ws.ws_age_ms ?? 999_999);
  const feedHealthy = bybitUp && validBbo >= 30 && wsAgeMs >= 0 && wsAgeMs <= 120_000;

  const programId = 'src:program:r31-regime-sizing-shadow-ab';
  const receiptId = 'src:receipt:r31-shadow:latest';
  const modelArtifactResourceId = opts.modelArtifactResourceId || `res:model:strategy-b-gbdt-v2-${st.model_sha256.slice(0, 12)}`;

  const programs = [{
    key: programId,
    properties: {
      title: `RSI-R31 Strategy B v2 Regime-Conditioned Sizing 6-Book A/B Shadow (${st.model_sha256.slice(0, 12)})`,
      archetype: 'ContinuousQuoting',
      paradigm: 'hft_microstructure',
      addressedDirectiveRefs: R31_ADDRESSED_DIRECTIVES,
      objective: 'Synchronized 6-book A/B shadow comparing frozen Strategy B v2 uniform controls vs R31 sealed-adjudicated P4/P7/P2/P6 regime-conditioned slot sizing and in-support {120,200}bp depth routing (SHADOW_ONLY_ZERO_REAL_MONEY; study gov:study:sync-flush-liquidity-gate-202612; falsified P1 retired)',
      executionRules: {
        toxicityGuardMode: 'pull_quotes',
        legFailurePolicy: 'passive_flatten',
        maxLegUnhedgedMs: 500,
      },
      applicableRegimes: ['normal', 'mean_reverting', 'toxic_flow_spike'],
      modelArtifactResourceId,
      codeDigest,
      parameterDigest: paramDigest,
      knownAt: updatedAt,
    },
  }];

  const receipts = [{
    key: receiptId,
    properties: {
      title: `${hostProv.shortLabel} R31 A/B Shadow Heartbeat (req=${reqCount} regime=${ws.current_regime || 'unknown'} bbo=${validBbo}/36 bars=${minBars} armed=${armed} rss=${st.rss_mb}MB)`,
      operationId: 'r31-shadow:heartbeat',
      externalId: hostProv.externalId,
      providerRef: hostProv.providerRef,
      computeEndpointResourceId: hostProv.computeEndpointResourceId,
      status: feedHealthy ? (armed ? 'active' : 'warming_up') : 'degraded',
      sequence: Math.max(1, reqCount),
      observedAt: updatedAt,
      payloadDigest: statusDigest,
      verifiedSource: hostProv.sourceSystem,
    },
  }];

  const feedHealth = {
    validTransitions: reqCount,
    staleTransitions: feedHealthy ? 0 : 1,
    crossedTransitions: 0,
    cancelAllTriggers: ws.cb_active ? 1 : 0,
    omsExpectedRejects: 0,
    omsFatalRejects: 0,
    onchainReorgCount: 0,
  };

  const rawSymbols = Array.isArray(r31.symbols)
    ? r31.symbols
    : (Array.isArray(st.symbols) ? st.symbols : (Array.isArray(opts.symbols) ? opts.symbols : []));
  const targetMarketRefs = resolveBybitTargetMarkets(rawSymbols, opts.existingMarketIds ?? null);

  const portfolios = [];
  const marginAccounts = [];
  const balances = [];
  const mandates = [];
  const telemetry = [];
  const timeSeriesPoints = [];

  for (const [bookKey, bk] of Object.entries(books)) {
    const meta = R31_BOOK_METADATA[bookKey] || {
      slug: slug(bookKey, 48).toLowerCase(),
      label: `R31 Shadow Book ${bookKey}`,
      benchmark: 'R31 Phase 3 A/B shadow reference ($1000 book)',
    };
    const portfolioId = `src:portfolio:r31-regime-shadow:${meta.slug}`;
    const accountId = `src:account:bybit:r31-regime-shadow:${meta.slug}`;
    const mandateId = `src:mandate:r31-shadow:${meta.slug}`;
    const telemetryId = `src:telemetry:r31-shadow:${meta.slug}:latest`;

    const eqUsd = Number(bk.equity_usd ?? 1000);
    const netPnlUsd = eqUsd - 1000;
    const nTrades = Math.max(0, Math.trunc(Number(bk.n_trades ?? 0)));
    const nOpen = Math.max(0, Math.trunc(Number(bk.n_open ?? 0)));
    const filledOrders = nTrades + nOpen;
    const signalsSeen = Math.max(0, Math.trunc(Number(bk.signals_seen ?? 0)));
    const submitted = Math.max(filledOrders, Math.trunc(Number(bk.quotes_armed_total ?? 0)));
    const evaluatedSignals = Math.max(submitted, signalsSeen);
    const winRate = nTrades > 0 && Number.isFinite(Number(bk.wr))
      ? Math.min(1, Math.max(0, Number(bk.wr)))
      : 0;
    const meanNetBps = nTrades > 0 && Number.isFinite(Number(bk.w_mean_net_bps ?? bk.mean_net_bps))
      ? Number(bk.w_mean_net_bps ?? bk.mean_net_bps)
      : 0;
    const retPct = Number.isFinite(Number(bk.ret_pct)) ? Number(bk.ret_pct) : 0;
    const maxDdPct = Number.isFinite(Number(bk.max_dd_pct)) ? Number(bk.max_dd_pct) : 0;
    let actualOpenDeltaUsd = null;
    if (typeof bk.open_notional_usd === 'number' && Number.isFinite(bk.open_notional_usd)) {
      actualOpenDeltaUsd = Number(bk.open_notional_usd.toFixed(2));
    } else if (Array.isArray(bk.open_positions)) {
      let sumNotional = 0;
      let allKnown = true;
      for (const pos of bk.open_positions) {
        if (typeof pos?.notional_usd === 'number' && Number.isFinite(pos.notional_usd)) {
          sumNotional += pos.notional_usd;
        } else {
          allKnown = false;
          break;
        }
      }
      if (allKnown) actualOpenDeltaUsd = Number(sumNotional.toFixed(2));
    } else if (nOpen === 0) {
      actualOpenDeltaUsd = 0;
    }
    const bookRiskProfile = {
      ...(actualOpenDeltaUsd !== null ? { netDeltaUsd: actualOpenDeltaUsd } : {}),
      marginBufferRatio: 5.0,
      maxDrawdownPct: maxDdPct,
    };

    portfolios.push({
      key: portfolioId,
      properties: {
        title: `R31 A/B Shadow ${meta.label} ($1000 Reference)`,
        kind: 'shadow',
        baseAsset: 'USDT',
        benchmark: meta.benchmark,
        status: 'active',
        navUsd: eqUsd,
        riskProfile: bookRiskProfile,
        equitySeriesRef: { sync: 'portfolio-equity-usd', seriesId: portfolioId, valueKind: 'numeric', unit: 'base_asset' },
      },
    });

    marginAccounts.push({
      key: accountId,
      properties: {
        title: `Bybit R31 Shadow MarginAccount ${meta.slug} (ZERO REAL MONEY)`,
        portfolioRef: portfolioId,
        venueRef: 'src:market:bybit',
        accountMode: 'SHADOW',
        marginMode: 'cross_margin',
        equityUsd: eqUsd,
        marginBufferRatio: 5.0,
        asOf: updatedAt,
        nativeSource: hostProv.sourceSystem,
        reconciliationStatus: 'reconciled',
        mismatchCount: 0,
        status: 'active',
      },
    });

    balances.push({
      key: `src:balance:bybit:r31-regime-shadow:${meta.slug}:USDT`,
      properties: {
        title: `R31 Shadow USDT Equity ${meta.slug} ($${eqUsd.toFixed(2)})`,
        accountRef: accountId,
        settlementUnitRef: 'src:unit:USDT-BYBIT',
        amount: { assetId: 'USDT', amount: decSigned(eqUsd) },
        available: { assetId: 'USDT', amount: decSigned(eqUsd) },
        asOf: updatedAt,
        nativeSource: hostProv.sourceSystem,
        reconciliationStatus: 'reconciled',
      },
    });

    const bookHalted = Boolean(bk.halted_reason);
    const observedState = !feedHealthy ? 'unknown' : (armed && !bookHalted ? 'active' : 'suspended');
    mandates.push({
      key: mandateId,
      properties: {
        title: `${hostProv.label} R31 A/B Shadow Mandate (${meta.slug})`,
        programRef: programId,
        portfolioRef: portfolioId,
        marginAccountRefs: [accountId],
        ...(targetMarketRefs.length ? { targetMarketRefs } : {}),
        riskPolicyRef: 'gov:risk:shadow-readonly-default',
        lastReceiptRef: receiptId,
        lastTelemetryRef: telemetryId,
        computeEndpointResourceId: hostProv.computeEndpointResourceId,
        environment: 'shadow',
        desiredState: 'active',
        observedState,
        syncDriftStatus: observedState === 'active' ? 'in_sync' : 'state_mismatch',
        allocatedCapital: { assetId: 'USDT', amount: '1000' },
        configDigest: paramDigest,
        observedDigest: paramDigest,
        requestedBy: 'operator',
        observedAt: updatedAt,
        riskProfile: bookRiskProfile,
        netBpsSeriesRef: { sync: 'mandate-net-bps', seriesId: mandateId, valueKind: 'numeric', unit: 'bps' },
        state: 'ShadowProbing',
      },
    });

    const rawBookStartedAt = isoOr(bk.started_at, startedAt);
    const bookStartedAt = Date.parse(rawBookStartedAt) <= updatedMs ? rawBookStartedAt : updatedAt;

    telemetry.push({
      key: telemetryId,
      properties: {
        title: `R31 ${meta.slug} Telemetry (n=${nTrades}, open=${nOpen}, wmean=${meanNetBps.toFixed(2)}bps, ret=${retPct >= 0 ? '+' : ''}${retPct.toFixed(3)}%)`,
        mandateRef: mandateId,
        portfolioRef: portfolioId,
        environment: 'shadow',
        windowFrom: bookStartedAt,
        windowTo: updatedAt,
        knownAt: nowIso,
        evidenceDigest: statusDigest,
        sourceSystem: hostProv.sourceSystem,
        performance: {
          tradeCount: nTrades,
          winRate,
          meanNetBps,
          netReturnBps: retPct * 100,
          maxDrawdownPct: maxDdPct,
          netPnl: decSigned(netPnlUsd),
          quoteAsset: 'USDT',
        },
        pnlAttribution: {
          deltaPnlUsd: 0,
          spreadCapturePnlUsd: Number(netPnlUsd.toFixed(4)),
          carryFundingPnlUsd: 0,
          frictionCostUsd: 0,
        },
        selectivity: {
          evaluatedArmedSignals: evaluatedSignals,
          submittedOrders: submitted,
          filledOrders,
        },
        feedHealth,
      },
    });
    timeSeriesPoints.push(
      { sync: 'portfolio-equity-usd', seriesId: portfolioId, ts: updatedAt, value: eqUsd },
      { sync: 'mandate-net-bps', seriesId: mandateId, ts: updatedAt, value: Number((retPct * 100).toFixed(4)) },
    );
  }

  // Emit explicit terminal retirement state for superseded legacy books while preserving their historical
  // Balance and ExecutionTelemetry objects untouched.
  for (const [retiredKey, meta] of Object.entries(R31_RETIRED_BOOK_METADATA)) {
    if (Object.hasOwn(books, retiredKey)) continue;
    const portfolioId = `src:portfolio:r31-regime-shadow:${meta.slug}`;
    const accountId = `src:account:bybit:r31-regime-shadow:${meta.slug}`;
    const mandateId = `src:mandate:r31-shadow:${meta.slug}`;

    portfolios.push({
      key: portfolioId,
      properties: {
        title: `R31 A/B Shadow ${meta.label}`,
        kind: 'shadow',
        baseAsset: 'USDT',
        benchmark: meta.benchmark,
        status: 'closed',
      },
    });

    marginAccounts.push({
      key: accountId,
      properties: {
        title: `Bybit R31 Shadow MarginAccount ${meta.slug} (RETIRED)`,
        portfolioRef: portfolioId,
        venueRef: 'src:market:bybit',
        accountMode: 'SHADOW',
        marginMode: 'cross_margin',
        asOf: updatedAt,
        nativeSource: hostProv.sourceSystem,
        reconciliationStatus: 'reconciled',
        mismatchCount: 0,
        status: 'closed',
      },
    });

    mandates.push({
      key: mandateId,
      properties: {
        title: `${hostProv.label} R31 A/B Shadow Mandate (${meta.slug}, RETIRED)`,
        programRef: programId,
        portfolioRef: portfolioId,
        marginAccountRefs: [accountId],
        riskPolicyRef: 'gov:risk:shadow-readonly-default',
        lastReceiptRef: receiptId,
        computeEndpointResourceId: hostProv.computeEndpointResourceId,
        environment: 'shadow',
        desiredState: 'retired',
        observedState: 'retired',
        syncDriftStatus: 'in_sync',
        heartbeatAgeSeconds: 0,
        allocatedCapital: { assetId: 'USDT', amount: '0' },
        configDigest: paramDigest,
        requestedBy: 'operator',
        observedAt: updatedAt,
        ...(meta.retiredAt ? { retiredAt: meta.retiredAt } : {}),
        state: 'Retired',
      },
    });
  }

  const rawTrades = Array.isArray(r31.trades) ? r31.trades : [];
  const closedTradeCount = rawTrades.filter(
    (t) => t && t.event === 'close' && t.sym && t.book && Object.hasOwn(books, t.book),
  ).length;

  const orderedBatches = [
    ['PlaybookProgramSource', programs],
    ['ExecutionReceiptSource', receipts],
    ['PortfolioSource', portfolios],
    ['MarginAccountSource', marginAccounts],
    ['BalanceSource', balances],
    ['TradingMandateSource', mandates],
    ['ExecutionTelemetrySource', telemetry],
  ];

  return {
    ontologyVersion: '3.5.8',
    nowIso,
    updatedAt,
    startedAt,
    programId,
    receiptId,
    statusDigest,
    codeDigest,
    modelDigest: st.model_sha256,
    requoteCount: reqCount,
    currentRegime: ws.current_regime || 'unknown',
    armed,
    closedTradeCount,
    orderedBatches,
    timeSeriesPoints,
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

async function foundryPostWithTransientRetry(baseUrl, token, path, bodyOrFactory, maxAttempts = 3) {
  let lastErr = null;
  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    try {
      const body = typeof bodyOrFactory === 'function' ? bodyOrFactory(attempt) : bodyOrFactory;
      return await foundryPost(baseUrl, token, path, body);
    } catch (err) {
      lastErr = err;
      const retryable = err?.status >= 500 || err?.status === 429 || err?.name === 'TimeoutError';
      if (!retryable || attempt === maxAttempts) {
        throw err;
      }
      await delay(attempt * 3_000);
    }
  }
  throw lastErr;
}

function sha256Buf(buf) {
  return createHash('sha256').update(buf).digest('hex');
}

export function pullLocalR31Shadow({
  stateDir,
  runnerPath,
  modelPath,
  host = 'monday-control-plane-gcp',
}) {
  if (!stateDir || !runnerPath || !modelPath) {
    throw new Error('MONDAY_R31_LOCAL_STATE_DIR, MONDAY_R31_RUNNER_PATH, and MONDAY_R31_MODEL_PATH are required for local R31 sync');
  }
  const statusBytes = readFileSync(join(stateDir, 'status.json'));
  const tradesPath = join(stateDir, 'trades.jsonl');
  const tradesBytes = existsSync(tradesPath) ? readFileSync(tradesPath) : Buffer.alloc(0);
  const codeBytes = readFileSync(runnerPath);
  const modelBytes = readFileSync(modelPath);
  const trades = [];
  let malformedTradeLines = 0;
  for (const line of tradesBytes.toString('utf8').split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    try {
      trades.push(JSON.parse(trimmed));
    } catch {
      malformedTradeLines += 1;
    }
  }
  let symbols = [];
  try {
    const parsedModel = JSON.parse(modelBytes.toString('utf8'));
    if (Array.isArray(parsedModel?.symbols)) {
      symbols = parsedModel.symbols.filter((s) => typeof s === 'string' && s.length > 0);
    }
  } catch {
    // Non-JSON or minimal fixture model
  }
  return {
    host,
    r31Shadow: {
      statusSha256: sha256Buf(statusBytes),
      tradesSha256: sha256Buf(tradesBytes),
      codeSha256: sha256Buf(codeBytes),
      modelSha256: sha256Buf(modelBytes),
      symbols,
      malformedTradeLines,
      status: JSON.parse(statusBytes.toString('utf8')),
      trades,
    },
  };
}

function pullTokyoR31Shadow({ host, sshKey, knownHosts }) {
  if (!host) {
    throw new Error('MONDAY_TOKYO_HOST environment variable is required');
  }
  const stdout = execFileSync('ssh', [
    '-T',
    '-i', sshKey,
    '-o', 'StrictHostKeyChecking=yes',
    '-o', `UserKnownHostsFile=${knownHosts}`,
    '-o', 'BatchMode=yes',
    '-o', 'ConnectTimeout=15',
    `root@${host}`,
    'r31-shadow',
  ], {
    encoding: 'utf8',
    maxBuffer: 20 * 1024 * 1024,
    timeout: 60_000,
  });
  return JSON.parse(stdout);
}

async function fetchExistingBybitMarketIds(foundryUrl, token, maxAttempts = 3) {
  const ids = new Set();
  let cursor;
  for (let page = 0; page < 30; page += 1) {
    const query = { type: 'Market', where: { venueRef: 'src:market:bybit' }, limit: 100, ...(cursor ? { cursor } : {}) };
    let out = null;
    for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
      try {
        const res = await fetch(`${foundryUrl}/mcp`, {
          method: 'POST',
          headers: {
            authorization: `Bearer ${token}`,
            'content-type': 'application/json',
            accept: 'application/json, text/event-stream',
          },
          body: JSON.stringify({
            jsonrpc: '2.0',
            id: page + 1,
            method: 'tools/call',
            params: {
              name: 'query_ontology',
              arguments: { ontology: 'MondayV3', organization: 'monday', query },
            },
          }),
          signal: AbortSignal.timeout(30_000),
        });
        const text = await res.text();
        if (!res.ok) {
          const err = new Error(`MCP query_ontology(Market) HTTP ${res.status}: ${text.slice(0, 200)}`);
          err.status = res.status;
          throw err;
        }
        const line = text.split('\n').find((l) => l.startsWith('data:'));
        const parsed = JSON.parse(line ? line.slice(5).trim() : text);
        if (parsed.error) throw new Error(`MCP query_ontology(Market) RPC error: ${JSON.stringify(parsed.error)}`);
        if (parsed.result?.isError) throw new Error(`MCP query_ontology(Market) tool error: ${parsed.result?.content?.[0]?.text ?? ''}`);
        out = parsed.result?.structuredContent ?? JSON.parse(parsed.result?.content?.[0]?.text ?? '{}');
        break;
      } catch (err) {
        const retryable = err?.status >= 500 || err?.status === 429 || err?.name === 'TimeoutError';
        if (!retryable || attempt === maxAttempts) throw err;
        await delay(attempt * 2_000);
      }
    }
    for (const item of out?.items ?? []) {
      const id = item?.ref?.id ?? item?.properties?.marketId;
      if (typeof id === 'string' && id) ids.add(id);
    }
    cursor = out?.cursor;
    if (!cursor) break;
  }
  return ids;
}

export async function main(argv = process.argv.slice(2), env = process.env) {
  const { sink, etlDir } = resolveShadowSinkMode(argv, env);
  const localStateDir = env.MONDAY_R31_LOCAL_STATE_DIR || '';
  const localRunnerPath = env.MONDAY_R31_RUNNER_PATH || '/opt/monday-r31-shadow/r31_regime_sizing_shadow_runner.py';
  const localModelPath = env.MONDAY_R31_MODEL_PATH || '/opt/monday-r31-shadow/strategy_b_gbdt_v2.json';
  const localHost = env.MONDAY_R31_HOST || 'monday-control-plane-gcp';
  const tokyoHost = env.MONDAY_TOKYO_HOST || '';
  const sshKey = env.MONDAY_TOKYO_SSH_KEY || '/etc/monday-foundry/secrets/tokyo-reader-ed25519';
  const knownHosts = env.MONDAY_TOKYO_KNOWN_HOSTS || '/etc/monday-foundry/tokyo-known-hosts';

  const remote = localStateDir
    ? pullLocalR31Shadow({
      stateDir: localStateDir,
      runnerPath: localRunnerPath,
      modelPath: localModelPath,
      host: localHost,
    })
    : pullTokyoR31Shadow({ host: tokyoHost, sshKey, knownHosts });
  const built = buildR31ShadowV3Batches(remote, Date.now());

  assertShadowOntologyWriteBlocked(built, { sink, stream: STREAM_NAME });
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
      host: remote.host,
      org: env.FOUNDRY_ORG || 'monday',
      ontology: env.FOUNDRY_ONTOLOGY || 'MondayV3',
    });
    console.log(JSON.stringify({
      ...pushed,
      ontologyVersionTarget: built.ontologyVersion,
      syncedAt: built.nowIso,
      r31UpdatedAt: built.updatedAt,
      programId: built.programId,
      currentRegime: built.currentRegime,
      requoteCount: built.requoteCount,
      armed: built.armed,
      closedTradeCount: built.closedTradeCount,
    }, null, 2));
    return;
  }

  const etlReceipt = writeShadowResearchEtlSnapshot(built, {
    stream: STREAM_NAME,
    etlDir,
    host: remote.host,
  });

  console.log(JSON.stringify({
    ...etlReceipt,
    ontologyVersionTarget: built.ontologyVersion,
    syncedAt: built.nowIso,
    r31UpdatedAt: built.updatedAt,
    programId: built.programId,
    receiptId: built.receiptId,
    currentRegime: built.currentRegime,
    requoteCount: built.requoteCount,
    armed: built.armed,
    closedTradeCount: built.closedTradeCount,
  }, null, 2));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((err) => {
    console.error(err instanceof Error ? err.stack || err.message : String(err));
    process.exit(1);
  });
}
