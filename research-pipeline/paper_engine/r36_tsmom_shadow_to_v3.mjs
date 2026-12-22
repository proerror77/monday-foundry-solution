#!/usr/bin/env node
// GCP Tokyo Local (monday-control-plane-gcp) -> MondayV3 3.2.0+ Read-Only RSI-R36 Engine 2
// TSMOM Majors (F1 Long+Short & F5 Long-Only Cash) Shadow Projector.
// Verifies schema, shadow-only mode, parity error, and heartbeat freshness fail-closed,
// projects canonical MondayV3 Meta-Ontology objects (`PlaybookProgram`, `ExecutionReceipt`,
// `Portfolio`, `MarginAccount`, `Balance`, `TradingMandate`, `ExecutionTelemetry`) via
// Foundry `submit_stream_batch`, waits for terminal indexer application, and reconciles
// graph links via `RelateV3DomainRecords`.
// Strictly read-only, zero hot-path coupling, zero real-money authority.
import { execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

export const STREAM_NAME = 'gcp-tokyo-r36-tsmom-shadow-v32';
export const MAX_STALE_MS = 2_400_000; // 40m (runner ticks every 15m)
export const MAX_FUTURE_SKEW_MS = 60_000;

export const HOST_PROVENANCE = {
  'monday-control-plane-gcp': {
    label: 'GCP Tokyo',
    shortLabel: 'GCP Tokyo',
    providerRef: 'gcp-tyo-control-plane',
    computeEndpointResourceId: 'gcp-tyo-control-plane',
    externalId: 'monday-r36-tsmom-shadow.service',
    sourceSystem: 'gcp-tokyo:monday-r36-tsmom-shadow',
  },
};
export const ALLOWED_R36_HOSTS = new Set(Object.keys(HOST_PROVENANCE));

export const R36_BOOK_METADATA = {
  book0_r36_tsmom_f1_majors: {
    slug: 'book0-r36-tsmom-f1-majors',
    label: 'Book 0 R36 Engine 2 F1 TSMOM Majors (24h/72h/168h/336h Long+Short, 8 Liquid Majors)',
    benchmark: 'Zero-fit volatility-targeted multi-horizon Long+Short TSMOM across 8 liquid Bybit majors ($1000 shadow book; study gov:study:lowfreq-4h-72h-directional-carry-202612)',
  },
  book1_r36_tsmom_f5_long_cash: {
    slug: 'book1-r36-tsmom-f5-long-cash',
    label: 'Book 1 R36 Engine 2 F5 TSMOM Long-Only Cash (Defensive Cash-on-Downtrend Variant)',
    benchmark: 'Zero-fit volatility-targeted multi-horizon Long-Only Cash TSMOM across 8 liquid Bybit majors ($1000 shadow book; study gov:study:lowfreq-4h-72h-directional-carry-202612)',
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
 * Pure fail-closed builder turning the local GCP R36 TSMOM shadow payload
 * into ordered MondayV3 `submit_stream_batch` rows.
 */
export function buildR36TsmomShadowV3Batches(remote, nowMs = Date.now(), opts = {}) {
  const nowIso = new Date(nowMs).toISOString();
  if (!ALLOWED_R36_HOSTS.has(remote?.host)) {
    throw new Error(`Unexpected R36 host: ${remote?.host}`);
  }
  const hostProv = HOST_PROVENANCE[remote.host];
  const r36 = remote?.r36Shadow;
  const st = r36?.status;
  if (!st || typeof st !== 'object') {
    throw new Error('Missing r36Shadow.status in local R36 payload');
  }
  if (st.schema !== 'monday.r36_tsmom_shadow_status.v1') {
    throw new Error(`Unexpected R36 status schema: ${st.schema}`);
  }
  if (st.mode !== 'SHADOW_ONLY_ZERO_REAL_MONEY') {
    throw new Error(`Refusing non-shadow R36 mode: ${st.mode}`);
  }
  if (st.service !== 'monday-r36-tsmom-shadow') {
    throw new Error(`Unexpected R36 service identity: ${st.service}`);
  }
  const parityErr = Number(st.parity_proof_max_abs_err);
  if (!Number.isFinite(parityErr) || parityErr > 1e-9) {
    throw new Error(`R36 parity self-check failed: max_abs_err=${st.parity_proof_max_abs_err}`);
  }

  const updatedMs = Date.parse(st.updated_at);
  if (!Number.isFinite(updatedMs)) {
    throw new Error(`Invalid R36 updated_at timestamp: ${st.updated_at}`);
  }
  const ageMs = nowMs - updatedMs;
  if (ageMs < -MAX_FUTURE_SKEW_MS) {
    throw new Error(`R36 heartbeat clock ahead by ${-ageMs}ms`);
  }
  if (ageMs > MAX_STALE_MS) {
    throw new Error(`R36 heartbeat stale (${ageMs}ms > ${MAX_STALE_MS}ms)`);
  }

  const updatedAt = new Date(updatedMs).toISOString();
  const startedAt = isoOr(st.started_at, updatedAt);
  const statusDigest = isHex64(r36.statusSha256) ? r36.statusSha256 : sha256(JSON.stringify(st));
  const codeDigest = isHex64(r36.codeSha256) ? r36.codeSha256 : statusDigest;

  const books = st.books || {};
  const paramDigest = sha256(JSON.stringify({
    study_id: st.study_id,
    sealed_review_id: st.sealed_review_id,
    universe: st.universe,
    rebal_hours: st.rebal_hours,
    target_vol_ann: st.target_vol_ann,
    deadband_weight: st.deadband_weight,
    books: Object.keys(books).sort(),
  }));

  const fh = st.feed_health || {};
  const restOk = Boolean(fh.bybit_rest_ok);
  const validSyms = Math.max(0, Math.trunc(Number(fh.valid_syms ?? 0)));
  const totalSyms = Math.max(1, Math.trunc(Number(fh.total_syms ?? 8)));
  const minBars = Math.max(0, Math.trunc(Number(fh.min_bars_ready ?? 0)));
  const tickCount = Math.max(1, Math.trunc(Number(st.tick_count ?? 1)));
  const armed = Boolean(fh.armed);
  const barLagSec = Number(fh.bar_lag_sec ?? 999_999);
  const feedHealthy = restOk && validSyms >= totalSyms && barLagSec >= 0 && barLagSec <= 7_200;

  const programId = 'src:program:r36-tsmom-majors-shadow';
  const hourBucket = nowIso.slice(0, 13);
  const receiptId = `src:receipt:r36-tsmom-shadow:${hourBucket}`;

  const programs = [{
    key: programId,
    properties: {
      title: 'RSI-R36 Engine 2 Multi-Horizon TSMOM Majors 2-Book Shadow (F1 L/S + F5 Long-Cash)',
      archetype: 'TargetExposure',
      paradigm: 'trend_alpha',
      objective: 'Zero-fit volatility-targeted multi-horizon (24h/72h/168h/336h) time-series momentum across 8 liquid Bybit majors, rebalanced every 12h with real funding accrual (SHADOW_ONLY_ZERO_REAL_MONEY; study gov:study:lowfreq-4h-72h-directional-carry-202612, sealed review gov:study:sealed-holdout-dual-engine-final-202612)',
      executionRules: {
        toxicityGuardMode: 'halt_mandate',
        legFailurePolicy: 'passive_flatten',
        maxLegUnhedgedMs: 5000,
      },
      applicableRegimes: ['normal', 'trending', 'mean_reverting'],
      codeDigest,
      parameterDigest: paramDigest,
      knownAt: updatedAt,
    },
  }];

  const receipts = [{
    key: receiptId,
    properties: {
      title: `${hostProv.shortLabel} R36 TSMOM Shadow Heartbeat (tick=${tickCount} syms=${validSyms}/${totalSyms} bars=${minBars} armed=${armed} rss=${st.rss_mb}MB)`,
      operationId: 'r36-tsmom-shadow:heartbeat',
      externalId: hostProv.externalId,
      providerRef: hostProv.providerRef,
      computeEndpointResourceId: hostProv.computeEndpointResourceId,
      status: feedHealthy ? (armed ? 'active' : 'warming_up') : 'degraded',
      sequence: tickCount,
      observedAt: updatedAt,
      payloadDigest: statusDigest,
      verifiedSource: hostProv.sourceSystem,
    },
  }];

  const feedHealth = {
    validTransitions: tickCount,
    staleTransitions: feedHealthy ? 0 : 1,
    crossedTransitions: 0,
    cancelAllTriggers: 0,
    omsExpectedRejects: 0,
    omsFatalRejects: 0,
    onchainReorgCount: 0,
  };

  const targetMarketRefs = resolveBybitTargetMarkets(st.universe, opts.existingMarketIds ?? null);
  const portfolios = [];
  const marginAccounts = [];
  const balances = [];
  const mandates = [];
  const telemetry = [];
  const timeSeriesPoints = [];

  for (const [bookKey, bk] of Object.entries(books)) {
    const meta = R36_BOOK_METADATA[bookKey] || {
      slug: slug(bookKey, 48).toLowerCase(),
      label: `R36 TSMOM Shadow Book ${bookKey}`,
      benchmark: 'RSI-R36 TSMOM shadow reference ($1000 book)',
    };
    const portfolioId = `src:portfolio:r36-tsmom-shadow:${meta.slug}`;
    const accountId = `src:account:bybit:r36-tsmom-shadow:${meta.slug}`;
    const mandateId = `src:mandate:r36-tsmom-shadow:${meta.slug}`;
    const telemetryId = `src:telemetry:r36-tsmom-shadow:${meta.slug}:${hourBucket}`;

    const eqUsd = Number(bk.equity_usd ?? 1000);
    const netPnlUsd = eqUsd - 1000;
    const rebalCount = Math.max(0, Math.trunc(Number(bk.rebalance_count ?? 0)));
    const tradeLegs = Math.max(0, Math.trunc(Number(bk.trade_leg_count ?? 0)));
    const retPct = Number.isFinite(Number(bk.ret_pct)) ? Number(bk.ret_pct) : 0;
    const maxDdPct = Number.isFinite(Number(bk.max_dd_pct)) ? Number(bk.max_dd_pct) : 0;
    const grossLev = Number.isFinite(Number(bk.gross_leverage)) ? Number(bk.gross_leverage) : 0;
    const netExp = Number.isFinite(Number(bk.net_exposure)) ? Number(bk.net_exposure) : 0;

    portfolios.push({
      key: portfolioId,
      properties: {
        title: `R36 Engine 2 Shadow ${meta.label} ($1000 Reference)`,
        kind: 'shadow',
        baseAsset: 'USDT',
        benchmark: meta.benchmark,
        status: 'active',
        navUsd: eqUsd,
        equitySeriesRef: { sync: 'portfolio-equity-usd', seriesId: portfolioId, valueKind: 'numeric', unit: 'base_asset' },
      },
    });

    marginAccounts.push({
      key: accountId,
      properties: {
        title: `Bybit R36 TSMOM Shadow MarginAccount ${meta.slug} (ZERO REAL MONEY)`,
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
      key: `src:balance:bybit:r36-tsmom-shadow:${meta.slug}:USDT`,
      properties: {
        title: `R36 TSMOM Shadow USDT Equity ${meta.slug} ($${eqUsd.toFixed(2)})`,
        accountRef: accountId,
        settlementUnitRef: 'src:unit:USDT-CEX',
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
        title: `${hostProv.label} R36 TSMOM Shadow Mandate (${meta.slug})`,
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
        netBpsSeriesRef: { sync: 'mandate-net-bps', seriesId: mandateId, valueKind: 'numeric', unit: 'bps' },
        state: 'ShadowProbing',
      },
    });

    const rawBookStartedAt = isoOr(bk.started_at, startedAt);
    const bookStartedAt = Date.parse(rawBookStartedAt) <= updatedMs ? rawBookStartedAt : updatedAt;

    telemetry.push({
      key: telemetryId,
      properties: {
        title: `R36 ${meta.slug} Telemetry (rebal=${rebalCount}, legs=${tradeLegs}, lev=${grossLev.toFixed(2)}x, net=${netExp >= 0 ? '+' : ''}${netExp.toFixed(2)}, ret=${retPct >= 0 ? '+' : ''}${retPct.toFixed(3)}%)`,
        mandateRef: mandateId,
        portfolioRef: portfolioId,
        environment: 'shadow',
        windowFrom: bookStartedAt,
        windowTo: updatedAt,
        knownAt: nowIso,
        evidenceDigest: statusDigest,
        sourceSystem: hostProv.sourceSystem,
        performance: {
          tradeCount: tradeLegs,
          winRate: 0,
          meanNetBps: 0,
          netReturnBps: retPct * 100,
          maxDrawdownPct: maxDdPct,
          netPnl: decSigned(netPnlUsd),
          quoteAsset: 'USDT',
        },
        selectivity: {
          evaluatedArmedSignals: Math.max(rebalCount, tickCount),
          submittedOrders: tradeLegs,
          filledOrders: tradeLegs,
        },
        feedHealth,
      },
    });
    timeSeriesPoints.push(
      { sync: 'portfolio-equity-usd', seriesId: portfolioId, ts: updatedAt, value: eqUsd },
      { sync: 'mandate-net-bps', seriesId: mandateId, ts: updatedAt, value: Number((retPct * 100).toFixed(4)) },
    );
  }

  const rawRebals = Array.isArray(r36.rebalances) ? r36.rebalances : [];
  const validRebalEvents = rawRebals.filter((e) => e && e.event === 'rebalance' && e.book && Object.hasOwn(books, e.book)).length;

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
    tickCount,
    armed,
    validRebalEvents,
    orderedBatches,
    timeSeriesPoints,
  };
}

function sha256Buf(buf) {
  return createHash('sha256').update(buf).digest('hex');
}

export function pullLocalR36Shadow({
  stateDir,
  runnerPath,
  host = 'monday-control-plane-gcp',
}) {
  if (!stateDir || !runnerPath) {
    throw new Error('MONDAY_R36_LOCAL_STATE_DIR and MONDAY_R36_RUNNER_PATH are required for local R36 sync');
  }
  const statusBytes = readFileSync(join(stateDir, 'status.json'));
  const journalPath = join(stateDir, 'rebalances.jsonl');
  const journalBytes = existsSync(journalPath) ? readFileSync(journalPath) : Buffer.alloc(0);
  const codeBytes = readFileSync(runnerPath);
  const rebalances = [];
  let malformedJournalLines = 0;
  for (const line of journalBytes.toString('utf8').split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    try {
      rebalances.push(JSON.parse(trimmed));
    } catch {
      malformedJournalLines += 1;
    }
  }
  return {
    host,
    r36Shadow: {
      statusSha256: sha256Buf(statusBytes),
      journalSha256: sha256Buf(journalBytes),
      codeSha256: sha256Buf(codeBytes),
      malformedJournalLines,
      status: JSON.parse(statusBytes.toString('utf8')),
      rebalances,
    },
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

export async function main() {
  const foundryUrl = process.env.MONDAY_FOUNDRY_URL || 'http://127.0.0.1:4780';
  const localStateDir = process.env.MONDAY_R36_LOCAL_STATE_DIR || '/var/lib/monday-r36-tsmom-shadow';
  const localRunnerPath = process.env.MONDAY_R36_RUNNER_PATH || '/opt/monday-r36-tsmom-shadow/r36_tsmom_shadow_runner.py';
  const localHost = process.env.MONDAY_R36_HOST || 'monday-control-plane-gcp';
  const mintBin = process.env.MONDAY_MINT_TOKEN_BIN || '/usr/local/bin/monday-mint-token';

  const remote = pullLocalR36Shadow({
    stateDir: localStateDir,
    runnerPath: localRunnerPath,
    host: localHost,
  });
  const token = execFileSync(mintBin, ['operator', '15m'], { encoding: 'utf8' }).trim();
  const existingMarketIds = await fetchExistingBybitMarketIds(foundryUrl, token);
  const built = buildR36TsmomShadowV3Batches(remote, Date.now(), { existingMarketIds });
  const runTag = built.nowIso.replace(/[-:]/g, '').replace(/\.\d+Z$/, 'Z');

  const submitted = [];
  for (const [source, rows] of built.orderedBatches) {
    if (!rows.length) continue;
    const res = await foundryPostWithTransientRetry(foundryUrl, token, '/ontology/services/submit_stream_batch', {
      source,
      stream: STREAM_NAME,
      batchId: `r36-v32-${runTag}-${source}`,
      mode: 'stream',
      observedAt: built.nowIso,
      rows,
      deleted: [],
      _organization: 'monday',
    });
    const txId = res.transactionId || res.id || res.transaction?.id;
    submitted.push({ source, count: rows.length, txId, state: res.state });
  }

  const applied = [];
  for (const item of submitted) {
    let state = item.state || 'pending';
    let last = null;
    if (item.txId) {
      for (let attempt = 0; attempt < 120; attempt += 1) {
        last = await foundryPostWithTransientRetry(foundryUrl, token, '/ontology/services/index_status', {
          id: item.txId,
          _organization: 'monday',
        });
        state = last.state || last.status || state;
        if (state === 'applied' || state === 'failed' || state === 'canceled') break;
        await delay(1_000);
      }
      if (state !== 'applied') {
        throw new Error(`Batch ${item.source} (${item.txId}) ended in state=${state}: ${JSON.stringify(last)}`);
      }
    }
    applied.push({ ...item, finalState: state });
  }

  let timeSeriesIngested = 0;
  for (const pt of (built.timeSeriesPoints || [])) {
    if (!Number.isFinite(pt.value)) continue;
    try {
      await foundryPostWithTransientRetry(foundryUrl, token, '/ontology/services/ingest_time_series', {
        sync: pt.sync,
        seriesId: pt.seriesId,
        points: [{ ts: pt.ts, value: pt.value }],
        _organization: 'monday',
      });
      timeSeriesIngested += 1;
    } catch {
      // Non-fatal: hourly telemetry objects remain authoritative if time-series sync is unavailable
    }
  }

  const relate = {};
  for (const dom of ['Strategy', 'Trading']) {
    relate[dom] = await foundryPostWithTransientRetry(foundryUrl, token, '/ontology/actions', () => ({
      action: 'RelateV3DomainRecords',
      input: { domain: dom },
      requestId: `r36-v32-relate-${dom}-${runTag}-${randomUUID().slice(0, 8)}`,
      organization: 'monday',
    }));
  }

  console.log(JSON.stringify({
    ok: true,
    ontologyVersion: built.ontologyVersion,
    syncedAt: built.nowIso,
    r36UpdatedAt: built.updatedAt,
    programId: built.programId,
    receiptId: built.receiptId,
    tickCount: built.tickCount,
    armed: built.armed,
    validRebalEvents: built.validRebalEvents,
    batches: applied,
    timeSeriesIngested,
    relateSummary: Object.fromEntries(
      Object.entries(relate).map(([k, v]) => [k, v?.status || v?.outcome || 'ok']),
    ),
  }, null, 2));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((err) => {
    console.error(err instanceof Error ? err.stack || err.message : String(err));
    process.exit(1);
  });
}
