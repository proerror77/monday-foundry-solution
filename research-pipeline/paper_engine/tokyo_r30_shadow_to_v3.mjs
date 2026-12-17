#!/usr/bin/env node
// Cloud-native Aliyun Tokyo (bybit-paper-tyo) -> GCP Tokyo (MondayV3 3.0.2)
// Read-only R30 v3 OFP+L2 5-Book Shadow projection service.
// Pulls read-only telemetry via forced-command SSH (`r30-shadow`), verifies SHA-256
// digests and heartbeat freshness fail-closed, projects canonical MondayV3 objects
// via Foundry `submit_stream_batch`, waits for terminal indexer application, and
// reconciles graph links via `RelateV3DomainRecords`.
// Strictly read-only, zero hot-path coupling, zero real-money authority.
import { execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

export const STREAM_NAME = 'aliyun-tokyo-r30-ofp-l2-shadow';
export const MAX_STALE_MS = 600_000; // 10 min max heartbeat age
export const MAX_FUTURE_SKEW_MS = 60_000; // 1 min max clock skew
export const MAX_TRADES_PER_BATCH = 200;

export const BOOK_METADATA = {
  book0_arm6_pas7p5_sl120: {
    slug: 'book0-arm6-pas7p5-sl120',
    label: 'Book 0 Primary (arm6 TCN+TFM Ensemble, Passive 7.5bp, SL 120bp)',
    benchmark: 'VIP0 7.5bp trade-through passive shadow reference ($1000 book)',
  },
  book1_arm5_tfm_pas7p5_sl120: {
    slug: 'book1-arm5-tfm-pas7p5-sl120',
    label: 'Book 1 Control (arm5 Patch MicroTransformer, Passive 7.5bp, SL 120bp)',
    benchmark: 'Single-family Transformer ablation control ($1000 book)',
  },
  book2_arm6_taker11_sl250: {
    slug: 'book2-arm6-taker11-sl250',
    label: 'Book 2 Control (arm6 TCN+TFM Ensemble, Taker 11bp, SL 250bp)',
    benchmark: 'Immediate taker execution comparison control ($1000 book)',
  },
  book3_arm1_syncfade_pas7p5: {
    slug: 'book3-arm1-syncfade-pas7p5',
    label: 'Book 3 Zero-Fit Control (Synchronized Flush Fade, Passive 7.5bp)',
    benchmark: 'Zero-fit rule-based fade baseline ($1000 book)',
  },
  book4_arm0_cont_pas7p5: {
    slug: 'book4-arm0-cont-pas7p5',
    label: 'Book 4 Negative Control (Pure Shock Continuation, Passive 7.5bp)',
    benchmark: 'Falsified continuation negative control ($1000 book)',
  },
};

export function sha256(str) {
  return createHash('sha256').update(String(str)).digest('hex');
}

export function isHex64(val) {
  return typeof val === 'string' && /^[a-f0-9]{64}$/.test(val);
}

export function decPos(val, fallback = '0') {
  if (val === null || val === undefined) return fallback;
  const n = Number(val);
  if (!Number.isFinite(n) || n < 0) return fallback;
  const s = n.toFixed(10).replace(/\.?0+$/, '');
  return /^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$/.test(s) ? s : fallback;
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

export function slug(raw, maxLen = 80) {
  return String(raw || 'unknown').replace(/[^A-Za-z0-9._:/-]+/g, '-').slice(0, maxLen);
}

export function baseAssetFromPerp(symbol) {
  const cleaned = String(symbol || 'UNKNOWN').replace(/USDT$/i, '').replace(/[^A-Za-z0-9._:/-]+/g, '');
  return cleaned || 'UNKNOWN';
}

/**
 * Pure fail-closed builder turning the Tokyo forced-command `r30-shadow` export
 * payload into ordered MondayV3 `submit_stream_batch` rows.
 */
export function buildR30ShadowV3Batches(remote, nowMs = Date.now()) {
  const nowIso = new Date(nowMs).toISOString();
  if (remote?.host !== 'bybit-paper-tyo') {
    throw new Error(`Unexpected remote host: ${remote?.host}`);
  }
  const r30 = remote?.r30Shadow;
  const st = r30?.status;
  if (!st || typeof st !== 'object') {
    throw new Error('Missing r30Shadow.status in Tokyo export payload');
  }
  if (st.schema !== 'monday.r30_ofp_l2_shadow_status.v1') {
    throw new Error(`Unexpected R30 status schema: ${st.schema}`);
  }
  if (st.mode !== 'SHADOW_ONLY_ZERO_REAL_MONEY') {
    throw new Error(`Refusing non-shadow R30 mode: ${st.mode}`);
  }
  if (st.service !== 'bybit-r30-ofp-l2-shadow') {
    throw new Error(`Unexpected R30 service identity: ${st.service}`);
  }
  if (!isHex64(st.source_bundle_sha256) || !isHex64(st.numpy_weights_sha256)) {
    throw new Error('Missing or invalid SHA-256 model digests in R30 status');
  }
  if (r30.weightsSha256 && r30.weightsSha256 !== st.numpy_weights_sha256) {
    throw new Error(
      `Live weights digest drift: disk=${r30.weightsSha256.slice(0, 12)} != status=${st.numpy_weights_sha256.slice(0, 12)}`,
    );
  }

  const updatedMs = Date.parse(st.updated_at);
  if (!Number.isFinite(updatedMs)) {
    throw new Error(`Invalid R30 updated_at timestamp: ${st.updated_at}`);
  }
  const ageMs = nowMs - updatedMs;
  if (ageMs < -MAX_FUTURE_SKEW_MS) {
    throw new Error(`R30 heartbeat clock ahead by ${-ageMs}ms`);
  }
  if (ageMs > MAX_STALE_MS) {
    throw new Error(`R30 heartbeat stale (${ageMs}ms > ${MAX_STALE_MS}ms)`);
  }

  const updatedAt = new Date(updatedMs).toISOString();
  const startedAt = isoOr(st.started_at, updatedAt);
  const statusDigest = isHex64(r30.statusSha256) ? r30.statusSha256 : sha256(JSON.stringify(st));
  const tradesDigest = isHex64(r30.tradesSha256) ? r30.tradesSha256 : sha256(JSON.stringify(r30.trades || []));
  const codeDigest = isHex64(r30.codeSha256) ? r30.codeSha256 : statusDigest;
  const inferDigest = isHex64(r30.inferSha256) ? r30.inferSha256 : codeDigest;
  const manifestDigest = isHex64(r30.manifestSha256) ? r30.manifestSha256 : statusDigest;

  const books = st.books || {};
  const paramDigest = sha256(JSON.stringify({
    study_id: st.study_id,
    plan_version_id: st.plan_version_id,
    source_bundle_sha256: st.source_bundle_sha256,
    numpy_weights_sha256: st.numpy_weights_sha256,
    infer_sha256: inferDigest,
    manifest_sha256: manifestDigest,
    books_config: Object.fromEntries(
      Object.entries(books).sort(([a], [b]) => a.localeCompare(b)).map(([k, v]) => [k, {
        mode: v.mode,
        hurdle_bps: v.hurdle_bps,
        fee_rt_bps: v.fee_rt_bps,
        stop_loss_bps: v.stop_loss_bps,
      }]),
    ),
  }));

  const strategyId = 'src:strategy:r30-ofp-l2-cascade-dl';
  const versionId = `src:version:r30-ofp-l2-cascade-dl:${st.source_bundle_sha256.slice(0, 12)}`;
  const runtimeId = 'src:runtime:bybit-r30-ofp-l2-shadow-tyo';

  const instruments = new Map();
  const markets = new Map();
  const strategies = new Map();
  const strategyVersions = new Map();
  const runtimes = new Map();
  const portfolios = new Map();
  const accounts = new Map();
  const balances = new Map();
  const snapshots = new Map();
  const orders = new Map();
  const fills = new Map();
  const rollups = new Map();
  const healthObs = new Map();

  function ensureBybitPerp(symbol) {
    const venueRef = 'src:market:bybit';
    const instId = `src:market:bybit:perpetual:${symbol}`;
    const mktId = `src:market:mkt:bybit:perpetual:${symbol}`;
    if (!instruments.has(instId)) {
      instruments.set(instId, {
        key: instId,
        properties: {
          title: `BYBIT perpetual ${symbol}`,
          venueRef,
          instrumentKey: `bybit:perpetual:${symbol}`,
          symbol,
          marketMechanism: 'order_book',
          productKind: 'perpetual',
          status: 'trading',
        },
      });
    }
    if (!markets.has(mktId)) {
      markets.set(mktId, {
        key: mktId,
        properties: {
          title: `BYBIT perpetual ${symbol}`,
          venueRef,
          instrumentRef: instId,
        },
      });
    }
    return { venueRef, instId, mktId };
  }

  strategies.set(strategyId, {
    key: strategyId,
    properties: {
      title: 'RSI-R30 v3 Dual-Venue OFP+L2 Sign-Equivariant Sequence DL Ensemble (arm6)',
      strategyFamily: 'frozen_model',
      targetVenues: ['bybit', 'binance'],
      owner: 'operator',
      objective: '5s dual-venue OFP+L2 cascade continuation/fade classification via frozen 3-seed CausalTCN + 3-seed Patch MicroTransformer ensemble (SHADOW_ONLY_ZERO_REAL_MONEY; study gov:study:micro-ofp-cascade-202612)',
    },
  });

  strategyVersions.set(versionId, {
    key: versionId,
    properties: {
      title: `r30-v3-arm6-numpy (${st.source_bundle_sha256.slice(0, 12)})`,
      strategyRef: strategyId,
      codeDigest,
      modelDigest: st.numpy_weights_sha256,
      parameterDigest: paramDigest,
      featureContract: 'monday.r30_ofp_l2.34ch.v3',
      knownAt: updatedAt,
    },
  });

  const ws = st.ws_health || {};
  const bybitUp = Boolean(ws.bybit_connected);
  const binanceUp = Boolean(ws.binance_connected);
  const validBbo = Number(ws.valid_bbo_syms ?? 0);
  const l2Cov = Number(ws.l2_covered_syms ?? 0);
  const barsCompleted = Number(ws.bars_completed ?? 0);
  const armed = Boolean(ws.armed);
  const lastInferMs = Number(ws.last_infer_ms ?? 0);
  const feedHealthy = bybitUp && binanceUp && validBbo >= 30 && l2Cov >= 30;

  runtimes.set(runtimeId, {
    key: runtimeId,
    properties: {
      title: 'Aliyun Tokyo R30 v3 Pure-NumPy 5-Book OFP+L2 Shadow Runtime (Zero Real Money)',
      engineVersion: `python-r30-shadow:${codeDigest.slice(0, 12)}`,
      environment: 'shadow',
      health: feedHealthy ? 'healthy' : 'degraded',
      tradingMode: !feedHealthy ? 'degraded' : (armed ? 'normal' : 'paused'),
    },
  });

  const feedHealth = {
    validTransitions: Math.max(0, Math.trunc(barsCompleted)),
    staleTransitions: feedHealthy ? 0 : 1,
    crossedTransitions: 0,
    cancelAllTriggers: 0,
    omsExpectedRejects: 0,
    omsFatalRejects: 0,
    onchainReorgCount: 0,
  };

  healthObs.set(`src:health:bybit-r30-ofp-l2-shadow-tyo:${statusDigest.slice(0, 16)}`, {
    key: `src:health:bybit-r30-ofp-l2-shadow-tyo:${statusDigest.slice(0, 16)}`,
    properties: {
      title: `R30 Shadow Health (bbo=${validBbo}/36 l2=${l2Cov}/36 bars=${barsCompleted} armed=${armed} rss=${st.rss_mb}MB)`,
      runtimeRef: runtimeId,
      eventAt: updatedAt,
      knownAt: nowIso,
      sourceSystem: 'aliyun-tokyo:bybit-r30-ofp-l2-shadow',
      latencyP99Ms: Number.isFinite(lastInferMs) && lastInferMs >= 0 ? lastInferMs : 0,
      rejectionRate: 0,
      connectionState: (bybitUp && binanceUp) ? 'connected' : ((bybitUp || binanceUp) ? 'degraded' : 'disconnected'),
      marketDataState: (validBbo >= 30 && l2Cov >= 30) ? 'valid' : 'stale',
      feedHealth,
    },
  });

  // Project all 5 parallel shadow books under canonical Portfolio / Account / Balance / Snapshot / Rollup
  const accountByBook = new Map();
  for (const [bookKey, bk] of Object.entries(books)) {
    const meta = BOOK_METADATA[bookKey] || {
      slug: slug(bookKey, 48).toLowerCase(),
      label: `R30 Shadow Book ${bookKey}`,
      benchmark: 'R30 v3 shadow reference ($1000 book)',
    };
    const portfolioId = `src:portfolio:r30-ofp-l2-shadow:${meta.slug}`;
    const accountId = `src:account:bybit:r30-ofp-l2-shadow:${meta.slug}`;
    accountByBook.set(bookKey, accountId);

    const eqUsd = Number(bk.equity_usd ?? 1000);
    const netPnlUsd = eqUsd - 1000;
    const nTrades = Math.max(0, Math.trunc(Number(bk.n_trades ?? 0)));
    const nOpen = Math.max(0, Math.trunc(Number(bk.n_open ?? 0)));
    const signalsSeen = Math.max(0, Math.trunc(Number(bk.signals_seen ?? 0)));
    const submitted = bk.mode === 'taker'
      ? Math.max(nTrades + nOpen, signalsSeen)
      : Math.max(0, Math.trunc(Number(bk.passive_submitted ?? 0)));
    const winRate = nTrades > 0 && Number.isFinite(Number(bk.wr))
      ? Math.min(1, Math.max(0, Number(bk.wr)))
      : 0;
    const meanNetBps = nTrades > 0 && Number.isFinite(Number(bk.mean_net_bps)) ? Number(bk.mean_net_bps) : 0;
    const retPct = Number.isFinite(Number(bk.ret_pct)) ? Number(bk.ret_pct) : 0;
    const maxDdPct = Number.isFinite(Number(bk.max_dd_pct)) ? Number(bk.max_dd_pct) : 0;

    portfolios.set(portfolioId, {
      key: portfolioId,
      properties: {
        title: `R30 Shadow ${meta.label} ($1000 Reference)`,
        kind: 'shadow',
        baseAsset: 'USDT',
        benchmark: meta.benchmark,
        status: 'active',
      },
    });

    accounts.set(accountId, {
      key: accountId,
      properties: {
        title: `Bybit R30 Shadow Account ${meta.slug} (ZERO REAL MONEY)`,
        portfolioRef: portfolioId,
        venueRef: 'src:market:bybit',
        accountMode: 'SHADOW',
        status: 'active',
      },
    });

    balances.set(`src:balance:bybit:r30-ofp-l2-shadow:${meta.slug}:USDT`, {
      key: `src:balance:bybit:r30-ofp-l2-shadow:${meta.slug}:USDT`,
      properties: {
        title: `R30 Shadow USDT Equity ${meta.slug} ($${eqUsd.toFixed(2)})`,
        accountRef: accountId,
        amount: { assetId: 'USDT', amount: decSigned(eqUsd) },
        available: { assetId: 'USDT', amount: decSigned(eqUsd) },
        asOf: updatedAt,
        nativeSource: 'aliyun-tokyo:bybit-r30-ofp-l2-shadow',
        reconciliationStatus: 'reconciled',
      },
    });

    snapshots.set(`src:snapshot:r30-ofp-l2-shadow:${meta.slug}:${statusDigest.slice(0, 16)}`, {
      key: `src:snapshot:r30-ofp-l2-shadow:${meta.slug}:${statusDigest.slice(0, 16)}`,
      properties: {
        title: `R30 ${meta.slug} Snapshot (n=${nTrades}, open=${nOpen}, eq=$${eqUsd.toFixed(2)})`,
        portfolioRef: portfolioId,
        revision: `bars-${barsCompleted}-trades-${nTrades}-${updatedAt}`,
        takenAt: updatedAt,
        knownAt: nowIso,
        evidenceDigest: statusDigest,
        nativeSource: 'aliyun-tokyo:bybit-r30-ofp-l2-shadow',
        reconciliationStatus: 'reconciled',
        mismatchCount: 0,
      },
    });

    rollups.set(`src:rollup:r30-ofp-l2-shadow:${meta.slug}:${statusDigest.slice(0, 16)}`, {
      key: `src:rollup:r30-ofp-l2-shadow:${meta.slug}:${statusDigest.slice(0, 16)}`,
      properties: {
        title: `R30 ${meta.slug} Rollup (n=${nTrades}, mean=${meanNetBps.toFixed(2)}bps, ret=${retPct >= 0 ? '+' : ''}${retPct.toFixed(3)}%)`,
        portfolioRef: portfolioId,
        strategyVersionRef: versionId,
        environment: 'shadow',
        windowFrom: startedAt,
        windowTo: updatedAt,
        knownAt: nowIso,
        evidenceDigest: statusDigest,
        sourceSystem: 'aliyun-tokyo:bybit-r30-ofp-l2-shadow',
        performance: {
          tradeCount: nTrades,
          winRate,
          meanNetBps,
          netReturnBps: retPct * 100,
          maxDrawdownPct: maxDdPct,
          netPnl: decSigned(netPnlUsd),
          quoteAsset: 'USDT',
        },
        selectivity: {
          evaluatedArmedSignals: signalsSeen,
          submittedOrders: submitted,
          filledOrders: nTrades + nOpen,
        },
        feedHealth,
      },
    });
  }

  // Project recent settled shadow trades (`event === 'close'`) as read-only Orders + Fills
  const rawTrades = Array.isArray(r30.trades) ? r30.trades : [];
  const closedTrades = rawTrades.filter((t) => t && t.event === 'close' && t.sym && t.book);
  const recentClosed = closedTrades.slice(-MAX_TRADES_PER_BATCH);
  for (let i = 0; i < recentClosed.length; i += 1) {
    const tr = recentClosed[i];
    const bookKey = String(tr.book);
    const accountId = accountByBook.get(bookKey);
    if (!accountId) continue;
    const bookSpec = books[bookKey] || {};
    const isPassive = bookSpec.mode !== 'taker';
    const feeRtBps = Number(bookSpec.fee_rt_bps ?? (isPassive ? 7.5 : 11.0));
    const { instId } = ensureBybitPerp(String(tr.sym));

    const closeAt = isoOr(tr.ts, updatedAt);
    const holdSec = Math.max(5, Number(tr.hold_bars ?? 1) * 5);
    const entryAt = Number.isFinite(Number(tr.entry_ms))
      ? new Date(Number(tr.entry_ms)).toISOString()
      : new Date(Date.parse(closeAt) - holdSec * 1000).toISOString();
    const tradeHash = sha256(
      `${bookKey}:${tr.sym}:${tr.ts_ms ?? closeAt}:${tr.side}:${tr.entry_px}:${tr.exit_px}`,
    ).slice(0, 16);

    const entrySide = Number(tr.side) === 1 ? 'buy' : 'sell';
    const exitSide = entrySide === 'buy' ? 'sell' : 'buy';
    const entryPxNum = Number(tr.entry_px ?? 0);
    const entryPx = decPos(tr.entry_px);
    const exitPx = decPos(tr.exit_px);
    const netBp = Number(tr.net_bp ?? 0);
    const pnlUsd = Number(tr.pnl_usd ?? 0);
    const recordedNotional = Number(tr.notional_usd);
    const notionalUsd = (Number.isFinite(recordedNotional) && recordedNotional > 0)
      ? recordedNotional
      : ((Number.isFinite(netBp) && Math.abs(netBp) > 1e-6 && Number.isFinite(pnlUsd))
        ? Math.abs(pnlUsd / (netBp / 10_000))
        : 250.0);
    const recordedBaseQty = Number(tr.base_qty);
    const baseQty = (Number.isFinite(recordedBaseQty) && recordedBaseQty > 0)
      ? recordedBaseQty
      : (entryPxNum > 0 ? notionalUsd / entryPxNum : 0);
    const baseAsset = baseAssetFromPerp(tr.sym);
    const qtyObj = { assetId: baseAsset, amount: decPos(baseQty) };
    const feeUsd = decSigned(((notionalUsd * feeRtBps) / 10_000).toFixed(6));
    const ledgerRef = `bybit-r30-ofp-l2-shadow:trades.jsonl:${tradesDigest.slice(0, 12)}:${tradeHash}`;

    const entryOrderId = `src:order:r30-shadow:${tradeHash}:entry`;
    const exitOrderId = `src:order:r30-shadow:${tradeHash}:exit`;
    const bookTag = slug(bookKey, 32);

    orders.set(entryOrderId, {
      key: entryOrderId,
      properties: {
        title: `R30 Shadow ${bookTag} ${entrySide.toUpperCase()} ${tr.sym} @ ${entryPx}`,
        accountRef: accountId,
        instrumentRef: instId,
        externalOrderId: `r30-entry-${tradeHash}`,
        clientOrderId: `r30-${bookTag}-${tradeHash}-in`,
        side: entrySide,
        orderType: isPassive ? 'limit' : 'market',
        tif: isPassive ? 'PostOnly' : 'IOC',
        reduceOnly: false,
        orderStatus: 'filled',
        requestedQty: qtyObj,
        filledQty: qtyObj,
        limitPrice: entryPx,
        fillCount: 1,
        knownAt: entryAt,
        ledgerRef,
      },
    });
    fills.set(`src:fill:r30-shadow:${tradeHash}:entry`, {
      key: `src:fill:r30-shadow:${tradeHash}:entry`,
      properties: {
        title: `R30 Shadow Fill ${entrySide.toUpperCase()} ${tr.sym} @ ${entryPx}`,
        orderRef: entryOrderId,
        externalFillId: `r30-fill-in-${tradeHash}`,
        liquidityRole: isPassive ? 'maker' : 'taker',
        executedQty: qtyObj,
        executionPrice: entryPx,
        feePaid: { assetId: 'USDT', amount: '0' },
        executedAt: entryAt,
        knownAt: entryAt,
        ledgerRef,
      },
    });

    orders.set(exitOrderId, {
      key: exitOrderId,
      properties: {
        title: `R30 Shadow ${bookTag} ${exitSide.toUpperCase()} ${tr.sym} @ ${exitPx} (${tr.reason || 'ttl'})`,
        accountRef: accountId,
        instrumentRef: instId,
        externalOrderId: `r30-exit-${tradeHash}`,
        clientOrderId: `r30-${bookTag}-${tradeHash}-out`,
        side: exitSide,
        orderType: 'market',
        tif: 'IOC',
        reduceOnly: true,
        orderStatus: 'filled',
        requestedQty: qtyObj,
        filledQty: qtyObj,
        limitPrice: exitPx,
        fillCount: 1,
        knownAt: closeAt,
        ledgerRef,
      },
    });
    fills.set(`src:fill:r30-shadow:${tradeHash}:exit`, {
      key: `src:fill:r30-shadow:${tradeHash}:exit`,
      properties: {
        title: `R30 Shadow Fill ${exitSide.toUpperCase()} ${tr.sym} @ ${exitPx} (${netBp}bps)`,
        orderRef: exitOrderId,
        externalFillId: `r30-fill-out-${tradeHash}`,
        liquidityRole: 'taker',
        executedQty: qtyObj,
        executionPrice: exitPx,
        feePaid: { assetId: 'USDT', amount: feeUsd },
        executedAt: closeAt,
        knownAt: closeAt,
        ledgerRef,
      },
    });
  }

  const orderedBatches = [
    ['InstrumentSource', [...instruments.values()]],
    ['MarketSource', [...markets.values()]],
    ['StrategySource', [...strategies.values()]],
    ['StrategyVersionSource', [...strategyVersions.values()]],
    ['TradingRuntimeSource', [...runtimes.values()]],
    ['PortfolioSource', [...portfolios.values()]],
    ['TradingAccountSource', [...accounts.values()]],
    ['BalanceSource', [...balances.values()]],
    ['PortfolioSnapshotSource', [...snapshots.values()]],
    ['OrderSource', [...orders.values()]],
    ['FillSource', [...fills.values()]],
    ['ExecutionQualityRollupSource', [...rollups.values()]],
    ['ExecutionHealthObservationSource', [...healthObs.values()]],
  ];

  return {
    nowIso,
    updatedAt,
    startedAt,
    strategyId,
    versionId,
    runtimeId,
    statusDigest,
    codeDigest,
    weightsDigest: st.numpy_weights_sha256,
    sourceBundleDigest: st.source_bundle_sha256,
    barsCompleted,
    armed,
    closedTradeCount: closedTrades.length,
    orderedBatches,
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
    throw new Error(`POST ${path} failed (${res.status}): ${JSON.stringify(payload)}`);
  }
  return payload;
}

function pullTokyoR30Shadow({ host, sshKey, knownHosts }) {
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
    'r30-shadow',
  ], {
    encoding: 'utf8',
    maxBuffer: 20 * 1024 * 1024,
    timeout: 60_000,
  });
  return JSON.parse(stdout);
}

export async function main() {
  const foundryUrl = process.env.MONDAY_FOUNDRY_URL || 'http://127.0.0.1:4780';
  const tokyoHost = process.env.MONDAY_TOKYO_HOST || '';
  const sshKey = process.env.MONDAY_TOKYO_SSH_KEY || '/etc/monday-foundry/secrets/tokyo-reader-ed25519';
  const knownHosts = process.env.MONDAY_TOKYO_KNOWN_HOSTS || '/etc/monday-foundry/tokyo-known-hosts';
  const mintBin = process.env.MONDAY_MINT_TOKEN_BIN || '/usr/local/bin/monday-mint-token';

  const remote = pullTokyoR30Shadow({ host: tokyoHost, sshKey, knownHosts });
  const built = buildR30ShadowV3Batches(remote, Date.now());

  const token = execFileSync(mintBin, ['operator', '15m'], { encoding: 'utf8' }).trim();
  const runTag = built.nowIso.replace(/[-:]/g, '').replace(/\.\d+Z$/, 'Z');

  const submitted = [];
  for (const [source, rows] of built.orderedBatches) {
    if (!rows.length) continue;
    const res = await foundryPost(foundryUrl, token, '/ontology/services/submit_stream_batch', {
      source,
      stream: STREAM_NAME,
      batchId: `r30-shadow-${runTag}-${source}`,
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
      for (let attempt = 0; attempt < 50; attempt += 1) {
        last = await foundryPost(foundryUrl, token, '/ontology/services/index_status', {
          id: item.txId,
          _organization: 'monday',
        });
        state = last.state || last.status || state;
        if (state === 'applied' || state === 'failed' || state === 'canceled') break;
        await delay(500);
      }
      if (state !== 'applied') {
        throw new Error(`Batch ${item.source} (${item.txId}) ended in state=${state}: ${JSON.stringify(last)}`);
      }
    }
    applied.push({ ...item, finalState: state });
  }

  const relate = {};
  for (const dom of ['Market', 'Strategy', 'Trading']) {
    relate[dom] = await foundryPost(foundryUrl, token, '/ontology/actions', {
      action: 'RelateV3DomainRecords',
      input: { domain: dom },
      requestId: `r30-shadow-relate-${dom}-${runTag}-${randomUUID().slice(0, 8)}`,
      organization: 'monday',
    });
  }

  console.log(JSON.stringify({
    ok: true,
    syncedAt: built.nowIso,
    r30UpdatedAt: built.updatedAt,
    strategyId: built.strategyId,
    versionId: built.versionId,
    runtimeId: built.runtimeId,
    barsCompleted: built.barsCompleted,
    armed: built.armed,
    closedTradeCount: built.closedTradeCount,
    batches: applied,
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
