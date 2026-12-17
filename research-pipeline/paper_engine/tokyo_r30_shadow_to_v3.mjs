#!/usr/bin/env node
// Cloud-native Aliyun Tokyo (bybit-paper-tyo) -> GCP Tokyo (MondayV3 3.1.0)
// Read-only R30 v3 OFP+L2 5-Book Shadow projector (`ssh ... r30-shadow`).
// Verifies SHA-256 model/bundle digests and heartbeat freshness fail-closed,
// projects canonical MondayV3 3.1.0 Meta-Ontology objects (`PlaybookProgram`,
// `ExecutionReceipt`, `Portfolio`, `MarginAccount`, `Balance`, `TradingMandate`,
// `ExecutionTelemetry`) via Foundry `submit_stream_batch`, waits for terminal
// indexer application, and reconciles graph links via `RelateV3DomainRecords`.
// Strictly read-only, zero hot-path coupling, zero real-money authority.
import { execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

export const STREAM_NAME = 'aliyun-tokyo-r30-shadow-v31';
export const MAX_STALE_MS = 600_000; // 10 min max heartbeat age
export const MAX_FUTURE_SKEW_MS = 60_000; // 1 min max clock skew
export const DEFAULT_NUMPY_MODEL_ARTIFACT_ID = 'f6199efa-e4bc-4c8d-8b45-aee20a9698a9';

export const R30_ADDRESSED_DIRECTIVES = [
  'gov:dir:bybit-vs-binance-liquidation-side-opposite-convention',
  'gov:dir:r30-ofp-continuation-falsified-seq-dl-beats-tabular',
  'gov:dir:r30-v2-idiosyncratic-5m-vs-synchronized-15m30m-impact',
];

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

/**
 * Pure fail-closed builder turning the Tokyo forced-command `r30-shadow` export
 * payload into ordered MondayV3 3.1.0 `submit_stream_batch` rows.
 */
export function buildR30ShadowV3Batches(remote, nowMs = Date.now(), opts = {}) {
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

  const ws = st.ws_health || {};
  const bybitUp = Boolean(ws.bybit_connected);
  const binanceUp = Boolean(ws.binance_connected);
  const validBbo = Math.max(0, Math.trunc(Number(ws.valid_bbo_syms ?? 0)));
  const l2Cov = Math.max(0, Math.trunc(Number(ws.l2_covered_syms ?? 0)));
  const barsCompleted = Math.max(0, Math.trunc(Number(ws.bars_completed ?? 0)));
  const armed = Boolean(ws.armed);
  const feedHealthy = bybitUp && binanceUp && validBbo >= 30 && l2Cov >= 30;

  const programId = 'src:program:r30-ofp-l2-cascade-dl';
  const receiptId = `src:receipt:r30-shadow:${statusDigest.slice(0, 16)}`;
  const modelArtifactResourceId = opts.modelArtifactResourceId || DEFAULT_NUMPY_MODEL_ARTIFACT_ID;

  const programs = [{
    key: programId,
    properties: {
      title: `RSI-R30 v3 Dual-Venue OFP+L2 Sequence DL Ensemble (${st.source_bundle_sha256.slice(0, 12)})`,
      archetype: 'ContinuousQuoting',
      paradigm: 'hft_microstructure',
      addressedDirectiveRefs: R30_ADDRESSED_DIRECTIVES,
      objective: '5s dual-venue OFP+L2 cascade continuation/fade classification via frozen 3-seed CausalTCN + 3-seed Patch MicroTransformer Pure-NumPy ensemble (SHADOW_ONLY_ZERO_REAL_MONEY; study gov:study:micro-ofp-cascade-202612)',
      executionRules: {
        toxicityGuardMode: 'pull_quotes',
        legFailurePolicy: 'passive_flatten',
        maxLegUnhedgedMs: 500,
      },
      applicableRegimes: ['normal', 'mean_reverting'],
      modelArtifactResourceId,
      codeDigest,
      parameterDigest: paramDigest,
      knownAt: updatedAt,
    },
  }];

  const receipts = [{
    key: receiptId,
    properties: {
      title: `Tokyo R30 Shadow Heartbeat (bars=${barsCompleted} bbo=${validBbo}/36 l2=${l2Cov}/36 armed=${armed} rss=${st.rss_mb}MB)`,
      operationId: 'r30-shadow:heartbeat',
      externalId: 'bybit-r30-ofp-l2-shadow.service',
      providerRef: 'aliyun-tyo-ecs',
      computeEndpointResourceId: 'aliyun-tyo-ecs-edge',
      status: feedHealthy ? (armed ? 'active' : 'warming_up') : 'degraded',
      sequence: Math.max(1, barsCompleted),
      observedAt: updatedAt,
      payloadDigest: statusDigest,
      verifiedSource: 'aliyun-tokyo:bybit-r30-ofp-l2-shadow',
    },
  }];

  const feedHealth = {
    validTransitions: barsCompleted,
    staleTransitions: feedHealthy ? 0 : 1,
    crossedTransitions: 0,
    cancelAllTriggers: 0,
    omsExpectedRejects: 0,
    omsFatalRejects: 0,
    onchainReorgCount: 0,
  };

  const portfolios = [];
  const marginAccounts = [];
  const balances = [];
  const mandates = [];
  const telemetry = [];

  for (const [bookKey, bk] of Object.entries(books)) {
    const meta = BOOK_METADATA[bookKey] || {
      slug: slug(bookKey, 48).toLowerCase(),
      label: `R30 Shadow Book ${bookKey}`,
      benchmark: 'R30 v3 shadow reference ($1000 book)',
    };
    const portfolioId = `src:portfolio:r30-ofp-l2-shadow:${meta.slug}`;
    const accountId = `src:account:bybit:r30-ofp-l2-shadow:${meta.slug}`;
    const mandateId = `src:mandate:r30-shadow:${meta.slug}`;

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

    portfolios.push({
      key: portfolioId,
      properties: {
        title: `R30 Shadow ${meta.label} ($1000 Reference)`,
        kind: 'shadow',
        baseAsset: 'USDT',
        benchmark: meta.benchmark,
        status: 'active',
        navUsd: eqUsd,
      },
    });

    marginAccounts.push({
      key: accountId,
      properties: {
        title: `Bybit R30 Shadow MarginAccount ${meta.slug} (ZERO REAL MONEY)`,
        portfolioRef: portfolioId,
        venueRef: 'src:market:bybit',
        accountMode: 'SHADOW',
        marginMode: 'cross_margin',
        equityUsd: eqUsd,
        marginBufferRatio: 5.0,
        asOf: updatedAt,
        nativeSource: 'aliyun-tokyo:bybit-r30-ofp-l2-shadow',
        reconciliationStatus: 'reconciled',
        mismatchCount: 0,
        status: 'active',
      },
    });

    balances.push({
      key: `src:balance:bybit:r30-ofp-l2-shadow:${meta.slug}:USDT`,
      properties: {
        title: `R30 Shadow USDT Equity ${meta.slug} ($${eqUsd.toFixed(2)})`,
        accountRef: accountId,
        settlementUnitRef: 'src:unit:USDT-CEX',
        amount: { assetId: 'USDT', amount: decSigned(eqUsd) },
        available: { assetId: 'USDT', amount: decSigned(eqUsd) },
        asOf: updatedAt,
        nativeSource: 'aliyun-tokyo:bybit-r30-ofp-l2-shadow',
        reconciliationStatus: 'reconciled',
      },
    });

    // TradingMandate.observedState enum: 'active' | 'suspended' | 'retired' | 'unknown'
    const observedState = !feedHealthy ? 'unknown' : (armed ? 'active' : 'suspended');
    mandates.push({
      key: mandateId,
      properties: {
        title: `Aliyun Tokyo R30 Shadow Mandate (${meta.slug})`,
        programRef: programId,
        portfolioRef: portfolioId,
        marginAccountRefs: [accountId],
        riskPolicyRef: 'gov:risk:shadow-readonly-default',
        lastReceiptRef: receiptId,
        computeEndpointResourceId: 'aliyun-tyo-ecs-edge',
        environment: 'shadow',
        desiredState: 'active',
        observedState,
        allocatedCapital: { assetId: 'USDT', amount: '1000' },
        configDigest: paramDigest,
        requestedBy: 'operator',
        observedAt: updatedAt,
        state: 'ShadowProbing',
      },
    });

    telemetry.push({
      key: `src:telemetry:r30-shadow:${meta.slug}:${statusDigest.slice(0, 16)}`,
      properties: {
        title: `R30 ${meta.slug} Telemetry (n=${nTrades}, open=${nOpen}, mean=${meanNetBps.toFixed(2)}bps, ret=${retPct >= 0 ? '+' : ''}${retPct.toFixed(3)}%)`,
        mandateRef: mandateId,
        portfolioRef: portfolioId,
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

  const rawTrades = Array.isArray(r30.trades) ? r30.trades : [];
  const closedTradeCount = rawTrades.filter((t) => t && t.event === 'close' && t.sym && t.book).length;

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
    ontologyVersion: '3.1.0',
    nowIso,
    updatedAt,
    startedAt,
    programId,
    receiptId,
    statusDigest,
    codeDigest,
    weightsDigest: st.numpy_weights_sha256,
    sourceBundleDigest: st.source_bundle_sha256,
    barsCompleted,
    armed,
    closedTradeCount,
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
  const modelArtifactResourceId = process.env.MONDAY_R30_MODEL_ARTIFACT_ID || DEFAULT_NUMPY_MODEL_ARTIFACT_ID;

  const remote = pullTokyoR30Shadow({ host: tokyoHost, sshKey, knownHosts });
  const built = buildR30ShadowV3Batches(remote, Date.now(), { modelArtifactResourceId });

  const token = execFileSync(mintBin, ['operator', '15m'], { encoding: 'utf8' }).trim();
  const runTag = built.nowIso.replace(/[-:]/g, '').replace(/\.\d+Z$/, 'Z');

  const submitted = [];
  for (const [source, rows] of built.orderedBatches) {
    if (!rows.length) continue;
    const res = await foundryPost(foundryUrl, token, '/ontology/services/submit_stream_batch', {
      source,
      stream: STREAM_NAME,
      batchId: `r30-v31-${runTag}-${source}`,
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
  for (const dom of ['Strategy', 'Trading']) {
    relate[dom] = await foundryPost(foundryUrl, token, '/ontology/actions', {
      action: 'RelateV3DomainRecords',
      input: { domain: dom },
      requestId: `r30-v31-relate-${dom}-${runTag}-${randomUUID().slice(0, 8)}`,
      organization: 'monday',
    });
  }

  console.log(JSON.stringify({
    ok: true,
    ontologyVersion: built.ontologyVersion,
    syncedAt: built.nowIso,
    r30UpdatedAt: built.updatedAt,
    programId: built.programId,
    receiptId: built.receiptId,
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
