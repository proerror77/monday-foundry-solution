#!/usr/bin/env node
/**
 * Read-only collector for Aliyun Tokyo Paper & R25 5-Book L2 Shadow telemetry -> `monday-foundry-seam/v1`
 * (`strategy.json` + `trading.json` + `manifest-index.json`) for official `scripts/sync-domains.mjs`.
 * Strictly read-only, NEVER prints public IPs, NEVER touches `eigos-tokyo-mvp`.
 */
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

export const MAX_STATUS_AGE_MS = 180_000;
export const MAX_FUTURE_SKEW_MS = 60_000;
export const MAX_WS_AGE_MS = 5_000;

export function sha256Hex(buf) {
  return createHash('sha256').update(buf).digest('hex');
}

export function checkStatusFreshness(status, nowMs) {
  const raw = status?.updated_utc;
  if (typeof raw !== 'string' || !raw.trim()) {
    return { fresh: false, ageMs: null, anomaly: 'status_updated_missing' };
  }
  const ts = Date.parse(raw);
  if (!Number.isFinite(ts)) {
    return { fresh: false, ageMs: null, anomaly: `status_updated_invalid=${raw.slice(0, 40)}` };
  }
  const ageMs = nowMs - ts;
  if (ageMs < -MAX_FUTURE_SKEW_MS) {
    return { fresh: false, ageMs, anomaly: `status_clock_ahead_ms=${-ageMs}` };
  }
  if (ageMs > MAX_STATUS_AGE_MS) {
    return { fresh: false, ageMs, anomaly: `status_stale_ms=${ageMs}` };
  }
  return { fresh: true, ageMs: Math.max(0, ageMs), anomaly: null };
}

export function compactUtcSeconds(isoOrMs) {
  const ms = typeof isoOrMs === 'number' ? isoOrMs : Date.parse(isoOrMs);
  if (!Number.isFinite(ms)) return null;
  return new Date(ms).toISOString().replace(/[-:]/g, '').slice(0, 15); // YYYYMMDDTHHMMSS
}

export function buildManifestDocuments(tel, nowMs = Date.now()) {
  const nowIso = new Date(nowMs).toISOString();
  const obsStamp = compactUtcSeconds(nowMs);

  const l2 = tel.l2_status || {};
  const sb = tel.strat_b_status || {};
  const l2Books = l2.books || {};

  const l2SampleStamp = compactUtcSeconds(l2.updated_utc) || obsStamp;
  const sbSampleStamp = compactUtcSeconds(sb.updated_utc) || obsStamp;

  const perfObs = [];
  for (const [arm, b] of Object.entries(l2Books)) {
    const sampleHash = sha256Hex(JSON.stringify({ arm, updated_utc: l2.updated_utc || null, book: b })).slice(0, 8);
    perfObs.push({
      observationId: `src:perf-r25-${arm.slice(0, 22)}-${l2SampleStamp}-${sampleHash}`,
      title: `Tokyo R25 L2 Shadow (${arm}) @ ${l2SampleStamp}Z`,
      trialRef: 'src:trial-tokyo-r25-l2-shadow',
      windowFrom: l2.started_at_utc || nowIso,
      windowTo: l2.updated_utc || nowIso,
      returnSummary: `ret=${b.total_return_pct >= 0 ? '+' : ''}${b.total_return_pct}% mean=${b.mean_net_vip0_bps}bp eq=$${b.equity_1000_usd}`,
      riskSummary: `maxDD=${b.max_dd_pct}% sl=${b.sl_hits} open=${b.open_positions} cbActive=${Boolean(l2.cb_active)}`,
      volumeSummary: `trades=${b.total_trades} armed=${b.armed_quotes} tp=${b.tp_hits} topSym=${b.top_symbol || 'none'}`,
      costSummary: 'Bybit VIP0 (4bp Maker-Maker RT, 7.5bp TTL fallback, live L2 bid1 spread)',
      executionQuality: `l2_orderbook200=${l2.l2_orderbook200_ready_syms || 0}/36 cov200=${l2.l2_cov_200bp_syms ?? 0}/36 tickers=${l2.tickers_ready_syms ?? 0}/36 tf5m_imb=${l2.taker_flow_5m_imb ?? 0} ws_ms=${l2.ws_age_ms} infer_ms=${l2.last_infer_ms} l2_q_fills=${b.l2_queue_confirmed_fills}/${b.total_trades} same60m=${b.same_sym_60m_fills}`,
      source: 'tokyo-r25-l2-shadow',
    });
  }

  const sbSampleHash = sha256Hex(JSON.stringify({ updated_utc: sb.updated_utc || null, eq: sb.equity_1000_usd, trades: sb.total_trades })).slice(0, 8);
  perfObs.push({
    observationId: `src:perf-strat-b-v2-${sbSampleStamp}-${sbSampleHash}`,
    title: `Tokyo Paper Strategy B v2 @ ${sbSampleStamp}Z`,
    trialRef: 'src:trial-tokyo-strategy-b-paper',
    windowFrom: sb.started_at_utc || nowIso,
    windowTo: sb.updated_utc || nowIso,
    returnSummary: `ret=${sb.total_return_pct >= 0 ? '+' : ''}${sb.total_return_pct}% mean=${sb.mean_net_vip0_bps}bp eq=$${sb.equity_1000_usd}`,
    riskSummary: `maxDD=${sb.max_dd_pct}% sl=${sb.sl_hits} open=${sb.open_positions_count} cbActive=${Boolean(sb.circuit_breaker_active)}`,
    volumeSummary: `trades=${sb.total_trades} winRate=${sb.win_rate} tp=${sb.tp_hits} armed=${sb.armed_quotes}`,
    costSummary: 'Bybit VIP0 (4bp Maker-Maker RT, 7.5bp TTL fallback, 250ms latency/cancel-race)',
    executionQuality: `ws_ms=${sb.ws_age_ms} bars=${sb.min_bars_ready} halted=${sb.halted_reason || 'none'}`,
    source: 'tokyo-strategy-b-paper',
  });

  const strategyDoc = {
    scope: 'monday:tokyo:shadow-paper',
    complete: false,
    records: {
      TrialDeployment: [
        {
          trialId: 'src:trial-tokyo-r25-l2-shadow',
          title: 'Tokyo L2 Orderbook.200 & Taker Flow 5-Book Shadow Trial (sv:r25-deep-allneg-l2-shadow-v1)',
          versionRef: 'sv:r25-deep-allneg-l2-shadow-v1',
          environment: 'shadow',
          windowFrom: l2.started_at_utc || nowIso,
          windowTo: new Date(nowMs + 7 * 86_400_000).toISOString(),
        },
        {
          trialId: 'src:trial-tokyo-strategy-b-paper',
          title: 'Tokyo Strategy B GBDT v2 7-Day Forward Paper Trial (sv:strategy-b-gbdt-v2)',
          versionRef: 'sv:strategy-b-gbdt-v2',
          environment: 'paper',
          windowFrom: '2026-12-07T23:48:00Z',
          windowTo: nowIso,
        },
      ],
      PerformanceObservation: perfObs,
    },
  };

  const l2Fresh = checkStatusFreshness(l2, nowMs);
  const l2Anoms = [];
  if (tel.l2_systemd !== 'active') l2Anoms.push(`systemd=${tel.l2_systemd}`);
  if (!l2Fresh.fresh) l2Anoms.push(l2Fresh.anomaly);
  if ((l2.l2_orderbook200_ready_syms || 0) < 36) l2Anoms.push(`l2_ready=${l2.l2_orderbook200_ready_syms}/36`);
  if (!Number.isFinite(l2.ws_age_ms) || l2.ws_age_ms < 0 || l2.ws_age_ms > MAX_WS_AGE_MS) {
    l2Anoms.push(`ws_age_ms=${l2.ws_age_ms}`);
  }

  const sbFresh = checkStatusFreshness(sb, nowMs);
  const sbAnoms = [];
  if (tel.strat_b_systemd !== 'active') sbAnoms.push(`systemd=${tel.strat_b_systemd}`);
  if (!sbFresh.fresh) sbAnoms.push(sbFresh.anomaly);
  if (sb.halted_reason) sbAnoms.push(`halted=${sb.halted_reason}`);
  if (!Number.isFinite(sb.ws_age_ms) || sb.ws_age_ms < 0 || sb.ws_age_ms > MAX_WS_AGE_MS) {
    sbAnoms.push(`ws_age_ms=${sb.ws_age_ms}`);
  }

  const tradingDoc = {
    scope: 'monday:tokyo:shadow-paper',
    complete: false,
    records: {
      TradingRuntime: [
        {
          runtimeId: 'src:rt-tokyo-monday-l2-shadow',
          title: 'Tokyo R25 Pure-NumPy 5-Book L2 Queue Shadow Runtime (Zero Real Money)',
          engineVersion: `r25-l2-shadow@${(l2.bundle_tar_sha256 || l2.manifest_sha256 || '').slice(0, 12)}`,
          health: l2Anoms.length === 0 ? 'healthy' : 'degraded',
        },
        {
          runtimeId: 'src:rt-tokyo-strategy-b-paper',
          title: 'Tokyo Strategy B GBDT v2 Paper Runtime (Zero Real Money)',
          engineVersion: `strategy-b-v2@${(sb.model_sha256 || '').slice(0, 12)}`,
          health: sbAnoms.length === 0 ? 'healthy' : 'degraded',
        },
      ],
      ExecutionHealthObservation: [
        {
          observationId: `src:health-monday-l2-shadow-${obsStamp}`,
          title: `Tokyo R25 5-Book L2 Shadow Health @ ${obsStamp}Z`,
          runtimeRef: 'src:rt-tokyo-monday-l2-shadow',
          rejectionRate: 0.0,
          latencyMs: Number(l2.ws_age_ms ?? 0),
          marketDataState: `orderbook.200=${l2.l2_orderbook200_ready_syms || 0}/36 cov200=${l2.l2_cov_200bp_syms ?? 0}/36 tickers=${l2.tickers_ready_syms ?? 0}/36 tf5m_net=${l2.taker_flow_5m_net_usd ?? 0} tf5m_imb=${l2.taker_flow_5m_imb ?? 0} min_bars=${l2.min_bars_ready || 0} infer_ms=${l2.last_infer_ms || 0} rss_mb=${l2.peak_rss_mb || 0} artifact=${(l2.foundry_artifact_id || '').slice(0, 8)} status_age_ms=${l2Fresh.ageMs ?? -1}`,
          connectionState: l2Anoms.length === 0 ? 'connected' : 'degraded',
          heartbeatAt: l2.updated_utc || nowIso,
          orderAnomalies: l2Anoms.length === 0 ? 'none' : l2Anoms.join(';'),
          observedAt: nowIso,
          source: 'tokyo-r25-l2-shadow',
        },
        {
          observationId: `src:health-strat-b-paper-${obsStamp}`,
          title: `Tokyo Strategy B Paper Health @ ${obsStamp}Z`,
          runtimeRef: 'src:rt-tokyo-strategy-b-paper',
          rejectionRate: 0.0,
          latencyMs: Number(sb.ws_age_ms ?? 0),
          marketDataState: `tickers+trades+kline1m=36/36 min_bars=${sb.min_bars_ready || 0} status_age_ms=${sbFresh.ageMs ?? -1}`,
          connectionState: sbAnoms.length === 0 ? 'connected' : 'degraded',
          heartbeatAt: sb.updated_utc || nowIso,
          orderAnomalies: sbAnoms.length === 0 ? 'none' : sbAnoms.join(';'),
          observedAt: nowIso,
          source: 'tokyo-strategy-b-paper',
        },
      ],
    },
  };

  return { nowIso, strategyDoc, tradingDoc, l2Anoms, sbAnoms };
}

function fetchBothTokyoServices() {
  const rawEcs = execFileSync('aliyun', [
    'ecs', 'DescribeInstances', '--RegionId', 'ap-northeast-1', '--InstanceName', 'bybit-100usd-paper-tokyo',
  ], { encoding: 'utf8', timeout: 15_000 });
  const ip = JSON.parse(rawEcs).Instances.Instance[0].PublicIpAddress.IpAddress[0];
  const py = `
import json, pathlib, subprocess
def load_json(p):
    fp = pathlib.Path(p)
    return json.loads(fp.read_text()) if fp.exists() else {}
def svc(name):
    return subprocess.run(['systemctl', 'is-active', name], capture_output=True, text=True).stdout.strip()
print(json.dumps({
    'l2_systemd': svc('bybit-monday-l2-shadow.service'),
    'l2_status': load_json('/opt/bybit-paper/monday-l2-shadow/state/status.json'),
    'strat_b_systemd': svc('bybit-strategy-b-paper.service'),
    'strat_b_status': load_json('/opt/bybit-paper/strategy-b-paper/state/status.json'),
}))
`;
  const out = execFileSync('ssh', [
    '-i', join(homedir(), '.ssh', 'id_ed25519'),
    '-o', 'StrictHostKeyChecking=accept-new',
    '-o', 'ConnectTimeout=10',
    `root@${ip}`,
    'python3 -',
  ], { input: py, encoding: 'utf8', timeout: 20_000 });
  return JSON.parse(out.trim());
}

export function main(argv = process.argv.slice(2)) {
  const outDir =
    argv[0] ||
    process.env.MONDAY_SHADOW_SEAM_DIR ||
    join(homedir(), 'Documents', 'monday-research', 'rsi-pipeline', 'shadow-seam');
  mkdirSync(outDir, { recursive: true });

  const tel = fetchBothTokyoServices();
  const { nowIso, strategyDoc, tradingDoc, l2Anoms, sbAnoms } = buildManifestDocuments(tel, Date.now());

  const stratBytes = Buffer.from(JSON.stringify(strategyDoc, null, 2) + '\n');
  const tradBytes = Buffer.from(JSON.stringify(tradingDoc, null, 2) + '\n');
  writeFileSync(join(outDir, 'strategy.json'), stratBytes);
  writeFileSync(join(outDir, 'trading.json'), tradBytes);

  const index = {
    schemaVersion: 'monday-foundry-seam/v1',
    generatedAt: nowIso,
    domains: {
      Strategy: {
        file: 'strategy.json',
        sha256: sha256Hex(stratBytes),
        recordCount: Object.values(strategyDoc.records).reduce((a, v) => a + v.length, 0),
        complete: false,
      },
      Trading: {
        file: 'trading.json',
        sha256: sha256Hex(tradBytes),
        recordCount: Object.values(tradingDoc.records).reduce((a, v) => a + v.length, 0),
        complete: false,
      },
    },
  };
  writeFileSync(join(outDir, 'manifest-index.json'), JSON.stringify(index, null, 2) + '\n');
  console.log(JSON.stringify({
    outDir,
    generatedAt: nowIso,
    strategyRecords: index.domains.Strategy.recordCount,
    tradingRecords: index.domains.Trading.recordCount,
    l2Anomalies: l2Anoms,
    stratBAnomalies: sbAnoms,
  }));
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  main();
}
