#!/usr/bin/env node
// Cold, read-only, async Paper telemetry backflow into unified MDN Foundry (http://127.0.0.1:4780, MondayV2).
// Strictly preserves §7.3 airgap: NEVER touches live orders/positions/risk limits, NEVER prints public IPs,
// NEVER touches eigos-tokyo-mvp.
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { unifiedClient } from '../../solution-v2/integrations/foundry-target.mjs';

const cfgDir = `${process.env.HOME}/.config/monday`;
const baseUrl = process.env.FOUNDRY_URL || 'http://127.0.0.1:4780';
const organization = process.env.FOUNDRY_ORG || 'monday';
const ontology = process.env.FOUNDRY_ONTOLOGY || 'MondayV2';
const dryRun = process.argv.includes('--dry-run');

const op = unifiedClient({
  baseUrl,
  token: readFileSync(process.env.FOUNDRY_TOKEN_FILE || `${cfgDir}/foundry-operator.token`, 'utf8').trim(),
  organization,
  ontology,
});
const resAgent = unifiedClient({
  baseUrl,
  token: readFileSync(`${cfgDir}/foundry-research.token`, 'utf8').trim(),
  organization,
  ontology,
});

function sha256Hex(s) {
  return createHash('sha256').update(s).digest('hex');
}

function fetchTokyoPaperTelemetry() {
  const rawEcs = execFileSync('aliyun', [
    'ecs', 'DescribeInstances', '--RegionId', 'ap-northeast-1', '--InstanceName', 'bybit-100usd-paper-tokyo',
  ], { encoding: 'utf8', timeout: 15_000 });
  const ip = JSON.parse(rawEcs).Instances.Instance[0].PublicIpAddress.IpAddress[0];
  const py = `
import collections, json, pathlib, subprocess
st_p = pathlib.Path('/opt/bybit-paper/strategy-b-paper/state/status.json')
tr_p = pathlib.Path('/opt/bybit-paper/strategy-b-paper/state/trades.jsonl')
sg_p = pathlib.Path('/opt/bybit-paper/strategy-b-paper/state/signals.jsonl')
systemd = subprocess.run(['systemctl', 'is-active', 'bybit-strategy-b-paper.service'], capture_output=True, text=True).stdout.strip()
jerr = subprocess.run(['journalctl', '-u', 'bybit-strategy-b-paper.service', '-p', 'err', '--no-pager', '-q'], capture_output=True, text=True).stdout.strip()
err_lines = [l for l in jerr.splitlines() if l.strip()] if jerr else []
status = json.loads(st_p.read_text()) if st_p.exists() else {}
trades = [json.loads(l) for l in tr_p.read_text().splitlines() if l.strip()] if tr_p.exists() else []
sym_counts = collections.Counter(t.get('symbol', '?') for t in trades)
sym_pnl = collections.defaultdict(float)
for t in trades:
    sym_pnl[t.get('symbol', '?')] += float(t.get('pnl_1000_usd', 0.0))
cb_mins = 0
last_sig = None
if sg_p.exists():
    for l in sg_p.read_text().splitlines():
        if not l.strip(): continue
        d = json.loads(l)
        if d.get('cb_active'): cb_mins += 1
        last_sig = d
print(json.dumps({
    'systemd': systemd,
    'journal_error_count': len(err_lines),
    'status': status,
    'trade_count': len(trades),
    'symbol_trade_counts': dict(sym_counts.most_common(10)),
    'symbol_pnl_1000_usd': {k: round(v, 4) for k, v in sorted(sym_pnl.items(), key=lambda kv: -abs(kv[1]))[:10]},
    'last_3_trades': trades[-3:],
    'cb_active_minutes': cb_mins,
    'last_signal': last_sig,
}))
`;
  try {
    const out = execFileSync('ssh', [
      '-i', `${process.env.HOME}/.ssh/id_ed25519`,
      '-o', 'StrictHostKeyChecking=accept-new',
      '-o', 'ConnectTimeout=10',
      `root@${ip}`,
      'python3 -',
    ], { input: py, encoding: 'utf8', timeout: 20_000 });
    return JSON.parse(out.trim());
  } catch (err) {
    throw new Error(`SSH telemetry read failed on bybit-100usd-paper-tokyo (exit=${err.status}): ${String(err.stderr || err.message).slice(0, 300)}`);
  }
}

async function ensure(client, type, where, action, input) {
  const found = (await client.query({ type, where })).items ?? [];
  if (found.length > 0) return { existed: true, id: found[0].ref.id };
  await client.apply(action, input);
  return { existed: false };
}

const tel = fetchTokyoPaperTelemetry();
const st = tel.status || {};
const now = new Date();
const isoNow = now.toISOString();
const stamp = isoNow.replace(/[-:]/g, '').slice(0, 13); // YYYYMMDDTHHMM

const topSym = Object.entries(tel.symbol_trade_counts || {})[0];
const topSymShare = topSym && tel.trade_count > 0 ? +(100 * topSym[1] / tel.trade_count).toFixed(1) : 0;
const anomalies = [];
if (tel.systemd !== 'active') anomalies.push(`systemd=${tel.systemd}`);
if (st.halted_reason) anomalies.push(`halted=${st.halted_reason}`);
if ((st.ws_age_ms ?? 99999) > 5000) anomalies.push(`ws_age_ms=${st.ws_age_ms}`);
if ((st.max_dd_pct ?? 0) > 5.0) anomalies.push(`max_dd_pct=${st.max_dd_pct}`);
if (tel.journal_error_count > 0) anomalies.push(`journal_errors=${tel.journal_error_count}`);

const canonicalPayload = {
  schema: 'monday.paper_telemetry_snapshot.v1',
  observedAt: isoNow,
  host: 'bybit-100usd-paper-tokyo',
  mode: st.mode || 'PAPER_ONLY_ZERO_REAL_MONEY',
  modelId: st.model_id || 'strategy_b_gbdt_v2',
  modelSha256: st.model_sha256 || '',
  systemd: tel.systemd,
  journalErrors: tel.journal_error_count,
  wsAgeMs: st.ws_age_ms,
  symbolsTracked: st.symbols_tracked,
  minBarsReady: st.min_bars_ready,
  armedQuotes: st.armed_quotes,
  openPositions: st.open_positions_count,
  totalTrades: st.total_trades,
  winRate: st.win_rate,
  tpHits: st.tp_hits,
  slHits: st.sl_hits,
  meanNetVip0Bps: st.mean_net_vip0_bps,
  equity1000Usd: st.equity_1000_usd,
  equity189Usd: st.equity_189_usd,
  totalReturnPct: st.total_return_pct,
  maxDdPct: st.max_dd_pct,
  cbActive: st.circuit_breaker_active,
  cbActiveMinutes: tel.cb_active_minutes,
  topSymbol: topSym ? { symbol: topSym[0], trades: topSym[1], sharePct: topSymShare } : null,
  anomalies,
};
const digest = sha256Hex(JSON.stringify(canonicalPayload));

const summaryLine =
  `Strategy B v2 Paper (${isoNow}): systemd=${tel.systemd}, ws=${st.ws_age_ms}ms, ` +
  `trades=${st.total_trades} (win=${((st.win_rate || 0) * 100).toFixed(1)}%, tp=${st.tp_hits}, sl=${st.sl_hits}), ` +
  `mean=${st.mean_net_vip0_bps}bp, eq=$${st.equity_1000_usd} ($189->$${st.equity_189_usd}, ret=${st.total_return_pct}%), ` +
  `maxDD=${st.max_dd_pct}%, cbMins=${tel.cb_active_minutes}, ` +
  `topSym=${topSym ? `${topSym[0]}(${topSym[1]}/${tel.trade_count}=${topSymShare}%)` : 'none'}, ` +
  `anomalies=${anomalies.length ? anomalies.join(';') : 'none'}.`;

let foundryWrite = { skipped: true };
if (!dryRun) {
  await ensure(op, 'ExecutionVenue', { venueId: 'venue:bybit-usdt-perps' }, 'RegisterExecutionVenue', {
    venueId: 'venue:bybit-usdt-perps',
    title: 'Bybit Linear USDT Perpetuals (VIP0)',
    kind: 'exchange',
    rulesVersion: 'bybit-v5-vip0-2026',
    status: 'active',
  });
  const aliyunScopeRef = process.env.MONDAY_ALIYUN_SCOPE_REF || 'aliyun:paper:ap-northeast-1';
  await ensure(op, 'DeploymentEnvironment', { environmentId: 'env:paper-tokyo-bybit' }, 'RegisterDeploymentEnvironment', {
    environmentId: 'env:paper-tokyo-bybit',
    title: 'Aliyun Tokyo Isolated Paper Environment (Zero Real Money)',
    kind: 'paper',
    isolationBoundary: 'bybit-100usd-paper-tokyo (public WS/REST only; zero private keys; §7.3 airgap)',
    allowedResourceScopeRefs: [aliyunScopeRef],
    status: 'active',
  });
  await ensure(op, 'Portfolio', { portfolioId: 'pf:paper-strategy-b-gbdt-v2' }, 'RegisterPortfolio', {
    portfolioId: 'pf:paper-strategy-b-gbdt-v2',
    title: 'Strategy B v2 Forward Paper Portfolio (>=2026-12-08)',
    kind: 'simulated',
    benchmark: 'BTCUSDT',
    objective: '7-day forward Paper validation for sv:strategy-b-gbdt-v2 net of VIP0 fees & 250ms latency',
    currency: 'USD',
    status: 'active',
  });
  await ensure(op, 'TradingAccount', { accountId: 'acct:paper-bybit-tokyo-v2' }, 'RegisterTradingAccount', {
    accountId: 'acct:paper-bybit-tokyo-v2',
    title: 'Bybit Tokyo Paper Account (Zero Credentials)',
    venueRef: 'venue:bybit-usdt-perps',
    environmentRef: 'env:paper-tokyo-bybit',
    accountMode: 'PAPER_ONLY_ZERO_REAL_MONEY',
    permissionRef: 'public_readonly_market_data_only',
  });
  await ensure(op, 'RiskPolicy', { policyId: 'rpol:strategy-b-v2-rust-hard-limits' }, 'RegisterRiskPolicy', {
    policyId: 'rpol:strategy-b-v2-rust-hard-limits',
    title: 'Strategy B v2 Hard Risk Policy Governance Mirror (Enforced In-Process by Rust Hot Path)',
    version: '2.0.0',
    scope: 'sv:strategy-b-gbdt-v2:bps_200__long_only:1x',
    authority: 'monday-rust-in-process-hard-risk (cb_moderate 60m, -800bps IOC SL, max_concurrent=4, daily -5% kill, emergency -15% DD; Ontology mirror only, zero hot-path coupling)',
    validFrom: '2026-12-08T00:00:00.000Z',
    validUntil: '2027-06-08T00:00:00.000Z',
  });
  await ensure(resAgent, 'Study', { studyId: 'study:strategy-b-gbdt-v2-paper-soak-20261208' }, 'CreateStudy', {
    studyId: 'study:strategy-b-gbdt-v2-paper-soak-20261208',
    title: 'Strategy B v2 Live Forward Paper Soak Telemetry (>=2026-12-08)',
    problem: 'Track daily forward Paper PnL, fills, slippage, single-symbol concentration, and circuit breaker telemetry for sv:strategy-b-gbdt-v2.',
    owner: 'Q-1',
  });

  const snapshotId = `snap:paper-b-v2-${stamp}`;
  const evidenceId = `ev:paper-b-v2-${stamp}`;
  await ensure(op, 'PortfolioSnapshot', { snapshotId }, 'RegisterPortfolioSnapshot', {
    snapshotId,
    title: `Strategy B v2 Paper Snapshot (${stamp}Z, eq=$${st.equity_1000_usd}, trades=${st.total_trades})`,
    portfolioRef: 'pf:paper-strategy-b-gbdt-v2',
    revision: `t${st.total_trades || 0}-${stamp}`,
    takenAt: isoNow,
    hash: digest,
    reconciled: 'yes',
  });
  await ensure(resAgent, 'Evidence', { evidenceId }, 'RecordResearchEvidence', {
    evidenceId,
    title: `Strategy B v2 Paper Telemetry (${stamp}Z)`,
    study: { type: 'Study', id: 'study:strategy-b-gbdt-v2-paper-soak-20261208' },
    kind: 'paper_soak_daily_telemetry',
    source: summaryLine,
    digest,
  });
  foundryWrite = { snapshotId, evidenceId, digest };
}

console.log(JSON.stringify({
  ok: anomalies.length === 0,
  summary: summaryLine,
  telemetry: canonicalPayload,
  last3Trades: tel.last_3_trades,
  foundryBackflow: foundryWrite,
}, null, 2));
