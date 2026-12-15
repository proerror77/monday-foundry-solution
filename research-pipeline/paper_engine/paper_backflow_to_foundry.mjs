#!/usr/bin/env node
// Cold observations only. Never bootstrap governance objects or advance a validation.
import { execFileSync } from 'node:child_process';
import { readFileSync, realpathSync } from 'node:fs';
import { isIPv4 } from 'node:net';
import { fileURLToPath } from 'node:url';
import { readBearerToken, unifiedClient } from '../../solution-v2/integrations/foundry-target.mjs';
import { auditWindow, check, PaperError, sha256, utc } from './paper_window.mjs';
import { codeDigest, host, limits, modelDigest, parameterDigest, protocolId, validateWindow,
  validationId, versionId } from './strategy_b_v2.mjs';

const portfolioId = 'pf:paper-strategy-b-gbdt-v2';
const studyId = 'study:strategy-b-gbdt-v2-paper-soak-20261208';

export function capture(bounds, exec = execFileSync) {
  const options = { encoding: 'utf8', timeout: 15000, stdio: ['pipe', 'pipe', 'pipe'] };
  const ecs = JSON.parse(exec('aliyun', [
    'ecs', 'DescribeInstances', '--RegionId', 'ap-northeast-1', '--InstanceName', host,
  ], options));
  const [instance] = ecs.Instances.Instance;
  check(ecs.TotalCount === 1 && ecs.Instances.Instance.length === 1 &&
    instance.InstanceName === host && instance.Status === 'Running', 'Ambiguous or stopped Paper host');
  const [ip] = instance.PublicIpAddress.IpAddress;
  check(isIPv4(ip), 'No Paper address');
  // Only canonical ISO dates reach the remote command line.
  const args = bounds.map(value => new Date(utc(value)).toISOString());
  const input = readFileSync(new URL('read_telemetry.py', import.meta.url));
  return JSON.parse(exec('ssh', [
    '-i', process.env.HOME + '/.ssh/id_ed25519', '-o', 'BatchMode=yes',
    '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=10', 'root@' + ip,
    'python3', '-I', '-', ...args,
  ], { ...options, input, maxBuffer: 8 * 1024 ** 2, timeout: 30000 }));
}

async function lookup(client, type, key, id, optional = false) {
  const page = await client.query({ type, where: { [key]: id } });
  if (optional && page.items.length === 0 && !page.cursor) return null;
  const [item] = page.items;
  check(!page.cursor && page.items.length === 1 && item.ref.type === type && item.ref.id === id &&
    item.properties[key] === id, 'Missing or ambiguous ' + type);
  return item.properties;
}

async function append(client, type, key, action, input) {
  const id = input[key];
  let saved = await lookup(client, type, key, id, true);
  if (!saved) {
    try {
      await client.apply(action, input);
    } catch {
      // A lost response or racing writer is recoverable only from identical persisted bytes.
    }
    saved = await lookup(client, type, key, id);
  }
  for (const [name, value] of Object.entries(input)) {
    check(name === 'study' ? saved.studyRef === value.id : saved[name] === value,
      type + ' readback mismatch on ' + name);
  }
  return id;
}

function snapshot(tel, version, now) {
  const st = tel.status;
  check(['active', 'inactive', 'failed', 'activating', 'deactivating', 'reloading', 'refreshing', 'maintenance',
    'unknown'].includes(tel.service), 'Invalid Paper service state');
  check(st.mode === 'PAPER_ONLY_ZERO_REAL_MONEY' &&
    st.model_id === 'strategy_b_gbdt_v2' && st.depths_bps?.length === 1 && st.depths_bps[0] === 200 &&
    st.circuit_breaker_mode === 'cb_moderate' && st.catastrophic_sl_bps === 800 &&
    st.symbols_tracked === 36, 'Paper service or parameters differ');
  check(version.parameterDigest === parameterDigest && version.codeDigest === codeDigest && tel.codeDigest === codeDigest &&
    version.modelDigest === modelDigest && tel.modelDigest === modelDigest &&
    st.model_sha256 === modelDigest, 'Paper code or model drift');
  const time = utc(st.updated_utc);
  check(utc(st.started_at_utc) <= time && time <= now && now - time < 15 * 60000,
    'Stale or future Paper observation');
  check([st.total_trades, st.win_trades, st.open_positions_count].every(x => Number.isSafeInteger(x) && x >= 0) &&
    st.win_trades <= st.total_trades && [st.equity_1000_usd, st.max_dd_pct, st.total_return_pct,
      st.ws_age_ms].every(Number.isFinite) && typeof st.circuit_breaker_active === 'boolean' &&
    (st.halted_reason === null || typeof st.halted_reason === 'string'), 'Incomplete Paper status');
  return { schema: 'monday.paper_telemetry_snapshot.v2', host, versionId, codeDigest, modelDigest,
    mode: st.mode, service: tel.service, observedAt: new Date(time).toISOString(), startedAt: st.started_at_utc,
    totalTrades: st.total_trades, wins: st.win_trades, equityUsd: st.equity_1000_usd,
    openPositions: st.open_positions_count, returnPct: st.total_return_pct, maxDdPct: st.max_dd_pct,
    wsAgeMs: st.ws_age_ms, cbActive: st.circuit_breaker_active, halted: st.halted_reason };
}

export async function run({ op, research, read = capture, now = Date.now, mode = 'sync' }) {
  check(['sync', '--dry-run', '--audit-window', '--record-evidence'].includes(mode), 'Unknown Paper mode');
  const audit = ['--audit-window', '--record-evidence'].includes(mode);
  const version = await lookup(op, 'StrategyVersion', 'versionId', versionId);
  if (audit) {
    const validation = await lookup(op, 'StrategyValidation', 'validationId', validationId);
    const protocol = await lookup(op, 'ValidationProtocol', 'protocolId', protocolId);
    validateWindow(validation, protocol, now());
    const tel = read([validation.windowFrom, validation.windowTo]);
    snapshot(tel, version, now());
    check(utc(tel.status.updated_utc) >= utc(validation.windowTo), 'Paper observation predates window close');
    check(tel.service === 'active', 'Paper service is not active for validation');
    const report = auditWindow(tel, validation, version, limits);
    const source = JSON.stringify(report), digest = sha256(source);
    if (mode === '--audit-window') return { report, digest };
    await lookup(research, 'Study', 'studyId', studyId);
    const evidenceId = await append(research, 'Evidence', 'evidenceId', 'RecordResearchEvidence', {
      evidenceId: 'ev:paper-window-' + validationId, title: 'Strategy B Paper window for independent review',
      study: { type: 'Study', id: studyId }, kind: 'paper_window_telemetry', source, digest,
    });
    return { report, digest, evidenceId };
  }
  const portfolio = await lookup(op, 'Portfolio', 'portfolioId', portfolioId);
  check(portfolio.kind === 'simulated' && portfolio.currency === 'USD', 'Expected simulated USD portfolio');
  const telemetry = snapshot(read([]), version, now());
  const revision = JSON.stringify(telemetry), hash = sha256(revision);
  const ok = telemetry.service === 'active' && !telemetry.halted && telemetry.wsAgeMs >= 0 &&
    telemetry.wsAgeMs <= 5000 && telemetry.maxDdPct <= 5;
  if (mode === '--dry-run') return { ok, telemetry, hash };
  // A stopped service can still expose the last active status file. Preserve
  // its source time and leave the previously recorded active key unchanged.
  const suffix = telemetry.service === 'active' ? '' : '-' + telemetry.service;
  const snapshotId = await append(op, 'PortfolioSnapshot', 'snapshotId', 'RegisterPortfolioSnapshot', {
    snapshotId: 'snap:paper-b-v2-' + telemetry.observedAt.replace(/[-:]/g, '') + suffix,
    title: 'Strategy B Paper' + suffix + ' ' + telemetry.observedAt + ' USD ' + telemetry.equityUsd + ' trades ' + telemetry.totalTrades,
    portfolioRef: portfolioId, revision, takenAt: telemetry.observedAt, hash, reconciled: 'unknown',
  });
  return { ok, telemetry, hash, snapshotId };
}

function client(file) {
  const baseUrl = process.env.FOUNDRY_URL || 'http://127.0.0.1:4780';
  check(baseUrl === 'http://127.0.0.1:4780', 'Expected local MondayV2 target');
  return unifiedClient({ baseUrl, token: readBearerToken({ tokenFile: file }), organization: 'monday', ontology: 'MondayV2',
    fetchImpl: (url, options) => fetch(url, { ...options, redirect: 'error', signal: AbortSignal.timeout(15000) }) });
}

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    const dir = process.env.HOME + '/.config/monday';
    const mode = process.argv[2] ?? 'sync';
    check(process.argv.length <= 3 && (process.env.FOUNDRY_ORG ?? 'monday') === 'monday' &&
      (process.env.FOUNDRY_ONTOLOGY ?? 'MondayV2') === 'MondayV2', 'Expected one mode and the MondayV2 namespace');
    const op = client(process.env.FOUNDRY_TOKEN_FILE || dir + '/foundry-operator.token');
    const research = mode === '--record-evidence' ? client(dir + '/foundry-research.token') : null;
    const result = await run({ op, research, mode });
    console.log(JSON.stringify(result));
    if (result.ok === false) process.exitCode = 2;
  } catch (error) {
    console.error(error instanceof PaperError ? error.message : 'Paper read or Foundry operation failed');
    process.exitCode = 1;
  }
}
