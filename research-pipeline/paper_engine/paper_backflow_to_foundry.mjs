#!/usr/bin/env node
// Cold observations only. Never bootstrap governance objects or advance a validation.
import { execFileSync } from 'node:child_process';
import { readFileSync, realpathSync } from 'node:fs';
import { isIPv4 } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { readBearerToken, unifiedClient } from '../../solution-v2/integrations/foundry-target.mjs';
import { auditWindow, check, PaperError, sha256, utc } from './paper_window.mjs';
import { codeDigest, host, limits, modelDigest, parameterDigest, protocolId, validateWindow,
  validationId, versionId } from './strategy_b_v2.mjs';

const portfolioId = 'pf:paper-strategy-b-gbdt-v2';
const studyId = 'study:strategy-b-gbdt-v2-paper-soak-20261208';

// Leave 30 seconds between this process's deadline and the next 300-second tick.
const requestMs = 60_000;
export function tickBudget(clock = () => performance.now()) {
  const started = clock();
  let stage = 'setup', failure;
  return {
    enter(name) { stage = name; },
    timeout(limit, reserve = 0) {
      const left = Math.floor(270_000 - (clock() - started) - reserve);
      check(left > 0, 'Paper tick deadline reached');
      return Math.min(limit, left);
    },
    failed(category) { failure = category; },
    diagnostic() { return { stage, elapsedMs: Math.round(clock() - started), ...(failure && { failure }) }; },
  };
}

export function capture(bounds, exec = execFileSync, tick = tickBudget()) {
  tick.enter('host-discovery');
  const options = { encoding: 'utf8', timeout: tick.timeout(30000), killSignal: 'SIGKILL', stdio: ['pipe', 'pipe', 'pipe'] };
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
  tick.enter('telemetry');
  const input = readFileSync(new URL('read_telemetry.py', import.meta.url));
  return JSON.parse(exec('ssh', [
    '-i', process.env.HOME + '/.ssh/id_ed25519', '-o', 'BatchMode=yes',
    '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=10', 'root@' + ip,
    'python3', '-I', '-', ...args,
  ], { ...options, input, maxBuffer: 8 * 1024 ** 2, timeout: tick.timeout(45000) }));
}

async function lookup(client, type, key, id, optional = false) {
  const page = await client.query({ type, where: { [key]: id } });
  if (optional && page.items.length === 0 && !page.cursor) return null;
  const [item] = page.items;
  check(!page.cursor && page.items.length === 1 && item.ref.type === type && item.ref.id === id &&
    item.properties[key] === id, 'Missing or ambiguous ' + type);
  return item.properties;
}

function checkFreshness(time, now) {
  check(time <= now && now - time < 15 * 60000, 'Stale or future Paper observation');
}

async function append(client, type, key, action, input, { tick, observedAt, now }) {
  tick.enter('lookup');
  const id = input[key];
  let saved = await lookup(client, type, key, id, true);
  if (!saved) {
    tick.enter('submit');
    tick.timeout(requestMs, requestMs);
    checkFreshness(observedAt, now());
    try {
      await client.apply(action, input);
    } catch {
      // A lost response or racing writer is recoverable only from identical persisted bytes.
    }
    tick.enter('readback');
    saved = await lookup(client, type, key, id);
  }
  tick.timeout(requestMs);
  checkFreshness(observedAt, now());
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
  check(utc(st.started_at_utc) <= time, 'Invalid service start time');
  checkFreshness(time, now);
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

export async function run({ op, research, now = Date.now, mode = 'sync', tick = tickBudget(),
  read = bounds => capture(bounds, execFileSync, tick) }) {
  check(['sync', '--dry-run', '--audit-window', '--record-evidence'].includes(mode), 'Unknown Paper mode');
  const audit = ['--audit-window', '--record-evidence'].includes(mode);
  tick.enter('context');
  const [version, portfolio, validation, protocol] = await Promise.all([
    lookup(op, 'StrategyVersion', 'versionId', versionId),
    !audit && lookup(op, 'Portfolio', 'portfolioId', portfolioId),
    audit && lookup(op, 'StrategyValidation', 'validationId', validationId),
    audit && lookup(op, 'ValidationProtocol', 'protocolId', protocolId),
  ]);
  tick.enter('telemetry');
  tick.timeout(requestMs);
  if (audit) {
    validateWindow(validation, protocol, now());
    const tel = read([validation.windowFrom, validation.windowTo]);
    snapshot(tel, version, now());
    check(utc(tel.status.updated_utc) >= utc(validation.windowTo), 'Paper observation predates window close');
    check(tel.service === 'active', 'Paper service is not active for validation');
    const report = auditWindow(tel, validation, version, limits);
    const source = JSON.stringify(report), digest = sha256(source);
    if (mode === '--audit-window') return { report, digest };
    tick.enter('study');
    await lookup(research, 'Study', 'studyId', studyId);
    const evidenceId = await append(research, 'Evidence', 'evidenceId', 'RecordResearchEvidence', {
      evidenceId: 'ev:paper-window-' + validationId, title: 'Strategy B Paper window for independent review',
      study: { type: 'Study', id: studyId }, kind: 'paper_window_telemetry', source, digest,
    }, { tick, observedAt: utc(tel.status.updated_utc), now });
    return { report, digest, evidenceId };
  }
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
  }, { tick, observedAt: utc(telemetry.observedAt), now });
  return { ok, telemetry, hash, snapshotId };
}

// A socket can close while the controller collects telemetry. Only a query may replay.
// Keep both attempts and the delay inside the original request and tick deadlines.
const transientCodes = new Set(['ECONNRESET', 'ECONNREFUSED', 'EPIPE', 'UND_ERR_SOCKET']);
const backoffMs = 250;

export function paperFetch(tick, send = fetch) {
  return async (url, options) => {
    const reserve = url.endsWith('/ontology/actions') ? requestMs : 0;
    const signal = AbortSignal.timeout(tick.timeout(requestMs, reserve));
    // Both context sockets can go stale during the blocking SSH read. Never pool them.
    const headers = new Headers(options.headers);
    headers.set('connection', 'close');
    let mayRetry = url.endsWith('/ontology/query');
    for (;;) {
      let response, failure, transient;
      try {
        response = await send(url, { ...options, headers, redirect: 'error', signal });
        if (response.ok) return response;
        transient = [502, 503, 504].includes(response.status);
        failure = 'http_' + response.status;
      } catch (error) {
        // unifiedClient retries rejected fetches. Return a non-OK response even for a lost Action.
        transient = !['TimeoutError', 'AbortError'].includes(error?.name) &&
          transientCodes.has(error?.cause?.code ?? error?.code);
        failure = signal.aborted || error?.name === 'TimeoutError' ? 'timeout' : 'transport';
        response = Response.json({ error: 'Paper transport failed' }, { status: 503 });
      }
      if (!mayRetry || !transient || signal.aborted || tick.timeout(backoffMs + 1) <= backoffMs) {
        tick.failed(failure);
        return response;
      }
      mayRetry = false;
      response.body?.cancel().catch(() => {});
      await delay(backoffMs);
      tick.timeout(requestMs);
      if (signal.aborted) {
        tick.failed('timeout');
        return Response.json({ error: 'Paper transport failed' }, { status: 503 });
      }
    }
  };
}

function client(file, tick) {
  const baseUrl = process.env.FOUNDRY_URL || 'http://127.0.0.1:4780';
  check(baseUrl === 'http://127.0.0.1:4780', 'Expected local MondayV2 target');
  return unifiedClient({ baseUrl, token: readBearerToken({ tokenFile: file }), organization: 'monday', ontology: 'MondayV2',
    fetchImpl: paperFetch(tick) });
}

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const tick = tickBudget();
  try {
    const dir = process.env.HOME + '/.config/monday';
    const mode = process.argv[2] ?? 'sync';
    check(process.argv.length <= 3 && (process.env.FOUNDRY_ORG ?? 'monday') === 'monday' &&
      (process.env.FOUNDRY_ONTOLOGY ?? 'MondayV2') === 'MondayV2', 'Expected one mode and the MondayV2 namespace');
    const op = client(process.env.FOUNDRY_TOKEN_FILE || dir + '/foundry-operator.token', tick);
    const research = mode === '--record-evidence' ? client(dir + '/foundry-research.token', tick) : null;
    const result = await run({ op, research, mode, tick });
    console.log(JSON.stringify(result));
    if (result.ok === false) process.exitCode = 2;
  } catch (error) {
    console.error(JSON.stringify({ ...tick.diagnostic(), error: error instanceof PaperError ? error.message : 'Paper operation failed' }));
    process.exitCode = 1;
  }
}
