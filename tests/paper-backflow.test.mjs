import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { unifiedClient } from '../solution-v2/integrations/foundry-target.mjs';
import { capture, paperFetch, run, tickBudget } from '../research-pipeline/paper_engine/paper_backflow_to_foundry.mjs';
import { codeDigest, frozenRunner, host, limits, modelDigest, parameterDigest, protocol, protocolId, validationId,
  versionId, windowFrom, windowTo } from '../research-pipeline/paper_engine/strategy_b_v2.mjs';
import { auditWindow, sha256 } from '../research-pipeline/paper_engine/paper_window.mjs';

const path = name => new URL('../research-pipeline/paper_engine/' + name, import.meta.url);
const instant = Date.parse(windowTo);
function setup(mode) {
  const writes = [];
  const rows = {
    StrategyVersion: { versionId, codeDigest, modelDigest, parameterDigest },
    Portfolio: { portfolioId: 'pf:paper-strategy-b-gbdt-v2', kind: 'simulated', currency: 'USD' },
    ValidationProtocol: { ...protocol },
    StrategyValidation: { validationId, protocolRef: protocolId, environment: 'paper:' + host, versionRef: versionId, windowFrom, windowTo },
    Study: { studyId: 'study:strategy-b-gbdt-v2-paper-soak-20261208' },
  };
  const client = {
    query({ type, where }) {
      const properties = rows[type], [id] = Object.values(where);
      if (type === 'PortfolioSnapshot' && properties?.snapshotId !== id) return { items: [] };
      return { items: properties ? [{ ref: { type, id }, properties }] : [] };
    },
    apply(action, input) {
      writes.push(action);
      if (action === 'RegisterPortfolioSnapshot') rows.PortfolioSnapshot = { ...input };
      if (action === 'RecordResearchEvidence') {
        const { study, ...rest } = input;
        rows.Evidence = { ...rest, studyRef: study.id };
      }
    },
  };
  const tel = { codeDigest, modelDigest, service: 'active', signals: [], trades: [], status: {
    mode: 'PAPER_ONLY_ZERO_REAL_MONEY', model_id: 'strategy_b_gbdt_v2', depths_bps: [200], model_sha256: modelDigest,
    circuit_breaker_mode: 'cb_moderate', circuit_breaker_active: false, catastrophic_sl_bps: 800, symbols_tracked: 36,
    updated_utc: windowTo, started_at_utc: windowFrom, total_trades: 0, win_trades: 0, open_positions_count: 0,
    equity_1000_usd: 1000, max_dd_pct: 0, total_return_pct: 0, ws_age_ms: 50, halted_reason: null,
  } };
  return { op: client, research: client, mode, read: () => tel, now: () => instant, writes, rows, tel };
}

test('a lost response and repeated tick resolve to one persisted canonical snapshot', async () => {
  const h = setup();
  const apply = h.op.apply;
  h.op.apply = (...args) => { apply(...args); throw Error('response lost'); };
  const result = await run(h);
  h.now = () => instant + 5 * 60000;
  assert.deepEqual(await run(h), result);
  assert.deepEqual(h.writes, ['RegisterPortfolioSnapshot']);
  const saved = h.rows.PortfolioSnapshot;
  assert.equal(saved.takenAt, windowTo);
  assert.equal(saved.hash, sha256(saved.revision));
  assert.equal(saved.reconciled, 'unknown');
  saved.hash = 'f'.repeat(64);
  await assert.rejects(run(h), /readback mismatch/);
});

test('a timed out Foundry Action is read back, never retried by the shared client', async () => {
  const h = setup();
  const { query, apply } = h.op;
  h.tick = tickBudget();
  h.op = unifiedClient({ baseUrl: 'http://127.0.0.1:4780', token: 'test',
    fetchImpl: paperFetch(h.tick, async (url, { body }) => {
      const payload = JSON.parse(body);
      if (payload.query) return Response.json(query(payload.query));
      apply(payload.action, payload.input);
      throw new DOMException('lost response', 'TimeoutError');
    }) });
  const result = await run(h);
  assert.equal(h.tick.diagnostic().stage, 'readback');
  assert.deepEqual(await run(h), result);
  assert.deepEqual(h.writes, ['RegisterPortfolioSnapshot']);
});

test('the two context reads, lookup, Action and readback use independent connections', async t => {
  const h = setup();
  const { query, apply } = h.op;
  const connections = new Set(), requests = [];
  const server = createServer(async (req, res) => {
    connections.add(req.socket);
    requests.push([req.headers.connection, req.headers.authorization]);
    let raw = '';
    for await (const chunk of req) raw += chunk;
    const body = JSON.parse(raw);
    res.end(JSON.stringify(body.query ? query(body.query) : apply(body.action, body.input) ?? {}));
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  h.tick = tickBudget();
  h.op = unifiedClient({ baseUrl: 'http://127.0.0.1:' + server.address().port, token: 'test',
    fetchImpl: paperFetch(h.tick) });
  await run(h);
  assert.equal(connections.size, 5);
  assert.deepEqual(requests, Array(5).fill(['close', 'Bearer test']));
  assert.deepEqual(h.writes, ['RegisterPortfolioSnapshot']);
});

function recoveryClient(tick, send) {
  return unifiedClient({ baseUrl: 'http://127.0.0.1:4780', token: 'test', fetchImpl: paperFetch(tick, send) });
}

test('a reset during snapshot lookup recovers under the same deadline without replaying an Action', async () => {
  const h = setup();
  const { query, apply } = h.op;
  const lookups = [];
  h.tick = tickBudget();
  h.op = recoveryClient(h.tick, async (url, { body, signal }) => {
    const payload = JSON.parse(body);
    if (!payload.query) {
      apply(payload.action, payload.input);
      throw new TypeError('lost', { cause: { code: 'ECONNRESET' } });
    }
    if (payload.query.type === 'PortfolioSnapshot' && !h.writes.length) {
      lookups.push([body, signal]);
      if (lookups.length === 1) throw new TypeError('socket', { cause: { code: 'ECONNRESET' } });
    }
    return Response.json(query(payload.query));
  });
  await run(h);
  assert.equal(lookups.length, 2);
  assert.equal(lookups[0][0], lookups[1][0]);
  assert.equal(lookups[0][1], lookups[1][1]);
  assert.deepEqual(h.writes, ['RegisterPortfolioSnapshot']);
});

test('only transient gateway errors retry once, only for queries', async () => {
  await Promise.all([400, 401, 403, 422, 429, 500, 502, 503, 504].map(async status => {
    const tick = tickBudget();
    let calls = 0;
    const op = recoveryClient(tick, async () => {
      calls++;
      return Response.json({ error: 'sensitive' }, { status });
    });
    await assert.rejects(op.query({ type: 'StrategyVersion' }));
    assert.equal(calls, [502, 503, 504].includes(status) ? 2 : 1);
    assert.equal(tick.diagnostic().failure, 'http_' + status);
    calls = 0;
    await assert.rejects(op.apply('RegisterPortfolioSnapshot', {}));
    assert.equal(calls, 1);
  }));
});

test('a transient failure cannot extend the tick or trigger an implicit retry after expiry', async () => {
  let ms = 0, calls = 0;
  const tick = tickBudget(() => ms);
  const op = recoveryClient(tick, async () => {
    calls++;
    ms = 269500;
    setTimeout(() => { ms = 270000; }, 10);
    return Response.json({}, { status: 503 });
  });
  await assert.rejects(op.query({ type: 'PortfolioSnapshot' }), /deadline/);
  assert.equal(calls, 1);
});

test('a stalled query fails once without exposing transport details', async () => {
  let calls = 0;
  const op = unifiedClient({ baseUrl: 'http://127.0.0.1:4780', token: 'test',
    fetchImpl: paperFetch(tickBudget(), async () => {
      calls++;
      throw new DOMException('sensitive context', 'TimeoutError');
    }) });
  await assert.rejects(op.query({ type: 'StrategyVersion' }), error => !String(error).includes('sensitive'));
  assert.equal(calls, 1);
});

test('request timeouts allow a long read and preserve the last minute for verification', async t => {
  let ms = 0;
  const tick = tickBudget(() => ms);
  const limits = [];
  t.mock.method(AbortSignal, 'timeout', limit => {
    limits.push(limit);
    return new AbortController().signal;
  });
  const send = paperFetch(tick, async () => Response.json({}));
  await send('/ontology/query', {});
  ms = 180000;
  await send('/ontology/actions', {});
  ms = 235000;
  await send('/ontology/query', {});
  assert.deepEqual(limits, [60000, 30000, 35000]);
  ms = 270000;
  await assert.rejects(send('/ontology/query', {}), /deadline/);
});

test('an exhausted readback budget prevents submission and reports the stage', async () => {
  const h = setup();
  let ms = 0;
  h.tick = tickBudget(() => ms);
  const query = h.op.query;
  h.op.query = q => {
    if (q.type === 'PortfolioSnapshot') ms = 210000;
    return query(q);
  };
  await assert.rejects(run(h), /deadline/);
  assert.deepEqual(h.tick.diagnostic(), { stage: 'submit', elapsedMs: 210000 });
  assert.deepEqual(h.writes, []);
});

for (const when of ['lookup', 'readback']) test('observation expires during ' + when, async () => {
  const h = setup();
  const query = h.op.query;
  let ms = 0;
  h.now = () => instant + ms;
  h.op.query = q => {
    if (q.type === 'PortfolioSnapshot' && (when === 'lookup' || h.writes.length)) ms = 900000;
    return query(q);
  };
  await assert.rejects(run(h), /Stale/);
  assert.equal(h.writes.length, when === 'lookup' ? 0 : 1);
});

test('a write without readback is not successful', async () => {
  const h = setup();
  h.op.apply = () => {};
  await assert.rejects(run(h), /Missing or ambiguous PortfolioSnapshot/);
});

test('dry-run never writes or fabricates context', async () => {
  const h = setup('--dry-run');
  h.tel.status.ws_age_ms = -1;
  assert.equal((await run(h)).ok, false);
  delete h.rows.Portfolio;
  await assert.rejects(run(h), /Portfolio/);
  assert.deepEqual(h.writes, []);
});

for (const [label, change] of [
  ['clock ahead', h => h.now = () => instant - 1],
  ['15 minute lag', h => h.now = () => instant + 900000],
  ['stale code', h => h.tel.codeDigest = 'b'.repeat(64)],
  ['changed disk model', h => h.tel.modelDigest = 'b'.repeat(64)],
  ['changed loaded model', h => h.tel.status.model_sha256 = 'b'.repeat(64)],
  ['different registered code', h => h.rows.StrategyVersion.codeDigest = 'b'.repeat(64)],
  ['wrong mode', h => delete h.tel.status.mode],
  ['different depth', h => h.tel.status.depths_bps = [120]],
  ['missing state', h => delete h.tel.service],
  ['stale inactive status', h => { h.tel.service = 'inactive'; h.now = () => instant + 900000; }],
]) test('rejects ' + label + ' before snapshot write', async () => {
  const h = setup();
  change(h);
  await assert.rejects(run(h));
  assert.deepEqual(h.writes, []);
});

test('inactive and failed probes persist separately from the last active tick without refreshing it', async () => {
  const h = setup();
  const active = await run(h);
  assert.equal(active.ok, true);
  h.now = () => instant + 60000;
  const keys = new Set([active.snapshotId]);
  for (const service of ['inactive', 'failed']) {
    h.tel.service = service;
    h.mode = 'sync';
    const stopped = await run(h);
    assert.equal(stopped.ok, false);
    assert.deepEqual(await run(h), stopped);
    assert.equal(h.rows.PortfolioSnapshot.takenAt, windowTo);
    assert.equal(h.rows.PortfolioSnapshot.reconciled, 'unknown');
    assert.equal(JSON.parse(h.rows.PortfolioSnapshot.revision).service, service);
    keys.add(stopped.snapshotId);
    for (h.mode of ['--audit-window', '--record-evidence']) {
      await assert.rejects(run(h), /not active for validation/);
    }
  }
  assert.equal(keys.size, 3);
  assert.deepEqual(h.writes, Array(3).fill('RegisterPortfolioSnapshot'));
});

test('systemctl exit 3 reports a service observation while probe errors never imply health', () => {
  execFileSync('python3', ['-I', '-c', `
import runpy, sys
from subprocess import CompletedProcess
from unittest.mock import patch
service_state = runpy.run_path(sys.argv[1])['service_state']
for code, output in [(0, 'active'), (3, 'inactive'), (3, 'failed'), (4, 'unknown')]:
    with patch('subprocess.run', return_value=CompletedProcess([], code, output + '\\n')) as probe:
        assert service_state() == output
        assert not probe.call_args.kwargs['check']
for code, output in [(1, ''), (3, 'active'), (3, '')]:
    with patch('subprocess.run', return_value=CompletedProcess([], code, output)):
        try:
            service_state()
            raise AssertionError('accepted invalid service probe')
        except ValueError:
            pass
  `, path('read_telemetry.py').pathname]);
});

const trade = { entry_utc: windowFrom, closed_utc: '2026-12-08T00:02:00Z', reason: 'TP_PASSIVE', symbol: 'XYZ',
  fill_px: 100, exit_px: 101, fee_bps: 4, net_vip0_bps: 96, timeout_half_spread_bps: 0,
  pnl_1000_usd: 2.4, equity_1000_usd: 1002.4 };
test('audit deduplicates UTC minutes, reports gaps and separates review from a bounded immutable fact', async () => {
  const h = setup('--audit-window');
  h.tel.signals = Array.from({ length: 10080 }, (_, i) => [new Date(Date.parse(windowFrom) + i * 60000).toISOString(), false, 0]);
  h.tel.trades.push({ ...trade });
  const { report } = await run(h);
  assert.equal(report.missing, 0);
  assert.equal(report.ledger.netPct, 0.24);
  assert.equal(report.ledger.maxTimeoutSpread, null);
  assert.equal(report.ledger.reviewConcentration, true);
  assert.equal(report.disposition, 'review_required');
  assert.deepEqual(h.writes, []);
  h.tel.signals[1] = [windowFrom, true, 0];
  h.mode = '--record-evidence';
  const result = await run(h);
  assert.equal(result.report.missing, 1);
  assert.equal(result.report.daily[0].covered, 1439);
  assert.equal(result.report.daily[0].breakerMinutes, 1);
  assert.equal(result.report.duplicates, 1);
  assert.deepEqual(await run(h), result);
  assert.equal(sha256(h.rows.Evidence.source), result.digest);
  assert.deepEqual(h.writes, ['RecordResearchEvidence']);
  h.rows.Evidence.studyRef = 'other';
  await assert.rejects(run(h), /readback mismatch/);
});

test('pre-window trades adjust opening equity only, timeout spread and negative PnL are reported', async () => {
  const h = setup('--audit-window');
  h.tel.trades.push({ ...trade, closed_utc: '2026-12-07T23:59:00Z', entry_utc: '2026-12-07T23:58:00Z' },
    { ...trade, reason: 'TTL_60M_TAKER', exit_px: 100, fee_bps: 7.5, net_vip0_bps: -7.5,
      timeout_half_spread_bps: 3, pnl_1000_usd: -0.188, equity_1000_usd: 1002.21 });
  const { ledger } = (await run(h)).report;
  assert.equal(ledger.opening, 1002.4);
  assert.equal(ledger.count, 1);
  assert.equal(ledger.observedTimeoutSpreadWithinLimit, false);
  assert.equal(ledger.netPositive, false);
  assert.ok(ledger.maxDrawdownPct > 0);
});

for (const [label, change] of [
  ['source before close', h => h.tel.status.updated_utc = new Date(instant - 60000).toISOString()],
  ['unfinished', h => h.now = () => instant - 1],
  ['changed protocol', h => h.rows.ValidationProtocol.costs = 'unverified'],
  ['changed window', h => h.rows.StrategyValidation.windowFrom = windowTo],
  ['wrong fee', h => h.tel.trades[0].fee_bps = 0],
  ['wrong return', h => h.tel.trades[0].net_vip0_bps = 100],
  ['fabricated PnL and matching balance', h => Object.assign(h.tel.trades[0], { pnl_1000_usd: 5, equity_1000_usd: 1005 })],
  ['wrong equity', h => h.tel.trades[0].equity_1000_usd = 2000],
  ['boundary contamination', h => h.tel.signals.push([windowTo, true, 0])],
]) test('refuses window evidence for ' + label, async () => {
  const h = setup('--record-evidence');
  h.tel.trades.push({ ...trade });
  change(h);
  await assert.rejects(run(h));
  assert.deepEqual(h.writes, []);
});

test('source reconstruction preserves registered bytes without modifying the stable reference', () => {
  const frozen = frozenRunner();
  assert.equal(sha256(frozen), codeDigest);
  assert.notEqual(sha256(readFileSync(path('strategy_b_paper_runner.py'))), codeDigest);
});

test('pinned host only, no ledger scan for snapshot, strict SSH and no ambiguous cloud target', () => {
  const instance = { InstanceName: host, Status: 'Running', PublicIpAddress: { IpAddress: ['192.0.2.9'] } };
  const calls = [];
  let total = 1;
  function exec(name, args) {
    calls.push([name, args]);
    if (name === 'aliyun') return JSON.stringify({ TotalCount: total, Instances: { Instance: [instance] } });
    return '{}';
  }
  capture([], exec);
  assert.equal(calls[1][0], 'ssh');
  assert.ok(calls[1][1].includes('StrictHostKeyChecking=yes'));
  assert.equal(calls[1][1].at(-1), '-');
  total = 2;
  assert.throws(() => capture([], exec), /Ambiguous/);
  assert.equal(calls.length, 3);
});

test('the same aggregation handles a different version, UTC day and fee schedule', () => {
  const validation = { validationId: 'v2', versionRef: 'other', protocolRef: 'different', windowFrom, windowTo: '2026-12-09T00:00:00Z' };
  const result = auditWindow({ signals: [], trades: [{ ...trade, fee_bps: 2, net_vip0_bps: 98,
    pnl_1000_usd: 2.45, equity_1000_usd: 1002.45 }] }, validation, { codeDigest, modelDigest }, { ...limits, makerBps: 1 });
  assert.equal(result.versionId, 'other');
  assert.equal(result.missing, 1440);
  assert.equal(result.daily.length, 1);
  assert.equal(result.ledger.netPct, 0.245);
});

test('registering an existing validation cannot restart or advance it', t => {
  const home = mkdtempSync(join(tmpdir(), 'paper-register-'));
  t.after(() => rmSync(home, { recursive: true, force: true }));
  const dir = join(home, '.config/monday');
  mkdirSync(dir, { recursive: true });
  for (const role of ['operator', 'evaluator']) writeFileSync(join(dir, 'foundry-' + role + '.token'), 'test');
  const script = new URL('../research-pipeline/register_strategy_b_v2_and_directives.mjs', import.meta.url);
  for (const state of ['Blocked', 'Submitted', 'PaperEvaluated', 'Rejected']) {
    const out = execFileSync(process.execPath, ['--input-type=module', '-e', `
      globalThis.fetch = async (url, { body }) => {
        if (!url.endsWith('/ontology/query')) throw Error('Unexpected mutation');
        const { query } = JSON.parse(body);
        return Response.json({ items: [{ properties: { ...query.where, state: '${state}' } }] });
      };
      await import('${script.href}');
    `], { env: { HOME: home }, encoding: 'utf8' });
    assert.ok(out.includes('current state: ' + state));
  }
});

test('Python reader skips history on ticks, projects only the UTC window and verifies ledger count', () => {
  execFileSync('python3', ['-I', '-c', `
from pathlib import Path
import runpy, tempfile, json, sys
collect = runpy.run_path(sys.argv[1])['collect']
with tempfile.TemporaryDirectory() as temp:
    root = Path(temp)
    state = root / 'state'
    state.mkdir()
    for name in ['strategy_b_paper_runner.py', 'strategy_b_gbdt_v2.json']:
        (root / name).write_bytes(b'test')
    (state / 'status.json').write_text('{"total_trades":1}')
    assert 'trades' not in collect(root, [])
    start, end = '${windowFrom}', '${windowTo}'
    (state / 'signals.jsonl').write_text('\\n'.join(json.dumps(dict(
        ts_utc=stamp, cb_active=False, open_positions=0)) for stamp in [start, end]))
    (state / 'trades.jsonl').write_text(json.dumps(dict(closed_utc=end)))
    out = collect(root, [start, end])
    assert out['signals'] == [[start, False, 0]] and out['trades'] == []
    (state / 'status.json').write_text('{"total_trades":0}')
    try:
        collect(root, [start, end])
        raise AssertionError('incomplete ledger')
    except ValueError:
        pass
  `, path('read_telemetry.py').pathname]);
});
