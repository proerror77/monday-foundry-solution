import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  buildManifestDocuments,
  checkStatusFreshness,
  MAX_STATUS_AGE_MS,
} from '../research-pipeline/paper_engine/emit_tokyo_shadow_domain_manifests.mjs';
import {
  buildCandidateBundleChecks,
  PINNED_INNER_DEV_DEC1_7_SHA256,
  resolveActiveOntologyRelease,
} from '../scripts/create-model-candidate-bundle.mjs';

const REPO_ROOT = dirname(dirname(fileURLToPath(import.meta.url)));

function runPy(code) {
  return execFileSync('python3', ['-B', '-c', code], {
    cwd: REPO_ROOT,
    encoding: 'utf8',
    env: { ...process.env, PYTHONDONTWRITEBYTECODE: '1' },
    stdio: ['ignore', 'pipe', 'pipe'],
  }).trim();
}

test('emit_tokyo_shadow_domain_manifests marks stale, missing, invalid, or future-skewed status timestamps degraded', () => {
  const nowMs = Date.parse('2026-12-15T12:00:00Z');

  // Reproduces the stalled-writer case: systemd active + small saved ws_age_ms, but status from 2020
  const staleRes = buildManifestDocuments({
    l2_systemd: 'active',
    l2_status: {
      updated_utc: '2020-01-01T00:00:00Z',
      l2_orderbook200_ready_syms: 36,
      ws_age_ms: 2,
      min_bars_ready: 1500,
      books: {},
    },
    strat_b_systemd: 'active',
    strat_b_status: {
      updated_utc: '2020-01-01T00:00:00Z',
      ws_age_ms: 8,
      min_bars_ready: 1500,
    },
  }, nowMs);

  assert.equal(staleRes.tradingDoc.records.TradingRuntime[0].health, 'degraded');
  assert.equal(staleRes.tradingDoc.records.TradingRuntime[1].health, 'degraded');
  assert.equal(staleRes.tradingDoc.records.ExecutionHealthObservation[0].connectionState, 'degraded');
  assert.equal(staleRes.tradingDoc.records.ExecutionHealthObservation[1].connectionState, 'degraded');
  assert.ok(staleRes.l2Anoms.some(a => a.startsWith('status_stale_ms=')));
  assert.ok(staleRes.sbAnoms.some(a => a.startsWith('status_stale_ms=')));

  // Missing, invalid, and far-future timestamps fail closed
  assert.equal(checkStatusFreshness({}, nowMs).anomaly, 'status_updated_missing');
  assert.ok(checkStatusFreshness({ updated_utc: 'not-a-date' }, nowMs).anomaly.startsWith('status_updated_invalid='));
  assert.ok(checkStatusFreshness({ updated_utc: '2026-12-15T12:05:00Z' }, nowMs).anomaly.startsWith('status_clock_ahead_ms='));
  assert.ok(checkStatusFreshness({ updated_utc: new Date(nowMs - MAX_STATUS_AGE_MS - 1000).toISOString() }, nowMs).anomaly.startsWith('status_stale_ms='));

  // Fresh status timestamps with healthy WS & L2 book report healthy/connected
  const freshRes = buildManifestDocuments({
    l2_systemd: 'active',
    l2_status: {
      updated_utc: '2026-12-15T11:59:30Z',
      l2_orderbook200_ready_syms: 36,
      ws_age_ms: 2,
      min_bars_ready: 1500,
      books: {},
    },
    strat_b_systemd: 'active',
    strat_b_status: {
      updated_utc: '2026-12-15T11:59:45Z',
      ws_age_ms: 5,
      min_bars_ready: 1500,
    },
  }, nowMs);

  assert.equal(freshRes.l2Anoms.length, 0);
  assert.equal(freshRes.sbAnoms.length, 0);
  assert.equal(freshRes.tradingDoc.records.TradingRuntime[0].health, 'healthy');
  assert.equal(freshRes.tradingDoc.records.TradingRuntime[1].health, 'healthy');
  assert.equal(freshRes.tradingDoc.records.ExecutionHealthObservation[0].connectionState, 'connected');
  assert.equal(freshRes.tradingDoc.records.ExecutionHealthObservation[1].connectionState, 'connected');

  // Two distinct probes within the same hour (12:00:00Z vs 12:01:00Z) must emit distinct persistent keys
  const probeA = buildManifestDocuments({
    l2_systemd: 'active',
    l2_status: {
      updated_utc: '2026-12-15T12:00:00Z',
      l2_orderbook200_ready_syms: 36,
      ws_age_ms: 2,
      min_bars_ready: 1500,
      books: { arm4_r25_deep_allneg_hetero_lgb_dl: { total_return_pct: 0.5, mean_net_vip0_bps: 200.08, equity_1000_usd: 1005.0, max_dd_pct: 0, sl_hits: 0, open_positions: 0, total_trades: 1, armed_quotes: 10, tp_hits: 1, l2_queue_confirmed_fills: 1, same_sym_60m_fills: 0 } },
    },
    strat_b_systemd: 'active',
    strat_b_status: { updated_utc: '2026-12-15T12:00:00Z', ws_age_ms: 4, min_bars_ready: 1500, equity_1000_usd: 1031.6, total_trades: 18 },
  }, Date.parse('2026-12-15T12:00:05Z'));
  const probeB = buildManifestDocuments({
    l2_systemd: 'active',
    l2_status: {
      updated_utc: '2026-12-15T12:01:00Z',
      l2_orderbook200_ready_syms: 36,
      ws_age_ms: 3,
      min_bars_ready: 1501,
      books: { arm4_r25_deep_allneg_hetero_lgb_dl: { total_return_pct: 0.5, mean_net_vip0_bps: 200.08, equity_1000_usd: 1005.0, max_dd_pct: 0, sl_hits: 0, open_positions: 0, total_trades: 1, armed_quotes: 12, tp_hits: 1, l2_queue_confirmed_fills: 1, same_sym_60m_fills: 0 } },
    },
    strat_b_systemd: 'active',
    strat_b_status: { updated_utc: '2026-12-15T12:01:00Z', ws_age_ms: 6, min_bars_ready: 1501, equity_1000_usd: 1031.6, total_trades: 18 },
  }, Date.parse('2026-12-15T12:01:05Z'));

  assert.notEqual(
    probeA.tradingDoc.records.ExecutionHealthObservation[0].observationId,
    probeB.tradingDoc.records.ExecutionHealthObservation[0].observationId,
  );
  assert.notEqual(
    probeA.tradingDoc.records.ExecutionHealthObservation[1].observationId,
    probeB.tradingDoc.records.ExecutionHealthObservation[1].observationId,
  );
  assert.notEqual(
    probeA.strategyDoc.records.PerformanceObservation[0].observationId,
    probeB.strategyDoc.records.PerformanceObservation[0].observationId,
  );
  assert.notEqual(
    probeA.strategyDoc.records.PerformanceObservation[1].observationId,
    probeB.strategyDoc.records.PerformanceObservation[1].observationId,
  );
  // Repeating the identical sample at the identical observation timestamp remains idempotent
  const probeARepeat = buildManifestDocuments({
    l2_systemd: 'active',
    l2_status: {
      updated_utc: '2026-12-15T12:00:00Z',
      l2_orderbook200_ready_syms: 36,
      ws_age_ms: 2,
      min_bars_ready: 1500,
      books: { arm4_r25_deep_allneg_hetero_lgb_dl: { total_return_pct: 0.5, mean_net_vip0_bps: 200.08, equity_1000_usd: 1005.0, max_dd_pct: 0, sl_hits: 0, open_positions: 0, total_trades: 1, armed_quotes: 10, tp_hits: 1, l2_queue_confirmed_fills: 1, same_sym_60m_fills: 0 } },
    },
    strat_b_systemd: 'active',
    strat_b_status: { updated_utc: '2026-12-15T12:00:00Z', ws_age_ms: 4, min_bars_ready: 1500, equity_1000_usd: 1031.6, total_trades: 18 },
  }, Date.parse('2026-12-15T12:00:05Z'));
  assert.equal(
    probeA.tradingDoc.records.ExecutionHealthObservation[0].observationId,
    probeARepeat.tradingDoc.records.ExecutionHealthObservation[0].observationId,
  );
  assert.equal(
    probeA.strategyDoc.records.PerformanceObservation[0].observationId,
    probeARepeat.strategyDoc.records.PerformanceObservation[0].observationId,
  );
});

test('register-aip-colab-gpu creates parent directory before writing registration receipt', () => {
  const src = readFileSync(join(REPO_ROOT, 'scripts/register-aip-colab-gpu.mjs'), 'utf8');
  assert.match(src, /mkdirSync\(dirname\(RECEIPT_PATH\),\s*\{\s*recursive:\s*true/);
});

test('host deployment runbooks are kept out of this public repository', () => {
  assert.equal(existsSync(join(REPO_ROOT, 'research-pipeline/paper_engine/deploy_l2_shadow.sh')), false);
  assert.equal(existsSync(join(REPO_ROOT, 'research-pipeline/paper_engine/check_l2_shadow.sh')), false);
  assert.equal(existsSync(join(REPO_ROOT, 'scripts/gcp-remote-bridge.sh')), false);
});

test('retained configs/rsi_r8_hardened_wick.json references existing worker and seam emitter files', () => {
  const cfg = JSON.parse(readFileSync(join(REPO_ROOT, 'research-pipeline/configs/rsi_r8_hardened_wick.json'), 'utf8'));
  assert.ok(existsSync(join(REPO_ROOT, 'research-pipeline', cfg.worker)), `missing worker ${cfg.worker}`);
  assert.ok(existsSync(join(REPO_ROOT, 'research-pipeline', cfg.emitter)), `missing emitter ${cfg.emitter}`);
});

test('colab_gpu_aip_adapter enforces snapshot provenance, fails closed without synthetic fallback, and scopes orphan cleanup', () => {
  const out = runPy(`
import importlib.util, json, pathlib

spec = importlib.util.spec_from_file_location('adapter', 'research-pipeline/colab_gpu_aip_adapter.py')
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

tok = 'a' * 40
train_svc = mod.ColabAipService('train', tok, '/nonexistent/colab', '', '')
eval_svc = mod.ColabAipService('evaluate_holdout', tok, '/nonexistent/colab', '', '')

base_train = {
    'ontology': 'MondayV2',
    'executionMode': 'async_callback',
    'invocationId': 'inv-0001',
    'input': {
        'op': 'train',
        'evolveJobId': 'job-1',
        'trainingRunId': 'run-1',
        'trainingSplitName': 'train',
        'datasetSnapshotDigest': mod.PINNED_DEEP_WICK_DATASET_SHA256,
        'hyperparameters': {'workerMode': 'monday_deep_wick_v1'},
    },
}

# 1. Valid pinned request passes validation (R25, R26 CQL, and R27 micro DL workerModes)
parsed = train_svc.validate_request(base_train)
assert parsed['input']['workerMode'] == 'monday_deep_wick_v1'
r26_train = json.loads(json.dumps(base_train))
r26_train['input']['hyperparameters'] = {'workerMode': 'monday_deep_wick_r26_cql_v1'}
assert train_svc.validate_request(r26_train)['input']['workerMode'] == 'monday_deep_wick_r26_cql_v1'
r27_train = json.loads(json.dumps(base_train))
r27_train['input']['datasetSnapshotDigest'] = mod.PINNED_MICRO_5D_SPEC_SHA256
r27_train['input']['hyperparameters'] = {'workerMode': 'monday_micro_dl_v1'}
assert train_svc.validate_request(r27_train)['input']['workerMode'] == 'monday_micro_dl_v1'
r28_train = json.loads(json.dumps(base_train))
r28_train['input']['datasetSnapshotDigest'] = mod.PINNED_XS_183D_DATASET_SHA256
r28_train['input']['hyperparameters'] = {'workerMode': 'monday_xs_dl_4h_v1'}
assert train_svc.validate_request(r28_train)['input']['workerMode'] == 'monday_xs_dl_4h_v1'
r29_train = json.loads(json.dumps(base_train))
r29_train['input']['datasetSnapshotDigest'] = mod.PINNED_MICRO_PANEL_SHA256
r29_train['input']['hyperparameters'] = {'workerMode': 'monday_micro_mm_v1'}
assert train_svc.validate_request(r29_train)['input']['workerMode'] == 'monday_micro_mm_v1'
# Cross-mismatch (micro, xs, or micro_mm workerMode with wrong dataset digest) must fail closed
for bad_req in (
    dict(r27_train, input=dict(r27_train['input'], datasetSnapshotDigest=mod.PINNED_DEEP_WICK_DATASET_SHA256)),
    dict(r28_train, input=dict(r28_train['input'], datasetSnapshotDigest=mod.PINNED_DEEP_WICK_DATASET_SHA256)),
    dict(r29_train, input=dict(r29_train['input'], datasetSnapshotDigest=mod.PINNED_MICRO_5D_SPEC_SHA256)),
):
    try:
        train_svc.validate_request(bad_req)
        raise AssertionError('expected cross-dataset mismatch rejection')
    except ValueError as e:
        assert 'Snapshot provenance mismatch' in str(e)

# 2. Missing workerMode must fail closed (no synthetic torch.randn fallback)
bad_mode = json.loads(json.dumps(base_train))
bad_mode['input']['hyperparameters'] = {}
try:
    train_svc.validate_request(bad_mode)
    raise AssertionError('expected missing workerMode rejection')
except ValueError as e:
    assert 'synthetic training fallback is disabled' in str(e)

# 3. Mismatched datasetSnapshotDigest must fail closed before compute allocation
bad_snap = json.loads(json.dumps(base_train))
bad_snap['input']['datasetSnapshotDigest'] = 'b' * 64
try:
    train_svc.validate_request(bad_snap)
    raise AssertionError('expected mismatched snapshot rejection')
except ValueError as e:
    assert 'Snapshot provenance mismatch' in str(e)

# 4. evaluate_holdout accepts valid pinned monday_deep_wick_eval_v1 and rejects missing workerMode, sealed split, or untrusted URI
valid_eval_req = {
    'ontology': 'MondayV2',
    'executionMode': 'async_callback',
    'invocationId': 'inv-0002',
    'input': {
        'op': 'evaluate_holdout',
        'evolveJobId': 'job-2',
        'workerMode': 'monday_deep_wick_eval_v1',
        'modelArtifactDigest': 'c' * 64,
        'modelArtifactUri': f'gs://{mod.DEFAULT_GCS_BUCKET}/foundry-models/monday-deep-wick-hetero/r25/{"c"*64}.tar.gz',
        'holdoutSnapshotDigest': mod.PINNED_INNER_DEV_DEC1_7_SHA256,
        'holdoutSplitName': 'inner_development',
        'minSamples': 20,
    },
}
parsed_eval = eval_svc.validate_request(valid_eval_req)
assert parsed_eval['input']['workerMode'] == 'monday_deep_wick_eval_v1'

for svc, req in [(train_svc, base_train), (eval_svc, valid_eval_req)]:
    direct = json.loads(json.dumps(req))
    del direct["input"]["evolveJobId"]
    assert "evolveJobId" not in svc.validate_request(direct)["input"]
    direct["input"]["evolveJobId"] = " "
    try:
        svc.validate_request(direct)
        raise AssertionError("expected invalid job ID rejection")
    except ValueError as error:
        assert "Invalid evolveJobId" in str(error)

# 4a. Missing workerMode must fail closed (no synthetic evaluation fallback)
bad_eval_mode = json.loads(json.dumps(valid_eval_req))
del bad_eval_mode['input']['workerMode']
try:
    eval_svc.validate_request(bad_eval_mode)
    raise AssertionError('expected missing evaluate_holdout workerMode rejection')
except ValueError as e:
    assert 'synthetic evaluation fallback is prohibited' in str(e)

# 4b. Mismatched holdoutSnapshotDigest must fail closed
bad_eval_snap = json.loads(json.dumps(valid_eval_req))
bad_eval_snap['input']['holdoutSnapshotDigest'] = 'd' * 64
try:
    eval_svc.validate_request(bad_eval_snap)
    raise AssertionError('expected mismatched inner_development snapshot rejection')
except ValueError as e:
    assert 'Inner-dev snapshot provenance mismatch' in str(e)

# 4c. Sealed holdout split or untrusted GCS bucket must fail closed
bad_eval_split = json.loads(json.dumps(valid_eval_req))
bad_eval_split['input']['holdoutSplitName'] = 'sealed_holdout'
try:
    eval_svc.validate_request(bad_eval_split)
    raise AssertionError('expected sealed_holdout split rejection')
except ValueError as e:
    assert 'inner_development' in str(e)

bad_eval_uri = json.loads(json.dumps(valid_eval_req))
bad_eval_uri['input']['modelArtifactUri'] = 'https://evil.example/model.tar.gz'
try:
    eval_svc.validate_request(bad_eval_uri)
    raise AssertionError('expected untrusted URI rejection')
except ValueError as e:
    assert 'Untrusted or invalid modelArtifactUri' in str(e)

# 5. Endpoint cleanup requires a verified baseline snapshot (None baseline probe must NEVER unassign unrelated endpoints)
import unittest.mock as mock
assert mod.list_colab_assignment_endpoints('/nonexistent/colab') is None

probe_seq = iter([None, {'ep-unrelated-other-job', 'ep-mine'}, {'ep-unrelated-other-job'}])
unassigned_calls = []
class _FakeProc:
    def __init__(self, rc=0):
        self.returncode = rc
        self.stdout = ''
        self.stderr = ''
def _fake_run(cmd, *a, **kw):
    if 'upload' in cmd:
        raise RuntimeError('simulated post-alloc failure')
    return _FakeProc(0)
with (
    mock.patch.object(mod, 'check_colab_adc_ready', return_value={'ready': True, 'reason': 'ok'}),
    mock.patch.object(mod, 'list_colab_assignment_endpoints', side_effect=lambda _: next(probe_seq)),
    mock.patch.object(mod, 'unassign_specific_colab_endpoints', side_effect=lambda _, eps: unassigned_calls.append(set(eps))),
    mock.patch.object(mod.subprocess, 'run', side_effect=_fake_run),
    mock.patch.object(train_svc, '_post_foundry_completion', return_value=None),
):
    train_svc.jobs['inv-probe-fail'] = {'status': 'queued'}
    train_svc._run_job('inv-probe-fail', 'job-probe-fail', 'T4', dict(base_train['input'], workerMode='monday_deep_wick_v1'))
assert unassigned_calls == [], f'failed baseline probe must never unassign unrelated endpoints, got {unassigned_calls}'

# 5b. With verified baseline snapshot, cleanup unassigns ONLY this job's still-alive endpoint (never pre-existing)
probe_seq2 = iter([{'ep-preexisting'}, {'ep-preexisting', 'ep-this-job'}, {'ep-preexisting', 'ep-this-job'}])
unassigned_calls2 = []
with (
    mock.patch.object(mod, 'check_colab_adc_ready', return_value={'ready': True, 'reason': 'ok'}),
    mock.patch.object(mod, 'list_colab_assignment_endpoints', side_effect=lambda _: next(probe_seq2)),
    mock.patch.object(mod, 'unassign_specific_colab_endpoints', side_effect=lambda _, eps: unassigned_calls2.append(set(eps))),
    mock.patch.object(mod.subprocess, 'run', side_effect=_fake_run),
    mock.patch.object(train_svc, '_post_foundry_completion', return_value=None),
):
    train_svc.jobs['inv-probe-ok'] = {'status': 'queued'}
    train_svc._run_job('inv-probe-ok', 'job-probe-ok', 'T4', dict(base_train['input'], workerMode='monday_deep_wick_v1'))
assert unassigned_calls2 == [{'ep-this-job'}], f'expected only ep-this-job unassigned, got {unassigned_calls2}'

# 6. health_payload reflects Colab readiness in top-level ok/healthy/status (fail closed when colab CLI missing)
hp_unready = train_svc.health_payload()
assert hp_unready['colab']['ready'] is False
assert hp_unready['ok'] is False
assert hp_unready['healthy'] is False
assert hp_unready['status'] == 'unhealthy'

# 7. Source must not contain synthetic toy fallback or unconditional list_assignments unassign
src = pathlib.Path('research-pipeline/colab_gpu_aip_adapter.py').read_text()
assert 'torch.randn' not in src
assert '[state.client.unassign(a.endpoint) for a in state.client.list_assignments()]' not in src
print('ADAPTER_OK')
`);
  assert.equal(out, 'ADAPTER_OK');
});

test('pipeline_worker_r25_foundry excludes sealed Dec 8-15 holdout data, verifies snapshot digest, and builds shadow_manifest_r25.json', () => {
  const out = runPy(`
import ast, hashlib, json, pathlib, tempfile

src = pathlib.Path('research-pipeline/pipeline_worker_r25_foundry.py').read_text()
# Must never reference the Dec 8-15 sealed panel anywhere
for forbidden in ('rsi-r23-sealed-1208-1215', 'dec08_dec15', 'diag_dec08_15', '2026-12-15'):
    assert forbidden not in src, f'sealed holdout reference {forbidden!r} found in training worker'

tree = ast.parse(src)
fn_names = {node.name for node in tree.body if isinstance(node, ast.FunctionDef)}
for req_fn in ('verify_requested_snapshot_digest', 'build_shadow_manifest', 'load_gcs_panel'):
    assert req_fn in fn_names, f'missing function {req_fn}'

# Execute pure-stdlib helper functions extracted from AST so this test runs cleanly without torch/lightgbm
import typing as _typing
ns = {
    'datetime': __import__('datetime'), 'hashlib': hashlib, 'Path': pathlib.Path,
    'Any': _typing.Any, 'Dict': _typing.Dict, 'List': _typing.List,
    'Optional': _typing.Optional, 'Sequence': _typing.Sequence, 'Tuple': _typing.Tuple,
}
for node in tree.body:
    if isinstance(node, ast.Assign):
        targets = [t.id for t in node.targets if isinstance(t, ast.Name)]
        if any(t in ('PINNED_DATASET_SHA256', 'SEALED_HOLDOUT_FROM') for t in targets):
            exec(compile(ast.Module([node], []), '<worker>', 'exec'), ns)
    elif isinstance(node, ast.FunctionDef) and node.name in ('sha256_file', '_parse_utc_ms', 'verify_requested_snapshot_digest', 'build_shadow_manifest', 'load_gcs_panel'):
        exec(compile(ast.Module([node], []), '<worker>', 'exec'), ns)

# 1. verify_requested_snapshot_digest fails closed on mismatch
assert ns['verify_requested_snapshot_digest'](ns['PINNED_DATASET_SHA256']) == ns['PINNED_DATASET_SHA256']
try:
    ns['verify_requested_snapshot_digest']('0' * 64)
    raise AssertionError('expected snapshot digest mismatch error')
except ValueError:
    pass

# 2. load_gcs_panel rejects any eval window crossing SEALED_HOLDOUT_FROM before touching network
try:
    ns['load_gcs_panel']('b', 'o', '1', '0'*64, '2026-12-06T00:00:00Z', '2026-12-08T00:00:00Z', '2026-12-15T04:00:00Z', pathlib.Path('/tmp'), ['BTCUSDT'])
    raise AssertionError('expected holdout boundary violation')
except ValueError as e:
    assert 'Holdout boundary violation' in str(e)

# 3. build_shadow_manifest emits verified manifest with exact file SHA-256s expected by VerifiedR25ShadowBundle
with tempfile.TemporaryDirectory() as td:
    bdir = pathlib.Path(td)
    f1 = bdir / 'r25_deep_allneg_lgbm_3seed.json'
    f2 = bdir / 'r25_deep_allneg_resnet_3seed_numpy.npz'
    f1.write_text('{"ok":true}')
    f2.write_bytes(b'NPZ_BYTES')
    man = ns['build_shadow_manifest'](bdir, 'r25-test', ns['PINNED_DATASET_SHA256'], ['BTCUSDT'], [42, 137, 2026], True, 1.5e-7, 'run-1', 'inv-1')
    assert man['verified'] is True
    assert man['dataset_snapshot_digest'] == ns['PINNED_DATASET_SHA256']
    assert man['files'][f1.name]['sha256'] == hashlib.sha256(f1.read_bytes()).hexdigest()
    assert man['files'][f2.name]['sha256'] == hashlib.sha256(f2.read_bytes()).hexdigest()
print('WORKER_GUARDS_OK')
`);
  assert.equal(out, 'WORKER_GUARDS_OK');
});

test('eval_worker_r25_foundry enforces sealed-holdout boundary, safe tar extraction, manifest digest checks, and CandidateBundle checks', () => {
  const out = runPy(`
import ast, hashlib, json, math, os, pathlib, re, tarfile, tempfile

src = pathlib.Path('research-pipeline/eval_worker_r25_foundry.py').read_text()
for forbidden in ('rsi-r23-sealed-1208-1215', 'dec08_dec15', 'diag_dec08_15', '2026-12-15', '.fit('):
    assert forbidden not in src, f'forbidden sealed-holdout or training reference {forbidden!r} in eval worker'

import typing as _typing
tree = ast.parse(src)
ns = {
    'datetime': __import__('datetime'), 'hashlib': hashlib, 'json': json, 'math': math,
    'os': os, 'Path': pathlib.Path, 're': re, 'tarfile': tarfile,
    'Any': _typing.Any, 'Dict': _typing.Dict, 'List': _typing.List,
    'Optional': _typing.Optional, 'Sequence': _typing.Sequence, 'Tuple': _typing.Tuple,
}
wanted_assigns = {
    'PINNED_GCS_BUCKET', 'PINNED_TRAIN_DATASET_SHA256', 'PINNED_INNER_DEV_DEC1_7_SHA256',
    'SEALED_HOLDOUT_FROM', 'HEX64_RE',
}
wanted_fns = {
    'sha256_file', '_parse_utc_ms', 'parse_and_validate_gcs_uri', 'validate_eval_job_input',
    'safe_extract_tar_gz', 'locate_and_verify_bundle_dir', 'load_inner_dev_panel',
    'compute_safety_score', 'assert_all_finite',
}
for node in tree.body:
    if isinstance(node, ast.Assign):
        if any(isinstance(t, ast.Name) and t.id in wanted_assigns for t in node.targets):
            exec(compile(ast.Module([node], []), '<eval_worker>', 'exec'), ns)
    elif isinstance(node, ast.FunctionDef) and node.name in wanted_fns:
        exec(compile(ast.Module([node], []), '<eval_worker>', 'exec'), ns)

# 1. Valid input passes; anti-leakage and untrusted URIs fail closed
good = {
    'holdoutSplitName': 'inner_development',
    'holdoutSnapshotDigest': ns['PINNED_INNER_DEV_DEC1_7_SHA256'],
    'datasetSnapshotDigest': ns['PINNED_TRAIN_DATASET_SHA256'],
    'modelArtifactDigest': 'a' * 64,
    'modelArtifactUri': f'gs://{ns["PINNED_GCS_BUCKET"]}/foundry-models/x/{"a"*64}.tar.gz',
    'minSamples': 20,
}
assert ns['validate_eval_job_input'](good)['seedMode'] == 'causal_val_seed'

bad_leak = dict(good, datasetSnapshotDigest=ns['PINNED_INNER_DEV_DEC1_7_SHA256'])
try:
    ns['validate_eval_job_input'](bad_leak)
    raise AssertionError('expected anti-leakage error')
except ValueError as e:
    assert 'Anti-leakage' in str(e)

# 2. load_inner_dev_panel blocks any window crossing SEALED_HOLDOUT_FROM before touching network
try:
    ns['load_inner_dev_panel']('b', 'o', '1', '0'*64, '2026-12-06T00:00:00Z', '2026-12-08T00:00:00Z', '2026-12-10T00:00:00Z', pathlib.Path('/tmp'), ['BTCUSDT'])
    raise AssertionError('expected holdout boundary error')
except ValueError as e:
    assert 'Holdout boundary violation' in str(e)

# 3. safe_extract_tar_gz rejects path traversal and locates verified bundle + rejects tampered inner file
with tempfile.TemporaryDirectory() as td:
    td_p = pathlib.Path(td)
    bad_tar = td_p / 'evil.tar.gz'
    with tarfile.open(bad_tar, 'w:gz') as tf:
        ti = tarfile.TarInfo(name='../escape.txt')
        ti.size = 3
        tf.addfile(ti, __import__('io').BytesIO(b'bad'))
    try:
        ns['safe_extract_tar_gz'](bad_tar, td_p / 'out1')
        raise AssertionError('expected tar traversal rejection')
    except ValueError as e:
        assert 'Unsafe tar member' in str(e)

    bdir = td_p / 'src_bundle' / 'shadow_bundle_r25'
    bdir.mkdir(parents=True)
    f1 = bdir / 'r25_deep_allneg_lgbm_3seed.json'
    f2 = bdir / 'r25_deep_allneg_resnet_3seed_numpy.npz'
    f1.write_text('{}')
    f2.write_bytes(b'NPZ')
    man = {
        'verified': True,
        'study_id': 's1',
        'files': {
            f1.name: {'sha256': hashlib.sha256(f1.read_bytes()).hexdigest()},
            f2.name: {'sha256': hashlib.sha256(f2.read_bytes()).hexdigest()},
        },
    }
    (bdir / 'shadow_manifest_r25.json').write_text(json.dumps(man))
    good_tar = td_p / 'good.tar.gz'
    with tarfile.open(good_tar, 'w:gz') as tf:
        tf.add(bdir, arcname='shadow_bundle_r25')
    ext = ns['safe_extract_tar_gz'](good_tar, td_p / 'out2')
    loc, minfo = ns['locate_and_verify_bundle_dir'](ext)
    assert minfo['present'] is True and loc.name == 'shadow_bundle_r25'
    # Tamper with inner model file -> must fail closed
    (loc / f1.name).write_text('{"tampered":true}')
    try:
        ns['locate_and_verify_bundle_dir'](ext)
        raise AssertionError('expected inner manifest SHA mismatch')
    except ValueError as e:
        assert 'Inner manifest SHA-256 mismatch' in str(e)

# 4. Non-finite metric check fails closed
try:
    ns['assert_all_finite']({'ok': 1.0, 'bad': float('nan')})
    raise AssertionError('expected non-finite rejection')
except ValueError as e:
    assert 'Non-finite' in str(e)

print('EVAL_WORKER_GUARDS_OK')
`);
  assert.equal(out, 'EVAL_WORKER_GUARDS_OK');

  // Verify CandidateBundle promotion guards using exact persisted Foundry fields (no fabricated inv.input)
  const art = { id: 'art-1', artifactDigest: 'a'.repeat(64) };
  const okEndpoint = {
    id: 'ep-eval-1',
    name: 'monday-aip-colab-gpu-inner-dev',
    configDigest: 'e'.repeat(64),
    inputSchema: { required: ['op', 'modelArtifactDigest', 'holdoutSnapshotDigest', 'holdoutSplitName', 'minSamples'] },
  };
  const okInv = {
    id: 'inv-1',
    endpointId: 'ep-eval-1',
    endpointConfigDigest: 'e'.repeat(64),
    inputDigest: '1'.repeat(64),
    outputDigest: '2'.repeat(64),
    status: 'succeeded',
    result: {
      modelArtifactDigest: 'a'.repeat(64),
      holdoutSnapshotDigest: PINNED_INNER_DEV_DEC1_7_SHA256,
      holdoutSplitName: 'inner_development',
      sampleCount: 40,
      metrics: {
        primary: { n: 23, ret_pct: 6.88, drag5bp_ret_pct: 6.57, pf: 3.22, max_dd_pct: 2.3 },
        control: { n: 26, ret_pct: 5.82 },
        safetyScore: 1.0,
      },
    },
  };
  const passCheck = buildCandidateBundleChecks({ artifact: art, evalInvocation: okInv, evalEndpoint: okEndpoint });
  assert.equal(passCheck.allPassed, true);
  assert.equal(passCheck.checks.length, 5);
  assert.ok(passCheck.checks.every(c => c.passed));

  // Removal-sensitive independent negative cases: each isolates ONE failing guard while all other checks pass
  const negativeCases = [
    ['artifact_digest_matches_eval', inv => { inv.result.modelArtifactDigest = 'b'.repeat(64); }],
    ['inner_dev_snapshot_pinned_pre_dec8', inv => { inv.result.holdoutSnapshotDigest = 'c'.repeat(64); }],
    ['min_inner_dev_samples_met', inv => { inv.result.sampleCount = 19; }],
    ['drag5bp_positive_return', inv => { inv.result.metrics.primary.drag5bp_ret_pct = -0.5; }],
    ['profit_factor_and_drawdown_within_bounds', inv => { inv.result.metrics.primary.pf = 1.15; }],
    ['profit_factor_and_drawdown_within_bounds', inv => { inv.result.metrics.primary.max_dd_pct = 5.5; }],
  ];
  for (const [expectedFailName, mutate] of negativeCases) {
    const mutated = structuredClone(okInv);
    mutate(mutated);
    const res = buildCandidateBundleChecks({ artifact: art, evalInvocation: mutated, evalEndpoint: okEndpoint });
    assert.equal(res.allPassed, false, `expected allPassed=false for ${expectedFailName}`);
    const failed = res.checks.filter(c => !c.passed).map(c => c.name);
    assert.deepEqual(failed, [expectedFailName], `expected only ${expectedFailName} to fail, got ${failed}`);
  }

  // Provenance failures throw fail-closed (missing/wrong endpoint, configDigest mismatch, train endpoint, wrong/missing split)
  assert.throws(
    () => buildCandidateBundleChecks({ artifact: art, evalInvocation: okInv, evalEndpoint: null }),
    /endpoint provenance mismatch/,
  );
  assert.throws(
    () => buildCandidateBundleChecks({ artifact: art, evalInvocation: okInv, evalEndpoint: { ...okEndpoint, configDigest: 'f'.repeat(64) } }),
    /configDigest mismatch/,
  );
  assert.throws(
    () => buildCandidateBundleChecks({
      artifact: art,
      evalInvocation: okInv,
      evalEndpoint: { ...okEndpoint, inputSchema: { required: ['op', 'trainingSplitName', 'datasetSnapshotDigest'] } },
    }),
    /does not establish evaluate_holdout provenance/,
  );
  const wrongSplitInv = structuredClone(okInv);
  wrongSplitInv.result.holdoutSplitName = 'sealed_holdout';
  assert.throws(
    () => buildCandidateBundleChecks({ artifact: art, evalInvocation: wrongSplitInv, evalEndpoint: okEndpoint }),
    /inner_development holdoutSplitName/,
  );
  const missingSplitInv = structuredClone(okInv);
  delete missingSplitInv.result.holdoutSplitName;
  assert.throws(
    () => buildCandidateBundleChecks({ artifact: art, evalInvocation: missingSplitInv, evalEndpoint: okEndpoint }),
    /inner_development holdoutSplitName/,
  );
});

test('resolveActiveOntologyRelease queries authoritative list_resources independently of approved bundles', async () => {
  const fakeClient = {
    async service(name, args) {
      assert.equal(name, 'list_resources');
      assert.deepEqual(args, { limit: 1 });
      return { ontology: 'MondayV2', owner: 'org:monday', ontologyRelease: '9'.repeat(64) };
    },
  };
  assert.equal(await resolveActiveOntologyRelease(fakeClient, 'MondayV2'), '9'.repeat(64));

  const wrongOntClient = {
    async service() {
      return { ontology: 'OtherOntology', ontologyRelease: '9'.repeat(64) };
    },
  };
  await assert.rejects(() => resolveActiveOntologyRelease(wrongOntClient, 'MondayV2'), /Unable to resolve active ontologyRelease/);
});

test('pipeline_worker_r26_foundry enforces sealed-holdout exclusion, causal adaptive depth, per-symbol cooldown, and pure-NumPy CQL forward', () => {
  const out = runPy(`
import ast, math, pathlib

src = pathlib.Path('research-pipeline/pipeline_worker_r26_foundry.py').read_text()
for forbidden in ('rsi-r23-sealed-1208-1215', 'dec08_dec15', 'diag_dec08_15', '2026-12-15'):
    assert forbidden not in src, f'forbidden sealed-holdout ref {forbidden!r} in R26 worker'

try:
    import numpy as np
except ImportError:
    print('R26_NUMPY_SKIP')
    raise SystemExit(0)

tree = ast.parse(src)
ns = {'math': math, 'np': np}
wanted_assigns = {'POST_FILL_CHECKPOINTS', 'POST_STATE_DIM', 'FEE_MAKER_RT_BPS', 'FEE_TAKER_RT_BPS', 'EARLY_CUT_EXTRA_SLIP_BPS', 'SL_EXTRA_SLIP_BPS', 'CATASTROPHIC_SL_BPS', 'TTL_BARS'}
wanted_fns = {'adaptive_depth_bps_from_atr60', '_step_hold_segment', 'rollout_policy_on_events', 'filter_admitted_with_sym_cooldown', 'numpy_cql_forward'}
for node in tree.body:
    if isinstance(node, ast.Assign):
        if any(isinstance(t, ast.Name) and t.id in wanted_assigns for t in node.targets):
            exec(compile(ast.Module([node], []), '<r26>', 'exec'), ns)
    elif isinstance(node, ast.FunctionDef) and node.name in wanted_fns:
        exec(compile(ast.Module([node], []), '<r26>', 'exec'), ns)

# 1. Volatility-adaptive depth clamps major low-vol to 120bp and high-vol alt to 350bp
assert ns['adaptive_depth_bps_from_atr60'](15.0) == 120.0
assert ns['adaptive_depth_bps_from_atr60'](35.0) == 210.0
assert ns['adaptive_depth_bps_from_atr60'](80.0) == 350.0
assert ns['adaptive_depth_bps_from_atr60'](float('nan')) == 200.0

# 2. Per-symbol post-exit cooldown blocks repeat fills on the same symbol within 60m while settling exiting slots at exit_bar <= entry_bar
t = np.array([100, 110, 120, 125, 175], dtype=np.int32)
ex = np.array([110, 140, 130, 135, 185], dtype=np.int32)
sym = np.array([0, 2, 0, 1, 0], dtype=np.int16)
sc = np.array([0.8, 0.75, 0.9, 0.7, 0.85], dtype=np.float64)
# With max_concurrent=1: sym 0 exits at bar 110 -> sym 2 entering at bar 110 MUST be admitted (exit_bar <= entry_bar)
keep1 = ns['filter_admitted_with_sym_cooldown'](t[:2], ex[:2], sym[:2], sc[:2], max_concurrent=1, sym_cooldown_bars=60)
assert keep1.tolist() == [True, True], f'expected exit_bar <= entry_bar settlement, got {keep1.tolist()}'
keep = ns['filter_admitted_with_sym_cooldown'](t, ex, sym, sc, max_concurrent=4, sym_cooldown_bars=60)
# idx 0 (sym 0, ex=110 -> unlock at 171) admitted; idx 1 (sym 2 @ 110) admitted; idx 2 (sym 0 @ 120 < 171) blocked; idx 3 (sym 1 @ 125) admitted; idx 4 (sym 0 @ 175 >= 171) admitted!
assert keep.tolist() == [True, True, False, True, True], f'unexpected cooldown mask: {keep.tolist()}'

# 2b. Baseline rollout preserves exact TTL_60M_TAKER exit reason even when TTL loss exceeds -700bp (without hitting -800bp SL)
nbar = 70
O = np.full((1, nbar), 100.0, dtype=np.float32)
H = np.full((1, nbar), 97.5, dtype=np.float32)
L = np.full((1, nbar), 91.0, dtype=np.float32)  # fill_px=98.0, sl_px=90.16; low=91.0 stays strictly above sl_px
C = np.full((1, nbar), 91.2, dtype=np.float32)  # TTL close at 91.2 -> ~-701.4bp without SL!
H[0, 5] = 100.0; L[0, 5] = 97.0; C[0, 5] = 97.2
ds_ttl = {'O': O, 'H': H, 'L': L, 'C': C}
ed_ttl = {'t': np.array([5], np.int32), 'sym': np.array([0], np.int16), 'depth': np.array([200.0], np.float32), 'ex': np.array([65], np.int32), 'v': np.array([-701.4], np.float32)}
v_out, ex_out, rsn_out = ns['rollout_policy_on_events'](ds_ttl, {}, ed_ttl, np.array([0.8]), None)
assert rsn_out == ['TTL_60M_TAKER'] and v_out[0] < -700.0 and ex_out[0] == 65, f'unexpected baseline exit: {rsn_out} {v_out} {ex_out}'

# 2c. CQL target network must stay in eval mode to disable dropout during Bellman target computation
assert 'target.eval()' in src, 'CQL target network must call target.eval()'

# 3. Pure-NumPy CQL forward runs cleanly and returns finite 3-action Q-values [HOLD, EARLY_CUT, TIGHTEN_TP]
rng = np.random.default_rng(7)
w = {
    'cql_fc1_weight': rng.normal(0, 0.1, (64, 20)).astype(np.float32),
    'cql_fc1_bias': np.zeros(64, np.float32),
    'cql_ln1_weight': np.ones(64, np.float32),
    'cql_ln1_bias': np.zeros(64, np.float32),
    'cql_fc2_weight': rng.normal(0, 0.1, (64, 64)).astype(np.float32),
    'cql_fc2_bias': np.zeros(64, np.float32),
    'cql_ln2_weight': np.ones(64, np.float32),
    'cql_ln2_bias': np.zeros(64, np.float32),
    'cql_out_weight': rng.normal(0, 0.1, (3, 64)).astype(np.float32),
    'cql_out_bias': np.zeros(3, np.float32),
}
q = ns['numpy_cql_forward'](w, 'cql', rng.normal(0, 1, (5, 20)).astype(np.float32))
assert q.shape == (5, 3) and np.all(np.isfinite(q))
print('R26_GUARDS_OK')
`);
  assert.ok(out === 'R26_GUARDS_OK' || out === 'R26_NUMPY_SKIP', `unexpected R26 output: ${out}`);
});

test('pipeline_worker_r27_micro_dl_foundry enforces sealed-holdout boundary, strict causal forward-fill, and honest passive fallback cost', () => {
  const out = runPy(`
import ast, datetime, gzip, hashlib, math, pathlib, time, urllib.parse, zlib

src = pathlib.Path('research-pipeline/pipeline_worker_r27_micro_dl_foundry.py').read_text()
for forbidden in ('2026-12-08', '2026-12-09', '2026-12-10', '2026-12-13', '2026-12-14', '2026-12-15'):
    if forbidden == '2026-12-08':
        # 2026-12-08T00:00:00Z is allowed ONLY as the sealed holdout cutoff constant, never in MICRO_DAYS
        assert '"2026-12-08"' not in src
    else:
        assert forbidden not in src, f'forbidden sealed date {forbidden!r} in R27 micro worker'

try:
    import numpy as np
except ImportError:
    print('R27_NUMPY_SKIP')
    raise SystemExit(0)

tree = ast.parse(src)
ns = {'datetime': datetime, 'hashlib': hashlib, 'json': __import__('json'), 'math': math, 'np': np, 'time': time, 'urllib': __import__('urllib'), 'zlib': zlib, '_orjson': None, 'requests': type('R', (), {'Session': object})}
wanted_assigns = {'SEALED_HOLDOUT_FROM', 'MICRO_DAYS', 'PINNED_MICRO_5D_SPEC_SHA256', 'BIN_MS', 'BINS_PER_HOUR', 'MAX_BBO_STALE_BARS', 'SEQ_LEN', 'N_CHANNELS', 'HORIZONS', 'LARGE_TRADE_USD', 'SYMBOLS_36', 'SYM_IDX', 'BTC_IDX'}
wanted_fns = {
    '_parse_utc_ms', 'verify_days_before_sealed_holdout', 'verify_requested_micro_digest',
    '_iter_gcs_ndjson_gz', '_parse_one_hour', '_parse_one_hour_with_session', '_rolling_mean_2d',
    'causal_ffill_2d', 'compute_bbo_fresh_mask', 'causal_ffill_within_fresh',
    '_average_ranks', 'compute_ic_metrics', 'simulate_nonrigid_execution',
}
for node in tree.body:
    if isinstance(node, ast.Assign):
        if any(isinstance(t, ast.Name) and t.id in wanted_assigns for t in node.targets):
            exec(compile(ast.Module([node], []), '<r27>', 'exec'), ns)
    elif isinstance(node, ast.FunctionDef) and node.name in wanted_fns:
        exec(compile(ast.Module([node], []), '<r27>', 'exec'), ns)

# 1. Sealed holdout boundary check passes Dec 3-7 and rejects Dec 8+
ns['verify_days_before_sealed_holdout'](ns['MICRO_DAYS'])
try:
    ns['verify_days_before_sealed_holdout'](('2026-12-07', '2026-12-08'))
    raise AssertionError('expected Dec 8 rejection')
except ValueError as e:
    assert 'Holdout boundary violation' in str(e)

# 2. Causal forward fill & freshness mask invalidate missing/outage gaps and never leak pre-outage quotes across gaps
a = np.array([[np.nan, 10.0, np.nan, np.nan, 12.0]], dtype=np.float32)
f = ns['causal_ffill_2d'](a)
assert np.isnan(f[0, 0]) and f[0, 1] == 10.0 and f[0, 2] == 10.0 and f[0, 3] == 10.0 and f[0, 4] == 12.0

# Bounded staleness: gap > max_stale_bars=2 goes NaN; fresh-window ffill resets across outage (no resurrection when ticker resumes without bid1)
obs = np.array([[1, 0, 0, 0, 0, 1, 1]], dtype=np.uint8)
fresh = ns['compute_bbo_fresh_mask'](obs, max_stale_bars=2)
assert fresh[0].tolist() == [True, True, True, False, False, True, True], f'unexpected fresh mask: {fresh[0].tolist()}'
raw_px = np.array([[100.0, np.nan, np.nan, np.nan, np.nan, np.nan, 105.0]], dtype=np.float32)
ff_fresh = ns['causal_ffill_within_fresh'](raw_px, fresh)
assert ff_fresh[0, 0] == 100.0 and ff_fresh[0, 2] == 100.0
assert np.isnan(ff_fresh[0, 3]) and np.isnan(ff_fresh[0, 4])
assert np.isnan(ff_fresh[0, 5]), f'pre-outage price leaked into resumed bar 5: {ff_fresh[0]}'
assert ff_fresh[0, 6] == 105.0

# 2b. Causal _rolling_mean_2d matches exact causal window [t-w+1..t] including t=w-1 with zero lookahead
rm_in = np.array([[1.0, 2.0, 3.0, 10.0, 20.0]], dtype=np.float32)
rm_out = ns['_rolling_mean_2d'](rm_in, 3)
assert abs(rm_out[0, 2] - 2.0) < 1e-6 and abs(rm_out[0, 3] - 5.0) < 1e-6 and abs(rm_out[0, 4] - 11.0) < 1e-6

# 2c. _iter_gcs_ndjson_gz decodes multi-chunk gzip streams in O(N) AND atomic hour retry never double-counts dropped streams
gz_payload = gzip.compress(b'{"a":1}\\n{"a":2}\\n\\n{"a":3}')
class _FakeResp:
    def __init__(self, status, data, fail_after_chunks=None):
        self.status_code = status
        self._data = data
        self._fail_after = fail_after_chunks
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def raise_for_status(self):
        if self.status_code >= 400: raise RuntimeError('http err')
    def iter_content(self, chunk_size=1):
        for ci, i in enumerate(range(0, len(self._data), 7)):
            if self._fail_after is not None and ci == self._fail_after:
                raise ConnectionError('mid-stream drop')
            yield self._data[i:i + 7]
class _FakeSess:
    def __init__(self, status, data): self.status, self.data = status, data
    def get(self, *a, **kw): return _FakeResp(self.status, self.data)
lines = list(ns['_iter_gcs_ndjson_gz'](_FakeSess(200, gz_payload), 'b', 'o.ndjson.gz', 'tok'))
assert lines == [b'{"a":1}', b'{"a":2}', b'{"a":3}'], f'unexpected gz lines: {lines}'
assert list(ns['_iter_gcs_ndjson_gz'](_FakeSess(404, b''), 'b', 'missing.gz', 'tok')) == []

# Atomic retry test: mid-stream failure after yielding a complete trade line MUST NOT replay/double-count notional
t0_ms = ns['_parse_utc_ms']('2026-12-03T00:00:00Z')
trade_line = ('{"r":' + str(t0_ms + 1000) + ',"d":{"data":[{"s":"BTCUSDT","p":"100.0","v":"2.0","S":"Buy"}]}}\\n').encode()
gz_trade = gzip.compress(trade_line + trade_line)
attempt_no = {'n': 0}
class _FlakySess:
    def __init__(self):
        attempt_no['n'] += 1
        self.att = attempt_no['n']
    def get(self, url, *a, **kw):
        if 'bybit_trades_00' in url:
            if self.att == 1:
                # Yield first complete line (200 USD), then drop mid-stream!
                class _DropResp:
                    status_code = 200
                    def __enter__(self): return self
                    def __exit__(self, *a): return False
                    def raise_for_status(self): pass
                    def iter_content(self, chunk_size=1):
                        z = zlib.compressobj(6, zlib.DEFLATED, 16 + zlib.MAX_WBITS)
                        yield z.compress(trade_line) + z.flush(zlib.Z_SYNC_FLUSH)
                        raise ConnectionError('dropped after first line')
                return _DropResp()
            return _FakeResp(200, gz_trade)
        return _FakeResp(404, b'')
    def close(self): pass
orig_sleep = ns['time'].sleep
ns['time'] = type('T', (), {'sleep': staticmethod(lambda _: None)})
ns['requests'] = type('R', (), {'Session': _FlakySess})
try:
    hr = ns['_parse_one_hour'](('2026-12-03', 0, 'b', 'tok'))
finally:
    ns['time'] = time
assert attempt_no['n'] == 2
bb_buy_usd = hr[2 + 9]   # index of bb_buy_usd in return tuple
bb_tr_cnt = hr[2 + 13]   # index of bb_tr_cnt in return tuple
assert abs(float(bb_buy_usd[0, 0]) - 400.0) < 1e-4 and int(bb_tr_cnt[0, 0]) == 2, f'duplicate replay detected: buy={bb_buy_usd[0,0]} cnt={bb_tr_cnt[0,0]}'

# 2d. Tie-aware RankIC: constant arrays MUST yield 0.0 (never 1.0!), ties use exact midranks
const_arr = np.full((1, 200), 5.0, dtype=np.float32)
valid_200 = np.ones((1, 200), dtype=np.bool_)
m_const = ns['compute_ic_metrics'](const_arr, const_arr, valid_200)
assert m_const['ic'] == 0.0 and m_const['rank_ic'] == 0.0, f'constant arrays produced non-zero IC: {m_const}'
r_ties = ns['_average_ranks'](np.array([10.0, 10.0, 20.0, 10.0]))
assert np.allclose(r_ties, [1.0, 1.0, 3.0, 1.0]), f'unexpected tie midranks: {r_ties}'

# 3. Non-rigid passive_entry simulation requires strict trade-through fill and charges >=7.5bp taker fallback when passive exit misses
nsym, L = 1, 10
alpha = np.zeros((nsym, L), np.float32)
alpha[0, 1] = 25.0  # strong Long signal at bar 1
alpha[0, 3] = 0.0   # signal decays -> triggers dynamic exit at bar 3
vol = np.full((nsym, L), 15.0, np.float32)
bid1 = np.full((nsym, L), 100.0, np.float32)
ask1 = np.full((nsym, L), 100.02, np.float32)
spr = np.full((nsym, L), 2.0, np.float32)
tr_hi = np.full((nsym, L), 100.0, np.float32)  # does NOT trade through mid=100.01 on bar 4!
tr_lo = np.full((nsym, L), 100.0, np.float32)
tr_lo[0, 2] = 99.99  # strict trade-through of bid1=100.0 during bar 2 -> passive entry fills at 100.0!
valid = np.ones((nsym, L), np.bool_)
res = ns['simulate_nonrigid_execution'](alpha, vol, bid1, ask1, spr, tr_hi, tr_lo, valid, hurdle_bps=10.0, max_hold_bars=6, mode='passive_entry', fee_rt_bps=4.0)
assert res['n'] == 1 and res['n_long'] == 1
# Unfilled passive exit falls back to bid1[t+1]=100.0 paying >=7.5bp (net == -7.5bp, never fake -4.0bp!)
assert abs(res['mean_net_bps'] - (-7.5)) < 1e-6, f'expected -7.5bp taker fallback, got {res}'

# Without strict trade-through (tr_lo >= bid1), passive entry MUST NOT fill!
tr_lo[0, 2] = 100.0
res_nofill = ns['simulate_nonrigid_execution'](alpha, vol, bid1, ask1, spr, tr_hi, tr_lo, valid, hurdle_bps=10.0, max_hold_bars=6, mode='passive_entry', fee_rt_bps=4.0)
assert res_nofill['n'] == 0

# 4. Passive-entry slot reservation MUST happen at time t BEFORE inspecting t+1 fills (no lookahead fallthrough!)
alpha2 = np.zeros((2, 10), np.float32)
alpha2[0, 1] = 40.0  # sym 0 ranked #1 at bar 1
alpha2[1, 1] = 20.0  # sym 1 ranked #2 at bar 1
vol2 = np.full((2, 10), 15.0, np.float32)
bid2 = np.full((2, 10), 100.0, np.float32)
ask2 = np.full((2, 10), 100.02, np.float32)
spr2 = np.full((2, 10), 2.0, np.float32)
tr_hi2 = np.full((2, 10), 100.0, np.float32)
tr_lo2 = np.full((2, 10), 100.0, np.float32)
tr_lo2[1, 2] = 99.90  # ONLY sym 1 trades through at t+1; sym 0 does NOT fill!
valid2 = np.ones((2, 10), np.bool_)
res_slot = ns['simulate_nonrigid_execution'](alpha2, vol2, bid2, ask2, spr2, tr_hi2, tr_lo2, valid2, hurdle_bps=10.0, max_hold_bars=6, mode='passive_entry', fee_rt_bps=7.5, max_concurrent=1)
assert res_slot['n'] == 0, f'unfilled #1 passive order must still consume slot at time t (no t+1 lookahead fallthrough): {res_slot}'

# 5. Positions still open at end of slice MUST be explicitly settled at final valid quote with fees
alpha3 = np.full((1, 8), 30.0, np.float32)  # stays strong until end -> never hits decay_exit or max_hold_bars=50!
bid3 = np.full((1, 8), 100.0, np.float32)
ask3 = np.full((1, 8), 100.0, np.float32)
bid3[0, 7] = 101.0  # +100bp terminal move at final bar 7
ask3[0, 7] = 101.0
res_eod = ns['simulate_nonrigid_execution'](alpha3, vol[:, :8], bid3, ask3, spr[:, :8], bid3, bid3, valid[:, :8], hurdle_bps=10.0, max_hold_bars=50, mode='taker', fee_rt_bps=11.0, max_concurrent=1)
assert res_eod['n'] == 1 and abs(res_eod['mean_gross_bps'] - 100.0) < 1e-4 and abs(res_eod['mean_net_bps'] - 89.0) < 1e-4, f'unsettled terminal position: {res_eod}'

# 6. Overlapping positions freeze notional at entry AND aggregate simultaneous settlements before updating drawdown (0.000% ret AND 0.000% DD!)
alpha4 = np.zeros((2, 8), np.float32)
alpha4[:, 1] = 30.0   # both enter full size (size_w=1.0) at bar 1
alpha4[:, 3] = 0.0    # both exit simultaneously at bar 3
vol4 = np.full((2, 8), 10.0, np.float32)
bid4 = np.full((2, 8), 100.0, np.float32)
ask4 = np.full((2, 8), 100.0, np.float32)
spr4 = np.zeros((2, 8), np.float32)
bid4[0, 3] = 110.0; ask4[0, 3] = 110.0  # sym 0: +10%
bid4[1, 3] = 90.0; ask4[1, 3] = 90.0    # sym 1: -10%
res_fz = ns['simulate_nonrigid_execution'](alpha4, vol4, bid4, ask4, spr4, bid4, bid4, np.ones((2, 8), np.bool_), hurdle_bps=10.0, max_hold_bars=10, mode='taker', fee_rt_bps=0.0, max_concurrent=2)
assert res_fz['n'] == 2 and abs(res_fz['ret_pct']) < 1e-6 and abs(res_fz['max_dd_pct']) < 1e-6, f'simultaneous settlement ret/dd distortion: {res_fz}'

# 7. Passive-exit proceeds at close_t=t+1 MUST stay deferred until t+1 (never inflate slot_usd for another symbol entering at t!)
alpha5 = np.zeros((2, 10), np.float32)
alpha5[0, 1] = 30.0   # sym 0 submits passive Long at bar 1, fills at bar 2 @ 100.0 (slot_usd = 500)
alpha5[0, 3] = 0.0    # sym 0 triggers passive exit at bar 3 -> settles at close_t = bar 4 @ mid=200 (+100% -> +500 USD at bar 4!)
alpha5[1, 3:6] = 30.0 # sym 1 submits passive Long at bar 3 (same bar 3!) and holds until bar 6 -> MUST size from bar-3 equity=1000 (slot_usd=500, NOT 750!)
alpha5[1, 6] = 0.0    # sym 1 triggers passive exit at bar 6 -> settles at bar 7 @ mid=110 (+10% -> +50 USD if slot_usd=500, vs +75 if leaked!)
vol5 = np.full((2, 10), 10.0, np.float32)
bid5 = np.full((2, 10), 100.0, np.float32)
ask5 = np.full((2, 10), 100.0, np.float32)
bid5[0, 3] = 200.0; ask5[0, 3] = 200.0
bid5[1, 6] = 110.0; ask5[1, 6] = 110.0
tr_lo5 = np.full((2, 10), 100.0, np.float32)
tr_hi5 = np.full((2, 10), 100.0, np.float32)
tr_lo5[0, 2] = 99.0   # sym 0 fills at bar 2 @ 100
tr_hi5[0, 4] = 201.0  # sym 0 passive exit fills at bar 4 @ 200
tr_lo5[1, 4] = 99.0   # sym 1 fills at bar 4 @ 100
tr_hi5[1, 7] = 111.0  # sym 1 passive exit fills at bar 7 @ 110
res_def = ns['simulate_nonrigid_execution'](alpha5, vol5, bid5, ask5, np.zeros((2, 10), np.float32), tr_hi5, tr_lo5, np.ones((2, 10), np.bool_), hurdle_bps=10.0, max_hold_bars=10, mode='passive_entry', fee_rt_bps=0.0, max_concurrent=2)
# Exact total profit = 500*(+100%) + 500*(+10%) = +550 USD => +55.000% (leaking bar-4 proceeds into bar-3 sizing would give +57.500%!)
assert res_def['n'] == 2 and abs(res_def['ret_pct'] - 55.0) < 1e-3, f'passive exit proceeds leaked into earlier bar sizing: {res_def}'
print('R27_GUARDS_OK')
`);
  assert.ok(out === 'R27_GUARDS_OK' || out === 'R27_NUMPY_SKIP', `unexpected R27 output: ${out}`);
});

test('pipeline_worker_r28_xs_dl_foundry enforces purged walk-forward, causality, dollar-neutrality, exact funding sign, and terminal fees', () => {
  const out = runPy(`
import ast, datetime, hashlib, math, pathlib

src = pathlib.Path('research-pipeline/pipeline_worker_r28_xs_dl_foundry.py').read_text()
for forbidden in ('rsi-r23-sealed-1208-1215', '2026-12-09', '2026-12-10', '2026-12-15'):
    assert forbidden not in src, f'forbidden sealed reference {forbidden!r} in R28 worker'

try:
    import numpy as np
except ImportError:
    print('R28_NUMPY_SKIP')
    raise SystemExit(0)

tree = ast.parse(src)
ns = {'datetime': datetime, 'hashlib': hashlib, 'math': math, 'np': np}
wanted_assigns = {'PINNED_XS_183D_SHA256', 'DATA_T0_UTC', 'DATA_T1_UTC', 'SEALED_HOLDOUT_FROM', 'NHOUR', 'SEQ_LEN', 'N_RAW_FEATS', 'HORIZONS', 'PURGE_HOURS', 'SYMBOLS_36', 'BTC_IDX', 'WF_FOLDS'}
wanted_fns = {
    '_parse_utc_ms', 'verify_window_before_sealed_holdout', 'verify_requested_xs_digest', 'verify_purged_folds',
    '_rolling_sum_2d', '_rolling_mean_2d', '_rolling_std_2d', '_rolling_max_2d', '_rolling_min_2d', '_log_ret',
    'cross_sectional_robust_z', 'build_causal_xs_features_and_targets', '_average_ranks', 'compute_xs_ic_metrics',
    'build_dollar_neutral_target_weights', 'simulate_xs_portfolio',
}
for node in tree.body:
    if isinstance(node, ast.Assign):
        if any(isinstance(t, ast.Name) and t.id in wanted_assigns for t in node.targets):
            exec(compile(ast.Module([node], []), '<r28>', 'exec'), ns)
    elif isinstance(node, ast.FunctionDef) and node.name in wanted_fns:
        exec(compile(ast.Module([node], []), '<r28>', 'exec'), ns)

# 1. Sealed holdout, worker snapshot digest, and purged walk-forward guards fail closed
assert ns['verify_requested_xs_digest'](ns['PINNED_XS_183D_SHA256']) == ns['PINNED_XS_183D_SHA256']
for bad_d in ('', '0' * 64, 'a' * 64):
    try:
        ns['verify_requested_xs_digest'](bad_d)
        raise AssertionError(f'expected worker snapshot digest rejection for {bad_d!r}')
    except ValueError as e:
        assert 'does not match pinned 183d' in str(e)
ns['verify_window_before_sealed_holdout'](ns['DATA_T1_UTC'], ns['SEALED_HOLDOUT_FROM'])
ns['verify_purged_folds'](ns['WF_FOLDS'], max(ns['HORIZONS']))
try:
    ns['verify_window_before_sealed_holdout']('2026-12-09T00:00:00Z', ns['SEALED_HOLDOUT_FROM'])
    raise AssertionError('expected sealed holdout violation')
except ValueError as e:
    assert 'Holdout boundary violation' in str(e)
try:
    ns['verify_purged_folds']((dict(ns['WF_FOLDS'][0], va_lo=1710),), 24)
    raise AssertionError('expected purge gap violation')
except ValueError as e:
    assert 'purge gap' in str(e)

# 2. Dollar-neutral target weights satisfy sum(w)==0, |w_i|<=max_weight, sum(|w|)<=1 even under extreme skew
w_skew = ns['build_dollar_neutral_target_weights'](np.array([100.0] + [-1.0] * 35), np.full(36, 40.0), max_weight=0.12)
assert abs(float(np.sum(w_skew))) < 1e-9, f'not dollar neutral: sum={np.sum(w_skew)}'
assert float(np.max(np.abs(w_skew))) <= 0.12 + 1e-9, f'weight cap violated: max={np.max(np.abs(w_skew))}'
assert float(np.sum(np.abs(w_skew))) <= 1.0 + 1e-9

# 3. Strict causality: mutating future bars (> t_check) MUST NOT change features at t_check
rng = np.random.default_rng(99)
nsym, nb = 12, 220
base_c = np.cumprod(1.0 + rng.normal(0.0, 0.01, (nsym, nb)), axis=1) * 100.0
panel1 = {
    'close': base_c.copy(),
    'high': base_c * 1.01,
    'low': base_c * 0.99,
    'turnover': rng.uniform(1e5, 1e7, (nsym, nb)),
    'open_interest': rng.uniform(1e6, 1e8, (nsym, nb)),
    'funding_bar': rng.normal(0.0001, 0.0002, (nsym, nb)),
    'funding_last': rng.normal(0.0001, 0.0002, (nsym, nb)),
    'premium': rng.normal(0.0, 0.0005, (nsym, nb)),
}
panel2 = {k: v.copy() for k, v in panel1.items()}
t_check = 180
panel2['close'][:, t_check + 1:] *= 3.0
panel2['open_interest'][:, t_check + 1:] *= 5.0
panel2['funding_bar'][:, t_check + 1:] += 0.01
f1 = ns['build_causal_xs_features_and_targets'](panel1)
f2 = ns['build_causal_xs_features_and_targets'](panel2)
assert np.allclose(f1['tab_52'][:, t_check, :], f2['tab_52'][:, t_check, :], atol=1e-6), 'future mutation leaked into causal features!'

# 4. Exact funding sign (Long pays positive funding; Short receives positive funding) + terminal liquidation fee
alpha = np.array([[10.0] * 4, [-10.0] * 4], dtype=np.float32)  # sym 0 Long (+0.5), sym 1 Short (-0.5)
rv = np.full((2, 4), 20.0, dtype=np.float32)
close_flat = np.full((2, 4), 100.0, dtype=np.float64)
# Positive funding 0.01 (100bp) on sym 1 ONLY at bar 1 -> Short sym 1 (-0.5) RECEIVES +50bp (+0.50%)!
fb_test = np.zeros((2, 4), dtype=np.float64)
fb_test[1, 1] = 0.01
sim0 = ns['simulate_xs_portfolio'](alpha, rv, close_flat, fb_test, rebal_hours=4, smooth=1.0, fee_rt_bps=0.0, deadband=0.0, max_weight=0.5)
assert abs(sim0['funding_pnl_pct'] - 0.50) < 1e-4 and abs(sim0['ret_pct'] - 0.50) < 1e-4, f'unexpected funding sign/pnl: {sim0}'
# With fee_rt_bps=10.0 (5bp one-way), open turn=1.0 + terminal close turn=1.0 => exact 10bp (0.100%) fee drag!
sim10 = ns['simulate_xs_portfolio'](alpha, rv, close_flat, fb_test, rebal_hours=4, smooth=1.0, fee_rt_bps=10.0, deadband=0.0, max_weight=0.5)
assert abs(sim10['fee_drag_pct'] - 0.10) < 1e-3 and abs(sim10['ret_pct'] - 0.40) < 1e-2, f'unexpected round-trip fee accounting: {sim10}'

# 4b. Held quantities MUST drift naturally between scheduled rebalances AND PnL contributions reconcile to starting capital (0.000% ret AND 0.000% price_pnl_pct!)
close_drift = np.array([[100.0, 200.0, 100.0], [100.0, 100.0, 100.0]], dtype=np.float64)
sim_drift = ns['simulate_xs_portfolio'](alpha[:, :3], rv[:, :3], close_drift, np.zeros((2, 3), dtype=np.float64), rebal_hours=4, smooth=1.0, fee_rt_bps=0.0, deadband=0.0, max_weight=0.5)
assert abs(sim_drift['ret_pct']) < 1e-6 and abs(sim_drift['price_pnl_pct']) < 1e-6, f'implicit rebalancing or PnL normalization drift: {sim_drift}'

# 4c. Every scheduled rebalance enforces gross <= 1.0 & |w| <= max_weight even when long/short rally equally (net_imb == 0)
close_common_up = np.array([[100.0, 400.0, 400.0, 400.0], [100.0, 400.0, 400.0, 400.0]], dtype=np.float64)
sim_cap = ns['simulate_xs_portfolio'](alpha, rv, close_common_up, np.zeros((2, 4), dtype=np.float64), rebal_hours=1, smooth=0.4, fee_rt_bps=0.0, deadband=0.0, max_weight=0.5)
# Bar 0 enters 0.4 gross -> 4x rally drifts gross to 1.6 (net_imb==0); rebalances at t=1,2 MUST clamp gross back to 1.0 -> exact avg (1.6+1.0+1.0)/3 = 1.200 (uncapped would be 1.392!)
assert abs(sim_cap['avg_gross_leverage'] - 1.2) < 1e-3, f'scheduled rebalance failed to re-enforce gross<=1.0 cap: {sim_cap}'

# 5. Tie-aware CS RankIC returns 0.0 on constant predictions
m_const = ns['compute_xs_ic_metrics'](np.ones((12, 20), np.float32), rng.normal(0, 10, (12, 20)).astype(np.float32), step=4)
assert m_const['mean_ic'] == 0.0 and m_const['mean_rank_ic'] == 0.0
print('R28_GUARDS_OK')
`);
  assert.ok(out === 'R28_GUARDS_OK' || out === 'R28_NUMPY_SKIP', `unexpected R28 output: ${out}`);
});

test('pipeline_worker_r29_micro_mm_foundry enforces pinned digest, post-only trade-through, toxic pull, causal gross reservation, and rebate accounting', () => {
  const out = runPy(`
import ast, math, pathlib

src = pathlib.Path('research-pipeline/pipeline_worker_r29_micro_mm_foundry.py').read_text()
for forbidden in ('"2026-12-08"', '2026-12-09', '2026-12-10', '2026-12-13', '2026-12-14', '2026-12-15'):
    assert forbidden not in src, f'forbidden sealed date {forbidden!r} in R29 micro MM worker'

try:
    import numpy as np
except ImportError:
    print('R29_NUMPY_SKIP')
    raise SystemExit(0)

r27_tree = ast.parse(pathlib.Path('research-pipeline/pipeline_worker_r27_micro_dl_foundry.py').read_text())
ns = {'math': math, 'np': np}
for node in r27_tree.body:
    if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id in ('BIN_MS', 'BINS_PER_HOUR', 'SYMBOLS_36') for t in node.targets):
        exec(compile(ast.Module([node], []), '<r27>', 'exec'), ns)

tree = ast.parse(src)
wanted_assigns = {'PINNED_MICRO_PANEL_OBJECT', 'PINNED_MICRO_PANEL_SHA256'}
wanted_fns = {'verify_requested_r29_digest', 'simulate_passive_mm', 'select_mm_params_on_val'}
for node in tree.body:
    if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id in wanted_assigns for t in node.targets):
        exec(compile(ast.Module([node], []), '<r29>', 'exec'), ns)
    elif isinstance(node, ast.FunctionDef) and node.name in wanted_fns:
        exec(compile(ast.Module([node], []), '<r29>', 'exec'), ns)

# 1. Worker pinned digest guard fails closed on empty/wrong digest
assert ns['verify_requested_r29_digest'](ns['PINNED_MICRO_PANEL_SHA256']) == ns['PINNED_MICRO_PANEL_SHA256']
for bad_d in ('', '0' * 64, 'a' * 64):
    try:
        ns['verify_requested_r29_digest'](bad_d)
        raise AssertionError(f'expected digest rejection for {bad_d!r}')
    except ValueError as e:
        assert 'does not match pinned 5d micro panel' in str(e)

# 2. Strict post-only clamp + strict trade-through fill + toxic-side pull + exact 30s/2m markout & rebate/fee accounting
L = 32
bid1 = np.full((1, L), 99.99, np.float64)
ask1 = np.full((1, L), 100.01, np.float64)
spr = np.full((1, L), 2.0, np.float64)
vol = np.full((1, L), 5.0, np.float64)
valid = np.ones((1, L), np.bool_)
# Bullish alpha=+6bp (> pull_thr=4bp) at bar 1: ask MUST be pulled even when tr_hi spikes to 105 at bar 2; bid joins bid1=99.99 (post-only, NEVER crosses ask1)
alpha = np.zeros((1, L), np.float64)
alpha[0, 1] = 6.0
tr_lo = np.full((1, L), 99.99, np.float64)  # touch-only at bar 2 -> MUST NOT fill
tr_hi = np.full((1, L), 100.0, np.float64)
tr_hi[0, 2] = 105.0  # huge trade above ask1 at bar 2 -> ask was pulled at bar 1, MUST NOT fill!
sim_touch = ns['simulate_passive_mm'](
    alpha, vol, bid1, ask1, spr, tr_hi, tr_lo, valid,
    maker_fee_one_way_bps=0.0, base_half_spr_bps=2.0, k_alpha=1.0, pull_thr_bps=4.0,
)
assert sim_touch['n_fills'] == 0, f'touch-only or pulled toxic ask filled unexpectedly: {sim_touch}'

# Now allow strict trade-through below bid1=99.99 at bar 2 ONLY; mid rises +100bp at bar 8 (+30s) and +200bp at bar 26 (+2m)
tr_lo[0, 2] = 99.98
tr_hi[0, 2] = 100.0  # no ask fills
alpha[0, 2:] = -10.0  # pull bids after bar 1; ask still posted at bars >=2, keep tr_hi <= ask1
bid1[0, 8] = 100.9899; ask1[0, 8] = 100.9899   # mid = 99.99 * 1.01 (+100bp over fill qpx=99.99)
bid1[0, 26] = 101.9898; ask1[0, 26] = 101.9898 # mid = 99.99 * 1.02 (+200bp over fill qpx=99.99)
# Keep final bar flat at bid1=99.99 so gross trading PnL == 0.000 exactly!
sim_reb = ns['simulate_passive_mm'](
    alpha, vol, bid1, ask1, spr, tr_hi, tr_lo, valid,
    maker_fee_one_way_bps=-0.5, base_half_spr_bps=2.0, k_alpha=1.0, pull_thr_bps=4.0,
    clip_usd=25.0, taker_exit_fee_one_way_bps=5.5,
)
sim_0 = ns['simulate_passive_mm'](
    alpha, vol, bid1, ask1, spr, tr_hi, tr_lo, valid,
    maker_fee_one_way_bps=0.0, base_half_spr_bps=2.0, k_alpha=1.0, pull_thr_bps=4.0,
    clip_usd=25.0, taker_exit_fee_one_way_bps=5.5,
)
sim_vip0 = ns['simulate_passive_mm'](
    alpha, vol, bid1, ask1, spr, tr_hi, tr_lo, valid,
    maker_fee_one_way_bps=2.0, base_half_spr_bps=2.0, k_alpha=1.0, pull_thr_bps=4.0,
    clip_usd=25.0, taker_exit_fee_one_way_bps=5.5,
)
assert sim_0['n_buy_fills'] == 1 and sim_0['n_sell_fills'] == 0
assert abs(sim_0['markout_30s_bps'] - 100.0) < 0.05 and abs(sim_0['markout_2m_bps'] - 200.0) < 0.05, f'bad markout: {sim_0}'
# Gross PnL must be invariant across fee tiers (0.000); terminal liquidation charges exact 5.5bp ($0.01375 -> $0.014)
assert abs(sim_reb['gross_pnl_usd']) < 1e-3 and abs(sim_0['gross_pnl_usd']) < 1e-3 and abs(sim_vip0['gross_pnl_usd']) < 1e-3
assert sim_reb['net_pnl_usd'] > sim_0['net_pnl_usd'] > sim_vip0['net_pnl_usd'], f'fee tier ordering broken: {sim_reb} {sim_0} {sim_vip0}'
assert abs(sim_0['fee_usd'] - 0.014) <= 0.001, f'expected 5.5bp terminal exit fee on $25 ($0.01375), got {sim_0}'

# 3. Quoted-quantity exposure caps + causal gross reservation at time t (no t+1 fallthrough) + reducing orders at/above cap
alpha_g = np.zeros((2, 6), np.float64)
alpha_g[0, 1] = 3.0  # sym 0 ranked #1 at bar 1
alpha_g[1, 1] = 1.0  # sym 1 ranked #2 at bar 1
bid_g = np.full((2, 6), 100.0, np.float64)
ask_g = np.full((2, 6), 100.02, np.float64)
spr_g = np.full((2, 6), 2.0, np.float64)
vol_g = np.full((2, 6), 5.0, np.float64)
tr_lo_g = np.full((2, 6), 100.0, np.float64)
tr_hi_g = np.full((2, 6), 100.0, np.float64)
tr_lo_g[0, 2] = 99.0
# 3a. Bid below mid (bid_q=100.0 < m_t=100.01) settles at clip_usd*m_t/bid_q = $25.0025 > $25.0 -> MUST be blocked when caps are $25.0!
sim_qcap = ns['simulate_passive_mm'](
    alpha_g[:1], vol_g[:1], bid_g[:1], ask_g[:1], spr_g[:1], tr_hi_g[:1], tr_lo_g[:1], np.ones((1, 6), np.bool_),
    maker_fee_one_way_bps=0.0, base_half_spr_bps=2.0, k_alpha=1.0, pull_thr_bps=4.0,
    clip_usd=25.0, max_inv_usd=25.0, max_gross_usd=25.0,
)
assert sim_qcap['n_buy_fills'] == 0, f'bid exceeding $25 settled exposure was not blocked by quoted-quantity cap: {sim_qcap}'

# 3b. With max_gross_usd=26.0 (room for 1 symbol only), unfilled #1 symbol MUST still consume gross budget at time t (no t+1 fallthrough to #2)
tr_lo_g[0, 2] = 100.0
tr_lo_g[1, 2] = 99.0  # ONLY sym 1 trades through at bar 2; sym 0 does NOT fill!
sim_nolook = ns['simulate_passive_mm'](
    alpha_g, vol_g, bid_g, ask_g, spr_g, tr_hi_g, tr_lo_g, np.ones((2, 6), np.bool_),
    maker_fee_one_way_bps=0.0, base_half_spr_bps=2.0, k_alpha=1.0, pull_thr_bps=4.0,
    clip_usd=25.0, max_inv_usd=100.0, max_gross_usd=26.0,
)
assert sim_nolook['n_fills'] == 0, f'unfilled #1 symbol leaked gross budget to #2 symbol at t+1: {sim_nolook}'

# 3c. When sym 0 fills at bar 2 (hitting gross cap) AND spikes above max_inv_usd at bar 2, its inventory-REDUCING ask MUST still fill at bar 3!
tr_lo_g[0, 2] = 99.0   # sym 0 fills buy ($25) at bar 2 -> cur_gross ~ $25
bid_g[0, 2:] = 150.0; ask_g[0, 2:] = 150.03  # price jump pushes notional to $37.50 > max_inv_usd=30 & max_gross_usd=26
tr_hi_g[0, 3] = 155.0  # reducing ask submitted at bar 2 MUST still fill at bar 3!
sim_red = ns['simulate_passive_mm'](
    alpha_g, vol_g, bid_g, ask_g, spr_g, tr_hi_g, tr_lo_g, np.ones((2, 6), np.bool_),
    maker_fee_one_way_bps=0.0, base_half_spr_bps=2.0, k_alpha=1.0, pull_thr_bps=4.0,
    clip_usd=25.0, max_inv_usd=30.0, max_gross_usd=26.0,
)
assert sim_red['n_buy_fills'] == 1 and sim_red['n_sell_fills'] == 1, f'reducing order blocked at/above caps: {sim_red}'

# 3d. Terminal liquidation MUST NEVER use a pre-fill quote when slice ends in invalid/stale BBO after a fill
val_out = np.array([[True, True, True, True, False, False]], dtype=np.bool_)
bid_out = np.full((1, 6), 100.0, np.float64)
ask_out = np.full((1, 6), 100.02, np.float64)
spr_out = np.full((1, 6), 2.0, np.float64)
vol_out = np.full((1, 6), 5.0, np.float64)
al_out = np.zeros((1, 6), np.float64)
al_out[0, 3] = 6.0  # quote bid at last valid BBO bar 3
tr_lo_out = np.full((1, 6), 100.0, np.float64)
tr_hi_out = np.full((1, 6), 100.0, np.float64)
tr_lo_out[0, 4] = 99.0  # fills in bar 4 where valid_bbo is False (bars 4..5 have no valid exit quote!)
sim_out = ns['simulate_passive_mm'](
    al_out, vol_out, bid_out, ask_out, spr_out, tr_hi_out, tr_lo_out, val_out,
    maker_fee_one_way_bps=0.0, base_half_spr_bps=2.0, k_alpha=1.0, pull_thr_bps=4.0,
    clip_usd=25.0, taker_exit_fee_one_way_bps=5.5,
)
assert sim_out['n_buy_fills'] == 1 and sim_out['n_unliquidated_symbols'] == 1, f'expected unliquidated post-fill outage position: {sim_out}'
assert abs(sim_out['fee_usd']) < 1e-6 and abs(sim_out['volume_usd'] - 25.0) < 1e-6, f'pre-fill retrospective liquidation charged exit fee/vol: {sim_out}'

# 4. Flat 36-symbol blind MM (arm0, alpha==0) MUST NOT double-count 2-sided clips and starve symbol 35!
alpha_36 = np.zeros((36, 5), np.float64)
bid_36 = np.full((36, 5), 100.0, np.float64)
ask_36 = np.full((36, 5), 100.02, np.float64)
spr_36 = np.full((36, 5), 2.0, np.float64)
vol_36 = np.full((36, 5), 5.0, np.float64)
tr_lo_36 = np.full((36, 5), 100.0, np.float64)
tr_hi_36 = np.full((36, 5), 100.0, np.float64)
tr_lo_36[35, 1] = 99.0  # ONLY symbol index 35 trades through at bar 1!
sim_36 = ns['simulate_passive_mm'](
    alpha_36, vol_36, bid_36, ask_36, spr_36, tr_hi_36, tr_lo_36, np.ones((36, 5), np.bool_),
    maker_fee_one_way_bps=0.0, base_half_spr_bps=2.0, k_alpha=0.0, pull_thr_bps=999.0,
    clip_usd=25.0, max_inv_usd=100.0, max_gross_usd=1000.0,
)
assert sim_36['n_buy_fills'] == 1 and sim_36['top_symbol'] == 'WIFUSDT(1/1)', f'symbol 35 starved under 36-sym flat budget: {sim_36}'

# 5. Simultaneous offsetting MTM moves update equity/DD once per bar (0.000% ret and 0.000% max DD) + non-finite inputs fail safe
alpha_o = np.zeros((2, 6), np.float64)
bid_o = np.full((2, 6), 100.0, np.float64)
ask_o = np.full((2, 6), 100.0, np.float64)
spr_o = np.zeros((2, 6), np.float64)
spr_o[0, 0] = float('nan')  # NaN spread on bar 0 must be skipped cleanly without poisoning bar 1
vol_o = np.full((2, 6), 5.0, np.float64)
tr_lo_o = np.full((2, 6), 100.0, np.float64)
tr_hi_o = np.full((2, 6), 100.0, np.float64)
tr_lo_o[0, 2] = 99.0   # sym 0 buys $25 at bar 2 (qpx=100.0 with base_half_spr=0)
tr_hi_o[1, 2] = 101.0  # sym 1 sells $25 at bar 2 (qpx=100.0)
bid_o[0, 3:] = 110.0; ask_o[0, 3:] = 110.0  # sym 0 +10% (+$2.50)
bid_o[1, 3:] = 110.0; ask_o[1, 3:] = 110.0  # sym 1 short +10% (-$2.50) -> exact offsetting MTM!
tr_lo_o[:, 3:] = float('nan'); tr_hi_o[:, 3:] = float('nan')  # no further trades after bar 2 fills
sim_off = ns['simulate_passive_mm'](
    alpha_o, vol_o, bid_o, ask_o, spr_o, tr_hi_o, tr_lo_o, np.ones((2, 6), np.bool_),
    maker_fee_one_way_bps=0.0, base_half_spr_bps=0.0, k_alpha=0.0, gamma_inv_bps=0.0, pull_thr_bps=999.0,
    clip_usd=25.0, taker_exit_fee_one_way_bps=0.0,
)
assert sim_off['n_fills'] == 2 and abs(sim_off['ret_pct']) <= 0.001 and abs(sim_off['max_dd_pct']) < 1e-6, f'simultaneous MTM distortion: {sim_off}'
print('R29_GUARDS_OK')
`);
  assert.ok(out === 'R29_GUARDS_OK' || out === 'R29_NUMPY_SKIP', `unexpected R29 output: ${out}`);
});

test('l2_shadow_runner updates rolling threshold buffer on rejected candidates and matches training sequence features when numpy is available', () => {
  const out = runPy(`
import ast, json, pathlib, tempfile
from collections import deque

try:
    import numpy as np
except ImportError:
    print('NUMPY_UNAVAILABLE_SKIP')
    raise SystemExit(0)

# 1. Verify ShadowBook rolling threshold updates on rejected candidate touches too
runner_src = pathlib.Path('research-pipeline/paper_engine/l2_shadow_runner.py').read_text()
tree = ast.parse(runner_src)
ns = {
    'np': np, 'math': __import__('math'), 'json': __import__('json'),
    'datetime': __import__('datetime'), 'deque': deque, 'Path': pathlib.Path,
}
wanted_assigns = {'FEE_MAKER_BPS', 'FEE_TAKER_BPS', 'LATENCY_MS', 'TTL_MS', 'WARMUP_BARS', 'RING_LEN', 'DEPTH_BPS', 'CATASTROPHIC_SL_BPS', 'MAX_CONCURRENT', 'CB_COOLDOWN_MS', 'SEQ_LEN', 'ORDERBOOK_DEPTH', 'TAKER_RING_SECS', 'LARGE_TRADE_USD', 'OI_DELTA_WINDOW_MS', 'OI_DELTA_TOLERANCE_MS', 'OI_SAMPLE_INTERVAL_MS'}
wanted_defs = {'utc_now_iso', 'compute_features_and_seq_from_ohlcv', 'TakerFlowRing', 'ShadowBook', 'MondayL2ShadowEngine'}
for node in tree.body:
    if isinstance(node, ast.Assign):
        if any(isinstance(t, ast.Name) and t.id in wanted_assigns for t in node.targets):
            exec(compile(ast.Module([node], []), '<runner>', 'exec'), ns)
    elif isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in wanted_defs:
        exec(compile(ast.Module([node], []), '<runner>', 'exec'), ns)

ShadowBook = ns['ShadowBook']
with tempfile.TemporaryDirectory() as td:
    book = ShadowBook('arm_test', ['BTCUSDT', 'ETHUSDT'], True, deque([0.80] * 25, maxlen=25), 25, 0.50, pathlib.Path(td))
    assert abs(book.current_threshold() - 0.80) < 1e-9
    bid1 = np.array([100.0, 100.0])
    ask1 = np.array([100.0, 100.0])
    l2_fn = lambda s, px: (1.0, 100.0, True, 95.0)
    # Emit 13 low-scoring rejected candidate touches (buffer maxlen=25):
    # First 13 touches are rejected (n_armed == 0) yet lower the median from 0.80 -> 0.20 so the book unfreezes!
    t_ms = 1_700_000_000_000
    for i in range(13):
        res = book.requote(t_ms, np.array([0.20, 0.20]), False, bid1, ask1, l2_fn)
        assert res['n_armed'] == 0, f'iter {i}: expected rejected while thr={res["thr"]}'
        assert res['n_candidates'] == 2
        book.on_trade(0, t_ms + 500, 97.5, 5.0, 'Sell', 97.5)
        t_ms += 60_000
    assert book.total_trades == 0
    assert book.rejected_candidate_touches == 13
    assert book.current_threshold() <= 0.25, f'expected rolling threshold to drop after rejected touches, got {book.current_threshold()}'
    # Next minute's requote MUST unfreeze and arm once the rolling median adapts down to 0.20!
    res_unfrozen = book.requote(t_ms, np.array([0.20, 0.20]), False, bid1, ask1, l2_fn)
    assert res_unfrozen['n_armed'] == 2, f'expected book to unfreeze after rolling median adapted, got {res_unfrozen}'

# 1b. Entry-triggering trade below catastrophic stop must close immediately as CATASTROPHIC_SL (never rebound to TP),
# and existing-position gap below stop must price conservatively using triggering print (min(px, bid1, sl_px))
with tempfile.TemporaryDirectory() as td:
    book_sl = ShadowBook('arm_sl', ['BTCUSDT'], False, None, 25, 0.50, pathlib.Path(td))
    t_ms = 1_700_000_000_000
    book_sl.requote(t_ms, np.array([1.0]), False, np.array([100.0]), np.array([100.0]), lambda s, px: (1.0, 100.0, True, 95.0))
    # bid_px = 98.0, sl_px = 90.16; entry-triggering print at 85.0 crosses sl_px immediately!
    book_sl.on_trade(0, t_ms + 500, 85.0, 2.0, 'Sell', 85.0)
    # Subsequent rebound print at 101.0 must NOT turn this stopped-out entry into a +200bp TP
    book_sl.on_trade(0, t_ms + 1000, 101.0, 2.0, 'Buy', 101.0)
    assert len(book_sl.open_positions) == 0
    assert book_sl.sl_hits == 1
    assert book_sl.tp_hits == 0
    assert book_sl.realized_bps_sum < -800.0

    # Existing position gap below stop with stale higher bid1=98.0 must exit at 85.0 (~-1334bp), NOT 90.16 (-807.5bp)
    t_ms2 = t_ms + 120_000
    book_sl.requote(t_ms2, np.array([1.0]), False, np.array([100.0]), np.array([100.0]), lambda s, px: (1.0, 100.0, True, 95.0))
    book_sl.on_trade(0, t_ms2 + 500, 97.5, 2.0, 'Sell', 98.0)  # opens at 98.0
    assert len(book_sl.open_positions) == 1
    prev_sum = book_sl.realized_bps_sum
    book_sl.on_trade(0, t_ms2 + 1000, 85.0, 2.0, 'Sell', 98.0)  # gap trade at 85 with stale bid1=98
    assert len(book_sl.open_positions) == 0
    assert book_sl.sl_hits == 2
    assert (book_sl.realized_bps_sum - prev_sum) < -1300.0

    # Expired position must close as TTL_60M_TAKER on trade arrival, never TP_PASSIVE after deadline
    t_ms3 = t_ms2 + 120_000
    book_sl.requote(t_ms3, np.array([1.0]), False, np.array([100.0]), np.array([100.0]), lambda s, px: (1.0, 100.0, True, 95.0))
    book_sl.on_trade(0, t_ms3 + 500, 97.5, 2.0, 'Sell', 97.5)
    assert len(book_sl.open_positions) == 1
    # Trade arrives AFTER 60m TTL + 250ms latency at px=101 (above TP) with bid1=96: must expire as TTL, NOT TP!
    book_sl.on_trade(0, t_ms3 + 500 + ns['TTL_MS'] + 500, 101.0, 2.0, 'Buy', 96.0)
    assert len(book_sl.open_positions) == 0
    assert book_sl.tp_hits == 0

# 1c. Restarting ShadowBook recovers open positions from snapshot and l2_fills.jsonl reconciliation
with tempfile.TemporaryDirectory() as td:
    td_path = pathlib.Path(td)
    book_a = ShadowBook('arm_rec', ['BTCUSDT', 'ETHUSDT'], False, None, 25, 0.50, td_path)
    t_ms = 1_700_000_000_000
    book_a.requote(t_ms, np.array([1.0, 1.0]), False, np.array([100.0, 100.0]), np.array([100.0, 100.0]), lambda s, px: (1.0, 100.0, True, 95.0))
    book_a.on_trade(0, t_ms + 500, 97.5, 2.0, 'Sell', 97.5)
    assert len(book_a.open_positions) == 1
    # Restart with snapshot present
    book_b = ShadowBook('arm_rec', ['BTCUSDT', 'ETHUSDT'], False, None, 25, 0.50, td_path)
    assert len(book_b.open_positions) == 1
    assert book_b.open_positions[0]['symbol'] == 'BTCUSDT'
    assert abs(book_b.open_positions[0]['fill_px'] - 98.0) < 1e-9
    # Restart after deleting snapshot (reconciling solely from l2_fills.jsonl vs trades JSONL)
    (td_path / 'open_positions_arm_rec.json').unlink()
    book_c = ShadowBook('arm_rec', ['BTCUSDT', 'ETHUSDT'], False, None, 25, 0.50, td_path)
    assert len(book_c.open_positions) == 1
    assert book_c.open_positions[0]['symbol'] == 'BTCUSDT'

# 1d. Contiguous aligned bar-timestamp grid fails closed on WS gap or misaligned symbols
class _DummyBundle:
    symbols = ['BTCUSDT', 'ETHUSDT']
    rolling_window = 200
    rolling_q = 0.50
    seed_buf_g1 = deque()
    seed_buf_lgb = deque()
    seed_buf_dl = deque()
    seed_buf_hetero = deque()
    norm_mu = np.zeros((1, 1, 12), dtype=np.float32)
    norm_sd = np.ones((1, 1, 12), dtype=np.float32)

with tempfile.TemporaryDirectory() as td:
    eng = ns['MondayL2ShadowEngine'](_DummyBundle(), pathlib.Path(td))
    t_base = 1_764_547_200_000
    for i in range(1500):
        for s in range(2):
            eng._append_bar(s, t_base + i * 60_000, 100.0, 101.0, 99.0, 100.5, 1e5)
    assert eng.has_contiguous_aligned_grid(1500) is True
    # Inject a 2-minute WS outage gap on symbol 0 (skips bar 1500, appends bar 1501)
    eng._append_bar(0, t_base + 1501 * 60_000, 100.0, 101.0, 99.0, 100.5, 1e5)
    eng._append_bar(1, t_base + 1500 * 60_000, 100.0, 101.0, 99.0, 100.5, 1e5)
    assert eng.needs_backfill is True
    assert eng.has_contiguous_aligned_grid(1500) is False
    assert eng._compute_features_and_seq(t_base + 1502 * 60_000)[0] is None
    # Merging backfilled missing bar restores contiguous aligned grid cleanly
    eng._apply_backfilled_bars({
        0: {t_base + i * 60_000: (100.0, 101.0, 99.0, 100.5, 1e5) for i in range(1502)},
        1: {t_base + i * 60_000: (100.0, 101.0, 99.0, 100.5, 1e5) for i in range(1502)},
    })
    assert eng.has_contiguous_aligned_grid(1500) is True
    assert eng.needs_backfill is False
    # WS disconnect must invalidate l2_ready, clear books/prices, and cancel standing quotes
    eng.on_orderbook(0, t_base, 'snapshot', {'b': [['100.0', '5.0']], 'a': [['100.1', '5.0']]})
    eng.on_orderbook(1, t_base, 'snapshot', {'b': [['100.0', '5.0']], 'a': [['100.1', '5.0']]})
    assert int(eng.l2_ready.sum()) == 2
    eng.books['arm0_zerofit_200bp_cb'].requote(t_base, np.array([1.0, 1.0]), False, eng.bid1, eng.ask1, eng.l2_queue_ahead)
    assert eng.books['arm0_zerofit_200bp_cb'].summary_dict()['armed_quotes'] == 2
    eng.on_ws_disconnect(t_base + 5000)
    assert int(eng.l2_ready.sum()) == 0
    assert int(eng.ticker_ready.sum()) == 0
    assert np.all(np.isnan(eng.bid1))
    assert eng.books['arm0_zerofit_200bp_cb'].summary_dict()['armed_quotes'] == 0
    assert eng.needs_backfill is True

# 1e. Orderbook.200 200bp depth coverage, TakerFlowRing rolling CVD/imbalance/expiry, ticker delta merge, and trade micro logging
with tempfile.TemporaryDirectory() as td:
    td_path = pathlib.Path(td)
    eng2 = ns['MondayL2ShadowEngine'](_DummyBundle(), td_path)
    t0 = 1_765_000_000_000
    # Build deep 200-level bid book reaching 250 bps below mid=100 (97.50)
    deep_bids = [[f'{100.0 - 0.0125 * (i + 1):.4f}', '10.0'] for i in range(200)]
    deep_asks = [[f'{100.0 + 0.0125 * (i + 1):.4f}', '10.0'] for i in range(200)]
    eng2.on_orderbook(0, t0, 'snapshot', {'b': deep_bids, 'a': deep_asks})
    eng2.on_orderbook(1, t0, 'snapshot', {'b': [['99.9', '5.0']], 'a': [['100.1', '5.0']]})
    assert eng2.count_l2_200bp_covered_syms() == 1
    q_qty, q_usd, cov, low_px = eng2.l2_queue_ahead(0, 98.0)
    assert cov is True and low_px <= 97.6 and q_qty > 0.0 and q_usd > 0.0

    # Ticker snapshot + partial delta (preserves OI when delta only updates fundingRate)
    # 1) Too-old baseline (30m ago) and too-recent baseline (2s ago) must both yield oi_delta_15m_pct = None
    eng2.on_ticker(0, t0 - 1_800_000, {'openInterestValue': '800000', 'fundingRate': '0.0001', 'markPrice': '100.0'})
    eng2.on_ticker(0, t0 - 2_000, {'openInterestValue': '1050000'})
    assert eng2.l2_microstructure_snapshot(0, t0)['oi_delta_15m_pct'] is None

    # 2) Valid 15m baseline (t0 - 900_000) yields exact +5.0% OI delta; partial funding delta preserves OI
    eng2.oi_hist[0].clear()
    eng2.on_ticker(0, t0 - 900_000, {'openInterestValue': '1000000', 'fundingRate': '0.0001', 'markPrice': '100.0'})
    eng2.on_ticker(0, t0 - 1_000, {'fundingRate': '0.00015'})
    assert abs(eng2.oi_usd[0] - 1000000.0) < 1e-6
    assert abs(eng2.funding_rate[0] - 0.00015) < 1e-9
    eng2.on_ticker(0, t0, {'openInterestValue': '1050000'})

    # Record Taker Flow trades across time (one 400s ago -> outside 1m/5m, inside 15m; two recent -> inside 1m/5m/15m)
    eng2.taker_flow.record(0, t0 - 400_000, 100.0, 20.0, 'Buy')    # $2,000 Buy @ -400s
    eng2.taker_flow.record(0, t0 - 10_000, 100.0, 60.0, 'Sell')    # $6,000 large Sell @ -10s
    eng2.taker_flow.record(0, t0 - 5_000, 100.0, 10.0, 'Buy')      # $1,000 Buy @ -5s
    snap = eng2.l2_microstructure_snapshot(0, t0)
    assert abs(snap['taker_sell_1m_usd'] - 6000.0) < 1e-6
    assert abs(snap['taker_buy_1m_usd'] - 1000.0) < 1e-6
    assert abs(snap['taker_cvd_1m_usd'] - (-5000.0)) < 1e-6
    assert abs(snap['large_sell_5m_usd'] - 6000.0) < 1e-6
    assert abs(snap['taker_buy_15m_usd'] - 3000.0) < 1e-6
    assert snap['bid_max_depth_bps'] >= 249.0
    assert abs(snap['oi_delta_15m_pct'] - 5.0) < 1e-4

    # Fill + TP close must persist entry_micro and exit_micro into JSONL artifacts
    eng2.books['arm0_zerofit_200bp_cb'].requote(t0, np.array([1.0, 1.0]), False, eng2.bid1, eng2.ask1, eng2.l2_queue_ahead)
    eng2.on_public_trade(0, t0 + 500, 97.9, 10.0, 'Sell')
    eng2.on_public_trade(0, t0 + 1500, 100.2, 5.0, 'Buy')
    fill_rec = json.loads((td_path / 'l2_fills.jsonl').read_text().splitlines()[-1])
    trade_rec = json.loads((td_path / 'trades_arm0_zerofit_200bp_cb.jsonl').read_text().splitlines()[-1])
    assert fill_rec['l2_covered_to_bid'] is True
    assert 'entry_micro' in fill_rec and fill_rec['entry_micro']['bid_max_depth_bps'] >= 249.0
    assert 'entry_micro' in trade_rec and 'exit_micro' in trade_rec
    assert trade_rec['exit_micro']['taker_buy_1m_usd'] > fill_rec['entry_micro']['taker_buy_1m_usd']

# 2. Verify exact 12ch sequence & 54-feature tabular parity against lib/events_and_features.py + pipeline_worker_r25_foundry.py!
import sys
sys.path.insert(0, 'research-pipeline')
from lib.events_and_features import precompute_panel_cache

worker_tree = ast.parse(pathlib.Path('research-pipeline/pipeline_worker_r25_foundry.py').read_text())
w_ns = {'np': np}
for node in worker_tree.body:
    if isinstance(node, ast.FunctionDef) and node.name in ('build_raw_sequence_tensor_12ch', 'build_tabular_54', 'extract_sequences'):
        exec(compile(ast.Module([node], []), '<worker>', 'exec'), w_ns)

rng = np.random.default_rng(12345)
nsym, nbar = 8, 1520
O = np.cumprod(1.0 + rng.normal(0.0, 0.002, size=(nsym, nbar)), axis=1) * 100.0
C = O * (1.0 + rng.normal(0.0, 0.002, size=(nsym, nbar)))
H = np.maximum(O, C) * (1.0 + rng.uniform(0.0, 0.004, size=(nsym, nbar)))
L = np.minimum(O, C) * (1.0 - rng.uniform(0.0, 0.004, size=(nsym, nbar)))
# Inject strong regime shift in turnover so cross-sectional tv_rank changes inside the 60-bar sequence!
TV = rng.uniform(1e4, 5e4, size=(nsym, nbar))
TV[0, -100:] *= 25.0
TV[1, -40:] *= 0.05
t0_ms = 1_764_547_200_000  # 2025-12-01T00:00:00Z
t_eval = 1510

ds = {
    'O': O.astype(np.float64), 'H': H.astype(np.float64), 'L': L.astype(np.float64),
    'C': C.astype(np.float64), 'TV': TV.astype(np.float64),
    'btc_idx': 0, 't0_ms': t0_ms, 'nbar': nbar,
}
cache = precompute_panel_cache(ds, {'universe': {'warmup_days': 0}}, log_fn=lambda m: None)
norm_mu = np.zeros((1, 1, 12), dtype=np.float32)
norm_sd = np.ones((1, 1, 12), dtype=np.float32)
raw_seq_train, _ = w_ns['build_raw_sequence_tensor_12ch'](ds, cache, 0, 1, norm_stats=(norm_mu, norm_sd))
X_seq_train = w_ns['extract_sequences'](raw_seq_train, np.arange(nsym), np.full(nsym, t_eval), 60)
X_54_train = w_ns['build_tabular_54'](cache, 0, np.arange(nsym), np.full(nsym, t_eval), np.full(nsym, 200.0))

ts_ms = t0_ms + t_eval * 60_000
X_54_live, X_seq_live, _, _ = ns['compute_features_and_seq_from_ohlcv'](
    ds['O'][:, t_eval - 1500:t_eval],
    ds['H'][:, t_eval - 1500:t_eval],
    ds['L'][:, t_eval - 1500:t_eval],
    ds['C'][:, t_eval - 1500:t_eval],
    ds['TV'][:, t_eval - 1500:t_eval],
    0, ts_ms, norm_mu, norm_sd, 200.0,
)
seq_diff = float(np.max(np.abs(X_seq_train - X_seq_live)))
tab_diff = float(np.max(np.abs(X_54_train - X_54_live)))
assert seq_diff < 1e-4, f'12ch sequence parity mismatch: max_abs_diff={seq_diff}'
assert tab_diff < 1e-2, f'54-feature tabular parity mismatch: max_abs_diff={tab_diff}'
print(f'PARITY_OK seq_diff={seq_diff:.2e} tab_diff={tab_diff:.2e}')
`);
  const lastLine = out.split(/\r?\n/).at(-1) ?? '';
  assert.ok(lastLine.startsWith('PARITY_OK') || lastLine === 'NUMPY_UNAVAILABLE_SKIP', `unexpected output: ${out}`);
});
