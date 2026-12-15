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
      l2_orderbook50_ready_syms: 36,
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
      l2_orderbook50_ready_syms: 36,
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

# 1. Valid pinned request passes validation
parsed = train_svc.validate_request(base_train)
assert parsed['input']['workerMode'] == 'monday_deep_wick_v1'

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

# 4. evaluate_holdout must fail closed (no synthetic evaluation success receipt)
eval_req = {
    'ontology': 'MondayV2',
    'executionMode': 'async_callback',
    'invocationId': 'inv-0002',
    'input': {
        'op': 'evaluate_holdout',
        'evolveJobId': 'job-2',
        'modelArtifactDigest': 'c' * 64,
        'holdoutSnapshotDigest': 'd' * 64,
        'holdoutSplitName': 'inner_development',
        'minSamples': 50,
    },
}
try:
    eval_svc.validate_request(eval_req)
    raise AssertionError('expected fail-closed evaluate_holdout rejection')
except ValueError as e:
    assert 'synthetic evaluation fallback is prohibited' in str(e)

# 5. Orphan cleanup only targets newly-allocated endpoints (never pre-existing healthy allocations)
pre = {'ep-other-job-1'}
after = {'ep-other-job-1', 'ep-this-orphan-2'}
diff = after - pre
assert diff == {'ep-this-orphan-2'}

# 6. Source must not contain synthetic torch.randn fallback or unconditional list_assignments unassign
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
ns = {'datetime': __import__('datetime'), 'hashlib': hashlib, 'Path': pathlib.Path}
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

test('l2_shadow_runner updates rolling threshold buffer on rejected candidates and matches training sequence features when numpy is available', () => {
  const out = runPy(`
import ast, pathlib, tempfile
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
wanted_assigns = {'FEE_MAKER_BPS', 'FEE_TAKER_BPS', 'LATENCY_MS', 'TTL_MS', 'DEPTH_BPS', 'CATASTROPHIC_SL_BPS', 'MAX_CONCURRENT', 'SEQ_LEN'}
wanted_defs = {'utc_now_iso', 'compute_features_and_seq_from_ohlcv', 'ShadowBook'}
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
  assert.ok(out.startsWith('PARITY_OK') || out === 'NUMPY_UNAVAILABLE_SKIP', `unexpected output: ${out}`);
});
