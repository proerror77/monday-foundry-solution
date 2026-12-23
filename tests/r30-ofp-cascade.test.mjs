import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { buildR30ShadowV3Batches } from '../research-pipeline/paper_engine/tokyo_r30_shadow_to_v3.mjs';

test('R30 OFP x L2 Cascade v2 worker: holdout isolation, liquidation parity, exact Buy<->Sell equivariance, causality, and portfolio accounting', () => {
  const out = execFileSync('python3', ['-B', '-c', `
import ast, pathlib, sys
sys.path.insert(0, 'research-pipeline')
import colab_gpu_aip_adapter as adapter

# 1. Adapter pins R30 workerMode & exact SHA-256 fail-closed (stdlib-only, runs on every CI host)
svc = adapter.ColabAipService('train', 'x' * 40, '/bin/false', '', '')
ok_req = {
    'ontology': 'MondayV2',
    'executionMode': 'async_callback',
    'invocationId': 'inv-r30-ok',
    'input': {
        'op': 'train',
        'trainingSplitName': 'train',
        'trainingRunId': 'tr-r30-2',
        'workerMode': 'monday_ofp_l2_cascade_v1',
        'datasetSnapshotDigest': adapter.PINNED_R30_OFP_L2_PANEL_SHA256,
        'hyperparameters': {'workerMode': 'monday_ofp_l2_cascade_v1'},
    },
}
parsed = svc.validate_request(ok_req)
assert parsed['input']['workerMode'] == 'monday_ofp_l2_cascade_v1'

bad_req = dict(ok_req, input=dict(ok_req['input'], datasetSnapshotDigest='0' * 64))
try:
    svc.validate_request(bad_req)
    raise AssertionError('Expected digest mismatch failure')
except ValueError as e:
    assert 'Snapshot provenance mismatch' in str(e)

# 2. Static AST & holdout boundary audit (runs even when numpy/torch are absent on minimal CI)
worker_src = pathlib.Path('research-pipeline/pipeline_worker_r30_ofp_cascade_foundry.py').read_text()
mat_src = pathlib.Path('research-pipeline/materialize_r30_ofp_l2_panel.py').read_text()
zf_src = pathlib.Path('research-pipeline/zero_fit_r30_ofp_audit.py').read_text()
assert '2026-12-08' in mat_src and 'Holdout violation' in mat_src
assert adapter.PINNED_R30_OFP_L2_PANEL_SHA256 in worker_src
assert adapter.PINNED_R30_OFP_L2_PANEL_SHA256 in zf_src
assert 'bb_fsell_liq' in zf_src and 'bn_fsell_liq' in zf_src and 'liq_buy_usd' not in zf_src
assert 'Liquidation sign parity failed' in worker_src and 'Liquidation sign parity failed' in zf_src
assert '"selected_policy"' in worker_src
worker_fns = {n.name for n in ast.parse(worker_src).body if isinstance(n, ast.FunctionDef)}
for req_fn in ('verify_splits_and_holdout', 'build_r30_channels_and_events', 'simulate_event_portfolio', 'reflect_seq_torch', 'reflect_tab_np'):
    assert req_fn in worker_fns, f'missing required function {req_fn}'

try:
    import numpy as np
    import torch
except ImportError:
    print('R30_V3_STATIC_ONLY_OK')
    sys.exit(0)

import pipeline_worker_r30_ofp_cascade_foundry as r30
import materialize_r30_ofp_l2_panel as mat

# 2b. Holdout guard rejects >= 2026-12-08
try:
    mat.verify_days_before_sealed_holdout(('2026-12-07', '2026-12-08'))
    raise AssertionError('Expected holdout boundary rejection')
except ValueError as e:
    assert 'Holdout violation' in str(e)
r30.verify_splits_and_holdout()

# 3. Exact Buy<->Sell reflection involution & DL odd-equivariance + strict causality
torch.manual_seed(7)
x1 = torch.randn(3, r30.N_CHANNELS, r30.SEQ_LEN)
x1_ref = r30.reflect_seq_torch(x1)
assert torch.allclose(r30.reflect_seq_torch(x1_ref), x1, atol=1e-7), 'Seq reflection is not an involution'
# Verify bid5 (16) <-> ask5 (17) swap
assert torch.allclose(x1_ref[:, 16, :], x1[:, 17, :]) and torch.allclose(x1_ref[:, 17, :], x1[:, 16, :])

tab_x = np.random.default_rng(7).standard_normal((5, 3 * r30.N_CHANNELS + 6)).astype(np.float64)
assert np.allclose(r30.reflect_tab_np(r30.reflect_tab_np(tab_x)), tab_x, atol=1e-12), 'Tabular reflection is not an involution'

# Exact odd equivariance: f_eq(reflect(x)) == -f_eq(x) to machine precision
tcn_eq = r30.EquivariantSeqWrapper(r30.CausalTCNNet()).eval()
tfm_eq = r30.EquivariantSeqWrapper(r30.MicroTransformerOFPNet()).eval()
with torch.no_grad():
    y_tcn = tcn_eq(x1)
    y_tcn_ref = tcn_eq(x1_ref)
    assert y_tcn.shape == (3, 3) and torch.isfinite(y_tcn).all()
    assert float((y_tcn + y_tcn_ref).abs().max().item()) < 1e-5, 'CausalTCN broke Buy<->Sell odd equivariance'

    y_tfm = tfm_eq(x1)
    y_tfm_ref = tfm_eq(x1_ref)
    assert y_tfm.shape == (3, 3) and torch.isfinite(y_tfm).all()
    assert float((y_tfm + y_tfm_ref).abs().max().item()) < 1e-5, 'MicroTransformer broke Buy<->Sell odd equivariance'

# Strict causality check on CausalTCNNet conv stack
tcn = tcn_eq.base
with torch.no_grad():
    x_fut = x1.clone()
    x_fut[:, :, 40:] = torch.randn_like(x_fut[:, :, 40:]) * 100.0
    ha = tcn.stem(x1)
    hb = tcn.stem(x_fut)
    for dil, blk in zip(tcn.dilations, tcn.blocks):
        ha = torch.nn.functional.silu(ha + blk(torch.nn.functional.pad(ha, (2 * dil, 0))))
        hb = torch.nn.functional.silu(hb + blk(torch.nn.functional.pad(hb, (2 * dil, 0))))
    max_prefix_diff = float((ha[:, :, :40] - hb[:, :, :40]).abs().max().item())
    assert max_prefix_diff < 1e-6, f'CausalTCN leaked future bars into prefix: {max_prefix_diff}'

# 4. Liquidation sign-parity fail-closed guard + 34-channel build + market-neutralized y_ex
old_tr = (r30.TR_LO, r30.TR_HI)
try:
    r30.TR_LO, r30.TR_HI = 10, 380
    ns, nb = 36, 400
    base_px = np.full((ns, nb), 100.0, np.float32)
    base_px[:, 50:] = 99.5
    base_px[:, 80:] = 100.0
    p_syn = {
        'bb_bid1': base_px - 0.01, 'bb_ask1': base_px + 0.01,
        'bb_bid1_sz': np.full((ns, nb), 100.0, np.float32), 'bb_ask1_sz': np.full((ns, nb), 100.0, np.float32),
        'bb_ticker_obs': np.ones((ns, nb), np.uint8),
        'bb_oi_usd': np.full((ns, nb), 1e7, np.float32), 'bb_mark': base_px, 'bb_index': base_px,
        'bb_funding': np.zeros((ns, nb), np.float32),
        'bb_buy_usd': np.full((ns, nb), 1e4, np.float32), 'bb_sell_usd': np.full((ns, nb), 1e4, np.float32),
        'bb_lrg_buy': np.zeros((ns, nb), np.float32), 'bb_lrg_sell': np.zeros((ns, nb), np.float32),
        'bb_buy_cnt': np.ones((ns, nb), np.int32), 'bb_sell_cnt': np.ones((ns, nb), np.int32),
        'bb_same_pairs': np.ones((ns, nb), np.int32), 'bb_tot_pairs': np.full((ns, nb), 2, np.int32),
        'bb_max_buy_run': np.ones((ns, nb), np.int16), 'bb_max_sell_run': np.ones((ns, nb), np.int16),
        'bb_end_run_signed': np.zeros((ns, nb), np.int16),
        'bb_tr_hi': base_px + 0.02, 'bb_tr_lo': base_px - 0.02,
        'bn_last': base_px,
        'bn_buy_usd': np.full((ns, nb), 1e4, np.float32), 'bn_sell_usd': np.full((ns, nb), 1e4, np.float32),
        'bn_lrg_buy': np.zeros((ns, nb), np.float32), 'bn_lrg_sell': np.zeros((ns, nb), np.float32),
        'bn_buy_cnt': np.ones((ns, nb), np.int32), 'bn_sell_cnt': np.ones((ns, nb), np.int32),
        'bn_same_pairs': np.ones((ns, nb), np.int32), 'bn_tot_pairs': np.full((ns, nb), 2, np.int32),
        'bn_max_buy_run': np.ones((ns, nb), np.int16), 'bn_max_sell_run': np.ones((ns, nb), np.int16),
        'bn_end_run_signed': np.zeros((ns, nb), np.int16),
        'bn_bid5_usd': np.full((ns, nb), 5e5, np.float32), 'bn_ask5_usd': np.full((ns, nb), 5e5, np.float32),
        'bn_bid20_usd': np.full((ns, nb), 2e6, np.float32), 'bn_ask20_usd': np.full((ns, nb), 2e6, np.float32),
        'bn_bid5_min_usd': np.full((ns, nb), 4e5, np.float32), 'bn_ask5_min_usd': np.full((ns, nb), 4e5, np.float32),
        'bn_bid20_min_usd': np.full((ns, nb), 1.8e6, np.float32), 'bn_ask20_min_usd': np.full((ns, nb), 1.8e6, np.float32),
        'bn_l2_bid1': base_px - 0.01, 'bn_l2_ask1': base_px + 0.01,
        'bn_depth_obs': np.ones((ns, nb), np.uint16),
        'bb_fsell_liq': np.zeros((ns, nb), np.float32), 'bb_fbuy_liq': np.zeros((ns, nb), np.float32),
        'bn_fsell_liq': np.zeros((ns, nb), np.float32), 'bn_fbuy_liq': np.zeros((ns, nb), np.float32),
    }
    p_syn['bb_fsell_liq'][:, 50] = 50000.0
    p_syn['bb_fbuy_liq'][:, 80] = 50000.0
    res = r30.build_r30_channels_and_events(p_syn)
    assert res['norm_34'].shape == (ns, nb, 34) and res['tab_108'].shape == (ns, nb, 108)
    assert res['y_ex'].shape == (ns, nb, 3)
    assert res['liq_sign_parity_train']['fsell_ret5_bp'] < 0
    assert res['liq_sign_parity_train']['fbuy_ret5_bp'] > 0
    # Verify odd channels are strictly zero-centered and swap pair shares identical (mu, sd)
    for c in range(34):
        if r30.CH_PARITY_34[c] < 0:
            assert res['norm_mu'][0, 0, c] == 0.0
    assert res['norm_mu'][0, 0, 16] == res['norm_mu'][0, 0, 17]
    assert res['norm_sd'][0, 0, 16] == res['norm_sd'][0, 0, 17]

    # Inverted sign must fail closed!
    p_bad = dict(p_syn)
    p_bad['bb_fsell_liq'] = p_syn['bb_fbuy_liq']
    p_bad['bb_fbuy_liq'] = p_syn['bb_fsell_liq']
    try:
        r30.build_r30_channels_and_events(p_bad)
        raise AssertionError('Expected inverted liquidation sign rejection')
    except RuntimeError as e:
        assert 'Liquidation sign parity failed' in str(e)
finally:
    r30.TR_LO, r30.TR_HI = old_tr

# 5. Portfolio simulator exact Continuation vs Fade, Long/Short, & passive trade-through verification
L = 200
score = np.zeros((2, L), np.float32)
shock = np.zeros((2, L), np.int8)
bid1 = np.full((2, L), 100.0, np.float32)
ask1 = np.full((2, L), 100.02, np.float32)
tr_hi = np.full((2, L), 100.01, np.float32)
tr_lo = np.full((2, L), 100.01, np.float32)
vb = np.ones((2, L), np.bool_)
score[0, 10] = 25.0   # Long Fade
shock[0, 10] = -1
bid1[0, 30:] = 101.0
ask1[0, 30:] = 101.02

sim_nofill = r30.simulate_event_portfolio(score, shock, bid1, ask1, tr_hi, tr_lo, vb, 15.0, 20, 'passive_entry', 7.5)
assert sim_nofill['n'] == 0

tr_lo[0, 11] = 99.99
sim_fill = r30.simulate_event_portfolio(score, shock, bid1, ask1, tr_hi, tr_lo, vb, 15.0, 20, 'passive_entry', 7.5)
assert sim_fill['n'] == 1 and sim_fill['n_fade'] == 1 and sim_fill['n_cont'] == 0 and sim_fill['n_long'] == 1 and sim_fill['n_short'] == 0
assert sim_fill['mean_gross_bps'] > 95.0 and sim_fill['mean_net_bps'] > 85.0

print('R30_V3_TESTS_OK')
`], { encoding: 'utf8' });
  const lastLine = out.trim().split(/\r?\n/).at(-1) ?? '';
  assert.ok(lastLine === 'R30_V3_TESTS_OK' || lastLine === 'R30_V3_STATIC_ONLY_OK', `unexpected output: ${out}`);
});

test('R30 Live Shadow Engine: Pure-NumPy PyTorch parity, ring feature parity, liquidation convention, and 250ms trade-through fills', () => {
  const out = execFileSync('python3', ['-B', '-c', `
import ast, pathlib, sys, time
sys.path.insert(0, 'research-pipeline')
sys.path.insert(0, 'research-pipeline/lib')
sys.path.insert(0, 'research-pipeline/paper_engine')

# 0. Static safety, public-repo boundary & AST audit (runs even when numpy/torch are absent on minimal CI)
runner_src = pathlib.Path('research-pipeline/paper_engine/r30_ofp_l2_shadow_runner.py').read_text()
infer_src = pathlib.Path('research-pipeline/lib/numpy_r30_dl_infer.py').read_text()
assert not pathlib.Path('research-pipeline/paper_engine/deploy_r30_shadow_tokyo.sh').exists(), 'host deployment runbooks must stay outside public repo'
assert not pathlib.Path('research-pipeline/paper_engine/check_r30_shadow_status.sh').exists(), 'host status runbooks must stay outside public repo'
assert 'SHADOW_ONLY_ZERO_REAL_MONEY' in runner_src
assert 'submit_ms = int(time.time() * 1000)' in runner_src
infer_call_idxs = [runner_src.index(tok) for tok in ('predict_bps(', 'predict_arm_bps(') if tok in runner_src]
assert infer_call_idxs and min(infer_call_idxs) < runner_src.index('submit_ms = int(time.time() * 1000)')
for forbidden in ('/v5/order/create', 'X-BAPI-SIGN', 'BYBIT_API_SECRET', 'import torch'):
    assert forbidden not in runner_src, f'forbidden live/torch token {forbidden!r} in shadow runner'
ast.parse(runner_src)
ast.parse(infer_src)

try:
    import numpy as np
except ImportError:
    print('R30_SHADOW_STATIC_ONLY_OK')
    sys.exit(0)

import numpy_r30_dl_infer as npdl
import r30_ofp_l2_shadow_runner as sr

# 1. Pure-NumPy CausalTCN + MicroTransformer exact parity vs PyTorch (when torch is installed)
try:
    import torch
    import pipeline_worker_r30_ofp_cascade_foundry as r30
    HAS_TORCH = True
except ImportError:
    HAS_TORCH = False

if HAS_TORCH:
    torch.manual_seed(123)
    pt_tcn = r30.EquivariantSeqWrapper(r30.CausalTCNNet()).eval()
    pt_tfm = r30.EquivariantSeqWrapper(r30.MicroTransformerOFPNet()).eval()
    weights = {'norm_mu': np.zeros((1, 1, 34), np.float32), 'norm_sd': np.ones((1, 1, 34), np.float32)}
    sd_t = pt_tcn.state_dict()
    weights['tcn_s0_stem_w'], weights['tcn_s0_stem_b'] = npdl._fold_conv_bn_state(sd_t, 'base.stem.0', 'base.stem.1')
    for bi in range(5):
        weights[f'tcn_s0_b{bi}_c1_w'], weights[f'tcn_s0_b{bi}_c1_b'] = npdl._fold_conv_bn_state(sd_t, f'base.blocks.{bi}.0', f'base.blocks.{bi}.1')
        weights[f'tcn_s0_b{bi}_c2_w'], weights[f'tcn_s0_b{bi}_c2_b'] = npdl._fold_conv_bn_state(sd_t, f'base.blocks.{bi}.4', f'base.blocks.{bi}.5')
    for kd, ks in (('h0_w','base.head.0.weight'),('h0_b','base.head.0.bias'),('h1_w','base.head.1.weight'),('h1_b','base.head.1.bias'),('h4_w','base.head.4.weight'),('h4_b','base.head.4.bias')):
        weights[f'tcn_s0_{kd}'] = sd_t[ks].numpy().astype(np.float32)

    sd_m = pt_tfm.state_dict()
    for kd, ks in (('pp0_w','base.patch_proj.0.weight'),('pp0_b','base.patch_proj.0.bias'),('pp1_w','base.patch_proj.1.weight'),('pp1_b','base.patch_proj.1.bias'),('pos_emb','base.pos_emb'),('ap_w','base.attn_pool.weight'),('ap_b','base.attn_pool.bias'),('h0_w','base.head.0.weight'),('h0_b','base.head.0.bias'),('h1_w','base.head.1.weight'),('h1_b','base.head.1.bias'),('h4_w','base.head.4.weight'),('h4_b','base.head.4.bias')):
        weights[f'tfm_s0_{kd}'] = sd_m[ks].numpy().astype(np.float32)
    for li in range(2):
        bp = f'base.encoder.layers.{li}'
        for kd, ks in (('n1_w',f'{bp}.norm1.weight'),('n1_b',f'{bp}.norm1.bias'),('in_w',f'{bp}.self_attn.in_proj_weight'),('in_b',f'{bp}.self_attn.in_proj_bias'),('out_w',f'{bp}.self_attn.out_proj.weight'),('out_b',f'{bp}.self_attn.out_proj.bias'),('n2_w',f'{bp}.norm2.weight'),('n2_b',f'{bp}.norm2.bias'),('f1_w',f'{bp}.linear1.weight'),('f1_b',f'{bp}.linear1.bias'),('f2_w',f'{bp}.linear2.weight'),('f2_b',f'{bp}.linear2.bias')):
            weights[f'tfm_s0_l{li}_{kd}'] = sd_m[ks].numpy().astype(np.float32)

    ens = npdl.NumpyR30EquivariantEnsemble(weights, n_seeds=1)
    x = np.random.default_rng(77).standard_normal((8, 34, 60)).astype(np.float32)
    with torch.no_grad():
        yt = pt_tcn(torch.from_numpy(x)).numpy() * 20.0
        ym = pt_tfm(torch.from_numpy(x)).numpy() * 20.0
    got = ens.predict_bps(x)
    assert np.max(np.abs(got['tcn_bps'] - yt)) < 1e-3, f'TCN parity diff {np.max(np.abs(got[\"tcn_bps\"] - yt))}'
    assert np.max(np.abs(got['tfm_bps'] - ym)) < 1e-3, f'TFM parity diff {np.max(np.abs(got[\"tfm_bps\"] - ym))}'
    got_ref = ens.predict_bps(npdl.reflect_seq_np(x))
    assert np.max(np.abs(got['ens_bps'] + got_ref['ens_bps'])) < 1e-5, 'Ensemble broke antisymmetry'

# 2. LiveBarAccumulator liquidation sign convention (Bybit S==Buy is forced SELL; Binance S==SELL is forced SELL)
acc = sr.LiveBarAccumulator()
acc.on_bybit_liquidation({'s': 'BTCUSDT', 'S': 'Buy', 'p': '100000', 'v': '0.5'})
acc.on_bybit_liquidation({'s': 'BTCUSDT', 'S': 'Sell', 'p': '100000', 'v': '0.1'})
acc.on_binance_forceorder({'s': 'BTCUSDT', 'S': 'SELL', 'ap': '100000', 'q': '0.4'})
acc.on_binance_forceorder({'s': 'BTCUSDT', 'S': 'BUY', 'ap': '100000', 'q': '0.2'})
snap = acc.snapshot_and_reset()
assert snap['bb_fsell_liq'][0] == 50000.0 and snap['bb_fbuy_liq'][0] == 10000.0
assert snap['bn_fsell_liq'][0] == 40000.0 and snap['bn_fbuy_liq'][0] == 20000.0

# 3. RingBuffer 34-channel parity vs offline build_r30_channels_and_events
ring = sr.R30RingBuffer(cap=200)
ns, nb = 36, 120
rng = np.random.default_rng(42)
base_px = np.full((ns, nb), 100.0, np.float32)
base_px[:, 50:] = 99.5
base_px[:, 80:] = 100.0
panel = {
    'bb_bid1': base_px - 0.01, 'bb_ask1': base_px + 0.01,
    'bb_bid1_sz': np.full((ns, nb), 100.0, np.float32), 'bb_ask1_sz': np.full((ns, nb), 100.0, np.float32),
    'bb_ticker_obs': np.ones((ns, nb), np.uint8),
    'bb_oi_usd': np.full((ns, nb), 1e7, np.float32), 'bb_mark': base_px, 'bb_index': base_px,
    'bb_funding': np.zeros((ns, nb), np.float32),
    'bb_buy_usd': rng.uniform(5e3, 2e4, (ns, nb)).astype(np.float32), 'bb_sell_usd': rng.uniform(5e3, 2e4, (ns, nb)).astype(np.float32),
    'bb_lrg_buy': np.zeros((ns, nb), np.float32), 'bb_lrg_sell': np.zeros((ns, nb), np.float32),
    'bb_buy_cnt': np.ones((ns, nb), np.int32), 'bb_sell_cnt': np.ones((ns, nb), np.int32),
    'bb_same_pairs': np.ones((ns, nb), np.int32), 'bb_tot_pairs': np.full((ns, nb), 6, np.int32),
    'bb_max_buy_run': np.ones((ns, nb), np.int16), 'bb_max_sell_run': np.ones((ns, nb), np.int16),
    'bb_end_run_signed': np.zeros((ns, nb), np.int16),
    'bb_tr_hi': base_px + 0.02, 'bb_tr_lo': base_px - 0.02,
    'bn_last': base_px,
    'bn_buy_usd': rng.uniform(5e3, 2e4, (ns, nb)).astype(np.float32), 'bn_sell_usd': rng.uniform(5e3, 2e4, (ns, nb)).astype(np.float32),
    'bn_lrg_buy': np.zeros((ns, nb), np.float32), 'bn_lrg_sell': np.zeros((ns, nb), np.float32),
    'bn_buy_cnt': np.ones((ns, nb), np.int32), 'bn_sell_cnt': np.ones((ns, nb), np.int32),
    'bn_same_pairs': np.ones((ns, nb), np.int32), 'bn_tot_pairs': np.full((ns, nb), 6, np.int32),
    'bn_max_buy_run': np.ones((ns, nb), np.int16), 'bn_max_sell_run': np.ones((ns, nb), np.int16),
    'bn_end_run_signed': np.zeros((ns, nb), np.int16),
    'bn_bid5_usd': np.full((ns, nb), 5e5, np.float32), 'bn_ask5_usd': np.full((ns, nb), 5e5, np.float32),
    'bn_bid20_usd': np.full((ns, nb), 2e6, np.float32), 'bn_ask20_usd': np.full((ns, nb), 2e6, np.float32),
    'bn_bid5_min_usd': np.full((ns, nb), 4e5, np.float32), 'bn_ask5_min_usd': np.full((ns, nb), 4e5, np.float32),
    'bn_bid20_min_usd': np.full((ns, nb), 1.8e6, np.float32), 'bn_ask20_min_usd': np.full((ns, nb), 1.8e6, np.float32),
    'bn_l2_bid1': base_px - 0.01, 'bn_l2_ask1': base_px + 0.01,
    'bn_depth_obs': np.ones((ns, nb), np.uint16),
    'bb_fsell_liq': np.zeros((ns, nb), np.float32), 'bb_fbuy_liq': np.zeros((ns, nb), np.float32),
    'bn_fsell_liq': np.zeros((ns, nb), np.float32), 'bn_fbuy_liq': np.zeros((ns, nb), np.float32),
}
panel['bb_fsell_liq'][:, 50] = 50000.0
panel['bb_fbuy_liq'][:, 80] = 50000.0
if HAS_TORCH:
    old_tr = (r30.TR_LO, r30.TR_HI)
    try:
        r30.TR_LO, r30.TR_HI = 10, 110
        off = r30.build_r30_channels_and_events(panel)
    finally:
        r30.TR_LO, r30.TR_HI = old_tr
    for t in range(nb):
        ring.append({k: panel[k][:, t] for k in panel})
    live = ring.compute_latest_features(off['norm_mu'], off['norm_sd'])
    off_seq = np.transpose(off['norm_34'][:, nb - 60:nb, :], (0, 2, 1))
    max_feat_diff = float(np.max(np.abs(live['norm_seq'] - off_seq)))
    assert max_feat_diff < 1e-4, f'Live ring vs offline training 34ch feature mismatch: {max_feat_diff}'
    max_tab_diff = float(np.max(np.abs(live['tab_108'] - off['tab_108'][:, nb - 1, :])))
    assert max_tab_diff < 1e-4, f'Live ring vs offline training 108-tab feature mismatch: {max_tab_diff}'
else:
    for t in range(nb):
        ring.append({k: panel[k][:, t] for k in panel})
    live = ring.compute_latest_features(np.zeros((1, 1, 34), np.float32), np.ones((1, 1, 34), np.float32))
    assert live is not None and live['norm_seq'].shape == (36, 34, 60)

# 4. ShadowBook 250ms latency-aware trade-through fill verification
bk = sr.ShadowBook('test_book', 'passive_entry', 30.0, 7.5, 120.0, hold_bars=5)
scores = np.zeros(36, np.float32)
scores[0] = 40.0  # Long signal
feat = {
    'bid1': np.full(36, 100.0), 'ask1': np.full(36, 100.02), 'valid_bbo': np.ones(36, np.bool_),
    'shock_dir': np.full(36, -1, np.int8), 'spread_bps': np.full(36, 2.0),
    'b5_usd': np.full(36, 5e5), 'a5_usd': np.full(36, 5e5),
    'fsell_60s': np.full(36, 5e4), 'fbuy_60s': np.zeros(36), 'idio_liq_share': np.full(36, -0.2),
}
bk.on_bar_close(100, 1_000_000, scores, feat, armed=True)
assert 0 in bk.pending_limit and len(bk.open_pos) == 0
# Trade within 250ms latency window MUST NOT fill!
assert bk.on_live_bybit_trade(0, 99.90, 1_000_200, 100) is None
# Trade at lim_px (no trade-through) MUST NOT fill!
assert bk.on_live_bybit_trade(0, 100.00, 1_000_500, 100) is None
# Trade strictly below lim_px AFTER 250ms MUST fill!
ev = bk.on_live_bybit_trade(0, 99.99, 1_000_500, 100)
assert ev is not None and 0 in bk.open_pos
assert abs(ev['base_qty'] - 2.5) < 1e-6 and abs(ev['notional_usd'] - 250.0) < 1e-4

# 5. BBO freshness: non-BBO ticker delta (funding/markPrice) MUST NOT refresh bb_ticker_obs or cached bid/ask
acc_bbo = sr.LiveBarAccumulator()
acc_bbo.on_bybit_ticker({'symbol': 'BTCUSDT', 'bid1Price': '100000', 'ask1Price': '100010'})
snap1 = acc_bbo.snapshot_and_reset()
assert snap1['bb_ticker_obs'][0] == 1 and snap1['bb_bid1'][0] == 100000.0
acc_bbo.on_bybit_ticker({'symbol': 'BTCUSDT', 'fundingRate': '0.0001', 'markPrice': '100005'})
snap2 = acc_bbo.snapshot_and_reset()
assert snap2['bb_ticker_obs'][0] == 0 and np.isnan(snap2['bb_bid1'][0]) and snap2['bb_funding'][0] == np.float32(0.0001)

# 6. Export policy guard: custom selected_policy honored; unknown tar without selected_policy fails closed
custom_pol = {
    'arm6_pure_dl_tcn_tfm_ensemble': {
        'passive': {'horizon': '15m', 'horizon_idx': 1, 'hold_bars': 180, 'hurdle_bps': 22.5},
        'taker': {'horizon': '15m', 'horizon_idx': 1, 'hold_bars': 180, 'hurdle_bps': 25.0},
    },
    'arm5_micro_transformer_sym_ofp_l2_3seed': {
        'passive': {'horizon': '15m', 'horizon_idx': 1, 'hold_bars': 180, 'hurdle_bps': 28.0},
        'taker': {'horizon': '15m', 'horizon_idx': 1, 'hold_bars': 180, 'hurdle_bps': 30.0},
    },
}
assert npdl.resolve_selected_policy({'selected_policy': custom_pol}, '0' * 64)['arm6_pure_dl_tcn_tfm_ensemble']['passive']['horizon_idx'] == 1
assert npdl.resolve_selected_policy({}, npdl.VERIFIED_V3_SOURCE_TAR_SHA256)['arm6_pure_dl_tcn_tfm_ensemble']['passive']['hurdle_bps'] == 34.63

# Winner-only v4 manifests (single winning arm, e.g. arm2b Ridge or arm6 Ensemble, or NO_PROMOTION)
v4_win_only = {
    'winning_arm': 'arm2b_purged_cv_ridge_sym_ofp_l2',
    'promotable': True,
    'promotion_status': 'PROMOTED_TO_SHADOW_CANDIDATE',
    'selected_policy': {
        'arm2b_purged_cv_ridge_sym_ofp_l2': {
            'passive': {'horizon': '15m', 'horizon_idx': 1, 'hold_bars': 180, 'hurdle_bps': 18.0},
            'taker': {'horizon': '15m', 'horizon_idx': 1, 'hold_bars': 180, 'hurdle_bps': 22.0},
        },
    },
}
assert npdl.resolve_selected_policy(v4_win_only, '1' * 64)['arm2b_purged_cv_ridge_sym_ofp_l2']['passive']['hurdle_bps'] == 18.0
try:
    npdl.resolve_selected_policy({'promotable': False, 'promotion_status': 'NO_PROMOTION', 'selected_policy': {}}, '1' * 64)
    raise AssertionError('Expected NO_PROMOTION bundle to fail closed')
except ValueError as e:
    assert 'NO_PROMOTION' in str(e)

# Winner-only v4 Ridge bundle export & pure-NumPy inference roundtrip (no unpromoted DL weights required!)
import tarfile, tempfile
with tempfile.TemporaryDirectory() as td_exp:
    td_p = pathlib.Path(td_exp)
    bsrc = td_p / 'shadow_bundle_r30'
    bsrc.mkdir()
    np.savez_compressed(
        bsrc / 'norm_stats_r30_v3.npz',
        norm_mu=np.zeros((1, 1, 34), np.float32),
        norm_sd=np.ones((1, 1, 34), np.float32),
        ch_parity=npdl.CH_PARITY_34,
        tab_mu=np.zeros((1, 108), np.float64),
        tab_sd=np.ones((1, 108), np.float64),
    )
    np.savez_compressed(
        bsrc / 'r30_arm2b_purged_cv_ridge_sym_ofp_l2.npz',
        weights=np.full((108, 3), 0.05, np.float64),
        tab_mu=np.zeros((1, 108), np.float64),
        tab_sd=np.ones((1, 108), np.float64),
        selected_lambdas=np.array([300.0, 300.0, 300.0], np.float64),
    )
    (bsrc / 'shadow_manifest_r30.json').write_text(__import__('json').dumps({
        'schema': 'monday.r30_ofp_l2_bundle.v4',
        **v4_win_only,
    }))
    tar_p = td_p / 'winner_only_r30.tar.gz'
    with tarfile.open(tar_p, 'w:gz') as tf:
        tf.add(bsrc, arcname='shadow_bundle_r30')
    out_np = td_p / 'np_out'
    sm = npdl.export_r30_v3_tar_to_numpy_bundle(tar_p, out_np)
    assert sm['winning_arm'] == 'arm2b_purged_cv_ridge_sym_ofp_l2'
    ens_ridge = npdl.NumpyR30EquivariantEnsemble.from_npz(out_np / sm['numpy_weights_file'], expected_sha256=sm['numpy_weights_sha256'])
    x_seq_dummy = np.zeros((4, 34, 60), np.float32)
    x_tab_dummy = np.ones((4, 108), np.float64)
    pr_ridge = ens_ridge.predict_arm_bps('arm2b_purged_cv_ridge_sym_ofp_l2', x_seq_dummy, tab_108=x_tab_dummy)
    assert pr_ridge.shape == (4, 3) and np.all(np.isfinite(pr_ridge))

    # Winner-only v4 LightGBM (.txt -> pure-NumPy tree tables, zero lightgbm dependency) + R30ShadowDaemon routing
    bsrc_lgb = td_p / 'lgb_src' / 'shadow_bundle_r30'
    bsrc_lgb.mkdir(parents=True)
    np.savez_compressed(
        bsrc_lgb / 'norm_stats_r30_v3.npz',
        norm_mu=np.zeros((1, 1, 34), np.float32),
        norm_sd=np.ones((1, 1, 34), np.float32),
        ch_parity=npdl.CH_PARITY_34,
    )
    sample_lgb_txt = "\\n".join([
        "tree",
        "version=v4",
        "num_class=1",
        "max_feature_idx=107",
        "objective=huber",
        "Tree=0",
        "num_leaves=3",
        "split_feature=0 102",
        "threshold=0.0 0.0",
        "decision_type=2 2",
        "left_child=-1 1",
        "right_child=1 -3",
        "leaf_value=-4.0 2.0 6.0",
        "",
        "end of trees",
    ])
    # Fix valid 3-leaf binary tree: root node 0 splits feature 0 -> left leaf -1 (-4.0), right node 1 splits feature 102 -> left leaf -2 (2.0), right leaf -3 (6.0)
    sample_lgb_txt = sample_lgb_txt.replace("left_child=-1 1", "left_child=-1 -2")
    for hl in ('5m', '15m', '30m'):
        for sdv in (20261201, 20261202, 20261203):
            (bsrc_lgb / f'lgbm_v3_{hl}_s{sdv}.txt').write_text(sample_lgb_txt)
    (bsrc_lgb / 'shadow_manifest_r30.json').write_text(__import__('json').dumps({
        'schema': 'monday.r30_ofp_l2_bundle.v4',
        'winning_arm': 'arm3_lgbm_sym_ofp_l2_3seed',
        'promotable': True,
        'promotion_status': 'PROMOTED_TO_SHADOW_CANDIDATE',
        'seeds': [20261201, 20261202, 20261203],
        'selected_policy': {
            'arm3_lgbm_sym_ofp_l2_3seed': {
                'passive': {'horizon': '15m', 'horizon_idx': 1, 'hold_bars': 180, 'hurdle_bps': 16.0},
                'taker': {'horizon': '15m', 'horizon_idx': 1, 'hold_bars': 180, 'hurdle_bps': 20.0},
            },
        },
    }))
    tar_lgb = td_p / 'winner_only_lgbm.tar.gz'
    with tarfile.open(tar_lgb, 'w:gz') as tf:
        tf.add(bsrc_lgb, arcname='shadow_bundle_r30')
    out_lgb = td_p / 'np_lgb_out'
    sm_lgb = npdl.export_r30_v3_tar_to_numpy_bundle(tar_lgb, out_lgb)
    assert sm_lgb['winning_arm'] == 'arm3_lgbm_sym_ofp_l2_3seed'
    daemon_lgb = sr.R30ShadowDaemon(out_lgb, td_p / 'daemon_runtime')
    assert 'book0_arm3_lgbm_sym_ofp_l2_3seed_pas7p5_sl120' in daemon_lgb.books
    assert 'book2_arm3_lgbm_sym_ofp_l2_3seed_taker11_sl250' in daemon_lgb.books

    # Winner-only v4 single-DL MicroTransformer bundle export (no CausalTCN .pt present!)
    if HAS_TORCH:
        bsrc_tfm = td_p / 'tfm_src' / 'shadow_bundle_r30'
        bsrc_tfm.mkdir(parents=True)
        np.savez_compressed(
            bsrc_tfm / 'norm_stats_r30_v3.npz',
            norm_mu=np.zeros((1, 1, 34), np.float32),
            norm_sd=np.ones((1, 1, 34), np.float32),
            ch_parity=npdl.CH_PARITY_34,
        )
        torch.manual_seed(321)
        tfm_3 = [r30.EquivariantSeqWrapper(r30.MicroTransformerOFPNet()).eval().state_dict() for _ in range(3)]
        torch.save(tfm_3, bsrc_tfm / 'micro_transformer_r30_v3_equiv_3seed.pt')
        (bsrc_tfm / 'shadow_manifest_r30.json').write_text(__import__('json').dumps({
            'schema': 'monday.r30_ofp_l2_bundle.v4',
            'winning_arm': 'arm5_micro_transformer_sym_ofp_l2_3seed',
            'promotable': True,
            'promotion_status': 'PROMOTED_TO_SHADOW_CANDIDATE',
            'selected_policy': {
                'arm5_micro_transformer_sym_ofp_l2_3seed': {
                    'passive': {'horizon': '30m', 'horizon_idx': 2, 'hold_bars': 360, 'hurdle_bps': 24.0},
                    'taker': {'horizon': '30m', 'horizon_idx': 2, 'hold_bars': 360, 'hurdle_bps': 28.0},
                },
            },
        }))
        tar_tfm = td_p / 'winner_only_tfm.tar.gz'
        with tarfile.open(tar_tfm, 'w:gz') as tf:
            tf.add(bsrc_tfm, arcname='shadow_bundle_r30')
        out_tfm = td_p / 'np_tfm_out'
        sm_tfm = npdl.export_r30_v3_tar_to_numpy_bundle(tar_tfm, out_tfm)
        assert sm_tfm['winning_arm'] == 'arm5_micro_transformer_sym_ofp_l2_3seed'
        assert 'micro_transformer_3seed' in sm_tfm['parity_proof_max_abs_err_bps']
        assert 'tcn_3seed' not in sm_tfm['parity_proof_max_abs_err_bps']

try:
    npdl.resolve_selected_policy({}, '0' * 64)
    raise AssertionError('Expected unknown bundle without selected_policy to fail closed')
except ValueError as e:
    assert 'omits selected_policy' in str(e)

# 7. Restart recovery: restore open_pos + 24h fill cap + wall-clock TTL exit
bk_restored = sr.ShadowBook('test_book', 'passive_entry', 30.0, 7.5, 120.0, hold_bars=5)
bk_restored.reload_event(ev, now_ms=1_010_000)
assert 0 in bk_restored.open_pos and len(bk_restored.sym_fill_times[0]) == 1
# Advance past 5-bar (25s) wall-clock TTL after restart (bar_seq=1 < 5, so ONLY wall-clock TTL triggers close!)
close_evs = bk_restored.on_bar_close(1, 1_030_000, np.zeros(36, np.float32), feat, armed=True)
assert len(close_evs) == 1 and close_evs[0]['event'] == 'close' and close_evs[0]['reason'] == 'ttl'
assert 0 not in bk_restored.open_pos and abs(close_evs[0]['base_qty'] - 2.5) < 1e-6

print('R30_SHADOW_TESTS_OK')
`], { encoding: 'utf8' });
  const lastLine = out.trim().split(/\r?\n/).at(-1) ?? '';
  assert.ok(lastLine === 'R30_SHADOW_TESTS_OK' || lastLine === 'R30_SHADOW_STATIC_ONLY_OK', `unexpected output: ${out}`);
});

test('R30 Tokyo -> MondayV3 3.1.0 projector: warmup + armed + schema parity + fail-closed drift/staleness gates', () => {
  const nowMs = Date.parse('2026-12-17T06:30:00.000Z');
  const srcSha = 'a8e2356e4c154b6cde1019a06f2df4545304a6b30560227e0e5e38af9dce668d';
  const wtSha = 'ffc8b16a138a9dac3b93a9c90baadaba2871d7e662be0a05acbe28daf705a2ce';
  const codeSha = '20b895efb2650a4e0eb796a25bd36cf6598accefdb58f206290a6c2348af01cd';
  const statusSha = '1111111111111111111111111111111111111111111111111111111111111111';
  const tradesSha = '2222222222222222222222222222222222222222222222222222222222222222';
  const ops = JSON.parse(readFileSync('solution-v3/package/operations.json', 'utf8'));
  const validSources = new Set((ops.pipelines || ops.syncs || Object.values(ops).flat()).map(x => x?.source).filter(Boolean));

  const makeRemote = (overrides = {}) => ({
    host: 'bybit-paper-tyo',
    r30Shadow: {
      statusSha256: statusSha,
      tradesSha256: tradesSha,
      codeSha256: codeSha,
      inferSha256: 'bfd6f6d61692f98addd3ad0cc47834f4f6b2cc87f363f261aa6cac2527473c80',
      manifestSha256: '000770f228523bdd908ff490aaab30ad06833fa0056dd30863ba7ab5ee876b91',
      weightsSha256: wtSha,
      status: {
        schema: 'monday.r30_ofp_l2_shadow_status.v1',
        service: 'bybit-r30-ofp-l2-shadow',
        mode: 'SHADOW_ONLY_ZERO_REAL_MONEY',
        study_id: 'gov:study:micro-ofp-cascade-202612',
        plan_version_id: 'gov:plan:micro-ofp-cascade-v3',
        source_bundle_sha256: srcSha,
        numpy_weights_sha256: wtSha,
        started_at: '2026-12-17T05:46:35Z',
        updated_at: '2026-12-17T06:29:55Z',
        rss_mb: 74.1,
        ws_health: {
          bybit_connected: true,
          binance_connected: true,
          bars_completed: 50,
          warmup_bars_required: 360,
          armed: false,
          valid_bbo_syms: 36,
          l2_covered_syms: 36,
          last_infer_ms: 4.2,
        },
        books: {
          book0_arm6_pas7p5_sl120: { mode: 'passive_entry', hurdle_bps: 34.63, fee_rt_bps: 7.5, stop_loss_bps: 120.0, n_trades: 0, n_open: 0, n_pending: 0, signals_seen: 0, passive_submitted: 0, passive_expired: 0, equity_usd: 1000.0, ret_pct: 0.0, max_dd_pct: 0.0 },
          book1_arm5_tfm_pas7p5_sl120: { mode: 'passive_entry', hurdle_bps: 41.46, fee_rt_bps: 7.5, stop_loss_bps: 120.0, n_trades: 0, n_open: 0, n_pending: 0, signals_seen: 0, passive_submitted: 0, passive_expired: 0, equity_usd: 1000.0, ret_pct: 0.0, max_dd_pct: 0.0 },
          book2_arm6_taker11_sl250: { mode: 'taker', hurdle_bps: 34.63, fee_rt_bps: 11.0, stop_loss_bps: 250.0, n_trades: 0, n_open: 0, n_pending: 0, signals_seen: 0, passive_submitted: 0, passive_expired: 0, equity_usd: 1000.0, ret_pct: 0.0, max_dd_pct: 0.0 },
          book3_arm1_syncfade_pas7p5: { mode: 'passive_entry', hurdle_bps: 15.0, fee_rt_bps: 7.5, stop_loss_bps: 120.0, n_trades: 0, n_open: 0, n_pending: 0, signals_seen: 0, passive_submitted: 0, passive_expired: 0, equity_usd: 1000.0, ret_pct: 0.0, max_dd_pct: 0.0 },
          book4_arm0_cont_pas7p5: { mode: 'passive_entry', hurdle_bps: 15.0, fee_rt_bps: 7.5, stop_loss_bps: 120.0, n_trades: 0, n_open: 0, n_pending: 0, signals_seen: 0, passive_submitted: 0, passive_expired: 0, equity_usd: 1000.0, ret_pct: 0.0, max_dd_pct: 0.0 },
        },
        ...overrides.status,
      },
      trades: overrides.trades || [],
      ...overrides.r30Shadow,
    },
    ...overrides.top,
  });

  // 1. Warmup snapshot (0 trades, armed=false)
  const warmup = buildR30ShadowV3Batches(makeRemote(), nowMs);
  for (const [source] of warmup.orderedBatches) {
    assert.ok(validSources.has(source), `Source ${source} missing from MondayV3 3.1.0 operations.json`);
  }
  const bySource = Object.fromEntries(warmup.orderedBatches);
  assert.equal(warmup.ontologyVersion, '3.1.0');
  assert.equal(warmup.programId, 'src:program:r30-ofp-l2-cascade-dl');
  assert.equal(bySource.PlaybookProgramSource.length, 1);
  assert.equal(bySource.PlaybookProgramSource[0].properties.archetype, 'ContinuousQuoting');
  assert.equal(bySource.PlaybookProgramSource[0].properties.bundleDigest, undefined);
  assert.equal(bySource.PlaybookProgramSource[0].properties.executionRules.orderStyle, undefined);
  assert.equal(bySource.PlaybookProgramSource[0].properties.executionRules.legFailurePolicy, 'passive_flatten');
  assert.equal(bySource.ExecutionReceiptSource.length, 1);
  assert.equal(bySource.ExecutionReceiptSource[0].properties.status, 'warming_up');
  assert.equal(bySource.PortfolioSource.length, 5);
  assert.equal(bySource.MarginAccountSource.length, 5);
  assert.equal(bySource.MarginAccountSource[0].properties.accountMode, 'SHADOW');
  assert.equal(bySource.BalanceSource.length, 5);
  assert.equal(bySource.TradingMandateSource.length, 5);
  assert.equal(bySource.TradingMandateSource[0].properties.observedState, 'suspended');
  assert.equal(bySource.TradingMandateSource[0].properties.state, 'ShadowProbing');
  assert.equal(bySource.ExecutionTelemetrySource.length, 5);

  // 2. Armed snapshot with settled trades + degraded feed observedState check
  const armed = buildR30ShadowV3Batches(makeRemote({
    status: {
      ws_health: {
        bybit_connected: true,
        binance_connected: true,
        bars_completed: 420,
        warmup_bars_required: 360,
        armed: true,
        valid_bbo_syms: 36,
        l2_covered_syms: 36,
        last_infer_ms: 5.1,
      },
      books: {
        book0_arm6_pas7p5_sl120: { mode: 'passive_entry', hurdle_bps: 34.63, fee_rt_bps: 7.5, stop_loss_bps: 120.0, n_trades: 2, n_open: 1, n_pending: 0, signals_seen: 5, passive_submitted: 5, passive_expired: 2, equity_usd: 1005.5, ret_pct: 0.55, max_dd_pct: 0.12, wr: 1.0, mean_net_bps: 22.0 },
      },
    },
    trades: [
      {
        event: 'close', ts: '2026-12-17T06:25:00Z', ts_ms: 1797488700000, entry_ms: 1797486900000,
        book: 'book0_arm6_pas7p5_sl120', sym: 'ETHUSDT', side: 1, is_cont: false,
        entry_px: 3500.5, exit_px: 3510.25, notional_usd: 250.0, base_qty: 0.07141837,
        gross_bp: 27.85, net_bp: 20.35, pnl_usd: 0.5088, hold_bars: 360, reason: 'ttl',
      },
    ],
  }), nowMs);
  const armedBySource = Object.fromEntries(armed.orderedBatches);
  assert.equal(armedBySource.TradingMandateSource[0].properties.observedState, 'active');
  assert.equal(armedBySource.ExecutionReceiptSource[0].properties.status, 'active');
  assert.equal(armedBySource.ExecutionTelemetrySource[0].properties.performance.tradeCount, 2);
  assert.equal(armedBySource.ExecutionTelemetrySource[0].properties.selectivity.filledOrders, 3);
  assert.equal(armed.closedTradeCount, 1);

  const degraded = buildR30ShadowV3Batches(makeRemote({
    status: {
      ws_health: { bybit_connected: false, binance_connected: true, bars_completed: 420, armed: true, valid_bbo_syms: 0, l2_covered_syms: 36 },
    },
  }), nowMs);
  const degBySource = Object.fromEntries(degraded.orderedBatches);
  assert.equal(degBySource.TradingMandateSource[0].properties.observedState, 'unknown');

  // 3. Fail-closed rejections
  assert.throws(() => buildR30ShadowV3Batches(makeRemote({ status: { mode: 'LIVE_SMALL' } }), nowMs), /Refusing non-shadow/);
  assert.throws(() => buildR30ShadowV3Batches(makeRemote({ status: { updated_at: '2026-12-17T05:00:00Z' } }), nowMs), /heartbeat stale/);
  assert.throws(() => buildR30ShadowV3Batches(makeRemote({ r30Shadow: { weightsSha256: '0'.repeat(64) } }), nowMs), /weights digest drift/);
  assert.throws(() => buildR30ShadowV3Batches(makeRemote({ top: { host: 'unknown-host' } }), nowMs), /Unexpected remote host/);
});

test('R30 shadow runner splits Binance /public (depth20) vs /market (aggTrade + !forceOrder@arr) streams', () => {
  const py = `
import ast, json, pathlib, sys

src_path = pathlib.Path("research-pipeline/paper_engine/r30_ofp_l2_shadow_runner.py")
src = src_path.read_text()
tree = ast.parse(src, filename=str(src_path))
assert "wss://fstream.binance.com/public/stream?streams=" in src
assert "wss://fstream.binance.com/market/stream?streams=" in src
assert "wss://fstream.binance.com/stream?streams=" not in src

# Extract and execute _binance_stream_urls and _dispatch_binance_msg with stdlib only (works without numpy)
daemon_cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "R30ShadowDaemon")
ns = {}
for fn_name in ("_binance_stream_urls", "_dispatch_binance_msg"):
    fn_node = next(n for n in daemon_cls.body if isinstance(n, ast.FunctionDef) and n.name == fn_name)
    mod_ast = ast.Module(body=[fn_node], type_ignores=[])
    ast.fix_missing_locations(mod_ast)
    exec(compile(mod_ast, str(src_path), "exec"), {}, ns)

d0, m0 = ns["_binance_stream_urls"](0, ["BTCUSDT", "ETHUSDT"])
d1, m1 = ns["_binance_stream_urls"](1, ["SOLUSDT", "DOGEUSDT"])
assert d0.startswith("wss://fstream.binance.com/public/stream?streams="), d0
assert m0.startswith("wss://fstream.binance.com/market/stream?streams="), m0
assert "btcusdt@depth20@500ms" in d0 and "@aggTrade" not in d0 and "forceOrder" not in d0
assert "btcusdt@aggTrade" in m0 and "!forceOrder@arr" in m0 and "@depth20" not in m0
assert "solusdt@aggTrade" in m1 and "!forceOrder@arr" not in m1

class _StubAcc:
    def __init__(self):
        self.calls = []
    def on_binance_aggtrade(self, dd):
        self.calls.append(("agg", dd["s"]))
    def on_binance_depth20(self, dd, fallback_sym=""):
        self.calls.append(("depth", fallback_sym))
    def on_binance_forceorder(self, oo):
        if oo.get("s") == "BTCUSDT":
            self.calls.append(("liq", oo["s"]))
            return True
        return False

class _StubDaemon:
    def __init__(self):
        self.acc = _StubAcc()
        self.stats = {
            "binance_depth_msgs": 0,
            "binance_aggtrade_msgs": 0,
            "binance_liq_events": 0,
        }

stub = _StubDaemon()
ns["_dispatch_binance_msg"](stub, {"stream": "btcusdt@aggTrade", "data": {"s": "BTCUSDT", "p": "50000.0", "q": "0.5", "m": False}})
ns["_dispatch_binance_msg"](stub, {"stream": "btcusdt@depth20@500ms", "data": {"s": "BTCUSDT", "b": [["49999.0", "2.0"]], "a": [["50001.0", "1.5"]]}})
ns["_dispatch_binance_msg"](stub, {"stream": "!forceOrder@arr", "data": {"e": "forceOrder", "o": {"s": "BTCUSDT", "S": "SELL", "ap": "49900.0", "q": "1.0"}}})
ns["_dispatch_binance_msg"](stub, {"stream": "!forceOrder@arr", "data": {"e": "forceOrder", "o": {"s": "UNKNOWNUSDT", "S": "BUY", "ap": "1.0", "q": "10.0"}}})
assert stub.stats == {"binance_depth_msgs": 1, "binance_aggtrade_msgs": 1, "binance_liq_events": 1}
assert stub.acc.calls == [("agg", "BTCUSDT"), ("depth", "BTCUSDT"), ("liq", "BTCUSDT")]

# Full live-accumulator runtime parity check when numpy is available
mode = "stdlib_only"
try:
    import numpy  # noqa: F401
    sys.path.insert(0, "research-pipeline/paper_engine")
    import r30_ofp_l2_shadow_runner as mod
    dummy = object.__new__(mod.R30ShadowDaemon)
    dummy.acc = mod.LiveBarAccumulator()
    dummy.stats = {
        "bybit_connected": [True, True],
        "binance_depth_connected": [True, True],
        "binance_market_connected": [True, False],
        "binance_depth_msgs": 0,
        "binance_aggtrade_msgs": 0,
        "binance_liq_events": 0,
    }
    dummy._dispatch_binance_msg({"stream": "btcusdt@aggTrade", "data": {"s": "BTCUSDT", "p": "50000.0", "q": "0.5", "m": False}})
    dummy._dispatch_binance_msg({"stream": "btcusdt@depth20@500ms", "data": {"s": "BTCUSDT", "b": [["49999.0", "2.0"]], "a": [["50001.0", "1.5"]]}})
    dummy._dispatch_binance_msg({"stream": "!forceOrder@arr", "data": {"e": "forceOrder", "o": {"s": "BTCUSDT", "S": "SELL", "ap": "49900.0", "q": "1.0"}}})
    assert float(dummy.acc.bn_last[0]) == 50000.0
    assert float(dummy.acc.bn_buy_usd[0]) == 25000.0
    assert float(dummy.acc.bn_bid5_usd[0]) == 99998.0
    assert float(dummy.acc.bn_fsell_liq[0]) == 49900.0
    assert not (all(dummy.stats["binance_depth_connected"]) and all(dummy.stats["binance_market_connected"]))
    mode = "full_numpy"
except ModuleNotFoundError:
    pass

print(json.dumps({"ok": True, "mode": mode}))
`;
  const out = execFileSync('python3', ['-B', '-c', py], {
    encoding: 'utf8',
  });
  assert.equal(JSON.parse(out.trim()).ok, true);
});
