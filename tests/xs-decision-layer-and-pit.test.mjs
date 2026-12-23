import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

import {
  assertShadowOntologyWriteBlocked,
  SHADOW_ETL_SCHEMA_VERSION,
  writeShadowResearchEtlSnapshot,
} from '../research-pipeline/paper_engine/shadow_etl_boundary.mjs';
import {
  buildR36TsmomShadowV3Batches,
  STREAM_NAME as R36_STREAM_NAME,
} from '../research-pipeline/paper_engine/r36_tsmom_shadow_to_v3.mjs';
import { queries as v3Queries } from '../solution-v3/handlers/queries.mjs';

const REPO_ROOT = dirname(dirname(fileURLToPath(import.meta.url)));

function runPy(code) {
  return execFileSync('python3', ['-B', '-c', code], {
    cwd: REPO_ROOT,
    encoding: 'utf8',
    env: { ...process.env, PYTHONDONTWRITEBYTECODE: '1' },
    stdio: ['ignore', 'pipe', 'pipe'],
  }).trim();
}

test('Cost-Aware Portfolio Optimizer fixes R28 10,000x scale invariance, avoids double funding deduction, and reconciles PnL', () => {
  const out = runPy(`
import ast, json, math, pathlib, sys
sys.path.insert(0, 'research-pipeline')

try:
    import numpy as np
except ImportError:
    print('SKIP_NO_NUMPY')
    raise SystemExit(0)

from lib.weak_signal_optimizer import (
    apply_return_calibrator,
    fit_causal_return_calibrator,
    optimize_cost_aware_weights,
    simulate_cost_aware_xs_portfolio,
)

# Extract legacy R28 functions to verify the exact 36-symbol flat-price diagnostic side-by-side
src = pathlib.Path('research-pipeline/pipeline_worker_r28_xs_dl_foundry.py').read_text()
tree = ast.parse(src)
ns = {'np': np, 'math': math}
for node in tree.body:
    if isinstance(node, ast.FunctionDef) and node.name in ('build_dollar_neutral_target_weights', 'simulate_xs_portfolio'):
        exec(compile(ast.Module([node], []), '<r28>', 'exec'), ns)

nsym, nbars = 36, 10
rv = np.full((nsym, nbars), 25.0, dtype=np.float32)
close_flat = np.full((nsym, nbars), 100.0, dtype=np.float64)
fb_zero = np.zeros((nsym, nbars), dtype=np.float64)
unit_pattern = np.array([1.0 if i < 18 else -1.0 for i in range(nsym)], dtype=np.float32)[:, None] * np.ones((1, nbars), dtype=np.float32)

# 1. Reproduce legacy scale invariance: score=0.01 and score=100 produce identical 35% smoothed gross and identical fee loss
leg_001_4 = ns['simulate_xs_portfolio'](0.01 * unit_pattern, rv, close_flat, fb_zero, rebal_hours=8, smooth=0.35, fee_rt_bps=4.0)
leg_100_4 = ns['simulate_xs_portfolio'](100.0 * unit_pattern, rv, close_flat, fb_zero, rebal_hours=8, smooth=0.35, fee_rt_bps=4.0)
assert abs(leg_001_4['ret_pct'] - leg_100_4['ret_pct']) < 1e-9 and leg_001_4['ret_pct'] < -0.01

# 2. Cost-Aware Optimizer with causal calibrator:
#    - score=0    -> 0% gross, 0.000% PnL
#    - score=0.01 -> expected edge (0.01 bp) < 2bp/5.5bp cost hurdle -> chooses NO_TRADE (0% gross, 0.000% PnL!)
#    - score=100  -> expected edge clears cost + uncertainty hurdle -> scales gross > 0% cleanly!
cal = {
    'slope_horizon_bps_per_unit': 3.0,
    'step_scale': 0.333333,
    'effective_slope_step_bps': 1.0,
    'residual_mad_bps': 15.0,
    'oof_ic': 0.06,
    'max_abs_mu_bps': 200.0,
    'funding_already_deducted_in_target': True,
}
for fee_rt in (4.0, 11.0):
    ca_zero = simulate_cost_aware_xs_portfolio(0.0 * unit_pattern, rv, close_flat, fb_zero, cal, rebal_hours=8, fee_rt_bps=fee_rt)
    ca_weak = simulate_cost_aware_xs_portfolio(0.01 * unit_pattern, rv, close_flat, fb_zero, cal, rebal_hours=8, fee_rt_bps=fee_rt)
    ca_strong = simulate_cost_aware_xs_portfolio(100.0 * unit_pattern, rv, close_flat, fb_zero, cal, rebal_hours=8, fee_rt_bps=fee_rt)
    assert ca_zero['avg_gross_leverage'] == 0.0 and ca_zero['ret_pct'] == 0.0
    assert ca_weak['avg_gross_leverage'] == 0.0 and ca_weak['ret_pct'] == 0.0 and ca_weak['fee_drag_pct'] == 0.0, f'weak sub-cost score traded unnecessarily: {ca_weak}'
    assert ca_strong['avg_gross_leverage'] > 0.25 and ca_strong['n_rebalances'] >= 1, f'strong score failed to allocate: {ca_strong}'

# 3. Fail-closed guard against double funding deduction
bad_cal = dict(cal, funding_already_deducted_in_target=False)
try:
    apply_return_calibrator(unit_pattern[:, 0], rv[:, 0], bad_cal)
    raise AssertionError('expected missing funding contract rejection')
except ValueError as e:
    assert 'funding_already_deducted_in_target' in str(e)

# 4. Negative OOF IC clamps calibrated slope to 0.0 -> zero trading fail-closed
rng = np.random.default_rng(42)
s_inv = rng.normal(0.0, 1.0, (20, 60))
y_inv = -5.0 * s_inv
cal_inv = fit_causal_return_calibrator(s_inv, y_inv, horizon_hours=24.0, rebal_hours=8.0)
assert cal_inv['effective_slope_step_bps'] == 0.0
sim_inv = simulate_cost_aware_xs_portfolio(100.0 * unit_pattern, rv, close_flat, fb_zero, cal_inv, rebal_hours=8, fee_rt_bps=6.0)
assert sim_inv['avg_gross_leverage'] == 0.0 and sim_inv['n_rebalances'] == 0

# 5. extra_slippage_one_way_bps is deducted from simulated cashflows even when fee_rt_bps == 0
sim_extra_slip = simulate_cost_aware_xs_portfolio(
    100.0 * unit_pattern, rv, close_flat, fb_zero, cal,
    rebal_hours=8, fee_rt_bps=0.0, extra_slippage_one_way_bps=3.0,
)
assert sim_extra_slip['fee_drag_pct'] > 0.02 and sim_extra_slip['ret_pct'] < -0.02, f'extra slippage not deducted from equity: {sim_extra_slip}'

# 6. Non-tradable missing-price symbols are excluded INSIDE the dollar-neutral constraint (sum(w) == 0 exact!)
w_tr = optimize_cost_aware_weights(
    mu_step_bps=np.array([40.0, 0.0, -20.0, -20.0]),
    cov_step_bps2=np.diag([400.0, 400.0, 400.0, 400.0]),
    w_current=np.zeros(4),
    one_way_cost_bps=2.0,
    tradable_mask=np.array([True, False, True, True]),
    max_weight=0.25,
)['weights']
assert w_tr[1] == 0.0 and abs(float(np.sum(w_tr))) < 1e-10 and w_tr[0] > 0.0, f'non-tradable symbol broke dollar neutrality: {w_tr}'

print('OPTIMIZER_OK')
`);
  assert.ok(out === 'OPTIMIZER_OK' || out === 'SKIP_NO_NUMPY', `unexpected output: ${out}`);
});

test('Purged Inner-CV Ridge, Historical Weak-Factor Triage, and Consistent PolicyBundleV1 Export enforce anti-leakage & NO_PROMOTION', () => {
  const out = runPy(`
import ast, json, pathlib, sys, tempfile
sys.path.insert(0, 'research-pipeline')

try:
    import numpy as np
except ImportError:
    print('SKIP_NO_NUMPY')
    raise SystemExit(0)

from lib.weak_signal_optimizer import (
    build_policy_bundle_v1,
    build_purged_inner_splits,
    evaluate_incremental_factor_ablation,
    fit_purged_cv_xs_ridge,
    triage_historical_factors,
)

# 1. Purged inner splits strictly stay within [tr_lo, tr_hi) with >= 24h purge gap
splits = build_purged_inner_splits(168, 1704, purge_hours=24, n_splits=3)
assert len(splits) == 3
for itr_lo, itr_hi, iv_lo, iv_hi in splits:
    assert itr_lo == 168 and itr_hi > itr_lo
    assert iv_lo - itr_hi >= 24, f'purge gap violated: {itr_hi} -> {iv_lo}'
    assert iv_hi <= 1704, f'inner split leaked past tr_hi=1704: {iv_hi}'

# 2. Dynamic Ridge adapts lambda across high-noise weak signals and produces strictly causal OOF predictions
rng = np.random.default_rng(7)
nsym, nb, nf = 16, 720, 24
X = rng.normal(0.0, 1.0, (nsym, nb, nf)).astype(np.float32)
true_w = np.zeros((nf, 3), dtype=np.float32)
true_w[:6, :] = 2.5
noise = rng.normal(0.0, 45.0, (nsym, nb, 3)).astype(np.float32)
Y = (X @ true_w) + noise
Y -= Y.mean(axis=0, keepdims=True)
fit = fit_purged_cv_xs_ridge(X, Y, tr_lo=0, tr_hi=520, purge_hours=24)
assert fit['weights'].shape == (nf, 3)
assert len(fit['selected_lambdas']) == 3
assert all(lam >= 50.0 for lam in fit['selected_lambdas']), f'expected strong shrinkage under weak SNR, got {fit["selected_lambdas"]}'

# 3. Historical weak-factor triage quarantines lookahead/unrepaired timestamps and admits weak/collinear/regime factors
reg_sig = np.linspace(-1.0, 1.0, nb)
triaged = triage_historical_factors([
    {'factor_id': 'f_weak_1', 'failure_reason': 'weak_standalone', 'values': rng.normal(0, 1, (nsym, nb))},
    {'factor_id': 'f_subcost_1', 'failure_reason': 'sub_cost_standalone', 'values': rng.normal(0, 1, (nsym, nb))},
    {'factor_id': 'f_coll_a', 'failure_reason': 'collinear_cluster', 'cluster_id': 'mom_cluster', 'values': rng.normal(0, 1, (nsym, nb))},
    {'factor_id': 'f_coll_b', 'failure_reason': 'collinear_cluster', 'cluster_id': 'mom_cluster', 'values': rng.normal(0, 1, (nsym, nb))},
    {'factor_id': 'f_regime', 'failure_reason': 'regime_conditional', 'values': rng.normal(0, 1, (nsym, nb))},
    {'factor_id': 'f_leak', 'failure_reason': 'lookahead_contaminated', 'values': Y[:, :, 2]},
    {'factor_id': 'f_bad_ts', 'failure_reason': 'timestamp_corrupted', 'timestamp_repaired': False, 'values': rng.normal(0, 1, (nsym, nb))},
    {'factor_id': 'f_fixed_ts', 'failure_reason': 'timestamp_corrupted', 'timestamp_repaired': True, 'pit_verified': True, 'values': rng.normal(0, 1, (nsym, nb))},
], regime_signal=reg_sig)

admitted_ids = [m['factor_id'] for m in triaged['admitted']]
quarantined_ids = [m['factor_id'] for m in triaged['quarantined']]
assert admitted_ids == ['f_weak_1', 'f_subcost_1', 'f_coll_a', 'f_coll_b', 'f_regime', 'f_fixed_ts']
assert quarantined_ids == ['f_leak', 'f_bad_ts']
assert triaged['feature_tensor'].shape == (nsym, nb, 6)
# Collinear cluster of 2 receives 1.5 * 2 = 3.0x penalty
coll_pens = [m['shrinkage_multiplier'] for m in triaged['admitted'] if m['factor_id'].startswith('f_coll_')]
assert coll_pens == [3.0, 3.0]

# Incremental ablation runs cleanly respecting 24h purge gap
close_syn = 100.0 * np.exp(np.cumsum(rng.normal(0.0, 0.003, (nsym, nb)), axis=1))
rv_syn = np.full((nsym, nb), 30.0, dtype=np.float32)
fb_syn = np.zeros((nsym, nb), dtype=np.float64)
ablation = evaluate_incremental_factor_ablation(
    X, triaged['feature_tensor'], Y, rv_syn, close_syn, fb_syn,
    tr_lo=0, tr_hi=480, eval_lo=510, eval_hi=700,
    extra_penalties=triaged['feature_penalties'], purge_hours=24, fee_rt_bps=6.0,
)
assert 'delta_net_sharpe' in ablation and 'retain_factor_group' in ablation

# 4. Consistent PolicyBundleV1 export in pipeline_worker_r28_xs_dl_foundry.py:
#    Extract export_r28_policy_artifacts via AST (no torch/CUDA needed!) and verify:
#      (a) Ridge winning -> exports Ridge .npz, NEVER Transformer!
#      (b) Failing validation net Sharpe/return -> emits NO_PROMOTION with 0 weight files!
r28_src = pathlib.Path('research-pipeline/pipeline_worker_r28_xs_dl_foundry.py').read_text()
r28_tree = ast.parse(r28_src)
r28_ns = {
    'Path': pathlib.Path, 'np': np, 'json': json, 'hashlib': __import__('hashlib'),
    'shutil': __import__('shutil'),
    'build_policy_bundle_v1': build_policy_bundle_v1,
}
for node in r28_tree.body:
    if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id in ('N_RAW_FEATS', 'SEQ_LEN', 'HORIZONS', 'SEALED_HOLDOUT_FROM', 'DATA_T0_UTC', 'DATA_T1_UTC', 'SYMBOLS_36') for t in node.targets):
        exec(compile(ast.Module([node], []), '<r28>', 'exec'), r28_ns)
    elif isinstance(node, ast.FunctionDef) and node.name in ('sha256_file', 'export_r28_policy_artifacts'):
        exec(compile(ast.Module([node], []), '<r28>', 'exec'), r28_ns)

raw_states = {
    'arm0b_purged_cv_xs_ridge': {'weights': np.ones((52, 3), np.float32), 'lambdas': [500.0, 1500.0, 1500.0]},
    'arm3_xs_asset_transformer_3seed': {'state_dicts': {'xstfm_s42': {'head.weight': np.ones((3, 4), np.float32)}}},
}
evals_ridge_wins = {
    'arm0b_purged_cv_xs_ridge': {
        'model_family': 'ridge_purged_inner_cv',
        'val_net_metrics_6bp': {'ret_pct': 3.2, 'sharpe': 1.65, 'max_dd_pct': 2.4},
        'blind_oos_net_metrics_6bp': {'ret_91d_pct': 5.1, 'mean_fold_sharpe': 1.42},
        'calibrator': {'effective_slope_step_bps': 0.85, 'residual_mad_bps': 14.0, 'max_abs_mu_bps': 200.0, 'funding_already_deducted_in_target': True},
        'optimizer_policy': {'rebal_hours': 8, 'max_weight': 0.12, 'max_gross_leverage': 1.0},
    },
    'arm3_xs_asset_transformer_3seed': {
        'model_family': 'xs_asset_transformer_3seed',
        'val_net_metrics_6bp': {'ret_pct': 0.4, 'sharpe': 0.35, 'max_dd_pct': 4.8},
        'blind_oos_net_metrics_6bp': {'ret_91d_pct': 9.9, 'mean_fold_sharpe': 2.9},  # higher blind OOS MUST NOT override purged val winner!
        'calibrator': {'effective_slope_step_bps': 0.5, 'residual_mad_bps': 18.0, 'max_abs_mu_bps': 200.0, 'funding_already_deducted_in_target': True},
        'optimizer_policy': {'rebal_hours': 8, 'max_weight': 0.12, 'max_gross_leverage': 1.0},
    },
}

with tempfile.TemporaryDirectory() as td:
    bdir = pathlib.Path(td) / 'bundle_ridge'
    res_win = r28_ns['export_r28_policy_artifacts'](
        bdir, study_id='r28-test', verified_ds='9' * 64, seeds=[42, 137, 2026],
        candidate_evaluations=evals_ridge_wins, raw_model_state_by_arm=raw_states,
    )
    pb = res_win['policy_bundle']
    assert pb['promotion_status'] == 'PROMOTED_TO_SHADOW_CANDIDATE' and pb['promotable'] is True
    assert pb['winning_arm'] == 'arm0b_purged_cv_xs_ridge'
    assert 'r28_arm0b_purged_cv_xs_ridge_weights.npz' in pb['winning_artifact_files']
    assert not (bdir / 'r28_xs_asset_transformer_3seed.npz').exists(), 'losing Transformer weights must not be exported!'

    # Negative run -> NO_PROMOTION fail-closed
    bdir_neg = pathlib.Path(td) / 'bundle_neg'
    evals_neg = {
        'arm0b_purged_cv_xs_ridge': {
            **evals_ridge_wins['arm0b_purged_cv_xs_ridge'],
            'val_net_metrics_6bp': {'ret_pct': -1.2, 'sharpe': -0.8, 'max_dd_pct': 6.0},
        },
    }
    # Rerunning NO_PROMOTION in the SAME directory must wipe stale previous weights cleanly!
    res_neg = r28_ns['export_r28_policy_artifacts'](
        bdir, study_id='r28-neg', verified_ds='9' * 64, seeds=[42],
        candidate_evaluations=evals_neg, raw_model_state_by_arm=raw_states,
    )
    pb_neg = res_neg['policy_bundle']
    assert pb_neg['promotion_status'] == 'NO_PROMOTION' and pb_neg['promotable'] is False
    assert pb_neg['winning_arm'] is None and pb_neg['winning_artifact_files'] == {}
    assert list(p.name for p in bdir.iterdir() if p.suffix == '.npz') == [], 'stale weights survived rerun in same directory!'

print('RIDGE_AND_BUNDLE_OK')
`);
  assert.ok(out === 'RIDGE_AND_BUNDLE_OK' || out === 'SKIP_NO_NUMPY', `unexpected output: ${out}`);
});

test('Strict PIT Relational Feature Pipeline blocks +30s future events, blocks +1h late-ingested events, and avoids selection bias', () => {
  const out = runPy(`
import math, sys
sys.path.insert(0, 'research-pipeline')

try:
    import numpy as np
except ImportError:
    print('SKIP_NO_NUMPY')
    raise SystemExit(0)

from lib.pit_relational_features import extract_pit_relational_feature_panel

underlyings = [
    {'underlyingId': 'und:btc', 'symbol': 'BTC'},
    {'underlyingId': 'und:pepe', 'symbol': 'PEPE'},
]
venues = [
    {'venueId': 'ven:bybit', 'venueCode': 'bybit', 'status': 'active'},
    {'venueId': 'ven:binance', 'venueCode': 'binance', 'status': 'active'},
]
instruments = [
    {'instrumentId': 'inst:bybit:perp:btc', 'underlyingRef': 'und:btc', 'productKind': 'perpetual'},
    {'instrumentId': 'inst:binance:perp:btc', 'underlyingRef': 'und:btc', 'productKind': 'perpetual'},
    {'instrumentId': 'inst:binance:spot:btc', 'underlyingRef': 'und:btc', 'productKind': 'spot'},
    {'instrumentId': 'inst:bybit:perp:1000pepe', 'underlyingRef': 'und:pepe', 'productKind': 'perpetual', 'derivativeSpec': {'contractMultiplier': '1000'}},
    {'instrumentId': 'inst:binance:perp:pepe', 'underlyingRef': 'und:pepe', 'productKind': 'perpetual'},
]
markets = [
    {'marketId': 'mkt:bybit:btc', 'venueRef': 'ven:bybit', 'instrumentRef': 'inst:bybit:perp:btc', 'venueSymbol': 'BTCUSDT', 'status': 'trading'},
    {'marketId': 'mkt:binance:btc', 'venueRef': 'ven:binance', 'instrumentRef': 'inst:binance:perp:btc', 'venueSymbol': 'BTCUSDT', 'status': 'trading'},
    {'marketId': 'mkt:binance:spot:btc', 'venueRef': 'ven:binance', 'instrumentRef': 'inst:binance:spot:btc', 'venueSymbol': 'BTCUSDT', 'status': 'trading'},
    {'marketId': 'mkt:bybit:1000pepe', 'venueRef': 'ven:bybit', 'instrumentRef': 'inst:bybit:perp:1000pepe', 'venueSymbol': 'PEPEPERP', 'status': 'trading'},
    {'marketId': 'mkt:binance:pepe', 'venueRef': 'ven:binance', 'instrumentRef': 'inst:binance:perp:pepe', 'venueSymbol': 'PEPEUSDT', 'status': 'trading'},
]

as_of = '2026-11-15T12:00:00Z'
regimes = [
    # 1. Valid PIT baseline quotes arriving BEFORE as_of (including short-horizon negative net-edge pair: 1h -22bp, 24h +24bp)
    {
        'marketRef': 'mkt:bybit:btc',
        'eventAt': '2026-11-15T11:59:00Z',
        'ingestedAt': '2026-11-15T11:59:02Z',
        'bidPrice': 89990.0, 'askPrice': 90010.0,
        'fundingIntervalHours': 8, 'fundingRateBpsPerHour': 0.5,
        'nextFundingAt': '2026-11-15T16:00:00Z',
        'pricingSurface': {'volume24hUsd': 2_000_000_000},
    },
    {
        'marketRef': 'mkt:binance:btc',
        'eventAt': '2026-11-15T11:59:00Z',
        'ingestedAt': '2026-11-15T11:59:02Z',
        'bidPrice': 90020.0, 'askPrice': 90040.0,
        'fundingIntervalHours': 8, 'fundingRateBpsPerHour': 2.0,
        'nextFundingAt': '2026-11-15T16:00:00Z',
        'pricingSurface': {'volume24hUsd': 3_000_000_000},
    },
    {
        'marketRef': 'mkt:binance:spot:btc',
        'eventAt': '2026-11-15T11:59:00Z',
        'ingestedAt': '2026-11-15T11:59:02Z',
        'bidPrice': 89950.0, 'askPrice': 89960.0,
        'pricingSurface': {'volume24hUsd': 1_500_000_000},
    },
    # 2. +30 seconds AFTER as_of (which live triage +60s clock skew accepted!) -> MUST BE EXCLUDED!
    {
        'marketRef': 'mkt:binance:btc',
        'eventAt': '2026-11-15T12:00:30Z',
        'ingestedAt': '2026-11-15T12:00:30Z',
        'bidPrice': 99000.0, 'askPrice': 99010.0,
        'fundingIntervalHours': 8, 'fundingRateBpsPerHour': 99.0,
        'pricingSurface': {'volume24hUsd': 3_000_000_000},
    },
    # 3. Event happened at 11:59:30 (< as_of), BUT arrived 1 hour late via MondayV3 canonical knownAt = 13:00:00Z -> MUST BE EXCLUDED at 12:00:00Z!
    {
        'marketRef': 'mkt:bybit:btc',
        'eventAt': '2026-11-15T11:59:30Z',
        'knownAt': '2026-11-15T13:00:00Z',
        'bidPrice': 81000.0, 'askPrice': 81010.0,
        'fundingIntervalHours': 8, 'fundingRateBpsPerHour': -50.0,
        'pricingSurface': {'volume24hUsd': 2_000_000_000},
    },
    # 4. 1000PEPE vs PEPE multiplier normalization + negative 1h net edge (-22bp) / positive 24h (+24bp) -> MUST BE RETAINED unbiasedly!
    {
        'marketRef': 'mkt:bybit:1000pepe',
        'eventAt': '2026-11-15T11:58:00Z',
        'ingestedAt': '2026-11-15T11:58:01Z',
        'bidPrice': 0.01995, 'askPrice': 0.02005,
        'fundingIntervalHours': 8, 'fundingRateBpsPerHour': 0.5,
        'nextFundingAt': '2026-11-15T16:00:00Z',
        'pricingSurface': {'volume24hUsd': 100_000_000},
    },
    {
        'marketRef': 'mkt:binance:pepe',
        'eventAt': '2026-11-15T11:58:00Z',
        'ingestedAt': '2026-11-15T11:58:01Z',
        'bidPrice': 0.00001998, 'askPrice': 0.00002006,
        'fundingIntervalHours': 4, 'fundingRateBpsPerHour': 2.5,
        'nextFundingAt': '2026-11-15T16:00:00Z',
        'pricingSurface': {'volume24hUsd': 120_000_000},
    },
]

panel_open = extract_pit_relational_feature_panel(
    underlyings=underlyings,
    instruments=instruments,
    markets=markets,
    venues=venues,
    regimes=regimes,
    as_of_timestamps=[as_of, '2026-11-15T13:05:00Z'],
    max_age_seconds=7200,
)
panel = extract_pit_relational_feature_panel(
    underlyings=underlyings,
    instruments=instruments,
    markets=markets,
    venues=venues,
    regimes=regimes,
    settlement_units=[
        {'settlementUnitId': 'su:bybit:usdt', 'custodyVenueRef': 'ven:bybit'},
        {'settlementUnitId': 'su:binance:usdt', 'custodyVenueRef': 'ven:binance'},
    ],
    transfer_corridors=[
        {'corridorId': 'tc:1', 'fromUnitRef': 'su:bybit:usdt', 'toUnitRef': 'su:binance:usdt', 'status': 'paused'},
    ],
    as_of_timestamps=[as_of, '2026-11-15T13:05:00Z'],
    max_age_seconds=7200,
)
assert float(panel['constraint_features'][0, 0, 1]) < float(panel_open['constraint_features'][0, 0, 1]), 'paused SettlementUnit corridor must lower tradability score!'
assert panel['underlying_symbols'] == ['BTC', 'PEPE']
audit = panel['pit_audit']
assert audit['rejected_future_event_count'] >= 1, f'future +30s print was not rejected: {audit}'
assert audit['rejected_late_ingested_count'] >= 1, f'late +1h ingested print was not rejected: {audit}'

# At t=12:00:00Z (idx 0), BTC funding spread MUST be 2.0 - 0.5 = +1.50 bps/hr (neither +99 future nor -50 late packet leaked!)
btc_f_spr_t0 = float(panel['predictive_features'][0, 0, 0])
assert abs(btc_f_spr_t0 - 1.5) < 1e-4, f'PIT leakage in BTC funding spread at 12:00Z: got {btc_f_spr_t0}'
# Spot-perp basis at 12:00Z: (90000 - 89955)/89955 * 1e4 ~= +5.0025 bps
btc_basis_t0 = float(panel['predictive_features'][0, 0, 2])
assert abs(btc_basis_t0 - 5.0025) < 0.05, f'unexpected spot-perp basis: {btc_basis_t0}'

# At t=13:05:00Z (idx 1, AFTER 13:00Z arrival), the late packet (rate=-50) becomes legitimately visible!
btc_f_spr_t1 = float(panel['predictive_features'][0, 1, 0])
assert btc_f_spr_t1 > 50.0, f'late packet did not become visible after its actual ingestedAt: {btc_f_spr_t1}'

# PEPE (idx 1) with 1h -22bp / 24h +24bp is retained unbiasedly and interval mismatch (8h vs 4h = 4h) is captured in constraint[0]
pepe_f_spr = float(panel['predictive_features'][1, 0, 0])
pepe_mismatch_hr = float(panel['constraint_features'][1, 0, 0])
assert abs(pepe_f_spr - 2.0) < 1e-4
assert abs(pepe_mismatch_hr - 4.0) < 1e-4

print('PIT_RELATIONAL_OK')
`);
  assert.ok(out === 'PIT_RELATIONAL_OK' || out === 'SKIP_NO_NUMPY', `unexpected output: ${out}`);
});

test('Shadow runners block live MondayV3 Ontology stream writes fail-closed and redirect snapshots to Research ETL', () => {
  for (const relPath of [
    'research-pipeline/paper_engine/tokyo_r30_shadow_to_v3.mjs',
    'research-pipeline/paper_engine/tokyo_r31_shadow_to_v3.mjs',
    'research-pipeline/paper_engine/r36_tsmom_shadow_to_v3.mjs',
  ]) {
    const code = readFileSync(join(REPO_ROOT, relPath), 'utf8');
    assert.equal(
      code.includes('/ontology/services/submit_stream_batch'),
      false,
      `${relPath} must not contain live Ontology submit_stream_batch writes`,
    );
  }

  const nowIso = '2026-12-21T00:15:00.000Z';
  const built = buildR36TsmomShadowV3Batches(
    {
      host: 'monday-control-plane-gcp',
      r36Shadow: {
        codeSha256: 'a'.repeat(64),
        status: {
          schema: 'monday.r36_tsmom_shadow_status.v1',
          service: 'monday-r36-tsmom-shadow',
          study_id: 'gov:study:lowfreq-4h-72h-directional-carry-202612',
          sealed_review_id: 'gov:study:sealed-holdout-dual-engine-final-202612',
          mode: 'SHADOW_ONLY_ZERO_REAL_MONEY',
          started_at: '2026-12-21T00:00:00.000Z',
          updated_at: nowIso,
          tick_count: 2,
          parity_proof_max_abs_err: 0.0,
          universe: ['BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'BNBUSDT', 'XRPUSDT', 'DOGEUSDT', 'ADAUSDT', 'AVAXUSDT'],
          rebal_hours: 12,
          target_vol_ann: 0.2,
          deadband_weight: 0.005,
          feed_health: {
            bybit_rest_ok: true,
            valid_syms: 8,
            total_syms: 8,
            min_bars_ready: 380,
            latest_closed_bar_utc: '2026-12-21T00:00:00.000Z',
            bar_lag_sec: 60,
            armed: true,
            errors: [],
          },
          books: {
            book0_r36_tsmom_f1_majors: {
              started_at: '2026-12-21T00:00:00.000Z',
              equity_usd: 1002.0,
              equity_taker_usd: 1001.5,
              ret_pct: 0.2,
              max_dd_pct: 0.05,
              rebalance_count: 1,
              trade_leg_count: 4,
              gross_leverage: 0.25,
              net_exposure: 0.0,
              halted_reason: null,
            },
            book1_r36_tsmom_f5_long_cash: {
              started_at: '2026-12-21T00:00:00.000Z',
              equity_usd: 1000.0,
              equity_taker_usd: 1000.0,
              ret_pct: 0.0,
              max_dd_pct: 0.0,
              rebalance_count: 1,
              trade_leg_count: 0,
              gross_leverage: 0.0,
              net_exposure: 0.0,
              halted_reason: null,
            },
          },
        },
        rebalances: [],
      },
    },
    Date.parse('2026-12-21T00:16:00.000Z'),
  );

  // Attempting to push simulated shadow portfolios/mandates/telemetry to ontology-v3 throws fail-closed
  assert.throws(
    () => assertShadowOntologyWriteBlocked(built, { sink: 'ontology-v3', stream: R36_STREAM_NAME }),
    /Ontology storage boundary violation/,
  );

  const dir = mkdtempSync(join(tmpdir(), 'shadow-etl-test-'));
  try {
    const receipt = writeShadowResearchEtlSnapshot(built, {
      stream: R36_STREAM_NAME,
      etlDir: dir,
      host: 'monday-control-plane-gcp',
    });
    assert.equal(receipt.ok, true);
    assert.equal(receipt.sink, 'research-etl');
    assert.equal(receipt.ontologyWriteBlocked, true);
    assert.ok(existsSync(receipt.snapshotPath));
    const saved = JSON.parse(readFileSync(receipt.snapshotPath, 'utf8'));
    assert.equal(saved.schemaVersion, SHADOW_ETL_SCHEMA_VERSION);
    assert.equal(saved.snapshotDigest, receipt.snapshotDigest);
    assert.equal(saved.batches.PortfolioSource.length, 2);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('contracts/monday-runtime-bundle.v1.schema.json defines XsPolicy matching Rust RuntimeXsPolicyStrategy', () => {
  const schema = JSON.parse(
    readFileSync(join(REPO_ROOT, 'contracts/monday-runtime-bundle.v1.schema.json'), 'utf8'),
  );
  assert.ok(schema.$defs.allowedIntentType.enum.includes('LoadAllocatorPolicy'));
  assert.ok(schema.$defs.runtimeXsPolicyStrategy);
  assert.ok(schema.$defs.frozenXsAllocatorPolicyV1);
  assert.equal(
    schema.$defs.xsReturnCalibratorV1.properties.funding_already_deducted_in_target.const,
    true,
  );
  const hasXsVariant = schema.$defs.runtimeArtifact.oneOf.some(
    (entry) => Array.isArray(entry.required) && entry.required.includes('XsPolicy'),
  );
  assert.equal(hasXsVariant, true);
});

test('MondayV3 ScanCrossVenueFundingOpportunities blocks +30s future events, +1h late-ingested quotes, and negative 1h horizon edges under PIT', async () => {
  const asOf = '2026-11-15T12:00:00.000Z';
  const tables = {
    Underlying: [{ ref: { id: 'u:btc' }, properties: { underlyingId: 'u:btc', symbol: 'BTC' } }],
    ExecutionVenue: [
      { ref: { id: 'v:bn' }, properties: { venueId: 'v:bn', venueCode: 'binance', status: 'active' } },
      { ref: { id: 'v:bb' }, properties: { venueId: 'v:bb', venueCode: 'bybit', status: 'active' } },
    ],
    Instrument: [
      { ref: { id: 'i:bn:btc' }, properties: { instrumentId: 'i:bn:btc', underlyingRef: 'u:btc', productKind: 'perpetual' } },
      { ref: { id: 'i:bb:btc' }, properties: { instrumentId: 'i:bb:btc', underlyingRef: 'u:btc', productKind: 'perpetual' } },
    ],
    Market: [
      { ref: { id: 'm:bn:btc' }, properties: { marketId: 'm:bn:btc', venueRef: 'v:bn', instrumentRef: 'i:bn:btc', venueSymbol: 'BTCUSDT', feePpm: 500, status: 'trading' } },
      { ref: { id: 'm:bb:btc' }, properties: { marketId: 'm:bb:btc', venueRef: 'v:bb', instrumentRef: 'i:bb:btc', venueSymbol: 'BTCUSDT', feePpm: 500, status: 'trading' } },
    ],
    MarketRegime: [
      {
        ref: { id: 'r:bn:valid' },
        properties: {
          marketRef: 'm:bn:btc',
          eventAt: '2026-11-15T11:59:00.000Z',
          ingestedAt: '2026-11-15T11:59:01.000Z',
          bidPrice: 89995,
          askPrice: 90005,
          fundingIntervalHours: 8,
          fundingRateBpsPerHour: -0.5,
          pricingSurface: { volume24hUsd: 50_000_000 },
        },
      },
      {
        ref: { id: 'r:bb:valid' },
        properties: {
          marketRef: 'm:bb:btc',
          eventAt: '2026-11-15T11:59:00.000Z',
          ingestedAt: '2026-11-15T11:59:01.000Z',
          bidPrice: 89995,
          askPrice: 90005,
          fundingIntervalHours: 8,
          fundingRateBpsPerHour: 1.5,
          pricingSurface: { volume24hUsd: 50_000_000 },
        },
      },
      // +30s future print -> MUST BE EXCLUDED on historical asOf!
      {
        ref: { id: 'r:bb:future30s' },
        properties: {
          marketRef: 'm:bb:btc',
          eventAt: '2026-11-15T12:00:30.000Z',
          ingestedAt: '2026-11-15T12:00:30.000Z',
          bidPrice: 89995,
          askPrice: 90005,
          fundingIntervalHours: 8,
          fundingRateBpsPerHour: 50.0,
          pricingSurface: { volume24hUsd: 50_000_000 },
        },
      },
      // Event before asOf (11:59:40Z), arrived 1h late via canonical `knownAt` (13:00:00Z) -> MUST BE EXCLUDED!
      {
        ref: { id: 'r:bn:late1h' },
        properties: {
          marketRef: 'm:bn:btc',
          eventAt: '2026-11-15T11:59:40.000Z',
          knownAt: '2026-11-15T13:00:00.000Z',
          bidPrice: 89995,
          askPrice: 90005,
          fundingIntervalHours: 8,
          fundingRateBpsPerHour: -40.0,
          pricingSurface: { volume24hUsd: 50_000_000 },
        },
      },
    ],
  };
  const objects = {
    async query({ type }) {
      return { items: tables[type] ?? [], nextPageToken: null };
    },
  };

  // 24h scan sees ONLY the 11:59:00Z valid pair (grossSpread = 2.0 bps/h, net24h > 0), ignoring +30s future and +1h late packets
  const res24 = await v3Queries.ScanCrossVenueFundingOpportunities(
    { asOf, holdingHours: 24, minNetEdge24hBps: 0 },
    { objects },
  );
  assert.equal(res24.opportunities.length, 1);
  assert.equal(res24.opportunities[0].grossSpreadBpsPerHour, 2);

  // 1h strictPit scan (1h net edge ~ -21 bps < 0, even though 24h net edge is +25 bps) excludes the losing 1h trade!
  const res1hStrict = await v3Queries.ScanCrossVenueFundingOpportunities(
    { asOf, holdingHours: 1, minNetEdge24hBps: 0, strictPit: true },
    { objects },
  );
  assert.equal(res1hStrict.opportunities.length, 0);
});
