import assert from 'node:assert/strict';
import { holdTestSlot } from '../scripts/test-slot.mjs';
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

holdTestSlot();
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

  // 1h scan EVEN WITHOUT strictPit: true (default mode) excludes the -21 bps 1h loser!
  const res1hDefault = await v3Queries.ScanCrossVenueFundingOpportunities(
    { asOf, holdingHours: 1, minNetEdge24hBps: 0 },
    { objects },
  );
  assert.equal(res1hDefault.opportunities.length, 0);

  // Default live-clock mode (NO asOf, NO strictPit) ALSO enforces 0ms future tolerance on +30s eventAt and +1h late knownAt!
  const nowMs = Date.now();
  const liveTables = {
    ...tables,
    MarketRegime: [
      {
        ref: { id: 'r:bn:now' },
        properties: {
          marketRef: 'm:bn:btc',
          eventAt: new Date(nowMs - 20_000).toISOString(),
          knownAt: new Date(nowMs - 15_000).toISOString(),
          bidPrice: 89995,
          askPrice: 90005,
          fundingIntervalHours: 8,
          fundingRateBpsPerHour: -0.5,
          pricingSurface: { volume24hUsd: 50_000_000 },
        },
      },
      {
        ref: { id: 'r:bb:now' },
        properties: {
          marketRef: 'm:bb:btc',
          eventAt: new Date(nowMs - 20_000).toISOString(),
          knownAt: new Date(nowMs - 15_000).toISOString(),
          bidPrice: 89995,
          askPrice: 90005,
          fundingIntervalHours: 8,
          fundingRateBpsPerHour: 1.5,
          pricingSurface: { volume24hUsd: 50_000_000 },
        },
      },
      {
        ref: { id: 'r:bb:future30s-live' },
        properties: {
          marketRef: 'm:bb:btc',
          eventAt: new Date(nowMs + 30_000).toISOString(),
          knownAt: new Date(nowMs + 30_000).toISOString(),
          bidPrice: 89995,
          askPrice: 90005,
          fundingIntervalHours: 8,
          fundingRateBpsPerHour: 99.0,
          pricingSurface: { volume24hUsd: 50_000_000 },
        },
      },
      {
        ref: { id: 'r:bn:late1h-live' },
        properties: {
          marketRef: 'm:bn:btc',
          eventAt: new Date(nowMs - 10_000).toISOString(),
          knownAt: new Date(nowMs + 3_600_000).toISOString(),
          bidPrice: 89995,
          askPrice: 90005,
          fundingIntervalHours: 8,
          fundingRateBpsPerHour: -99.0,
          pricingSurface: { volume24hUsd: 50_000_000 },
        },
      },
    ],
  };
  const liveObjects = {
    async query({ type }) {
      return { items: liveTables[type] ?? [], nextPageToken: null };
    },
  };
  const liveRes24 = await v3Queries.ScanCrossVenueFundingOpportunities(
    { holdingHours: 24, minNetEdge24hBps: 0 },
    { objects: liveObjects },
  );
  assert.equal(liveRes24.opportunities.length, 1);
  assert.equal(liveRes24.opportunities[0].grossSpreadBpsPerHour, 2, 'Default live scan must exclude +30s future and +1h late arrival observations');

  // Unified Instrument(PEPE-USD, contractMultiplier='1') with venue-specific Market.contractSpec ('1000' vs '1')
  // normalizes 0.01 / 1000 == 0.00001 / 1 and discovers the cross-venue funding opportunity
  const pepeTables = {
    Underlying: [{ ref: { id: 'src:underlying:PEPE' }, properties: { underlyingId: 'src:underlying:PEPE', symbol: 'PEPE' } }],
    ExecutionVenue: [
      { ref: { id: 'src:market:binance' }, properties: { venueId: 'src:market:binance', venueCode: 'binance', status: 'active' } },
      { ref: { id: 'src:market:bitget' }, properties: { venueId: 'src:market:bitget', venueCode: 'bitget', status: 'active' } },
    ],
    Instrument: [
      {
        ref: { id: 'src:instrument:perpetual:PEPE-USD' },
        properties: {
          instrumentId: 'src:instrument:perpetual:PEPE-USD',
          underlyingRef: 'src:underlying:PEPE',
          productKind: 'perpetual',
          derivativeSpec: { underlyingAssetId: 'PEPE', settlementAssetId: 'USD', payoff: 'linear', contractMultiplier: '1' },
        },
      },
    ],
    Market: [
      {
        ref: { id: 'src:market:mkt:binance:perp:1000PEPEUSDT' },
        properties: {
          marketId: 'src:market:mkt:binance:perp:1000PEPEUSDT',
          venueRef: 'src:market:binance',
          instrumentRef: 'src:instrument:perpetual:PEPE-USD',
          venueSymbol: '1000PEPEUSDT',
          feePpm: 500,
          status: 'trading',
          contractSpec: { contractMultiplier: '1000', settlementAssetId: 'USDT', quoteCurrency: 'USDT', marginMode: 'linear', fundingIntervalSeconds: 28800 },
        },
      },
      {
        ref: { id: 'src:market:mkt:bitget:perp:PEPEUSDT' },
        properties: {
          marketId: 'src:market:mkt:bitget:perp:PEPEUSDT',
          venueRef: 'src:market:bitget',
          instrumentRef: 'src:instrument:perpetual:PEPE-USD',
          venueSymbol: 'PEPEUSDT',
          feePpm: 500,
          status: 'trading',
          contractSpec: { contractMultiplier: '1', settlementAssetId: 'USDT', quoteCurrency: 'USDT', marginMode: 'linear', fundingIntervalSeconds: 28800 },
        },
      },
    ],
    MarketRegime: [
      {
        ref: { id: 'r:bn:pepe' },
        properties: {
          marketRef: 'src:market:mkt:binance:perp:1000PEPEUSDT',
          eventAt: '2026-11-15T11:59:00.000Z',
          knownAt: '2026-11-15T11:59:01.000Z',
          bidPrice: 0.009995,
          askPrice: 0.010005,
          fundingIntervalHours: 8,
          fundingRateBpsPerHour: -1.0,
          pricingSurface: { volume24hUsd: 80_000_000 },
        },
      },
      {
        ref: { id: 'r:bg:pepe' },
        properties: {
          marketRef: 'src:market:mkt:bitget:perp:PEPEUSDT',
          eventAt: '2026-11-15T11:59:00.000Z',
          knownAt: '2026-11-15T11:59:01.000Z',
          bidPrice: 0.000009995,
          askPrice: 0.000010005,
          fundingIntervalHours: 8,
          fundingRateBpsPerHour: 2.5,
          pricingSurface: { volume24hUsd: 60_000_000 },
        },
      },
    ],
  };
  const pepeRes = await v3Queries.ScanCrossVenueFundingOpportunities(
    { asOf, holdingHours: 24, minNetEdge24hBps: 0 },
    {
      objects: {
        async query({ type }) {
          return { items: pepeTables[type] ?? [], nextPageToken: null };
        },
      },
    },
  );
  assert.equal(pepeRes.opportunities.length, 1, 'Unified PEPE-USD with Market.contractSpec 1000x vs 1x must match normalized prices');
  assert.equal(pepeRes.opportunities[0].grossSpreadBpsPerHour, 3.5);

  const liveRes1h = await v3Queries.ScanCrossVenueFundingOpportunities(
    { holdingHours: 1, minNetEdge24hBps: 0 },
    { objects: liveObjects },
  );
  assert.equal(liveRes1h.opportunities.length, 0, 'Default 1h scan must exclude negative 1h net edge even when 24h net edge is positive');
});

test('CompileMandateToRustBundle compiles TargetExposure XsPolicy LoadAllocatorPolicy mandates and blocks live execution fail-closed', async () => {
  const { queries: v3Queries } = await import('../solution-v3/handlers/queries.mjs');
  const sha = 'a'.repeat(64);
  const store = new Map([
    ['ExecutionVenue:src:venue:bybit', {
      ref: { type: 'ExecutionVenue', id: 'src:venue:bybit' },
      properties: { venueId: 'src:venue:bybit', venueCode: 'bybit', exchangeModel: 'cex', status: 'active', capabilities: { supportsPostOnly: true } },
    }],
    ['Instrument:src:inst:perp:btc', {
      ref: { type: 'Instrument', id: 'src:inst:perp:btc' },
      properties: {
        instrumentId: 'src:inst:perp:btc',
        productKind: 'perpetual',
        payoffShape: 'linear',
        derivativeSpec: { underlyingAssetId: 'BTC', settlementAssetId: 'USDT', payoff: 'linear' },
        status: 'trading',
      },
    }],
    ['Instrument:src:inst:perp:eth', {
      ref: { type: 'Instrument', id: 'src:inst:perp:eth' },
      properties: {
        instrumentId: 'src:inst:perp:eth',
        productKind: 'perpetual',
        payoffShape: 'linear',
        derivativeSpec: { underlyingAssetId: 'ETH', settlementAssetId: 'USDT', payoff: 'linear' },
        status: 'trading',
      },
    }],
    ['Instrument:src:inst:perp:sol', {
      ref: { type: 'Instrument', id: 'src:inst:perp:sol' },
      properties: {
        instrumentId: 'src:inst:perp:sol',
        productKind: 'perpetual',
        payoffShape: 'linear',
        derivativeSpec: { underlyingAssetId: 'SOL', settlementAssetId: 'USDT', payoff: 'linear' },
        status: 'trading',
      },
    }],
    ['Market:src:mkt:bybit:btcusdt', {
      ref: { type: 'Market', id: 'src:mkt:bybit:btcusdt' },
      properties: {
        marketId: 'src:mkt:bybit:btcusdt',
        venueRef: 'src:venue:bybit',
        instrumentRef: 'src:inst:perp:btc',
        venueSymbol: 'BTCUSDT',
        status: 'trading',
        precisionSpec: { tickSize: '0.1', lotSize: '0.001', minNotionalUsd: 5 },
      },
    }],
    ['Market:src:mkt:bybit:ethusdt', {
      ref: { type: 'Market', id: 'src:mkt:bybit:ethusdt' },
      properties: {
        marketId: 'src:mkt:bybit:ethusdt',
        venueRef: 'src:venue:bybit',
        instrumentRef: 'src:inst:perp:eth',
        venueSymbol: 'ETHUSDT',
        status: 'trading',
        precisionSpec: { tickSize: '0.01', lotSize: '0.01', minNotionalUsd: 5 },
      },
    }],
    ['PlaybookProgram:gov:prog:r28-xs', {
      ref: { type: 'PlaybookProgram', id: 'gov:prog:r28-xs' },
      properties: {
        programId: 'gov:prog:r28-xs',
        archetype: 'TargetExposure',
        paradigm: 'trend_alpha',
        executionRules: { legFailurePolicy: 'passive_flatten' },
        sealedEvaluationConclusion: 'meets_objectives',
        sealedEvaluationHash: sha,
      },
    }],
    ['RiskPolicy:gov:risk:xs', {
      ref: { type: 'RiskPolicy', id: 'gov:risk:xs' },
      properties: {
        policyId: 'gov:risk:xs',
        allowLiveExecution: true,
        maxOrderNotionalUsd: 250,
        maxAbsDeltaUsd: 500,
        maxSlippageBps: 12,
        dailyKillSwitchPct: -3.0,
      },
    }],
    ['TradingMandate:gov:m:xs-shadow', {
      ref: { type: 'TradingMandate', id: 'gov:m:xs-shadow' },
      properties: {
        mandateId: 'gov:m:xs-shadow',
        programRef: 'gov:prog:r28-xs',
        riskPolicyRef: 'gov:risk:xs',
        environment: 'shadow',
        allocatedCapital: { assetId: 'USDT', amount: '1000' },
        targetMarketRefs: ['src:mkt:bybit:btcusdt', 'src:mkt:bybit:ethusdt'],
        configDigest: sha,
      },
    }],
    ['TradingMandate:gov:m:xs-live', {
      ref: { type: 'TradingMandate', id: 'gov:m:xs-live' },
      properties: {
        mandateId: 'gov:m:xs-live',
        programRef: 'gov:prog:r28-xs',
        riskPolicyRef: 'gov:risk:xs',
        environment: 'live_small',
        marginAccountRefs: ['src:acct:bybit:1'],
        allocatedCapital: { assetId: 'USDT', amount: '1000' },
        targetMarketRefs: ['src:mkt:bybit:btcusdt', 'src:mkt:bybit:ethusdt'],
        configDigest: sha,
      },
    }],
  ]);
  const objects = {
    async read(ref) {
      const hit = store.get(`${ref.type}:${ref.id}`);
      if (!hit) throw new Error(`Not found: ${ref.type}:${ref.id}`);
      return hit;
    },
    async follow() {
      return [];
    },
    async query() {
      return { items: [], nextPageToken: null };
    },
  };

  const shadowCompiled = await v3Queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:m:xs-shadow' } },
    { objects },
  );
  assert.equal(shadowCompiled.compatible, true);
  assert.deepEqual(shadowCompiled.runtimeContract.allowedIntentTypes, ['LoadAllocatorPolicy', 'StartShadow']);
  assert.equal(shadowCompiled.runtimeContract.artifactKind, 'XsPolicy');
  assert.equal(shadowCompiled.runtimeContract.allowLiveExecution, false);
  assert.equal(shadowCompiled.runtimeContract.symbolPrecisions.length, 2);
  assert.equal(shadowCompiled.xsPolicyAllocatorSpec.venue, 'bybit');
  assert.equal(shadowCompiled.xsPolicyAllocatorSpec.market, 'linear');
  assert.equal(shadowCompiled.xsPolicyAllocatorSpec.live_execution_permitted, false);

  // Binance TargetExposure mandate derives market === 'usdm' and preserves explicit 0 risk limits without truthy fallback
  store.set('ExecutionVenue:src:venue:binance', {
    ref: { type: 'ExecutionVenue', id: 'src:venue:binance' },
    properties: { venueId: 'src:venue:binance', venueCode: 'binance', exchangeModel: 'cex', status: 'active', capabilities: { supportsPostOnly: true } },
  });
  store.set('Market:src:mkt:bn:btcusdt', {
    ref: { type: 'Market', id: 'src:mkt:bn:btcusdt' },
    properties: {
      marketId: 'src:mkt:bn:btcusdt',
      venueRef: 'src:venue:binance',
      instrumentRef: 'src:inst:perp:btc',
      venueSymbol: 'BTCUSDT',
      status: 'trading',
      precisionSpec: { tickSize: '0.1', lotSize: '0.001', minNotionalUsd: 5 },
    },
  });
  store.set('Market:src:mkt:bn:ethusdt', {
    ref: { type: 'Market', id: 'src:mkt:bn:ethusdt' },
    properties: {
      marketId: 'src:mkt:bn:ethusdt',
      venueRef: 'src:venue:binance',
      instrumentRef: 'src:inst:perp:eth',
      venueSymbol: 'ETHUSDT',
      status: 'trading',
      precisionSpec: { tickSize: '0.01', lotSize: '0.01', minNotionalUsd: 5 },
    },
  });
  store.set('RiskPolicy:gov:risk:zero-caps', {
    ref: { type: 'RiskPolicy', id: 'gov:risk:zero-caps' },
    properties: {
      policyId: 'gov:risk:zero-caps',
      allowLiveExecution: false,
      maxOrderNotionalUsd: 0,
      maxAbsDeltaUsd: 0,
      maxSlippageBps: 0,
      dailyKillSwitchPct: 0,
    },
  });
  store.set('TradingMandate:gov:m:xs-bn-zero', {
    ref: { type: 'TradingMandate', id: 'gov:m:xs-bn-zero' },
    properties: {
      mandateId: 'gov:m:xs-bn-zero',
      programRef: 'gov:prog:r28-xs',
      riskPolicyRef: 'gov:risk:zero-caps',
      environment: 'shadow',
      allocatedCapital: { assetId: 'USDT', amount: '1000' },
      targetMarketRefs: ['src:mkt:bn:btcusdt', 'src:mkt:bn:ethusdt'],
      configDigest: sha,
    },
  });
  const bnZeroCompiled = await v3Queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:m:xs-bn-zero' } },
    { objects },
  );
  assert.equal(bnZeroCompiled.compatible, true);
  assert.equal(bnZeroCompiled.xsPolicyAllocatorSpec.venue, 'binance');
  assert.equal(bnZeroCompiled.xsPolicyAllocatorSpec.market, 'usdm');
  assert.equal(bnZeroCompiled.xsPolicyAllocatorSpec.starting_balance_usd, 1000);
  assert.equal(bnZeroCompiled.xsPolicyAllocatorSpec.risk.max_symbol_exposure_usd, 0);
  assert.equal(bnZeroCompiled.xsPolicyAllocatorSpec.risk.max_order_notional, 0);
  assert.equal(bnZeroCompiled.xsPolicyAllocatorSpec.risk.max_slippage_bps, 0);
  assert.equal(bnZeroCompiled.xsPolicyAllocatorSpec.risk.daily_kill_switch_pct, 0);

  // Single-symbol universe (only BTCUSDT), missing BTCUSDT benchmark, or duplicate symbols MUST fail closed
  store.set('TradingMandate:gov:m:xs-one-sym', {
    ref: { type: 'TradingMandate', id: 'gov:m:xs-one-sym' },
    properties: {
      mandateId: 'gov:m:xs-one-sym',
      programRef: 'gov:prog:r28-xs',
      riskPolicyRef: 'gov:risk:zero-caps',
      environment: 'shadow',
      allocatedCapital: { assetId: 'USDT', amount: '1000' },
      targetMarketRefs: ['src:mkt:bn:btcusdt'],
      configDigest: sha,
    },
  });
  const oneSymCompiled = await v3Queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:m:xs-one-sym' } },
    { objects },
  );
  assert.equal(oneSymCompiled.compatible, false);
  assert.ok(oneSymCompiled.compatibilityIssues.includes('xs_policy_invalid_universe_size:1'));

  store.set('Market:src:mkt:bn:solusdt', {
    ref: { type: 'Market', id: 'src:mkt:bn:solusdt' },
    properties: {
      marketId: 'src:mkt:bn:solusdt',
      venueRef: 'src:venue:binance',
      instrumentRef: 'src:inst:perp:sol',
      venueSymbol: 'SOLUSDT',
      status: 'trading',
      precisionSpec: { tickSize: '0.01', lotSize: '0.1', minNotionalUsd: 5 },
    },
  });
  store.set('TradingMandate:gov:m:xs-no-btc', {
    ref: { type: 'TradingMandate', id: 'gov:m:xs-no-btc' },
    properties: {
      mandateId: 'gov:m:xs-no-btc',
      programRef: 'gov:prog:r28-xs',
      riskPolicyRef: 'gov:risk:zero-caps',
      environment: 'shadow',
      allocatedCapital: { assetId: 'USDT', amount: '1000' },
      targetMarketRefs: ['src:mkt:bn:ethusdt', 'src:mkt:bn:solusdt'],
      configDigest: sha,
    },
  });
  const noBtcCompiled = await v3Queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:m:xs-no-btc' } },
    { objects },
  );
  assert.equal(noBtcCompiled.compatible, false);
  assert.ok(noBtcCompiled.compatibilityIssues.includes('xs_policy_requires_btcusdt_benchmark:gov:m:xs-no-btc'));

  // Non-USD allocatedCapital denomination or non-positive amount MUST fail closed instead of deriving bogus USD limits
  store.set('TradingMandate:gov:m:xs-eth-cap', {
    ref: { type: 'TradingMandate', id: 'gov:m:xs-eth-cap' },
    properties: {
      mandateId: 'gov:m:xs-eth-cap',
      programRef: 'gov:prog:r28-xs',
      riskPolicyRef: 'gov:risk:xs',
      environment: 'shadow',
      allocatedCapital: { assetId: 'ETH', amount: '10' },
      targetMarketRefs: ['src:mkt:bybit:btcusdt', 'src:mkt:bybit:ethusdt'],
      configDigest: sha,
    },
  });
  const ethCapCompiled = await v3Queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:m:xs-eth-cap' } },
    { objects },
  );
  assert.equal(ethCapCompiled.compatible, false);
  assert.equal(ethCapCompiled.xsPolicyAllocatorSpec, null);
  assert.ok(ethCapCompiled.compatibilityIssues.includes('unsupported_xs_policy_capital_denomination:ETH'));

  // Market missing positive minNotionalUsd MUST fail closed (`missing_or_invalid_market_precision`)
  store.set('Market:src:mkt:bn:nomin', {
    ref: { type: 'Market', id: 'src:mkt:bn:nomin' },
    properties: {
      marketId: 'src:mkt:bn:nomin',
      venueRef: 'src:venue:binance',
      instrumentRef: 'src:inst:perp:sol',
      venueSymbol: 'SOLUSDT',
      status: 'trading',
      precisionSpec: { tickSize: '0.01', lotSize: '0.1' },
    },
  });
  store.set('TradingMandate:gov:m:xs-nomin', {
    ref: { type: 'TradingMandate', id: 'gov:m:xs-nomin' },
    properties: {
      mandateId: 'gov:m:xs-nomin',
      programRef: 'gov:prog:r28-xs',
      riskPolicyRef: 'gov:risk:zero-caps',
      environment: 'shadow',
      allocatedCapital: { assetId: 'USDT', amount: '1000' },
      targetMarketRefs: ['src:mkt:bn:btcusdt', 'src:mkt:bn:nomin'],
      configDigest: sha,
    },
  });
  const noMinCompiled = await v3Queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:m:xs-nomin' } },
    { objects },
  );
  assert.equal(noMinCompiled.compatible, false);
  assert.ok(noMinCompiled.compatibilityIssues.includes('missing_or_invalid_market_precision:src:mkt:bn:nomin'));

  // Spot or inverse instruments on Bybit/Binance MUST fail closed instead of silently compiling as `linear` / `usdm` perpetuals!
  store.set('Instrument:src:inst:spot:btc', {
    ref: { type: 'Instrument', id: 'src:inst:spot:btc' },
    properties: { instrumentId: 'src:inst:spot:btc', productKind: 'spot', status: 'trading' },
  });
  store.set('Instrument:src:inst:spot:eth', {
    ref: { type: 'Instrument', id: 'src:inst:spot:eth' },
    properties: { instrumentId: 'src:inst:spot:eth', productKind: 'spot', status: 'trading' },
  });
  store.set('Market:src:mkt:bybit:spot:btcusdt', {
    ref: { type: 'Market', id: 'src:mkt:bybit:spot:btcusdt' },
    properties: {
      marketId: 'src:mkt:bybit:spot:btcusdt',
      venueRef: 'src:venue:bybit',
      instrumentRef: 'src:inst:spot:btc',
      venueSymbol: 'BTCUSDT',
      status: 'trading',
      precisionSpec: { tickSize: '0.1', lotSize: '0.0001', minNotionalUsd: 5 },
    },
  });
  store.set('Market:src:mkt:bybit:spot:ethusdt', {
    ref: { type: 'Market', id: 'src:mkt:bybit:spot:ethusdt' },
    properties: {
      marketId: 'src:mkt:bybit:spot:ethusdt',
      venueRef: 'src:venue:bybit',
      instrumentRef: 'src:inst:spot:eth',
      venueSymbol: 'ETHUSDT',
      status: 'trading',
      precisionSpec: { tickSize: '0.01', lotSize: '0.001', minNotionalUsd: 5 },
    },
  });
  store.set('TradingMandate:gov:m:xs-spot', {
    ref: { type: 'TradingMandate', id: 'gov:m:xs-spot' },
    properties: {
      mandateId: 'gov:m:xs-spot',
      programRef: 'gov:prog:r28-xs',
      riskPolicyRef: 'gov:risk:xs',
      environment: 'shadow',
      allocatedCapital: { assetId: 'USDT', amount: '1000' },
      targetMarketRefs: ['src:mkt:bybit:spot:btcusdt', 'src:mkt:bybit:spot:ethusdt'],
      configDigest: sha,
    },
  });
  const spotCompiled = await v3Queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:m:xs-spot' } },
    { objects },
  );
  assert.equal(spotCompiled.compatible, false);
  assert.equal(spotCompiled.xsPolicyAllocatorSpec, null);
  assert.equal(spotCompiled.runtimeContract.symbolPrecisions.length, 0);
  assert.ok(spotCompiled.compatibilityIssues.includes('unsupported_xs_instrument_product_kind:src:mkt:bybit:spot:btcusdt:spot'));

  store.set('Instrument:src:inst:inv:btc', {
    ref: { type: 'Instrument', id: 'src:inst:inv:btc' },
    properties: {
      instrumentId: 'src:inst:inv:btc',
      productKind: 'perpetual',
      payoffShape: 'linear',
      derivativeSpec: { underlyingAssetId: 'BTC', settlementAssetId: 'BTC', payoff: 'inverse' },
      status: 'trading',
    },
  });
  store.set('Market:src:mkt:bybit:inv:btc', {
    ref: { type: 'Market', id: 'src:mkt:bybit:inv:btc' },
    properties: {
      marketId: 'src:mkt:bybit:inv:btc',
      venueRef: 'src:venue:bybit',
      instrumentRef: 'src:inst:inv:btc',
      venueSymbol: 'BTCUSDT',
      status: 'trading',
      precisionSpec: { tickSize: '0.5', lotSize: '1', minNotionalUsd: 1 },
    },
  });
  store.set('TradingMandate:gov:m:xs-inv', {
    ref: { type: 'TradingMandate', id: 'gov:m:xs-inv' },
    properties: {
      mandateId: 'gov:m:xs-inv',
      programRef: 'gov:prog:r28-xs',
      riskPolicyRef: 'gov:risk:xs',
      environment: 'shadow',
      allocatedCapital: { assetId: 'USDT', amount: '1000' },
      targetMarketRefs: ['src:mkt:bybit:inv:btc', 'src:mkt:bybit:ethusdt'],
      configDigest: sha,
    },
  });
  const invCompiled = await v3Queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:m:xs-inv' } },
    { objects },
  );
  assert.equal(invCompiled.compatible, false);
  assert.equal(invCompiled.xsPolicyAllocatorSpec, null);
  assert.ok(invCompiled.compatibilityIssues.includes('unsupported_xs_derivative_payoff:src:mkt:bybit:inv:btc:inverse'));

  const liveCompiled = await v3Queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:m:xs-live' } },
    { objects },
  );
  assert.equal(liveCompiled.compatible, false);
  assert.ok(
    liveCompiled.compatibilityIssues.some((i) => i.startsWith('xs_policy_allocator_live_execution_disabled:')),
    'TargetExposure XsPolicy must remain fail-closed disabled for live_small execution',
  );
});

test('Field-level edit_policy service schema and resolveObjectState preserve Opportunity.executable & triageNotes under user_wins while refreshing stream latest_value fields', async () => {
  const { resolveObjectState, conflictPolicySchema } = await import('@mdn-foundry/engine/packages/runtime/edit-history.js');
  const { upgradeEditPolicyServiceMap } = await import('../docker/edit-policy-service.mjs');
  const { z } = await import('zod');

  const baseSchema = z.strictObject({ type: z.string(), policy: conflictPolicySchema });
  const services = new Map([
    ['edit_policy', {
      schema: baseSchema,
      mcpInputSchema: baseSchema,
      description: 'Configure source and user edit conflict resolution.',
      write: true,
      invoke: async () => ({}),
    }],
  ]);
  upgradeEditPolicyServiceMap(services, { db: {}, metadata: { active: async () => ({}) }, ontologyId: 'MondayV3' });
  const parsed = services.get('edit_policy').schema.parse({
    type: 'Opportunity',
    policy: 'user_wins',
    propertyPolicies: {
      rejectionReason: 'latest_value',
      riskState: 'latest_value',
      costBreakdown: 'latest_value',
    },
  });
  assert.equal(parsed.propertyPolicies.riskState, 'latest_value');

  const resolved = resolveObjectState(
    [{
      source: 'OpportunitySource',
      observed_at: '2026-12-23T10:05:00.000Z',
      properties: {
        opportunityId: 'src:opp:1',
        executable: false,
        riskState: 'bounded',
        rejectionReason: 'none',
        costBreakdown: { totalCostBps: 11.5, coverage: 'complete' },
      },
    }],
    {
      created: false,
      deleted: false,
      overrides: {
        executable: { value: false, at: '2026-12-23T10:00:00.000Z' },
        triageNotes: { value: 'Operator hold note', at: '2026-12-23T10:00:00.000Z' },
        riskState: { value: 'rejected', at: '2026-12-23T10:00:00.000Z' },
        rejectionReason: { value: 'stale_quote', at: '2026-12-23T10:00:00.000Z' },
        costBreakdown: { value: { totalCostBps: 50.0, coverage: 'partial' }, at: '2026-12-23T10:00:00.000Z' },
      },
    },
    parsed,
  );
  assert.equal(resolved.value.executable, false);
  assert.equal(resolved.value.triageNotes, 'Operator hold note');
  assert.equal(resolved.value.riskState, 'bounded');
  assert.equal(resolved.value.rejectionReason, 'none');
  assert.equal(resolved.value.costBreakdown.totalCostBps, 11.5);
});

test('R10, R27, R29, and R30 use dynamic purged inner-CV Ridge shrinkage and consistent winning-model PolicyBundleV1 / NO_PROMOTION export', () => {
  const py = `
import ast, json, pathlib, sys
sys.path.insert(0, 'research-pipeline')

# 1. Static AST verification across R10, R27, R29, R30 (runs on every CI host even without numpy)
for worker_rel in (
    'research-pipeline/pipeline_worker_r10.py',
    'research-pipeline/pipeline_worker_r27_micro_dl_foundry.py',
    'research-pipeline/pipeline_worker_r29_micro_mm_foundry.py',
    'research-pipeline/pipeline_worker_r30_ofp_cascade_foundry.py',
):
    src = pathlib.Path(worker_rel).read_text()
    ast.parse(src, filename=worker_rel)
    assert 'fit_purged_ts_cv_ridge' in src, f'{worker_rel} missing fit_purged_ts_cv_ridge'
    if worker_rel != 'research-pipeline/pipeline_worker_r10.py':
        assert 'build_general_policy_bundle_v1' in src, f'{worker_rel} missing build_general_policy_bundle_v1'
        assert 'policy_bundle_v1.json' in src, f'{worker_rel} missing policy_bundle_v1.json export'
        assert 'NO_PROMOTION' in src, f'{worker_rel} missing NO_PROMOTION gate'

try:
    import numpy as np
except ImportError:
    print(json.dumps({'ok': True, 'mode': 'ast_only'}))
    sys.exit(0)

from lib.weak_signal_optimizer import build_general_policy_bundle_v1, fit_purged_ts_cv_ridge

# 2. Verify fit_purged_ts_cv_ridge enforces strict purge_bars gap and adapts lambda to SNR
rng = np.random.default_rng(2026)
t_idx = np.repeat(np.arange(0, 600), 6)
X_sig = rng.standard_normal((len(t_idx), 10))
true_w = np.array([1.5, -1.2, 0.8, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0])
y_high_snr = (X_sig @ true_w)[:, None] + 0.15 * rng.standard_normal((len(t_idx), 1))
y_pure_noise = 5.0 * rng.standard_normal((len(t_idx), 1))

fit_hi = fit_purged_ts_cv_ridge(X_sig, np.hstack([y_high_snr, y_pure_noise]), t_idx, purge_bars=72, fit_intercept=True)
for itr_lo, itr_hi, iva_lo, iva_hi in fit_hi['inner_splits']:
    assert iva_lo - itr_hi >= 72, f'Purge violation: {iva_lo} - {itr_hi} < 72'
assert fit_hi['selected_lambdas'][0] < fit_hi['selected_lambdas'][1], (
    f'Expected lower lambda on high-SNR head than noise head, got {fit_hi[\"selected_lambdas\"]}'
)

# 3. Verify build_general_policy_bundle_v1 exports ONLY the purged-val winner (never blind OOS) and emits NO_PROMOTION when unprofitable
ds_sha = '9' * 64
evals_win = {
    'arm1_ridge': {
        'model_family': 'ridge_purged_inner_cv',
        'val_gate_metrics': {'ret_pct': 1.85, 'max_dd_pct': 0.9, 'n_trades': 28, 'sharpe': 2.1},
        'blind_oos_metrics': {'ret_pct': 0.95, 'max_dd_pct': 1.1, 'n_trades': 25},
        'execution_policy': {'hurdle_bps': 12.0},
    },
    'arm3_tfm': {
        'model_family': 'micro_transformer_3seed',
        'val_gate_metrics': {'ret_pct': 0.40, 'max_dd_pct': 1.5, 'n_trades': 22, 'sharpe': 0.6},
        'blind_oos_metrics': {'ret_pct': 4.50, 'max_dd_pct': 0.8, 'n_trades': 30},
        'execution_policy': {'hurdle_bps': 15.0},
    },
}
pb_ok = build_general_policy_bundle_v1(
    study_id='test-micro-policy',
    dataset_snapshot_digest=ds_sha,
    sealed_holdout_from='2026-12-08T00:00:00Z',
    data_window=['2026-12-03', '2026-12-07'],
    symbols=['BTCUSDT', 'ETHUSDT'],
    selection_basis='purged_validation_net_of_cost',
    cost_model={'fee_rt_bps': 7.5},
    risk_constraints={'max_val_dd_pct_gate': 15.0},
    feature_spec={'n_channels': 18},
    candidate_evaluations=evals_win,
    artifact_files_by_arm={'arm1_ridge': {'r27_arm1_ridge.npz': {'sha256': 'a' * 64, 'bytes': 512}}},
)
assert pb_ok['promotable'] is True
assert pb_ok['winning_arm'] == 'arm1_ridge', 'Must select purged-validation winner, never post-hoc blind OOS winner'
assert 'r27_arm1_ridge.npz' in pb_ok['winning_artifact_files']

# 3b. Eligibility filter BEFORE winner selection: an ineligible high-return/high-DD arm MUST NOT block a lower-return eligible arm!
evals_dd_gate = {
    'arm_overfit_high_dd': {
        'model_family': 'deeplob_tcn_3seed',
        'val_gate_metrics': {'ret_pct': 20.0, 'max_dd_pct': 18.0, 'n_trades': 40, 'sharpe': 2.5},
        'blind_oos_metrics': {'ret_pct': -5.0, 'max_dd_pct': 20.0, 'n_trades': 35},
    },
    'arm_clean_low_dd': {
        'model_family': 'ridge_purged_inner_cv',
        'val_gate_metrics': {'ret_pct': 1.25, 'max_dd_pct': 1.1, 'n_trades': 24, 'sharpe': 1.4},
        'blind_oos_metrics': {'ret_pct': 1.10, 'max_dd_pct': 1.2, 'n_trades': 22},
    },
}
pb_elig = build_general_policy_bundle_v1(
    study_id='test-micro-elig-filter',
    dataset_snapshot_digest=ds_sha,
    sealed_holdout_from='2026-12-08T00:00:00Z',
    data_window=['2026-12-03', '2026-12-07'],
    symbols=['BTCUSDT', 'ETHUSDT'],
    selection_basis='purged_validation_net_of_cost',
    cost_model={'fee_rt_bps': 7.5},
    risk_constraints={'max_val_dd_pct_gate': 15.0},
    feature_spec={'n_channels': 18},
    candidate_evaluations=evals_dd_gate,
    artifact_files_by_arm={
        'arm_overfit_high_dd': {'tcn.npz': {'sha256': 'b' * 64, 'bytes': 512}},
        'arm_clean_low_dd': {'ridge.npz': {'sha256': 'c' * 64, 'bytes': 256}},
    },
    max_val_dd_pct=15.0,
)
assert pb_elig['promotable'] is True
assert pb_elig['winning_arm'] == 'arm_clean_low_dd', f'Expected eligible arm_clean_low_dd, got {pb_elig[\"winning_arm\"]}'

evals_lose = {
    'arm1_ridge': {
        'model_family': 'ridge_purged_inner_cv',
        'val_gate_metrics': {'ret_pct': -0.45, 'max_dd_pct': 2.1, 'n_trades': 20},
        'blind_oos_metrics': {'ret_pct': 1.20, 'max_dd_pct': 1.0, 'n_trades': 18},
    },
}
pb_no = build_general_policy_bundle_v1(
    study_id='test-micro-policy-fail',
    dataset_snapshot_digest=ds_sha,
    sealed_holdout_from='2026-12-08T00:00:00Z',
    data_window=['2026-12-03', '2026-12-07'],
    symbols=['BTCUSDT', 'ETHUSDT'],
    selection_basis='purged_validation_net_of_cost',
    cost_model={'fee_rt_bps': 7.5},
    risk_constraints={'max_val_dd_pct_gate': 15.0},
    feature_spec={'n_channels': 18},
    candidate_evaluations=evals_lose,
    artifact_files_by_arm={'arm1_ridge': {'r27_arm1_ridge.npz': {'sha256': 'a' * 64, 'bytes': 512}}},
)
assert pb_no['promotable'] is False
assert pb_no['promotion_status'] == 'NO_PROMOTION'
assert pb_no['winning_arm'] is None
assert pb_no['winning_artifact_files'] == {}

# 4. Execute R10 train_ridge_scores(..., alpha=None) pure-NumPy purged inner-CV end-to-end
import pipeline_worker_r10 as r10
n_sym, T = 10, 420
close = 100.0 * np.exp(np.cumsum(0.002 * rng.standard_normal((n_sym, T)), axis=1))
funding = np.zeros((n_sym, T))
btc_beta = np.ones((n_sym, T))
cs_feats = {
    'f1': r10.cs_rank_norm(rng.standard_normal((n_sym, T))),
    'f2': r10.cs_rank_norm(rng.standard_normal((n_sym, T))),
    'f3': r10.cs_rank_norm(rng.standard_normal((n_sym, T))),
}
scores_cv, coefs_cv, sel_alpha = r10.train_ridge_scores(
    cs_feats, ['f1', 'f2', 'f3'], close, funding, btc_beta, 0, 24, 360, 24, None, beta_resid_target=True,
)
assert scores_cv.shape == (n_sym, T)
assert sel_alpha > 0.0 and len(coefs_cv) == 3

print(json.dumps({'ok': True, 'mode': 'full_numpy', 'selected_lambdas': fit_hi['selected_lambdas'], 'r10_alpha': sel_alpha}))
`;
  const stdout = execFileSync('python3', ['-B', '-c', py], {
    cwd: REPO_ROOT,
    encoding: 'utf8',
  });
  const parsed = JSON.parse(stdout.trim());
  assert.equal(parsed.ok, true);
});

test('Factor covariance, per-symbol spread/impact cost, DSR sample-exposure gate, LearningDirective backflow, and FrozenXsAllocatorPolicyV1 export', async () => {
  const { queries: v3Queries } = await import('../solution-v3/handlers/queries.mjs');
  const { buildProtectedWindowBoundaryPayload } = await import('../solution-v3/handlers/protected-window-boundary.mjs');

  // 1. MondayV3 InspectHoldoutWindow computes cumulative cross-study sample exposure and expected max null Sharpe
  const r28Boundary = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:r28-xs-synthetic',
    datasetFamily: 'monday.r28_xs_synthetic.v1',
    boundaryAuthorityProducer: 'proerror77/monday',
    protectedWindows: [
      { windowId: 'sp:r28:hold', role: 'sealed_holdout', rangeFrom: '2026-12-08T00:00:00Z', rangeTo: '2026-12-15T00:00:00Z', purgeGapSeconds: 28800 },
    ],
  }).validationSplitProperties;
  const splitRows = [
    { ref: { id: 'gov:boundary:r28-xs-synthetic' }, properties: r28Boundary },
    { ref: { id: 'sp:r28:hold' }, properties: { studyRef: 'gov:study:r28', datasetFamily: 'monday.r28_xs_synthetic.v1', role: 'sealed_holdout', rangeFrom: '2026-12-08T00:00:00Z', rangeTo: '2026-12-15T00:00:00Z', frozen: true } },
    { ref: { id: 'sp:r10:val' }, properties: { studyRef: 'gov:study:r10', datasetFamily: 'monday.r28_xs_synthetic.v1', role: 'validation', rangeFrom: '2026-09-01T00:00:00Z', rangeTo: '2026-11-30T00:00:00Z', frozen: false } },
    { ref: { id: 'sp:r28:val' }, properties: { studyRef: 'gov:study:r28', datasetFamily: 'monday.r28_xs_synthetic.v1', role: 'validation', rangeFrom: '2026-09-01T00:00:00Z', rangeTo: '2026-11-30T00:00:00Z', frozen: false } },
    { ref: { id: 'sp:r36:val' }, properties: { studyRef: 'gov:study:r36', datasetFamily: 'monday.r28_xs_synthetic.v1', role: 'validation', rangeFrom: '2026-10-01T00:00:00Z', rangeTo: '2026-11-30T00:00:00Z', frozen: false } },
  ];
  const evalRows = [
    { ref: { id: 'ev:1' }, properties: { studyRef: 'gov:study:r10', splitRef: 'sp:r10:val' } },
    { ref: { id: 'ev:2' }, properties: { studyRef: 'gov:study:r28', splitRef: 'sp:r28:val' } },
  ];
  const objects = {
    async query({ type, where }) {
      if (type === 'ValidationSplit') {
        const items = where?.studyRef ? splitRows.filter((s) => s.properties.studyRef === where.studyRef) : splitRows;
        return { items, nextPageToken: null };
      }
      if (type === 'EvaluationReport') {
        return { items: evalRows, nextPageToken: null };
      }
      return { items: [], nextPageToken: null };
    },
  };
  const winInfo = await v3Queries.InspectHoldoutWindow(
    { study: { id: 'gov:study:r28' }, datasetFamily: 'monday.r28_xs_synthetic.v1', rangeFrom: '2026-09-15T00:00:00Z', rangeTo: '2026-11-15T00:00:00Z' },
    { objects },
  );
  assert.equal(winInfo.holdoutBlocked, false);
  assert.equal(winInfo.sampleExposure.distinctExposedStudyCount, 3);
  assert.equal(winInfo.sampleExposure.effectiveTrialCount, 5);
  assert.ok(winInfo.sampleExposure.expectedMaxSharpeNull > 0.5);

  // 2. Python optimizer factor covariance + spread/impact + DSR multiple-testing gate + LearningDirective backflow + R28 A-F AST check
  const py = `
import ast, json, pathlib, sys
sys.path.insert(0, 'research-pipeline')

ab_src = pathlib.Path('research-pipeline/ablation_r28_af_runner.py').read_text()
ast.parse(ab_src, filename='ablation_r28_af_runner.py')
assert '2026-12-08T00:00:00Z' in ab_src and 'A_fixed_ridge_legacy_sizing' in ab_src and 'F_plus_pit_ontology_relational' in ab_src

try:
    import numpy as np
except ImportError:
    print(json.dumps({'ok': True, 'mode': 'ast_only'}))
    sys.exit(0)

from lib.weak_signal_optimizer import (
    R28_CANONICAL_FEATURE_NAMES_52,
    SampleExposureLedgerV1,
    backflow_learning_directives_and_negative_bundles,
    build_frozen_xs_allocator_policy_v1,
    build_policy_bundle_v1,
    compute_deflated_sharpe_ratio,
    optimize_cost_aware_weights,
    triage_historical_factors,
)

# (a) BTC-beta factor covariance + per-symbol spread & quadratic size impact compress net beta and shift weight to liquid major
mu = np.array([30.0, 26.0, -28.0, -28.0])
cov = np.diag([625.0, 625.0, 625.0, 625.0])
w0 = np.zeros(4)
betas = np.array([2.2, 0.6, 0.5, 2.0])
spreads = np.array([12.0, 0.8, 0.8, 1.5])

res_diag = optimize_cost_aware_weights(
    mu, cov, w0, one_way_cost_bps=1.0, risk_aversion=0.005, uncertainty_aversion=0.0,
    turnover_amortization=1.0, max_weight=0.40, max_gross_leverage=1.0, no_trade_deadband=0.0,
)
res_fac = optimize_cost_aware_weights(
    mu, cov, w0, one_way_cost_bps=1.0, risk_aversion=0.005, uncertainty_aversion=0.0,
    turnover_amortization=1.0, max_weight=0.40, max_gross_leverage=1.0, no_trade_deadband=0.0,
    btc_beta_risk_multiplier=4.0, symbol_btc_betas=betas, market_var_step_bps2=625.0,
    spread_cost_multiplier=0.5, symbol_spread_bps=spreads, impact_bps_at_unit_turnover=8.0,
    rv_bps_t=np.full(4, 25.0),
)
assert abs(float(np.sum(res_fac['weights']))) < 1e-9
assert abs(float(res_fac['weights'] @ betas)) < 0.45 * abs(float(res_diag['weights'] @ betas))
assert res_fac['weights'][1] > res_fac['weights'][0]

# (b) Deflated Sharpe Ratio & SampleExposureLedgerV1 block marginal Sharpe under high trial multiplicity
ledger = SampleExposureLedgerV1()
ledger.record_trial(study_id='r10', dataset_snapshot_digest='a' * 64, window_id='val_q4', trial_arms=8)
exp = ledger.record_trial(study_id='r28', dataset_snapshot_digest='a' * 64, window_id='val_q4', trial_arms=12)
assert exp['effective_trial_count'] == 20
dsr_weak = compute_deflated_sharpe_ratio(1.10, effective_trial_count=40, n_obs=456, min_dsr_gate=0.65)
dsr_strong = compute_deflated_sharpe_ratio(6.50, effective_trial_count=10, n_obs=2184, min_dsr_gate=0.65)
assert dsr_weak['gate_passed'] is False
assert dsr_strong['gate_passed'] is True

pb_blocked_dsr = build_policy_bundle_v1(
    study_id='r28-dsr-block',
    dataset_snapshot_digest='a' * 64,
    sealed_holdout_from='2026-12-08T00:00:00Z',
    data_window=['2026-06-01T00:00:00Z', '2026-12-01T00:00:00Z'],
    symbols=['BTCUSDT', 'ETHUSDT'],
    candidate_evaluations={
        'arm0': {
            'model_family': 'ridge',
            'val_net_metrics_6bp': {'sharpe': 0.80, 'ret_pct': 0.6, 'max_dd_pct': 2.0},
            'blind_oos_net_metrics_6bp': {'ret_91d_pct': 1.2, 'mean_fold_sharpe': 0.9},
            'calibrator': {'effective_slope_step_bps': 1.0, 'residual_mad_bps': 15.0, 'max_abs_mu_bps': 150.0, 'funding_already_deducted_in_target': True},
            'optimizer_policy': {'horizon_weights': [0.0, 0.4, 0.6], 'rebal_hours': 8, 'max_weight': 0.12, 'max_gross_leverage': 1.0},
        },
    },
    artifact_files_by_arm={'arm0': {'w.npz': {'sha256': 'b' * 64, 'bytes': 128}}},
    feature_spec={'n_feats': 52},
    effective_trial_count=50,
    val_obs_count=456,
    min_dsr_gate=0.65,
)
assert pb_blocked_dsr['promotable'] is False and pb_blocked_dsr['promotion_status'] == 'NO_PROMOTION'
assert any('val_dsr_below_multiple_testing_gate' in r for r in pb_blocked_dsr['rejection_reasons'])

# (c) LearningDirective automated backflow -> triage_historical_factors (including canonical MondayV3 summary/falsifiedClaim)
rng = np.random.default_rng(99)
recs = backflow_learning_directives_and_negative_bundles(
    directives=[
        {'directiveId': 'gov:dir:1', 'factorId': 'f_fee', 'lessonSummary': 'Positive gross edge but standalone手续费/换手 too high'},
        {'directiveId': 'gov:dir:2', 'factorId': 'f_leak', 'lessonSummary': 'Lookahead future window leak detected'},
        {
            'properties': {
                'directiveId': 'gov:dir:v3-canon-leak',
                'summary': 'Unshifted future close caused lookahead leakage in validation',
                'falsifiedClaim': 'Causal 24h reversal edge',
            },
        },
    ],
    factor_values_by_id={
        'f_fee': rng.standard_normal((8, 64)).astype(np.float32),
        'f_leak': rng.standard_normal((8, 64)).astype(np.float32),
        'gov:dir:v3-canon-leak': rng.standard_normal((8, 64)).astype(np.float32),
    },
)
tri = triage_historical_factors(recs)
assert [m['factor_id'] for m in tri['admitted']] == ['f_fee']
assert sorted([m['factor_id'] for m in tri['quarantined']]) == ['f_leak', 'gov:dir:v3-canon-leak']

# (d) Shared DSR inputs match identically between promotion decision and recorded multiple_testing summary
pb_dsr_parity = build_policy_bundle_v1(
    study_id='r28-dsr-parity',
    dataset_snapshot_digest='c' * 64,
    sealed_holdout_from='2026-12-08T00:00:00Z',
    data_window=['2026-06-01T00:00:00Z', '2026-12-01T00:00:00Z'],
    symbols=['BTCUSDT', 'ETHUSDT'],
    candidate_evaluations={
        f'arm{i}': {
            'model_family': 'ridge',
            'val_net_metrics_6bp': {'sharpe': sh, 'ret_pct': 2.5, 'max_dd_pct': 2.0},
            'blind_oos_net_metrics_6bp': {'ret_91d_pct': 3.0, 'mean_fold_sharpe': sh},
            'calibrator': {'effective_slope_step_bps': 1.0, 'residual_mad_bps': 15.0, 'max_abs_mu_bps': 150.0, 'funding_already_deducted_in_target': True},
            'optimizer_policy': {'horizon_weights': [0.0, 0.4, 0.6], 'rebal_hours': 8, 'max_weight': 0.12, 'max_gross_leverage': 1.0},
        }
        for i, sh in enumerate((3.0, 4.0, 5.0))
    },
    artifact_files_by_arm={f'arm{i}': {'w.npz': {'sha256': 'd' * 64, 'bytes': 128}} for i in range(3)},
    feature_spec={'n_feats': 52},
    effective_trial_count=3,
    val_obs_count=456,
    min_dsr_gate=0.65,
)
assert pb_dsr_parity['promotable'] is True
assert pb_dsr_parity['promotable'] == pb_dsr_parity['multiple_testing']['gate_passed']

# (e) simulate_cost_aware_xs_portfolio charges spread and quadratic impact to realized cashflows & terminal close
from lib.weak_signal_optimizer import simulate_cost_aware_xs_portfolio
import ablation_r28_af_runner as ab_mod
ns_s, T_s = 6, 48
scores_s = np.zeros((ns_s, T_s))
scores_s[0, :] = 12.0
scores_s[-1, :] = -12.0
rv_s = np.full((ns_s, T_s), 25.0)
close_s = np.full((ns_s, T_s), 100.0)
fb_s = np.zeros((ns_s, T_s))
cal_s = {'effective_slope_step_bps': 4.0, 'residual_mad_bps': 10.0, 'max_abs_mu_bps': 200.0, 'funding_already_deducted_in_target': True}
sim_base_f = simulate_cost_aware_xs_portfolio(
    scores_s, rv_s, close_s, fb_s, calibrator=cal_s, rebal_hours=8, fee_rt_bps=4.0,
    risk_aversion=0.001, uncertainty_aversion=0.0, max_weight=0.30,
)
sim_extra_f = simulate_cost_aware_xs_portfolio(
    scores_s, rv_s, close_s, fb_s, calibrator=cal_s, rebal_hours=8, fee_rt_bps=4.0,
    risk_aversion=0.001, uncertainty_aversion=0.0, max_weight=0.30,
    spread_cost_multiplier=0.5, symbol_spread_bps_panel=np.full((ns_s, T_s), 4.0),
    impact_bps_at_unit_turnover=6.0,
)
assert sim_extra_f['n_rebalances'] >= 1
assert sim_extra_f['fee_drag_pct'] > sim_base_f['fee_drag_pct']
assert sim_extra_f['ret_pct'] < sim_base_f['ret_pct']

# Legacy simulator strictly enforces max_weight=0.12 even on a concentrated 1-of-36 spike
# and charges the exact same realized spread + quadratic impact friction model when trading
al_spike = np.zeros((36, 24))
al_spike[0, :] = 100.0
sim_leg = ab_mod.simulate_legacy_scale_invariant_portfolio(
    al_spike, np.full((36, 24), 30.0), np.full((36, 24), 100.0), np.zeros((36, 24)),
    rebal_hours=8, smooth=1.0, fee_rt_bps=0.0, max_weight=0.12,
)
assert sim_leg['avg_gross_leverage'] <= 1.0 + 1e-6

al_cross = np.tile(np.linspace(-20.0, 20.0, 36)[:, None], (1, 24))
sim_leg_base = ab_mod.simulate_legacy_scale_invariant_portfolio(
    al_cross, np.full((36, 24), 30.0), np.full((36, 24), 100.0), np.zeros((36, 24)),
    rebal_hours=8, smooth=0.35, fee_rt_bps=4.0, max_weight=0.12,
)
sim_leg_fric = ab_mod.simulate_legacy_scale_invariant_portfolio(
    al_cross, np.full((36, 24), 30.0), np.full((36, 24), 100.0), np.zeros((36, 24)),
    rebal_hours=8, smooth=0.35, fee_rt_bps=4.0, max_weight=0.12,
    symbol_spread_bps_panel=np.full((36, 24), 4.0), spread_cost_multiplier=0.35, impact_bps_at_unit_turnover=4.0,
)
assert sim_leg_base['avg_gross_leverage'] > 0.3
assert sim_leg_fric['fee_drag_pct'] > sim_leg_base['fee_drag_pct']
assert abs((sim_leg_fric['price_pnl_pct'] + sim_leg_fric['funding_pnl_pct'] - sim_leg_fric['fee_drag_pct']) - sim_leg_fric['ret_pct']) < 1e-2

# (f) build_frozen_xs_allocator_policy_v1 emits valid 64-hex policy_sha256 for both Ridge and LightGBM
pol_doc = build_frozen_xs_allocator_policy_v1(
    policy_id='r28-canonical-52',
    feature_names=R28_CANONICAL_FEATURE_NAMES_52,
    horizons_hours=(4, 12, 24),
    horizon_blend_weights=(0.2, 0.3, 0.5),
    calibrator={'effective_slope_step_bps': 1.5, 'residual_mad_bps': 18.0, 'max_abs_mu_bps': 180.0, 'funding_already_deducted_in_target': True},
    optimizer_policy={'rebal_hours': 8, 'risk_aversion': 0.003, 'max_weight': 0.12, 'max_gross_leverage': 1.0, 'btc_beta_risk_multiplier': 2.5},
    linear_weights=np.zeros((52, 3), dtype=np.float32),
)
assert len(pol_doc['policy_sha256']) == 64 and pol_doc['optimizer']['btc_beta_risk_multiplier'] == 2.5

print(json.dumps({'ok': True, 'mode': 'full_numpy'}))
`;
  const out = execFileSync('python3', ['-B', '-c', py], { cwd: REPO_ROOT, encoding: 'utf8' });
  assert.equal(JSON.parse(out.trim()).ok, true);

  // (g) InspectHoldoutWindow excludes EvaluationReports whose splitRef explicitly targets a non-overlapping split
  const mockRowsByType = {
    ValidationSplit: [
      {
        ref: { id: 'split:jan' },
        properties: { splitId: 'split:jan', studyRef: 'study:1', role: 'validation', rangeFrom: '2026-01-01T00:00:00Z', rangeTo: '2026-01-31T00:00:00Z', frozen: true },
      },
      {
        ref: { id: 'split:nov' },
        properties: { splitId: 'split:nov', studyRef: 'study:1', role: 'validation', rangeFrom: '2026-11-01T00:00:00Z', rangeTo: '2026-11-30T00:00:00Z', frozen: true },
      },
    ],
    EvaluationReport: [
      {
        ref: { id: 'eval:jan-only' },
        properties: { studyRef: 'study:1', splitRef: 'split:jan' },
      },
      {
        ref: { id: 'eval:nov-hit' },
        properties: { studyRef: 'study:1', splitRef: 'split:nov' },
      },
    ],
  };
  const mockObjects = {
    query: async ({ type, where }) => {
      let items = mockRowsByType[type] ?? [];
      if (where?.studyRef) {
        items = items.filter((r) => r.properties?.studyRef === where.studyRef);
      }
      return { items, nextPageToken: null };
    },
  };
  const holdoutRes = await v3Queries.InspectHoldoutWindow(
    { study: { id: 'study:1' }, rangeFrom: '2026-11-01T00:00:00Z', rangeTo: '2026-11-30T00:00:00Z' },
    { objects: mockObjects },
  );
  assert.equal(holdoutRes.sampleExposure.evaluationTrialCount, 1);
  assert.equal(holdoutRes.sampleExposure.effectiveTrialCount, 2);

  // (h) InspectHoldoutWindow scopes sample exposure to shared dataset/snapshot lineage (excludes unrelated NBA snapshot)
  const datasetScopedRows = {
    ValidationSplit: [
      {
        ref: { id: 'split:crypto:nov' },
        properties: { splitId: 'split:crypto:nov', studyRef: 'study:crypto', role: 'validation', inputSnapshotResourceId: 'snap:bybit-36sym', rangeFrom: '2026-11-01T00:00:00Z', rangeTo: '2026-11-30T00:00:00Z', frozen: true },
      },
      {
        ref: { id: 'split:nba:nov' },
        properties: { splitId: 'split:nba:nov', studyRef: 'study:nba', role: 'validation', inputSnapshotResourceId: 'snap:polymarket-nba', rangeFrom: '2026-11-01T00:00:00Z', rangeTo: '2026-11-30T00:00:00Z', frozen: true },
      },
    ],
    EvaluationReport: [],
    Study: [],
  };
  const datasetScopedObjects = {
    query: async ({ type, where }) => {
      let items = datasetScopedRows[type] ?? [];
      if (where?.studyRef) {
        items = items.filter((r) => r.properties?.studyRef === where.studyRef);
      }
      return { items, nextPageToken: null };
    },
  };
  const scopedRes = await v3Queries.InspectHoldoutWindow(
    { study: { id: 'study:crypto' }, rangeFrom: '2026-11-01T00:00:00Z', rangeTo: '2026-11-30T00:00:00Z' },
    { objects: datasetScopedObjects },
  );
  assert.equal(scopedRes.sampleExposure.distinctExposedStudyCount, 1);
  assert.equal(scopedRes.sampleExposure.effectiveTrialCount, 1);
  assert.equal(scopedRes.sampleExposure.expectedMaxSharpeNull, 0);
});
