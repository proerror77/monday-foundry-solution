#!/usr/bin/env python3
"""Local-CPU Real R28 Factor Computation, Evaluation, and 2-Model-Family Proof Runner (Item #212).

Consumes ONLY the verified GCS-readback non-sealed R28 Bybit 1h shard
(`2026-06-01T00:00:00Z .. 2026-08-31T00:00:00Z`, `max_decision_bar_ts <= 2026-08-30T00:00:00Z`,
reserving 24h max forward horizon + 24h purge = 48h total margin before live `MondayV3`
earliest protected window `2026-09-01T00:00:00Z`).

Executes strictly on local CPU (ZERO GPU, ZERO paid cloud resources, ZERO sealed/mixed reads):
  1. Verifies the readback `.npz` SHA-256, schema, symbol order (`BTCUSDT` idx 0), and strict UTC bounds.
  2. Calls ACTUAL `build_causal_xs_features_and_targets` from `pipeline_worker_r28_xs_dl_foundry.py`
     to compute all 26 raw factors -> `cs_z_26`, `ts_z_26`, `tab_52` (52 features), and forward
     net-of-funding total returns for `HORIZONS = (4, 12, 24)`.
  3. Materializes transformed matrices (`r28_matrix_cs_z_26.npz`, `r28_matrix_ts_z_26.npz`,
     `r28_matrix_tab_52.npz`) to disk with exact SHA-256 digests and `file://` URIs.
  4. Evaluates real R28 factors (`r28_ret_4h`, `r28_prem_diff_24h`, `r28_oi_x_ret_24h`) on BOTH
     `train` (`2026-06-08..2026-07-31`) and `inner_dev` (`2026-08-01..2026-08-31`, decision bars
     `<= 2026-08-30T00:00:00Z`) using `pre_all_costs` accounting (`gross - fee - slippage == net`).
  5. Trains & evaluates >= 2 genuinely distinct R28 model families on local CPU consuming the
     EXACT SAME materialized `FactorVersion` matrices:
       - Exported Family 1: `arm0_zerofit_xs_ridge` (`ridge_fixed_l2`, consuming `tab_52`)
       - Exported Family 2: `arm2_temporal_tcn_3seed` (`temporal_tcn_3seed`, PyTorch CPU 1D Dilated TCN
         consuming ONLY `cs_z_26` `26x48h`, early-stopped strictly inside `train`)
       - In-memory-only control: `arm0b_purged_cv_xs_ridge` (`ridge_purged_inner_cv`, not exported)
  6. Emits `r28_factor_lineage_manifest.json` and verifies it with `verify_r28_execution_manifest`.
"""
from __future__ import annotations

import argparse
import datetime
import json
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

HERE = Path(__file__).resolve().parent
RESEARCH_PIPELINE_DIR = HERE.parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
if str(RESEARCH_PIPELINE_DIR) not in sys.path:
    sys.path.insert(0, str(RESEARCH_PIPELINE_DIR))

from export_r28_nonsealed_shard import (
    DEFAULT_END_UTC,
    DEFAULT_START_UTC,
    HOUR_MS,
    REQUIRED_PANEL_ARRAYS,
    SYMBOLS_36,
    ms_to_utc_iso,
    parse_utc_iso_to_ms,
    sha256_file,
    validate_readback_npz,
)
from r28_factor_lineage import (
    DEFAULT_WORKER_PATH,
    emit_r28_factor_lineage_manifest_from_materialized,
    load_r28_factor_inventory,
    verify_r28_execution_manifest,
)

# Canonical split boundaries inside [2026-06-01T00:00:00Z, 2026-08-31T00:00:00Z] (NHOUR = 2185)
# idx 0    = 2026-06-01T00:00:00Z
# idx 168  = 2026-06-08T00:00:00Z (168h causal warmup)
# idx 1416 = 2026-07-30T00:00:00Z (train max decision bar; +24h label end = idx 1440 = 2026-07-31T00:00:00Z)
# idx 1464 = 2026-08-01T00:00:00Z (24h purge gap after train label end 1440)
# idx 2160 = 2026-08-30T00:00:00Z (inner_dev max decision bar; +24h label end = idx 2184 = 2026-08-31T00:00:00Z)
# idx 2184 = 2026-08-31T00:00:00Z (24h purge gap before live MondayV3 earliest protected window 2026-09-01T00:00:00Z)
DEFAULT_SPLIT_SPEC = {
    "warmup_lo": 0,
    "warmup_hi": 168,
    "train_decision_lo": 168,
    "train_decision_hi": 1417,  # exclusive -> last decision bar is 1416 (2026-07-30T00:00:00Z)
    "train_label_end_idx": 1440,  # 2026-07-31T00:00:00Z
    "tcn_inner_tr_lo": 168,
    "tcn_inner_tr_hi": 1176,  # exclusive -> last bar 1175; +24h label end = 1199 < 1200
    "tcn_inner_es_lo": 1200,  # 24h purge gap inside train (zero leakage from inner_dev!)
    "tcn_inner_es_hi": 1417,
    "inner_dev_decision_lo": 1464,  # 2026-08-01T00:00:00Z (24h purge after 1440)
    "inner_dev_decision_hi": 2161,  # exclusive -> last decision bar is 2160 (2026-08-30T00:00:00Z)
    "inner_dev_label_end_idx": 2184,  # 2026-08-31T00:00:00Z
    "purge_gap_hours": 24,
    "max_forward_horizon_hours": 24,
}

EVALUATED_FACTOR_SLUGS: Tuple[str, ...] = (
    "r28_ret_4h",        # index 1, rust_factor_ast
    "r28_prem_diff_24h", # index 19, rust_factor_ast
    "r28_oi_x_ret_24h",  # index 23, python_panel_transform
)


def verify_split_isolation(timestamps_ms: np.ndarray, split_spec: Mapping[str, int] = DEFAULT_SPLIT_SPEC) -> Dict[str, Any]:
    """Fail closed if any train/inner_dev index violates purge gap, label horizon, or 2026-08-31 cutoff."""
    nhour = int(len(timestamps_ms))
    max_h = int(split_spec["max_forward_horizon_hours"])
    purge_h = int(split_spec["purge_gap_hours"])

    tr_lo = int(split_spec["train_decision_lo"])
    tr_hi = int(split_spec["train_decision_hi"])
    tr_lbl_end = int(split_spec["train_label_end_idx"])
    dev_lo = int(split_spec["inner_dev_decision_lo"])
    dev_hi = int(split_spec["inner_dev_decision_hi"])
    dev_lbl_end = int(split_spec["inner_dev_label_end_idx"])

    if tr_lo < 168:
        raise ValueError(f"train_decision_lo={tr_lo} < 168h warmup")
    if (tr_hi - 1) + max_h > tr_lbl_end:
        raise ValueError("train decision max + forward horizon exceeds train_label_end_idx")
    if dev_lo - tr_lbl_end < purge_h:
        raise ValueError(f"train->inner_dev purge gap {dev_lo - tr_lbl_end}h < {purge_h}h")
    if (dev_hi - 1) + max_h > dev_lbl_end:
        raise ValueError("inner_dev decision max + forward horizon exceeds inner_dev_label_end_idx")
    if dev_lbl_end >= nhour:
        raise ValueError(f"inner_dev_label_end_idx={dev_lbl_end} >= nhour={nhour}")

    tcn_tr_hi = int(split_spec["tcn_inner_tr_hi"])
    tcn_es_lo = int(split_spec["tcn_inner_es_lo"])
    tcn_es_hi = int(split_spec["tcn_inner_es_hi"])
    if tcn_es_lo - tcn_tr_hi < max_h:
        raise ValueError(f"TCN internal early-stop purge gap {tcn_es_lo - tcn_tr_hi}h < {max_h}h")
    if tcn_es_hi > tr_hi:
        raise ValueError(f"TCN internal early-stop end {tcn_es_hi} exceeds train end {tr_hi}")

    max_allowed_data_ms = parse_utc_iso_to_ms(DEFAULT_END_UTC)
    max_allowed_decision_ms = max_allowed_data_ms - max_h * HOUR_MS
    actual_max_decision_ms = int(timestamps_ms[dev_hi - 1])
    actual_max_label_ms = int(timestamps_ms[dev_lbl_end])
    if actual_max_decision_ms > max_allowed_decision_ms:
        raise ValueError(
            f"inner_dev max decision bar {ms_to_utc_iso(actual_max_decision_ms)} exceeds {ms_to_utc_iso(max_allowed_decision_ms)}"
        )
    if actual_max_label_ms > max_allowed_data_ms:
        raise ValueError(
            f"inner_dev max label end {ms_to_utc_iso(actual_max_label_ms)} exceeds {ms_to_utc_iso(max_allowed_data_ms)}"
        )

    return {
        "warmupUtc": [ms_to_utc_iso(int(timestamps_ms[0])), ms_to_utc_iso(int(timestamps_ms[tr_lo]))],
        "trainDecisionWindowUtc": [ms_to_utc_iso(int(timestamps_ms[tr_lo])), ms_to_utc_iso(int(timestamps_ms[tr_hi - 1]))],
        "trainSplitRangeUtc": [ms_to_utc_iso(int(timestamps_ms[tr_lo])), ms_to_utc_iso(int(timestamps_ms[tr_lbl_end]))],
        "trainDecisionBarCount": tr_hi - tr_lo,
        "purgeGapWindowUtc": [ms_to_utc_iso(int(timestamps_ms[tr_lbl_end])), ms_to_utc_iso(int(timestamps_ms[dev_lo]))],
        "innerDevDecisionWindowUtc": [ms_to_utc_iso(int(timestamps_ms[dev_lo])), ms_to_utc_iso(int(timestamps_ms[dev_hi - 1]))],
        "innerDevSplitRangeUtc": [ms_to_utc_iso(int(timestamps_ms[dev_lo])), ms_to_utc_iso(int(timestamps_ms[dev_lbl_end]))],
        "innerDevDecisionBarCount": dev_hi - dev_lo,
        "maxDecisionBarTsUtc": ms_to_utc_iso(actual_max_decision_ms),
        "maxLabelEndTsUtc": ms_to_utc_iso(actual_max_label_ms),
        "purgeGapHours": purge_h,
        "maxForwardHorizonHours": max_h,
    }


def compute_pre_all_costs_backtest_accounting(
    alpha_slice: np.ndarray,
    rv72_slice: np.ndarray,
    close_slice: np.ndarray,
    funding_bar_slice: np.ndarray,
    *,
    rebal_hours: int = 8,
    smooth: float = 0.35,
    vip0_maker_rt_bps: float = 4.0,
    vip0_maker_slip_rt_bps: float = 6.0,
    simulate_fn=None,
) -> Dict[str, Any]:
    """Compute exact `pre_all_costs` accounting (`gross - venueFee - slippage == net`)."""
    if simulate_fn is None:
        from pipeline_worker_r28_xs_dl_foundry import simulate_xs_portfolio
        simulate_fn = simulate_xs_portfolio

    sim_0 = simulate_fn(alpha_slice, rv72_slice, close_slice, funding_bar_slice, rebal_hours, smooth, fee_rt_bps=0.0)
    sim_4 = simulate_fn(alpha_slice, rv72_slice, close_slice, funding_bar_slice, rebal_hours, smooth, fee_rt_bps=vip0_maker_rt_bps)
    sim_6 = simulate_fn(alpha_slice, rv72_slice, close_slice, funding_bar_slice, rebal_hours, smooth, fee_rt_bps=vip0_maker_slip_rt_bps)

    gross_bps = round(float(sim_0["ret_pct"]) * 100.0, 4)
    after_fee_bps = round(float(sim_4["ret_pct"]) * 100.0, 4)
    net_bps = round(float(sim_6["ret_pct"]) * 100.0, 4)

    raw_fee_bps = max(0.0, gross_bps - after_fee_bps)
    raw_slip_bps = max(0.0, after_fee_bps - net_bps)
    venue_fee_bps = round(raw_fee_bps, 4)
    # Reconcile 4th-decimal rounding strictly onto slippage so gross - (venueFee + slippage) == net identically
    slippage_bps = round(max(0.0, gross_bps - net_bps - venue_fee_bps), 4)
    total_cost_bps = round(venue_fee_bps + slippage_bps, 4)
    reconciled_net_bps = round(gross_bps - total_cost_bps, 4)

    if abs(reconciled_net_bps - net_bps) > 0.05:
        raise ValueError(
            f"pre_all_costs accounting mismatch: gross={gross_bps}, fee={venue_fee_bps}, "
            f"slip={slippage_bps}, net={net_bps}, reconciled={reconciled_net_bps}"
        )

    return {
        "grossAccountingBasis": "pre_all_costs",
        "rebalHours": rebal_hours,
        "smooth": smooth,
        "grossReturnBps": gross_bps,
        "venueFeeBps": venue_fee_bps,
        "slippageBps": slippage_bps,
        "totalCostBps": total_cost_bps,
        "netReturnBps": reconciled_net_bps,
        "identityResidualBps": round((gross_bps - venue_fee_bps - slippage_bps) - reconciled_net_bps, 6),
        "sharpeGross0bp": float(sim_0["sharpe"]),
        "sharpeMaker4bp": float(sim_4["sharpe"]),
        "sharpeNet6bp": float(sim_6["sharpe"]),
        "maxDrawdownPctNet6bp": float(sim_6["max_dd_pct"]),
        "avgDailyTurnover": float(sim_6["avg_daily_turnover"]),
        "rebalanceCount": int(sim_6["n_rebalances"]),
        "sim0bp": sim_0,
        "sim4bp": sim_4,
        "sim6bp": sim_6,
    }


def evaluate_single_factor(
    *,
    factor_meta: Mapping[str, Any],
    feats: Mapping[str, np.ndarray],
    split_spec: Mapping[str, int] = DEFAULT_SPLIT_SPEC,
) -> Dict[str, Any]:
    """Evaluate a single R28 raw factor (`cs_z_26[:, :, idx]`) on train & inner_dev with strict causality."""
    from pipeline_worker_r28_xs_dl_foundry import HORIZONS, compute_xs_ic_metrics

    fidx = int(factor_meta["index"])
    tr_lo, tr_hi = int(split_spec["train_decision_lo"]), int(split_spec["train_decision_hi"])
    dev_lo, dev_hi = int(split_spec["inner_dev_decision_lo"]), int(split_spec["inner_dev_decision_hi"])

    raw_signal = feats["cs_z_26"][:, :, fidx]  # (36, NHOUR)
    train_ic_raw = {}
    for hi_i, h_val in enumerate(HORIZONS):
        train_ic_raw[f"{h_val}h"] = compute_xs_ic_metrics(
            raw_signal[:, tr_lo:tr_hi],
            feats["y_cs"][:, tr_lo:tr_hi, hi_i],
            step=4,
        )

    # Strictly causal sign selection from train 24h mean Pearson IC (zero inner_dev peeking!)
    train_24h_ic = float(train_ic_raw["24h"]["mean_ic"])
    train_selected_sign = 1.0 if train_24h_ic >= 0.0 else -1.0
    oriented_signal = raw_signal * train_selected_sign

    train_ic_oriented = {}
    dev_ic_oriented = {}
    for hi_i, h_val in enumerate(HORIZONS):
        train_ic_oriented[f"{h_val}h"] = compute_xs_ic_metrics(
            oriented_signal[:, tr_lo:tr_hi],
            feats["y_cs"][:, tr_lo:tr_hi, hi_i],
            step=4,
        )
        dev_ic_oriented[f"{h_val}h"] = compute_xs_ic_metrics(
            oriented_signal[:, dev_lo:dev_hi],
            feats["y_cs"][:, dev_lo:dev_hi, hi_i],
            step=4,
        )

    train_bt = compute_pre_all_costs_backtest_accounting(
        oriented_signal[:, tr_lo:tr_hi],
        feats["rv72_bps"][:, tr_lo:tr_hi],
        feats["close"][:, tr_lo:tr_hi],
        feats["funding_bar"][:, tr_lo:tr_hi],
    )
    dev_bt = compute_pre_all_costs_backtest_accounting(
        oriented_signal[:, dev_lo:dev_hi],
        feats["rv72_bps"][:, dev_lo:dev_hi],
        feats["close"][:, dev_lo:dev_hi],
        feats["funding_bar"][:, dev_lo:dev_hi],
    )

    # Honest objective gate on inner_dev: requires positive 6bp net return, positive 6bp Sharpe, AND positive 24h RankIC
    supported = (
        dev_bt["netReturnBps"] > 0.0
        and dev_bt["sharpeNet6bp"] > 0.0
        and float(dev_ic_oriented["24h"]["mean_rank_ic"]) > 0.0
    )
    lifecycle_state = "evaluated_supported" if supported else "falsified_retained"
    conclusion = "meets_objectives" if supported else "does_not_meet"
    rationale = (
        f"Real non-sealed inner_dev (2026-08-01..2026-08-30) passed positive 6bp net edge "
        f"(net={dev_bt['netReturnBps']:.2f}bps, sharpe6bp={dev_bt['sharpeNet6bp']:.3f}, rankIC24h={dev_ic_oriented['24h']['mean_rank_ic']:.5f})."
        if supported
        else (
            f"Real non-sealed inner_dev (2026-08-01..2026-08-30) failed standalone positive 6bp net gate "
            f"(gross={dev_bt['grossReturnBps']:.2f}bps, fee={dev_bt['venueFeeBps']:.2f}bps, slip={dev_bt['slippageBps']:.2f}bps, "
            f"net={dev_bt['netReturnBps']:.2f}bps, sharpe6bp={dev_bt['sharpeNet6bp']:.3f}, rankIC24h={dev_ic_oriented['24h']['mean_rank_ic']:.5f}); "
            f"honestly retained as falsified_retained."
        )
    )

    return {
        "canonicalSlug": factor_meta["canonicalSlug"],
        "factorIndex": fidx,
        "category": factor_meta["category"],
        "expressionKindCapable": factor_meta["expressionKindCapable"],
        "derivedFeatures": list(factor_meta["derivedFeatures"]),
        "trainSelectedSign": int(train_selected_sign),
        "trainRawIcByHorizon": train_ic_raw,
        "trainOrientedIcByHorizon": train_ic_oriented,
        "innerDevOrientedIcByHorizon": dev_ic_oriented,
        "trainBacktestPreAllCosts": train_bt,
        "innerDevBacktestPreAllCosts": dev_bt,
        "honestLifecycleState": lifecycle_state,
        "honestConclusion": conclusion,
        "honestRationale": rationale,
    }


def run_local_cpu_real_proof(
    *,
    readback_npz_path: Path,
    readback_manifest_path: Path,
    output_dir: Path,
    gcs_npz_uri: Optional[str] = None,
    gcs_manifest_uri: Optional[str] = None,
    study_id: str = "gov:study:p2-r28-item212-real-cpu",
    tcn_epochs: int = 3,
    seeds: Sequence[int] = (42, 137, 2026),
    require_verified_code_commit: bool = False,
) -> Dict[str, Any]:
    import torch
    from lib.weak_signal_optimizer import fit_purged_cv_xs_ridge
    from pipeline_worker_r28_xs_dl_foundry import (
        HORIZONS,
        PURGE_HOURS,
        build_causal_xs_features_and_targets,
        compute_xs_ic_metrics,
        predict_tcn_slice,
        train_tcn_fold_seed,
    )

    t0 = time.time()

    export_manifest = json.loads(readback_manifest_path.read_text(encoding="utf-8"))
    expected_npz_sha = str(export_manifest["artifact"]["sha256"])
    start_ms = int(export_manifest["window"]["startMs"])
    end_ms = int(export_manifest["window"]["endMs"])
    readback_check = validate_readback_npz(
        readback_npz_path,
        expected_sha256=expected_npz_sha,
        expected_start_ms=start_ms,
        expected_max_end_ms=end_ms,
        expected_symbols=SYMBOLS_36,
    )

    with np.load(readback_npz_path, allow_pickle=False) as z:
        timestamps_ms = z["timestamps_ms"].astype(np.int64)
        panel = {k: z[k].astype(np.float64) for k in REQUIRED_PANEL_ARRAYS}

    split_meta = verify_split_isolation(timestamps_ms, DEFAULT_SPLIT_SPEC)
    tr_lo = DEFAULT_SPLIT_SPEC["train_decision_lo"]
    tr_hi = DEFAULT_SPLIT_SPEC["train_decision_hi"]
    dev_lo = DEFAULT_SPLIT_SPEC["inner_dev_decision_lo"]
    dev_hi = DEFAULT_SPLIT_SPEC["inner_dev_decision_hi"]
    tcn_tr_lo = DEFAULT_SPLIT_SPEC["tcn_inner_tr_lo"]
    tcn_tr_hi = DEFAULT_SPLIT_SPEC["tcn_inner_tr_hi"]
    tcn_es_lo = DEFAULT_SPLIT_SPEC["tcn_inner_es_lo"]
    tcn_es_hi = DEFAULT_SPLIT_SPEC["tcn_inner_es_hi"]

    # 1. Real R28 factor & target computation using ACTUAL pipeline_worker_r28_xs_dl_foundry.py
    feats = build_causal_xs_features_and_targets(panel)
    ts_z_26 = np.ascontiguousarray(feats["tab_52"][:, :, 26:], dtype=np.float32)
    feats_for_manifest = {
        "cs_z_26": feats["cs_z_26"],
        "ts_z_26": ts_z_26,
        "tab_52": feats["tab_52"],
    }

    # Verify zero NaNs in train/inner_dev target slices
    if not bool(np.all(np.isfinite(feats["y_cs"][:, tr_lo:tr_hi, :]))):
        raise ValueError("Non-finite target values in train slice")
    if not bool(np.all(np.isfinite(feats["y_cs"][:, dev_lo:dev_hi, :]))):
        raise ValueError("Non-finite target values in inner_dev slice")

    # 2. Evaluate 3 real audited R28 factors (`rust_factor_ast` + `python_panel_transform`)
    inv = load_r28_factor_inventory()
    raw_by_slug = {rf["canonicalSlug"]: rf for rf in inv["rawFactors"]}
    factor_evaluations: Dict[str, Dict[str, Any]] = {}
    for slug in EVALUATED_FACTOR_SLUGS:
        factor_evaluations[slug] = evaluate_single_factor(
            factor_meta=raw_by_slug[slug],
            feats=feats,
            split_spec=DEFAULT_SPLIT_SPEC,
        )

    output_dir = output_dir.resolve()
    artifacts_dir = output_dir / "artifacts"
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    ns = len(SYMBOLS_36)
    blend_w = (0.0, 0.4, 0.6)  # R28 canonical default horizon blend h12_24

    def _eval_model_preds(pred_dev: np.ndarray) -> Dict[str, Any]:
        ic_by_h = {
            f"{h_val}h": compute_xs_ic_metrics(pred_dev[:, :, hi_i], feats["y_cs"][:, dev_lo:dev_hi, hi_i], step=4)
            for hi_i, h_val in enumerate(HORIZONS)
        }
        al_dev = blend_w[0] * pred_dev[:, :, 0] + blend_w[1] * pred_dev[:, :, 1] + blend_w[2] * pred_dev[:, :, 2]
        bt = compute_pre_all_costs_backtest_accounting(
            al_dev,
            feats["rv72_bps"][:, dev_lo:dev_hi],
            feats["close"][:, dev_lo:dev_hi],
            feats["funding_bar"][:, dev_lo:dev_hi],
        )
        return {
            "horizonBlendWeights": list(blend_w),
            "innerDevIcByHorizon": ic_by_h,
            "innerDevBacktestPreAllCosts": bt,
        }

    # 3. Model Family 1 (Exported): `arm0_zerofit_xs_ridge` (`ridge_fixed_l2`, consuming `tab_52`)
    t_arm0 = time.time()
    X_tr = feats["tab_52"][:, tr_lo:tr_hi, :].reshape(-1, 52)
    Y_tr = feats["y_cs"][:, tr_lo:tr_hi, :].reshape(-1, 3)
    XtX = (X_tr.T @ X_tr).astype(np.float64) + 500.0 * np.eye(52, dtype=np.float64)
    W_ridge = np.linalg.solve(XtX, (X_tr.T @ Y_tr).astype(np.float64)).astype(np.float32)
    pred_dev_arm0 = feats["tab_52"][:, dev_lo:dev_hi, :] @ W_ridge
    pred_dev_arm0 -= pred_dev_arm0.mean(axis=0, keepdims=True)
    arm0_metrics = _eval_model_preds(pred_dev_arm0)
    arm0_metrics["trainElapsedSeconds"] = round(time.time() - t_arm0, 3)
    arm0_metrics["lambda"] = 500.0
    arm0_metrics["device"] = "cpu"
    arm0_metrics["consumedMatrixKeys"] = ["tab_52"]

    arm0_dir = artifacts_dir / "arm0_zerofit_xs_ridge"
    arm0_dir.mkdir(parents=True, exist_ok=True)
    arm0_weights_path = arm0_dir / "r28_arm0_zerofit_xs_ridge_weights.npz"
    arm0_preds_path = arm0_dir / "r28_arm0_zerofit_xs_ridge_inner_dev_preds.npz"
    arm0_metrics_path = arm0_dir / "r28_arm0_zerofit_xs_ridge_metrics.json"
    np.savez_compressed(arm0_weights_path, weights=W_ridge, lambdas=np.array([500.0, 500.0, 500.0], dtype=np.float64))
    np.savez_compressed(arm0_preds_path, inner_dev_preds=pred_dev_arm0.astype(np.float32), timestamps_ms=timestamps_ms[dev_lo:dev_hi])
    arm0_metrics_path.write_text(json.dumps(arm0_metrics, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    # 4. In-Memory-Only Control: `arm0b_purged_cv_xs_ridge` (`ridge_purged_inner_cv`, NOT exported)
    t_arm0b = time.time()
    cv_ridge = fit_purged_cv_xs_ridge(feats["tab_52"], feats["y_cs"], tr_lo, tr_hi, purge_hours=PURGE_HOURS)
    pred_dev_arm0b = feats["tab_52"][:, dev_lo:dev_hi, :] @ cv_ridge["weights"]
    pred_dev_arm0b -= pred_dev_arm0b.mean(axis=0, keepdims=True)
    arm0b_metrics = _eval_model_preds(pred_dev_arm0b)
    arm0b_metrics["trainElapsedSeconds"] = round(time.time() - t_arm0b, 3)
    arm0b_metrics["selectedLambdas"] = [float(x) for x in cv_ridge["selected_lambdas"]]
    arm0b_metrics["device"] = "cpu"
    arm0b_metrics["consumedMatrixKeys"] = ["tab_52"]
    arm0b_metrics["exportScope"] = "executed_in_memory_only"

    # 5. Model Family 2 (Exported): `arm2_temporal_tcn_3seed` (`temporal_tcn_3seed`, PyTorch CPU, consuming ONLY `cs_z_26` 26x48h!)
    t_arm2 = time.time()
    device = torch.device("cpu")
    pred_dev_arm2 = np.zeros((ns, dev_hi - dev_lo, 3), dtype=np.float32)
    arm2_dir = artifacts_dir / "arm2_temporal_tcn_3seed"
    arm2_dir.mkdir(parents=True, exist_ok=True)
    arm2_weight_files: List[Tuple[Path, str]] = []
    seed_val_losses: Dict[str, float] = {}
    for sd in seeds:
        ts_sd = time.time()
        mdl_tcn, best_vl = train_tcn_fold_seed(
            feats["cs_z_26"],
            feats["y_cs"],
            tcn_tr_lo,
            tcn_tr_hi,
            tcn_es_lo,
            tcn_es_hi,
            int(sd),
            device,
            epochs=int(tcn_epochs),
        )
        seed_val_losses[f"s{sd}"] = round(float(best_vl), 6)
        pred_dev_arm2 += predict_tcn_slice(mdl_tcn, feats["cs_z_26"], dev_lo, dev_hi, device) / float(len(seeds))
        ckpt_path = arm2_dir / f"r28_arm2_temporal_tcn_3seed_s{sd}.pt"
        torch.save(
            {
                "seed": int(sd),
                "epochs": int(tcn_epochs),
                "best_inner_es_loss": float(best_vl),
                "state_dict": {k: v.detach().cpu() for k, v in mdl_tcn.state_dict().items()},
            },
            ckpt_path,
        )
        arm2_weight_files.append((ckpt_path, "model_weights"))
        print(
            f"[r28-cpu] arm2_temporal_tcn_3seed seed={sd} epochs={tcn_epochs} best_inner_es_loss={best_vl:.6f} elapsed={time.time() - ts_sd:.1f}s",
            flush=True,
        )

    pred_dev_arm2 -= pred_dev_arm2.mean(axis=0, keepdims=True)
    arm2_metrics = _eval_model_preds(pred_dev_arm2)
    arm2_metrics["trainElapsedSeconds"] = round(time.time() - t_arm2, 3)
    arm2_metrics["seeds"] = [int(s) for s in seeds]
    arm2_metrics["epochs"] = int(tcn_epochs)
    arm2_metrics["torchVersion"] = torch.__version__
    arm2_metrics["device"] = "cpu"
    arm2_metrics["innerTrainEarlyStopSplit"] = {"tr": [tcn_tr_lo, tcn_tr_hi], "es": [tcn_es_lo, tcn_es_hi]}
    arm2_metrics["seedBestInnerEsLoss"] = seed_val_losses
    arm2_metrics["consumedMatrixKeys"] = ["cs_z_26"]

    arm2_preds_path = arm2_dir / "r28_arm2_temporal_tcn_3seed_inner_dev_preds.npz"
    arm2_metrics_path = arm2_dir / "r28_arm2_temporal_tcn_3seed_metrics.json"
    np.savez_compressed(arm2_preds_path, inner_dev_preds=pred_dev_arm2.astype(np.float32), timestamps_ms=timestamps_ms[dev_lo:dev_hi])
    arm2_metrics_path.write_text(json.dumps(arm2_metrics, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    # 6. Emit canonical R28 execution manifest (materializing cs_z_26, ts_z_26, tab_52 + verifying ALL exported arm files!)
    executed_arm_files: Dict[str, List[Tuple[Path, str]]] = {
        "arm0_zerofit_xs_ridge": [
            (arm0_weights_path, "model_weights"),
            (arm0_preds_path, "predictions"),
            (arm0_metrics_path, "metadata"),
        ],
        "arm2_temporal_tcn_3seed": [
            *arm2_weight_files,
            (arm2_preds_path, "predictions"),
            (arm2_metrics_path, "metadata"),
        ],
    }
    executed_arm_names = [
        "arm0_zerofit_xs_ridge",
        "arm0b_purged_cv_xs_ridge",
        "arm2_temporal_tcn_3seed",
    ]

    # Pick winning exported arm purely by inner_dev 6bp Sharpe for reporting (both exported arms remain `exported_arm`!)
    arm0_sh = arm0_metrics["innerDevBacktestPreAllCosts"]["sharpeNet6bp"]
    arm2_sh = arm2_metrics["innerDevBacktestPreAllCosts"]["sharpeNet6bp"]
    best_exported_arm = "arm0_zerofit_xs_ridge" if arm0_sh >= arm2_sh else "arm2_temporal_tcn_3seed"

    manifest_path, lineage_manifest = emit_r28_factor_lineage_manifest_from_materialized(
        artifacts_dir,
        study_id=study_id,
        dataset_snapshot_digest=expected_npz_sha,
        feats=feats_for_manifest,
        executed_arm_files=executed_arm_files,
        executed_arm_names=executed_arm_names,
        winning_arm=None,  # Keep both exported arms labeled `exported_arm` (multi-family export)
        winner_only_export=False,
        worker_path=DEFAULT_WORKER_PATH,
        expected_tracked_rel_path="research-pipeline/pipeline_worker_r28_xs_dl_foundry.py",
    )

    py_verification = verify_r28_execution_manifest(
        lineage_manifest,
        base_dir=artifacts_dir,
        require_verified_code_commit=require_verified_code_commit,
        expected_tracked_rel_path="research-pipeline/pipeline_worker_r28_xs_dl_foundry.py",
    )
    if not py_verification["ok"]:
        raise RuntimeError(f"Python manifest verification failed: {py_verification['errors']}")

    run_summary: Dict[str, Any] = {
        "schema": "monday.v3.p2_r28_local_cpu_real_run_summary.v1",
        "executedAtUtc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "totalElapsedSeconds": round(time.time() - t0, 2),
        "computeEnvironment": {
            "device": "cpu",
            "gpuUsed": False,
            "paidCloudResourcesUsed": False,
            "pythonVersion": sys.version.split()[0],
            "numpyVersion": np.__version__,
            "torchVersion": torch.__version__,
        },
        "studyId": study_id,
        "inputShard": {
            "gcsNpzUri": gcs_npz_uri,
            "gcsManifestUri": gcs_manifest_uri,
            "readbackLocalNpzPath": str(readback_npz_path.resolve()),
            "readbackLocalManifestPath": str(readback_manifest_path.resolve()),
            "npzSha256": expected_npz_sha,
            "npzByteSize": readback_check["byteSize"],
            "sourceKind": export_manifest["sourceProvenance"]["sourceKind"],
            "isByteCutOfHistorical183dArchive": export_manifest["sourceProvenance"]["isByteCutOfHistorical183dArchive"],
            "window": export_manifest["window"],
            "qualitySummary": export_manifest["qualitySummary"],
            "readbackVerified": readback_check["verified"],
        },
        "timeSplit": split_meta,
        "factorLineageManifestPath": str(manifest_path.resolve()),
        "factorLineageManifestDigest": lineage_manifest["manifestDigest"],
        "codeProvenance": lineage_manifest["codeProvenance"],
        "pythonVerifierResult": py_verification,
        "materializedMatrices": lineage_manifest["executionEvidence"]["materializedMatrices"],
        "factorEvaluations": factor_evaluations,
        "modelFamilies": {
            "bestExportedArmByInnerDevSharpe6bp": best_exported_arm,
            "arm0_zerofit_xs_ridge": {
                "modelFamily": "ridge_fixed_l2",
                "exportScope": "exported_arm",
                "consumedMatrixKeys": ["tab_52"],
                "metrics": arm0_metrics,
            },
            "arm0b_purged_cv_xs_ridge": {
                "modelFamily": "ridge_purged_inner_cv",
                "exportScope": "executed_in_memory_only",
                "consumedMatrixKeys": ["tab_52"],
                "metrics": arm0b_metrics,
            },
            "arm2_temporal_tcn_3seed": {
                "modelFamily": "temporal_tcn_3seed",
                "exportScope": "exported_arm",
                "consumedMatrixKeys": ["cs_z_26"],
                "metrics": arm2_metrics,
            },
        },
        "exportedArtifactArms": lineage_manifest["executionEvidence"]["exportedArtifactArms"],
        "inMemoryOnlyArmNames": lineage_manifest["executionEvidence"]["inMemoryOnlyArmNames"],
    }
    summary_path = (output_dir / "real_cpu_run_summary.json").resolve()
    summary_path.write_text(json.dumps(run_summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return run_summary


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Run real local-CPU R28 factor computation & 2-family consumption proof.")
    parser.add_argument("--readback-npz", type=Path, required=True)
    parser.add_argument("--readback-manifest", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--gcs-npz-uri", default=None)
    parser.add_argument("--gcs-manifest-uri", default=None)
    parser.add_argument("--study-id", default="gov:study:p2-r28-item212-real-cpu")
    parser.add_argument("--tcn-epochs", type=int, default=3)
    parser.add_argument("--require-verified-code-commit", action="store_true")
    args = parser.parse_args(argv)

    summary = run_local_cpu_real_proof(
        readback_npz_path=args.readback_npz,
        readback_manifest_path=args.readback_manifest,
        output_dir=args.output_dir,
        gcs_npz_uri=args.gcs_npz_uri,
        gcs_manifest_uri=args.gcs_manifest_uri,
        study_id=args.study_id,
        tcn_epochs=args.tcn_epochs,
        require_verified_code_commit=args.require_verified_code_commit,
    )
    compact = {
        "totalElapsedSeconds": summary["totalElapsedSeconds"],
        "codeProvenanceStatus": summary["codeProvenance"]["codeProvenanceStatus"],
        "codeCommitSha": summary["codeProvenance"]["codeCommitSha"],
        "pythonVerifierResult": summary["pythonVerifierResult"],
        "factors": {
            slug: {
                "trainSign": ev["trainSelectedSign"],
                "innerDevRankIc24h": ev["innerDevOrientedIcByHorizon"]["24h"]["mean_rank_ic"],
                "innerDevGrossBps": ev["innerDevBacktestPreAllCosts"]["grossReturnBps"],
                "innerDevFeeBps": ev["innerDevBacktestPreAllCosts"]["venueFeeBps"],
                "innerDevSlipBps": ev["innerDevBacktestPreAllCosts"]["slippageBps"],
                "innerDevNetBps": ev["innerDevBacktestPreAllCosts"]["netReturnBps"],
                "innerDevSharpe6bp": ev["innerDevBacktestPreAllCosts"]["sharpeNet6bp"],
                "lifecycleState": ev["honestLifecycleState"],
            }
            for slug, ev in summary["factorEvaluations"].items()
        },
        "models": {
            arm: {
                "innerDevRankIc24h": m["metrics"]["innerDevIcByHorizon"]["24h"]["mean_rank_ic"],
                "innerDevNetBps": m["metrics"]["innerDevBacktestPreAllCosts"]["netReturnBps"],
                "innerDevSharpe6bp": m["metrics"]["innerDevBacktestPreAllCosts"]["sharpeNet6bp"],
                "trainElapsedSeconds": m["metrics"]["trainElapsedSeconds"],
            }
            for arm, m in summary["modelFamilies"].items()
            if isinstance(m, dict) and "metrics" in m
        },
        "factorLineageManifestPath": summary["factorLineageManifestPath"],
    }
    print(json.dumps(compact, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
