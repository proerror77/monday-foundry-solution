"""Weak-Signal Joint Learning, Causal Return Calibration, Cost-Aware Portfolio Optimizer,
Historical Weak-Factor Triage, and Unified PolicyBundleV1 Export.

Key Invariants:
  1. Zero Validation/Holdout Leakage: Ridge shrinkage (`lambda`), horizon blending, return
     calibration (`score -> expected net-of-funding bps`), and optimizer parameters are selected
     strictly within purged inner-train time-series splits (`purge_hours >= max(HORIZONS)`).
  2. Exact Funding Accounting: R28 targets `y_cs = (px_ret - f_paid) - mean_cs` ALREADY deduct
     realized funding cashflows. Calibrated expected return `mu_hat_bps` is therefore net of
     funding and gross of trading fees/slippage; the optimizer NEVER double-deducts funding.
  3. Scale Sensitivity & Cost Hurdle: Unlike scale-invariant rank/std normalization to 100% gross,
     the Cost-Aware Optimizer scales gross leverage dynamically in `[0, max_gross_leverage]` and
     chooses `no_trade` / `hold` whenever expected net edge fails to clear transaction cost +
     uncertainty penalties.
  4. Fail-Closed Factor Quarantine & Promotion: Historical factors tagged `lookahead_contaminated`
     or `timestamp_corrupted` are rejected before matrix assembly. Candidates failing net-of-cost
     validation gates emit `promotion_status = "NO_PROMOTION"`.
"""
from __future__ import annotations

import hashlib
import json
import math
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import numpy as np

DEFAULT_RIDGE_LAMBDA_GRID: Tuple[float, ...] = (
    10.0,
    50.0,
    150.0,
    500.0,
    1500.0,
    5000.0,
    15000.0,
    50000.0,
    150000.0,
    500000.0,
    1500000.0,
    5000000.0,
)

HISTORICAL_FACTOR_DISPOSITIONS: Dict[str, str] = {
    "weak_standalone": "admit_weak_pool",
    "sub_cost_standalone": "admit_auxiliary_predictor",
    "collinear_cluster": "admit_grouped_shrinkage",
    "regime_conditional": "admit_regime_interaction",
    "lookahead_contaminated": "quarantine_reject",
    "timestamp_corrupted": "quarantine_until_repaired",
}

POLICY_BUNDLE_SCHEMA_V1 = "monday.policy_bundle.v1"
XS_ALLOCATOR_POLICY_SCHEMA_V1 = "monday.xs_allocator_policy.v1"

R28_CANONICAL_FEATURE_NAMES_52: Tuple[str, ...] = (
    "cs_r28_ret_1h",
    "cs_r28_ret_4h",
    "cs_r28_ret_12h",
    "cs_r28_ret_24h",
    "cs_r28_ret_72h",
    "cs_r28_ret_168h",
    "cs_r28_rel_btc_4h",
    "cs_r28_rel_btc_24h",
    "cs_r28_rel_btc_72h",
    "cs_r28_rv_12h",
    "cs_r28_rv_72h",
    "cs_r28_vol_ratio",
    "cs_r28_hl_range_4h",
    "cs_r28_close_pos_24h",
    "cs_r28_fund_last_bps",
    "cs_r28_fund_cum_24h",
    "cs_r28_fund_cum_72h",
    "cs_r28_prem_bps",
    "cs_r28_prem_ma_24h",
    "cs_r28_prem_diff_24h",
    "cs_r28_oi_ret_4h",
    "cs_r28_oi_ret_24h",
    "cs_r28_oi_ret_72h",
    "cs_r28_oi_x_ret_24h",
    "cs_r28_log_tv24",
    "cs_r28_tv_surge",
    "ts_r28_ret_1h",
    "ts_r28_ret_4h",
    "ts_r28_ret_12h",
    "ts_r28_ret_24h",
    "ts_r28_ret_72h",
    "ts_r28_ret_168h",
    "ts_r28_rel_btc_4h",
    "ts_r28_rel_btc_24h",
    "ts_r28_rel_btc_72h",
    "ts_r28_rv_12h",
    "ts_r28_rv_72h",
    "ts_r28_vol_ratio",
    "ts_r28_hl_range_4h",
    "ts_r28_close_pos_24h",
    "ts_r28_fund_last_bps",
    "ts_r28_fund_cum_24h",
    "ts_r28_fund_cum_72h",
    "ts_r28_prem_bps",
    "ts_r28_prem_ma_24h",
    "ts_r28_prem_diff_24h",
    "ts_r28_oi_ret_4h",
    "ts_r28_oi_ret_24h",
    "ts_r28_oi_ret_72h",
    "ts_r28_oi_x_ret_24h",
    "ts_r28_log_tv24",
    "ts_r28_tv_surge",
)

RELATIONAL_CANONICAL_FEATURE_NAMES_12: Tuple[str, ...] = (
    "cs_xvenue_funding_spread_bps",
    "cs_xvenue_price_dev_bps",
    "cs_spot_perp_basis_bps",
    "cs_xvenue_lead_lag_bps",
    "cs_xvenue_liq_imbalance",
    "cs_funding_interval_mismatch_h",
    "ts_xvenue_funding_spread_bps",
    "ts_xvenue_price_dev_bps",
    "ts_spot_perp_basis_bps",
    "ts_xvenue_lead_lag_bps",
    "ts_xvenue_liq_imbalance",
    "ts_funding_interval_mismatch_h",
)


def build_purged_inner_splits(
    tr_lo: int,
    tr_hi: int,
    purge_hours: int = 24,
    n_splits: int = 3,
    min_train_bars: int = 240,
    min_val_bars: int = 96,
) -> List[Tuple[int, int, int, int]]:
    """Construct expanding purged inner time-series splits strictly inside `[tr_lo, tr_hi)`."""
    if tr_hi <= tr_lo:
        raise ValueError(f"Invalid train slice [{tr_lo}, {tr_hi})")
    if purge_hours < 0:
        raise ValueError(f"purge_hours must be >= 0, got {purge_hours}")
    span = tr_hi - tr_lo
    required = min_train_bars + purge_hours + min_val_bars
    if span < required:
        # Compact fallback for small synthetic unit tests while preserving strict purge_hours gap
        val_len = max(8, (span - purge_hours) // 3)
        in_tr_hi = tr_hi - val_len - purge_hours
        if in_tr_hi <= tr_lo + 4 or tr_hi - (in_tr_hi + purge_hours) < 4:
            raise ValueError(
                f"Train slice [{tr_lo}, {tr_hi}) too short for purge_hours={purge_hours}"
            )
        return [(tr_lo, in_tr_hi, in_tr_hi + purge_hours, tr_hi)]

    usable_after_min = span - min_train_bars - purge_hours
    eff_splits = max(1, min(int(n_splits), usable_after_min // min_val_bars))
    val_step = usable_after_min // eff_splits
    splits: List[Tuple[int, int, int, int]] = []
    for k in range(eff_splits):
        iv_lo = tr_lo + min_train_bars + purge_hours + k * val_step
        iv_hi = tr_hi if k == eff_splits - 1 else (iv_lo + val_step)
        itr_hi = iv_lo - purge_hours
        if itr_hi <= tr_lo or iv_hi <= iv_lo or (iv_lo - itr_hi) < purge_hours:
            raise ValueError("Purged inner split invariant violated")
        splits.append((tr_lo, itr_hi, iv_lo, iv_hi))
    return splits


def _solve_ridge_grid_from_gram(
    xtx: np.ndarray,
    xty: np.ndarray,
    lambdas: Sequence[float],
    feature_penalties: Optional[np.ndarray] = None,
) -> Dict[float, np.ndarray]:
    """Solve `(X^T X + lambda * D) W = X^T Y` across all candidate `lambda` values via eigendecomposition."""
    p = xtx.shape[0]
    if feature_penalties is not None:
        pen = np.maximum(np.asarray(feature_penalties, dtype=np.float64), 1e-6)
        if pen.shape != (p,):
            raise ValueError(f"feature_penalties shape {pen.shape} != ({p},)")
        inv_sqrt = 1.0 / np.sqrt(pen)
        scaled_xtx = (inv_sqrt[:, None] * xtx) * inv_sqrt[None, :]
        scaled_xty = inv_sqrt[:, None] * xty
    else:
        inv_sqrt = None
        scaled_xtx = 0.5 * (xtx + xtx.T)
        scaled_xty = xty

    scaled_xtx = 0.5 * (scaled_xtx + scaled_xtx.T)
    eigvals, eigvecs = np.linalg.eigh(scaled_xtx)
    eigvals = np.maximum(eigvals, 0.0)
    vt_xty = eigvecs.T @ scaled_xty

    out: Dict[float, np.ndarray] = {}
    for lam in lambdas:
        lam_f = float(lam)
        if lam_f <= 0.0 or not math.isfinite(lam_f):
            raise ValueError(f"Ridge lambda must be positive finite, got {lam}")
        denom = eigvals[:, None] + lam_f
        w_scaled = eigvecs @ (vt_xty / denom)
        w = (inv_sqrt[:, None] * w_scaled) if inv_sqrt is not None else w_scaled
        out[lam_f] = w.astype(np.float64)
    return out


def _cross_sectional_ic_and_mse_score(pred_2d: np.ndarray, target_2d: np.ndarray) -> Tuple[float, float]:
    """Return `(mean_cs_ic, r2_like_score)` across timestamps for `(ns, L)` arrays."""
    ns, length = pred_2d.shape
    ics: List[float] = []
    sq_err = 0.0
    sq_tot = 0.0
    n_obs = 0
    for t in range(length):
        p = pred_2d[:, t].astype(np.float64)
        y = target_2d[:, t].astype(np.float64)
        m = np.isfinite(p) & np.isfinite(y)
        cnt = int(m.sum())
        if cnt < 4:
            continue
        pm = p[m] - float(np.mean(p[m]))
        ym = y[m] - float(np.mean(y[m]))
        den = math.sqrt(float((pm @ pm) * (ym @ ym)))
        ics.append(float((pm @ ym) / den) if den > 1e-12 else 0.0)
        diff = pm - ym
        sq_err += float(diff @ diff)
        sq_tot += float(ym @ ym)
        n_obs += cnt
    mean_ic = float(np.mean(ics)) if ics else 0.0
    r2 = 1.0 - (sq_err / max(sq_tot, 1e-12)) if n_obs > 0 and sq_tot > 1e-12 else -1.0
    return mean_ic, r2


def fit_purged_cv_xs_ridge(
    tab_panel: np.ndarray,
    y_cs_panel: np.ndarray,
    tr_lo: int,
    tr_hi: int,
    purge_hours: int = 24,
    lambda_grid: Sequence[float] = DEFAULT_RIDGE_LAMBDA_GRID,
    n_inner_splits: int = 3,
    feature_penalties: Optional[np.ndarray] = None,
) -> Dict[str, Any]:
    """Fit multi-horizon cross-sectional Ridge with purged inner time-series CV per horizon.

    Inputs:
      - `tab_panel`: `(ns, nb, n_feats)` causal feature tensor
      - `y_cs_panel`: `(ns, nb, n_horizons)` cross-sectionally centered net-of-funding return (bps)
      - `[tr_lo, tr_hi)`: training slice ONLY (never includes outer validation or OOS)

    Returns:
      - `weights`: `(n_feats, n_horizons)` float32 refitted on `[tr_lo, tr_hi)` with selected `lambdas`
      - `selected_lambdas`: list of chosen `lambda` per horizon
      - `oof_preds`: `(ns, oof_len, n_horizons)` strictly out-of-fold inner-CV predictions
      - `oof_targets`: `(ns, oof_len, n_horizons)` matching inner-CV targets
      - `oof_slice`: `(oof_lo, oof_hi)` indices within `[tr_lo, tr_hi)`
      - `cv_diagnostics`: per-horizon grid IC table
    """
    if tab_panel.ndim != 3 or y_cs_panel.ndim != 3:
        raise ValueError("tab_panel and y_cs_panel must be 3D tensors")
    ns, _, n_feats = tab_panel.shape
    n_horizons = y_cs_panel.shape[2]
    lambdas = tuple(float(x) for x in lambda_grid)
    splits = build_purged_inner_splits(
        tr_lo=tr_lo,
        tr_hi=tr_hi,
        purge_hours=purge_hours,
        n_splits=n_inner_splits,
    )

    oof_lo = splits[0][2]
    oof_hi = splits[-1][3]
    oof_len = oof_hi - oof_lo
    grid_oof: Dict[float, np.ndarray] = {
        lam: np.full((ns, oof_len, n_horizons), np.nan, dtype=np.float64) for lam in lambdas
    }

    for itr_lo, itr_hi, iv_lo, iv_hi in splits:
        # Restrict inner-train timestamps so multi-horizon target `t + purge_hours` never crosses `iv_lo`
        x_itr = np.nan_to_num(tab_panel[:, itr_lo:itr_hi, :], nan=0.0).reshape(-1, n_feats).astype(np.float64)
        y_itr_raw = y_cs_panel[:, itr_lo:itr_hi, :].reshape(-1, n_horizons).astype(np.float64)
        valid_rows = np.all(np.isfinite(y_itr_raw), axis=1)
        x_itr = x_itr[valid_rows]
        y_itr = y_itr_raw[valid_rows]
        if len(x_itr) < max(16, n_feats // 2):
            raise ValueError("Insufficient valid inner-train rows for purged CV Ridge")

        xtx = x_itr.T @ x_itr
        xty = x_itr.T @ y_itr
        w_by_lam = _solve_ridge_grid_from_gram(xtx, xty, lambdas, feature_penalties=feature_penalties)

        x_iv = np.nan_to_num(tab_panel[:, iv_lo:iv_hi, :], nan=0.0).astype(np.float64)
        rel_lo, rel_hi = iv_lo - oof_lo, iv_hi - oof_lo
        for lam, w_mat in w_by_lam.items():
            pred_iv = x_iv @ w_mat  # (ns, iv_len, n_horizons)
            pred_iv -= np.mean(pred_iv, axis=0, keepdims=True)
            grid_oof[lam][:, rel_lo:rel_hi, :] = pred_iv

    oof_targets = y_cs_panel[:, oof_lo:oof_hi, :].astype(np.float64)
    selected_lambdas: List[float] = []
    oof_best = np.zeros((ns, oof_len, n_horizons), dtype=np.float32)
    cv_diagnostics: Dict[str, Dict[str, float]] = {}

    for hi in range(n_horizons):
        best_lam = lambdas[0]
        best_obj = -1e18
        h_scores: Dict[str, float] = {}
        for lam in lambdas:
            ic_val, r2_val = _cross_sectional_ic_and_mse_score(
                grid_oof[lam][:, :, hi],
                oof_targets[:, :, hi],
            )
            # Out-of-fold cross-sectional R^2 (1 - MSE/Var(Y)) uniquely identifies the Bayes-optimal
            # Shen-Xiu weak-signal shrinkage lambda* = p * sigma_eps^2 / ||beta||^2 (whereas scale-invariant
            # Pearson IC alone cannot separate lambda on near-isotropic designs).
            obj = r2_val + 0.02 * ic_val
            h_scores[str(int(lam) if lam.is_integer() else lam)] = round(r2_val, 6)
            if obj > best_obj:
                best_obj = obj
                best_lam = lam
        selected_lambdas.append(best_lam)
        oof_best[:, :, hi] = np.nan_to_num(grid_oof[best_lam][:, :, hi], nan=0.0).astype(np.float32)
        cv_diagnostics[f"h{hi}"] = h_scores

    # Refit final weights on full `[tr_lo, tr_hi)` with finite target rows
    # Note: callers ensure `tr_hi + purge_hours <= va_lo` in outer walk-forward folds
    x_full = np.nan_to_num(tab_panel[:, tr_lo:tr_hi, :], nan=0.0).reshape(-1, n_feats).astype(np.float64)
    y_full_raw = y_cs_panel[:, tr_lo:tr_hi, :].reshape(-1, n_horizons).astype(np.float64)
    valid_full = np.all(np.isfinite(y_full_raw), axis=1)
    x_full = x_full[valid_full]
    y_full = y_full_raw[valid_full]
    xtx_full = x_full.T @ x_full
    xty_full = x_full.T @ y_full
    unique_lams = sorted(set(selected_lambdas))
    w_full_by_lam = _solve_ridge_grid_from_gram(
        xtx_full,
        xty_full,
        unique_lams,
        feature_penalties=feature_penalties,
    )
    w_final = np.zeros((n_feats, n_horizons), dtype=np.float32)
    for hi, lam in enumerate(selected_lambdas):
        w_final[:, hi] = w_full_by_lam[lam][:, hi].astype(np.float32)

    return {
        "weights": w_final,
        "selected_lambdas": selected_lambdas,
        "oof_preds": oof_best,
        "oof_targets": oof_targets.astype(np.float32),
        "oof_slice": (oof_lo, oof_hi),
        "inner_splits": splits,
        "cv_diagnostics": cv_diagnostics,
    }


def fit_causal_return_calibrator(
    oof_scores: np.ndarray,
    oof_target_bps: np.ndarray,
    horizon_hours: float = 24.0,
    rebal_hours: float = 8.0,
    ridge_tau: float = 1e-3,
    max_abs_mu_bps: float = 250.0,
) -> Dict[str, Any]:
    """Calibrate raw cross-sectional model scores into expected net-of-funding return (bps per rebalance step).

    IMPORTANT FUNDING INVARIANT:
      `oof_target_bps` in R28 (`y_cs`) ALREADY deducts realized funding paid (`px_ret - f_paid`).
      Therefore the calibrated output `mu_hat_bps` represents expected total price + funding excess
      return over one rebalance interval (`rebal_hours`), BEFORE transaction fees/slippage.
      Downstream portfolio optimization MUST NOT subtract funding a second time.
    """
    s = np.asarray(oof_scores, dtype=np.float64)
    y = np.asarray(oof_target_bps, dtype=np.float64)
    if s.shape != y.shape or s.ndim != 2:
        raise ValueError(f"Score/target shape mismatch: {s.shape} vs {y.shape}")

    # Center cross-sectionally at each timestamp
    valid = np.isfinite(s) & np.isfinite(y)
    s_clean = np.where(valid, s, 0.0)
    y_clean = np.where(valid, y, 0.0)
    cnt_t = np.maximum(valid.sum(axis=0, keepdims=True), 1)
    s_cs = np.where(valid, s_clean - s_clean.sum(axis=0, keepdims=True) / cnt_t, 0.0)
    y_cs = np.where(valid, y_clean - y_clean.sum(axis=0, keepdims=True) / cnt_t, 0.0)

    n_valid = int(valid.sum())
    if n_valid < 16:
        return {
            "slope_horizon_bps_per_unit": 0.0,
            "step_scale": float(rebal_hours) / max(float(horizon_hours), 1.0),
            "effective_slope_step_bps": 0.0,
            "residual_mad_bps": 25.0,
            "oof_ic": 0.0,
            "max_abs_mu_bps": float(max_abs_mu_bps),
            "funding_already_deducted_in_target": True,
        }

    ss = float(np.sum(s_cs * s_cs))
    sy = float(np.sum(s_cs * y_cs))
    yy = float(np.sum(y_cs * y_cs))
    oof_ic = sy / math.sqrt(ss * yy) if (ss > 1e-12 and yy > 1e-12) else 0.0

    # Clamp negative slope to 0.0 fail-closed: inverted OOF signal produces 0 expected edge -> 0 position!
    # Note: OLS slope `sy / ss = IC * (sigma_y / sigma_s)` ALREADY shrinks `sigma_y` by `IC`;
    # apply Gaussian Empirical-Bayes slope shrinkage `t^2 / (1 + t^2)` over effective non-overlapping observations.
    raw_slope = max(0.0, sy / (ss + float(ridge_tau) * max(ss, 1e-6)))
    step_scale = min(1.0, max(float(rebal_hours), 1.0) / max(float(horizon_hours), 1.0))
    n_eff = max(float(n_valid) / max(float(horizon_hours), 1.0), 16.0)
    t_stat = max(0.0, oof_ic) * math.sqrt(n_eff)
    eb_shrink = min(1.0, max(0.20, (t_stat * t_stat) / (1.0 + t_stat * t_stat))) if raw_slope > 0.0 else 0.0
    eff_slope_horizon = raw_slope * eb_shrink
    eff_slope_step = eff_slope_horizon * step_scale

    resid = (y_cs[valid] - eff_slope_horizon * s_cs[valid]) * step_scale
    resid_mad = float(np.median(np.abs(resid))) * 1.4826 if len(resid) > 0 else 25.0

    return {
        "slope_horizon_bps_per_unit": round(float(eff_slope_horizon), 8),
        "step_scale": round(float(step_scale), 6),
        "effective_slope_step_bps": round(float(eff_slope_step), 8),
        "residual_mad_bps": round(float(max(resid_mad, 1.0)), 4),
        "oof_ic": round(float(oof_ic), 5),
        "max_abs_mu_bps": float(max_abs_mu_bps),
        "funding_already_deducted_in_target": True,
    }


def apply_return_calibrator(
    raw_scores_t: np.ndarray,
    rv_bps_t: np.ndarray,
    calibrator: Dict[str, Any],
    score_dispersion_t: Optional[np.ndarray] = None,
) -> Tuple[np.ndarray, np.ndarray]:
    """Map raw cross-sectional scores at timestamp `t` to `(mu_hat_step_bps, uncertainty_step_bps)`."""
    if not calibrator.get("funding_already_deducted_in_target", False):
        raise ValueError("Calibrator must explicitly confirm funding_already_deducted_in_target=True")
    s = np.nan_to_num(np.asarray(raw_scores_t, dtype=np.float64), nan=0.0)
    s_centered = s - float(np.mean(s))
    slope = max(0.0, float(calibrator.get("effective_slope_step_bps", 0.0)))
    cap = max(1.0, float(calibrator.get("max_abs_mu_bps", 250.0)))
    mu_hat = np.clip(slope * s_centered, -cap, cap)
    mu_hat -= float(np.mean(mu_hat))

    rv = np.maximum(np.nan_to_num(np.asarray(rv_bps_t, dtype=np.float64), nan=50.0), 10.0)
    resid_mad = max(1.0, float(calibrator.get("residual_mad_bps", 20.0)))
    # Per-step uncertainty combines per-coin realized volatility and calibration error floor
    u_hat = 0.05 * rv + 0.02 * resid_mad
    if score_dispersion_t is not None:
        disp = np.maximum(np.nan_to_num(np.asarray(score_dispersion_t, dtype=np.float64), nan=0.0), 0.0)
        u_hat = u_hat + 0.25 * slope * disp
    return mu_hat, u_hat


def estimate_shrunk_covariance_bps2(
    rv_bps_t: np.ndarray,
    trailing_returns_bps: Optional[np.ndarray] = None,
    shrinkage: float = 0.50,
    rebal_hours: float = 8.0,
) -> np.ndarray:
    """Build positive-definite causal risk matrix `Sigma` in `bps^2` over `rebal_hours`."""
    rv_hr = np.maximum(np.nan_to_num(np.asarray(rv_bps_t, dtype=np.float64), nan=50.0), 12.0)
    step_var = (rv_hr * rv_hr) * max(float(rebal_hours), 1.0)
    diag_cov = np.diag(step_var)
    if trailing_returns_bps is None:
        return diag_cov
    ret = np.asarray(trailing_returns_bps, dtype=np.float64)
    if ret.ndim != 2 or ret.shape[0] != len(rv_hr) or ret.shape[1] < 24:
        return diag_cov
    clean = np.nan_to_num(ret, nan=0.0)
    clean -= np.mean(clean, axis=1, keepdims=True)
    sample_hr = (clean @ clean.T) / float(max(clean.shape[1] - 1, 1))
    sample_step = sample_hr * max(float(rebal_hours), 1.0)
    rho = min(1.0, max(0.05, float(shrinkage)))
    cov = (1.0 - rho) * sample_step + rho * diag_cov
    return 0.5 * (cov + cov.T) + 1e-6 * np.eye(len(rv_hr), dtype=np.float64)


def _solve_neutral_soft_box_at_tau(
    z: np.ndarray,
    cap_w: float,
    tau: float,
) -> np.ndarray:
    """Exact O(N log N) root of `sum_i clip(soft_threshold(z_i - nu, tau), -cap_w, cap_w) == 0`."""
    knots = np.unique(
        np.concatenate([z - tau - cap_w, z - tau, z + tau, z + tau + cap_w])
    )
    diff = z[None, :] - knots[:, None]
    soft = np.sign(diff) * np.maximum(np.abs(diff) - tau, 0.0)
    vals = np.sum(np.clip(soft, -cap_w, cap_w), axis=1)

    zero_idx = np.flatnonzero(np.abs(vals) <= 1e-13)
    if len(zero_idx) > 0:
        nu = 0.5 * float(knots[zero_idx[0]] + knots[zero_idx[-1]])
    else:
        neg_idx = np.flatnonzero(vals < 0.0)
        if len(neg_idx) == 0:
            nu = float(knots[-1])
        elif neg_idx[0] == 0:
            nu = float(knots[0])
        else:
            hi_i = int(neg_idx[0])
            lo_i = hi_i - 1
            f_lo = float(vals[lo_i])
            f_hi = float(vals[hi_i])
            a = float(knots[lo_i])
            b = float(knots[hi_i])
            nu = a + (f_lo / max(f_lo - f_hi, 1e-18)) * (b - a)

    d = z - nu
    w = np.clip(np.sign(d) * np.maximum(np.abs(d) - tau, 0.0), -cap_w, cap_w)
    w[np.abs(w) <= 1e-13] = 0.0
    return w


def project_dollar_neutral_capped_box(
    w_raw: np.ndarray,
    max_weight: float = 0.12,
    max_gross_leverage: float = 1.0,
) -> np.ndarray:
    """Exact Euclidean projection of `w_raw` onto `{sum(w) == 0, |w_i| <= max_weight, sum(|w_i|) <= max_gross_leverage}`.

    Matches Rust `JointL1QpProblem` / `project_dollar_neutral_general_box` KKT conditions:
      `w_i = clip(soft_threshold(z_i - nu, tau), -max_weight, max_weight)` with `tau >= 0`
      active only when unconstrained gross exposure exceeds `max_gross_leverage`.
    """
    z = np.nan_to_num(np.asarray(w_raw, dtype=np.float64), nan=0.0)
    n = len(z)
    if n < 2 or max_weight <= 0.0 or max_gross_leverage <= 0.0:
        return np.zeros_like(z)
    if float(np.max(np.abs(z - float(np.mean(z))))) <= 1e-13:
        return np.zeros_like(z)

    cap_w = float(max_weight)
    max_g = float(max_gross_leverage)

    # 1. Complementary slackness check at tau = 0 (L1 gross leverage cap inactive)
    w0 = _solve_neutral_soft_box_at_tau(z, cap_w, 0.0)
    g0 = float(np.sum(np.abs(w0)))
    if g0 <= 1e-12:
        return np.zeros_like(z)
    if g0 <= max_g + 1e-11:
        return w0

    # 2. Active L1 gross leverage cap: bisect tau > 0 so sum(|w(tau)|) == max_gross_leverage
    tau_lo = 0.0
    tau_hi = float(np.max(np.abs(z - float(np.median(z))))) + cap_w + 1.0
    for _ in range(44):
        tau_mid = 0.5 * (tau_lo + tau_hi)
        w_mid = _solve_neutral_soft_box_at_tau(z, cap_w, tau_mid)
        g_mid = float(np.sum(np.abs(w_mid)))
        if abs(g_mid - max_g) <= 1e-11:
            return w_mid
        if g_mid > max_g:
            tau_lo = tau_mid
        else:
            tau_hi = tau_mid
    w_out = _solve_neutral_soft_box_at_tau(z, cap_w, 0.5 * (tau_lo + tau_hi))
    if float(np.sum(np.abs(w_out))) <= 1e-12:
        return np.zeros_like(z)
    return w_out


def _prox_two_point_l1(
    v: np.ndarray,
    w0: np.ndarray,
    tau_turn: Any,
    tau_unc: np.ndarray,
) -> np.ndarray:
    """Exact proximal operator of `tau_turn * |w - w0| + tau_unc * |w|` evaluated elementwise.

    Minimizes `0.5 * (w - v)^2 + tau_turn * |w - w0| + tau_unc * |w|` in closed form by testing
    the two kink points `{0, w0}` and the three smooth linear regions `(-inf, lo), (lo, hi), (hi, +inf)`.
    `tau_turn` may be either a float scalar or a `(N,)` per-symbol cost vector.
    """
    tau_t = np.asarray(tau_turn, dtype=np.float64)
    if tau_t.ndim == 0:
        tau_t_row = float(tau_t)
    else:
        tau_t_row = tau_t[None, :]
    cand_0 = np.zeros_like(v)
    cand_w0 = w0.copy()
    c_pp = v - tau_t - tau_unc
    c_mm = v + tau_t + tau_unc
    c_pm = v - tau_t + tau_unc
    c_mp = v + tau_t - tau_unc

    cands = np.stack([cand_0, cand_w0, c_pp, c_mm, c_pm, c_mp], axis=0)  # (6, N)
    objs = (
        0.5 * (cands - v[None, :]) ** 2
        + tau_t_row * np.abs(cands - w0[None, :])
        + tau_unc[None, :] * np.abs(cands)
    )
    best_idx = np.argmin(objs, axis=0)
    return cands[best_idx, np.arange(len(v))]


def evaluate_portfolio_objective_bps(
    w: np.ndarray,
    w0: np.ndarray,
    mu_bps: np.ndarray,
    cov_bps2: np.ndarray,
    eff_cost_bps: Any,
    uncertainty_bps: np.ndarray,
    risk_aversion: float,
    uncertainty_aversion: float,
    impact_kappa_bps: Optional[np.ndarray] = None,
) -> float:
    """Evaluate `w^T mu - 0.5 * lambda * w^T Sigma w - sum(c_i |dw_i|) - 0.5 * sum(kappa_i dw_i^2) - gamma_u * sum(u_i * |w_i|)` in bps."""
    dw = w - w0
    expected_edge = float(np.dot(w, mu_bps))
    risk_pen = 0.5 * float(risk_aversion) * float(w @ (cov_bps2 @ w))
    c_arr = np.asarray(eff_cost_bps, dtype=np.float64)
    turn_cost = float(np.sum(c_arr * np.abs(dw))) if c_arr.ndim > 0 else float(c_arr) * float(np.sum(np.abs(dw)))
    imp_cost = (
        0.5 * float(np.sum(np.asarray(impact_kappa_bps, dtype=np.float64) * (dw * dw)))
        if impact_kappa_bps is not None
        else 0.0
    )
    unc_pen = float(uncertainty_aversion) * float(np.sum(uncertainty_bps * np.abs(w)))
    return expected_edge - risk_pen - turn_cost - imp_cost - unc_pen


def optimize_cost_aware_weights(
    mu_step_bps: np.ndarray,
    cov_step_bps2: np.ndarray,
    w_current: np.ndarray,
    one_way_cost_bps: float,
    uncertainty_step_bps: Optional[np.ndarray] = None,
    tradable_mask: Optional[np.ndarray] = None,
    risk_aversion: float = 0.0025,
    uncertainty_aversion: float = 0.25,
    turnover_amortization: float = 0.50,
    max_weight: float = 0.12,
    max_gross_leverage: float = 1.0,
    no_trade_deadband: float = 0.002,
    btc_beta_risk_multiplier: float = 0.0,
    symbol_btc_betas: Optional[np.ndarray] = None,
    market_var_step_bps2: Optional[float] = None,
    spread_cost_multiplier: float = 0.0,
    symbol_spread_bps: Optional[np.ndarray] = None,
    impact_bps_at_unit_turnover: float = 0.0,
    rv_bps_t: Optional[np.ndarray] = None,
    n_iters: int = 96,
) -> Dict[str, Any]:
    """Deterministic proximal-gradient Cost-Aware Portfolio Optimizer with factor covariance,
    per-symbol spread + quadratic size impact, and explicit 5-action comparison.
    """
    mu_full = np.nan_to_num(np.asarray(mu_step_bps, dtype=np.float64), nan=0.0)
    n_full = len(mu_full)
    w0_full = np.nan_to_num(np.asarray(w_current, dtype=np.float64), nan=0.0)

    if tradable_mask is not None:
        tmask = np.asarray(tradable_mask, dtype=bool)
        if tmask.shape != (n_full,):
            raise ValueError(f"tradable_mask shape {tmask.shape} != ({n_full},)")
        if not np.all(tmask):
            idx_tr = np.flatnonzero(tmask)
            if len(idx_tr) < 2:
                return {
                    "weights": np.zeros(n_full, dtype=np.float64),
                    "action": "no_trade",
                    "objective_bps": 0.0,
                    "expected_gross_edge_bps": 0.0,
                    "expected_turn_cost_bps": 0.0,
                    "gross_leverage": 0.0,
                    "turnover": 0.0,
                }
            u_sub = (
                np.asarray(uncertainty_step_bps, dtype=np.float64)[idx_tr]
                if uncertainty_step_bps is not None
                else None
            )
            cov_sub = np.asarray(cov_step_bps2, dtype=np.float64)[np.ix_(idx_tr, idx_tr)]
            beta_sub = (
                np.asarray(symbol_btc_betas, dtype=np.float64)[idx_tr]
                if symbol_btc_betas is not None
                else None
            )
            sp_sub = (
                np.asarray(symbol_spread_bps, dtype=np.float64)[idx_tr]
                if symbol_spread_bps is not None
                else None
            )
            rv_sub = (
                np.asarray(rv_bps_t, dtype=np.float64)[idx_tr]
                if rv_bps_t is not None
                else None
            )
            sub_res = optimize_cost_aware_weights(
                mu_step_bps=mu_full[idx_tr],
                cov_step_bps2=cov_sub,
                w_current=w0_full[idx_tr],
                one_way_cost_bps=one_way_cost_bps,
                uncertainty_step_bps=u_sub,
                tradable_mask=None,
                risk_aversion=risk_aversion,
                uncertainty_aversion=uncertainty_aversion,
                turnover_amortization=turnover_amortization,
                max_weight=max_weight,
                max_gross_leverage=max_gross_leverage,
                no_trade_deadband=no_trade_deadband,
                btc_beta_risk_multiplier=btc_beta_risk_multiplier,
                symbol_btc_betas=beta_sub,
                market_var_step_bps2=market_var_step_bps2,
                spread_cost_multiplier=spread_cost_multiplier,
                symbol_spread_bps=sp_sub,
                impact_bps_at_unit_turnover=impact_bps_at_unit_turnover,
                rv_bps_t=rv_sub,
                n_iters=n_iters,
            )
            w_out = np.zeros(n_full, dtype=np.float64)
            w_out[idx_tr] = sub_res["weights"]
            return {
                **sub_res,
                "weights": w_out,
            }

    mu = mu_full
    n = n_full
    w0_raw = w0_full
    w_hold = project_dollar_neutral_capped_box(
        w0_raw,
        max_weight=max_weight,
        max_gross_leverage=max_gross_leverage,
    )
    u = (
        np.maximum(np.nan_to_num(np.asarray(uncertainty_step_bps, dtype=np.float64), nan=0.0), 0.0)
        if uncertainty_step_bps is not None
        else np.zeros(n, dtype=np.float64)
    )
    cov = np.asarray(cov_step_bps2, dtype=np.float64).copy()
    lam_risk = max(1e-8, float(risk_aversion))
    gamma_u = max(0.0, float(uncertainty_aversion))
    amort = max(0.1, min(2.0, float(turnover_amortization)))
    base_cost = max(0.0, float(one_way_cost_bps))

    # Optional explicit BTC-beta low-rank factor covariance augmentation: Sigma <- Sigma + m_beta * var_mkt * beta * beta^T
    if float(btc_beta_risk_multiplier) > 0.0 and symbol_btc_betas is not None:
        betas = np.clip(np.nan_to_num(np.asarray(symbol_btc_betas, dtype=np.float64), nan=1.0), -4.0, 4.0)
        mkt_v = float(market_var_step_bps2) if (market_var_step_bps2 is not None and market_var_step_bps2 > 0.0) else float(np.median(np.diag(cov)))
        cov = cov + float(btc_beta_risk_multiplier) * max(mkt_v, 1.0) * np.outer(betas, betas)

    # Per-symbol linear turnover cost vector (base fee + spread_mult * spread_i) * amort
    sp_mult = max(0.0, min(2.0, float(spread_cost_multiplier)))
    if sp_mult > 0.0 and symbol_spread_bps is not None:
        sp_vec = np.maximum(np.nan_to_num(np.asarray(symbol_spread_bps, dtype=np.float64), nan=0.0), 0.0)
        eff_cost_vec = (base_cost + sp_mult * sp_vec) * amort
    else:
        eff_cost_vec = np.full(n, base_cost * amort, dtype=np.float64)

    # Per-symbol quadratic size impact kappa_i * 0.5 * (w_i - w0_i)^2
    imp_unit = max(0.0, float(impact_bps_at_unit_turnover)) * amort
    if imp_unit > 0.0:
        if rv_bps_t is not None:
            rv_c = np.maximum(np.nan_to_num(np.asarray(rv_bps_t, dtype=np.float64), nan=50.0), 12.0)
        else:
            rv_c = np.sqrt(np.maximum(np.diag(cov), 144.0))
        med_rv = max(float(np.median(rv_c)), 12.0)
        kappa_vec = imp_unit * np.clip(rv_c / med_rv, 0.5, 4.0)
    else:
        kappa_vec = np.zeros(n, dtype=np.float64)

    # Exact spectral Lipschitz constant L = ||lam_risk * Sigma + diag(kappa)||_2
    smooth_mat = 0.5 * (lam_risk * (cov + cov.T)) + np.diag(kappa_vec)
    if n > 0:
        max_eig = float(np.linalg.eigvalsh(smooth_mat)[-1])
    else:
        max_eig = 1.0
    lip = max(max_eig, 1e-4)
    step = 1.0 / lip

    w = w_hold.copy()
    y = w.copy()
    t_fista = 1.0
    tau_turn = step * eff_cost_vec
    tau_unc = step * gamma_u * u

    for _ in range(max(8, int(n_iters))):
        grad_smooth = (lam_risk * (cov @ y) + kappa_vec * (y - w0_raw)) - mu
        v = y - step * grad_smooth
        w_prox = _prox_two_point_l1(v, w0_raw, tau_turn, tau_unc)
        w_next = project_dollar_neutral_capped_box(
            w_prox,
            max_weight=max_weight,
            max_gross_leverage=max_gross_leverage,
        )
        t_next = 0.5 * (1.0 + math.sqrt(1.0 + 4.0 * t_fista * t_fista))
        y = w_next + ((t_fista - 1.0) / t_next) * (w_next - w)
        if float(np.max(np.abs(w_next - w))) < 1e-7:
            w = w_next
            break
        w = w_next
        t_fista = t_next

    if no_trade_deadband > 0.0:
        small = np.abs(w - w_hold) < float(no_trade_deadband)
        if np.any(small):
            w = project_dollar_neutral_capped_box(
                np.where(small, w_hold, w),
                max_weight=max_weight,
                max_gross_leverage=max_gross_leverage,
            )

    candidates: List[Tuple[str, np.ndarray]] = [
        ("hold_current", w_hold),
        ("full_exit", np.zeros(n, dtype=np.float64)),
        ("reduce_exposure", 0.5 * w_hold),
        (
            "partial_rebalance",
            project_dollar_neutral_capped_box(
                0.5 * w_hold + 0.5 * w,
                max_weight=max_weight,
                max_gross_leverage=max_gross_leverage,
            ),
        ),
        ("rebalance_to_target", w),
    ]

    best_action = "hold_current"
    best_w = w_hold
    best_obj = evaluate_portfolio_objective_bps(
        w_hold, w0_raw, mu, cov, eff_cost_vec, u, lam_risk, gamma_u, impact_kappa_bps=kappa_vec
    )
    best_turn = float(np.sum(np.abs(w_hold - w0_raw)))

    for act_name, w_c in candidates[1:]:
        obj_c = evaluate_portfolio_objective_bps(
            w_c, w0_raw, mu, cov, eff_cost_vec, u, lam_risk, gamma_u, impact_kappa_bps=kappa_vec
        )
        turn_c = float(np.sum(np.abs(w_c - w0_raw)))
        if obj_c > best_obj + 1e-6 or (abs(obj_c - best_obj) <= 1e-6 and turn_c < best_turn - 1e-9):
            best_action = act_name
            best_w = w_c
            best_obj = obj_c
            best_turn = turn_c

    gross = float(np.sum(np.abs(best_w)))
    if gross <= 1e-9 and float(np.sum(np.abs(w0_raw))) <= 1e-9:
        best_action = "no_trade"
    dw_best = best_w - w0_raw
    exp_turn_cost = float(np.sum(eff_cost_vec * np.abs(dw_best)) + 0.5 * np.sum(kappa_vec * (dw_best * dw_best)))

    return {
        "weights": best_w,
        "action": best_action,
        "objective_bps": round(float(best_obj), 5),
        "expected_gross_edge_bps": round(float(np.dot(best_w, mu)), 5),
        "expected_turn_cost_bps": round(exp_turn_cost, 5),
        "gross_leverage": round(gross, 6),
        "turnover": round(best_turn, 6),
    }


def compute_realized_friction_usd(
    trade_abs_usd_vec: np.ndarray,
    eq_ref: float,
    fee_one_way_frac: float,
    rv_col: np.ndarray,
    symbol_spread_bps_t: Optional[np.ndarray] = None,
    spread_cost_multiplier: float = 0.0,
    impact_bps_at_unit_turnover: float = 0.0,
) -> float:
    """Shared realized one-way fee + half-spread + quadratic size-impact cashflow charge in USD."""
    tot_tr = float(np.sum(trade_abs_usd_vec))
    if tot_tr <= 1e-12:
        return 0.0
    cost_usd = float(fee_one_way_frac) * tot_tr
    sp_mult_c = max(0.0, min(2.0, float(spread_cost_multiplier)))
    if sp_mult_c > 0.0 and symbol_spread_bps_t is not None:
        sp_clean = np.maximum(np.nan_to_num(np.asarray(symbol_spread_bps_t, dtype=np.float64), nan=0.0), 0.0)
        cost_usd += 1e-4 * float(np.sum((sp_mult_c * sp_clean) * trade_abs_usd_vec))
    imp_u = max(0.0, float(impact_bps_at_unit_turnover))
    if imp_u > 0.0 and eq_ref > 1e-12:
        rv_clean = np.maximum(np.nan_to_num(np.asarray(rv_col, dtype=np.float64), nan=50.0), 12.0)
        med_rv_c = max(float(np.median(rv_clean)), 12.0)
        kap_vec = imp_u * np.clip(rv_clean / med_rv_c, 0.5, 4.0)
        dw_abs = trade_abs_usd_vec / eq_ref
        cost_usd += 1e-4 * eq_ref * 0.5 * float(np.sum(kap_vec * (dw_abs * dw_abs)))
    return cost_usd


def simulate_cost_aware_xs_portfolio(
    raw_scores: np.ndarray,
    rv72_bps: np.ndarray,
    close: np.ndarray,
    funding_bar: np.ndarray,
    calibrator: Dict[str, Any],
    rebal_hours: int = 8,
    fee_rt_bps: float = 4.0,
    extra_slippage_one_way_bps: float = 0.0,
    risk_aversion: float = 0.0025,
    uncertainty_aversion: float = 0.25,
    turnover_amortization: float = 0.50,
    max_weight: float = 0.12,
    max_gross_leverage: float = 1.0,
    no_trade_deadband: float = 0.002,
    cov_lookback_hours: int = 168,
    cov_shrinkage: float = 0.50,
    btc_beta_risk_multiplier: float = 0.0,
    spread_cost_multiplier: float = 0.0,
    symbol_spread_bps_panel: Optional[np.ndarray] = None,
    impact_bps_at_unit_turnover: float = 0.0,
    btc_index: int = 0,
) -> Dict[str, Any]:
    """Strictly causal hourly MTM portfolio simulator driven by `optimize_cost_aware_weights`.

    Reconciles exact USD cashflows (`price_pnl_pct + funding_pnl_pct - fee_drag_pct == ret_pct`)
    while dynamically choosing `{no_trade, hold_current, reduce_exposure, partial_rebalance,
    rebalance_to_target, full_exit}` at each scheduled decision bar.
    """
    ns, length = raw_scores.shape
    if length < 2:
        return {
            "ret_pct": 0.0,
            "ann_ret_pct": 0.0,
            "sharpe": 0.0,
            "max_dd_pct": 0.0,
            "price_pnl_pct": 0.0,
            "funding_pnl_pct": 0.0,
            "fee_drag_pct": 0.0,
            "avg_daily_turnover": 0.0,
            "avg_gross_leverage": 0.0,
            "n_rebalances": 0,
            "n_skipped_no_trade": 0,
            "action_counts": {},
        }

    opt_one_way_cost_bps = 0.5 * float(fee_rt_bps) + max(0.0, float(extra_slippage_one_way_bps))
    # Deduct full one-way execution friction (exchange fee + extra slippage) from simulated cashflows
    fee_one_way_frac = opt_one_way_cost_bps * 1e-4

    # Precompute strictly causal 1h returns in bps for shrinkage covariance estimation
    ret_1h_bps = np.zeros((ns, length), dtype=np.float64)
    c_prev = np.maximum(close[:, :-1], 1e-12)
    valid_step = (close[:, :-1] > 0.0) & (close[:, 1:] > 0.0) & np.isfinite(close[:, :-1]) & np.isfinite(close[:, 1:])
    ret_1h_bps[:, 1:] = np.where(valid_step, 1e4 * (close[:, 1:] - close[:, :-1]) / c_prev, 0.0)

    qty = np.zeros(ns, dtype=np.float64)
    equity = 1.0
    peak = 1.0
    max_dd = 0.0
    hourly_rets = np.zeros(length - 1, dtype=np.float64)
    tot_price_ret = 0.0
    tot_fund_ret = 0.0
    tot_fee_ret = 0.0
    tot_turnover = 0.0
    tot_gross = 0.0
    n_rebal = 0
    n_skipped = 0
    action_counts: Dict[str, int] = {}

    for t in range(length - 1):
        prev_eq = max(equity, 1e-6)
        c0 = close[:, t]
        c1 = close[:, t + 1]
        valid_c0 = (c0 > 0.0) & np.isfinite(c0)
        notional = np.where(valid_c0, qty * c0, 0.0)
        w_cur = notional / prev_eq
        fee_usd = 0.0

        sp_t: Optional[np.ndarray] = None
        if symbol_spread_bps_panel is not None:
            sp_arr = np.asarray(symbol_spread_bps_panel, dtype=np.float64)
            sp_t = sp_arr[:, t] if sp_arr.ndim == 2 else sp_arr

        def _realized_friction_usd(trade_abs_usd_vec: np.ndarray, eq_ref: float, rv_col: np.ndarray) -> float:
            return compute_realized_friction_usd(
                trade_abs_usd_vec=trade_abs_usd_vec,
                eq_ref=eq_ref,
                fee_one_way_frac=fee_one_way_frac,
                rv_col=rv_col,
                symbol_spread_bps_t=sp_t,
                spread_cost_multiplier=spread_cost_multiplier,
                impact_bps_at_unit_turnover=impact_bps_at_unit_turnover,
            )

        if t % rebal_hours == 0:
            mu_t, u_t = apply_return_calibrator(raw_scores[:, t], rv72_bps[:, t], calibrator)
            hist_lo = max(1, t - int(cov_lookback_hours) + 1)
            trailing = ret_1h_bps[:, hist_lo : t + 1] if (t + 1 - hist_lo) >= 24 else None
            cov_t = estimate_shrunk_covariance_bps2(
                rv72_bps[:, t],
                trailing_returns_bps=trailing,
                shrinkage=cov_shrinkage,
                rebal_hours=float(rebal_hours),
            )
            betas_t: Optional[np.ndarray] = None
            mkt_var_t: Optional[float] = None
            if float(btc_beta_risk_multiplier) > 0.0 and trailing is not None and 0 <= btc_index < ns:
                r_btc = trailing[btc_index]
                v_btc = float(np.var(r_btc))
                if v_btc > 1e-9:
                    r_c = trailing - np.mean(trailing, axis=1, keepdims=True)
                    rb_c = r_btc - float(np.mean(r_btc))
                    betas_t = np.clip((r_c @ rb_c) / (float(len(rb_c)) * v_btc), -3.5, 3.5)
                    mkt_var_t = v_btc * float(rebal_hours)
            decision = optimize_cost_aware_weights(
                mu_step_bps=mu_t,
                cov_step_bps2=cov_t,
                w_current=w_cur,
                one_way_cost_bps=opt_one_way_cost_bps,
                uncertainty_step_bps=u_t,
                tradable_mask=valid_c0,
                risk_aversion=risk_aversion,
                uncertainty_aversion=uncertainty_aversion,
                turnover_amortization=turnover_amortization,
                max_weight=max_weight,
                max_gross_leverage=max_gross_leverage,
                no_trade_deadband=no_trade_deadband,
                btc_beta_risk_multiplier=btc_beta_risk_multiplier,
                symbol_btc_betas=betas_t,
                market_var_step_bps2=mkt_var_t,
                spread_cost_multiplier=spread_cost_multiplier,
                symbol_spread_bps=sp_t,
                impact_bps_at_unit_turnover=impact_bps_at_unit_turnover,
                rv_bps_t=rv72_bps[:, t],
            )
            act = decision["action"]
            action_counts[act] = action_counts.get(act, 0) + 1
            w_new = decision["weights"]
            tgt_notional = w_new * prev_eq
            # Execute trades strictly on tradable symbols; halted/missing-price symbols hold existing qty untouched
            trade_vec = np.where(valid_c0, np.abs(tgt_notional - notional), 0.0)
            trade_usd = float(np.sum(trade_vec))
            if trade_usd / prev_eq > 1e-6:
                fee_usd += _realized_friction_usd(trade_vec, prev_eq, rv72_bps[:, t])
                tot_turnover += trade_usd / prev_eq
                qty = np.where(valid_c0, tgt_notional / np.maximum(c0, 1e-12), qty)
                n_rebal += 1
            else:
                n_skipped += 1

        valid_px = valid_c0 & (c1 > 0.0) & np.isfinite(c1)
        px_diff = np.where(valid_px, c1 - c0, 0.0)
        end_notional = np.where(valid_px, qty * c1, np.where(valid_c0, qty * c0, 0.0))
        fb_next = np.nan_to_num(funding_bar[:, t + 1], nan=0.0)
        price_pnl_usd = float(np.dot(qty, px_diff))
        fund_pnl_usd = float(-np.dot(end_notional, fb_next))

        if t == length - 2:
            close_vec = np.abs(end_notional)
            close_usd = float(np.sum(close_vec))
            if close_usd > 1e-12:
                eq_end_ref = max(prev_eq + price_pnl_usd + fund_pnl_usd, 1e-6)
                fee_usd += _realized_friction_usd(close_vec, eq_end_ref, rv72_bps[:, t])
                tot_turnover += close_usd / prev_eq

        bar_pnl_usd = price_pnl_usd + fund_pnl_usd - fee_usd
        hourly_rets[t] = bar_pnl_usd / prev_eq
        tot_price_ret += price_pnl_usd
        tot_fund_ret += fund_pnl_usd
        tot_fee_ret += fee_usd

        equity = max(1e-6, equity + bar_pnl_usd)
        tot_gross += float(np.sum(np.abs(end_notional))) / max(equity, 1e-6)
        peak = max(peak, equity)
        max_dd = max(max_dd, 100.0 * (peak - equity) / max(peak, 1e-6))

    days = max((length - 1) / 24.0, 1e-6)
    ret_pct = 100.0 * (equity - 1.0)
    ann_ret_pct = 100.0 * (equity ** (365.0 / days) - 1.0) if equity > 1e-6 else -100.0
    sd = float(np.std(hourly_rets))
    sharpe = float(np.mean(hourly_rets) / sd * math.sqrt(8760.0)) if sd > 1e-12 else 0.0
    return {
        "ret_pct": round(ret_pct, 3),
        "ann_ret_pct": round(ann_ret_pct, 2),
        "sharpe": round(sharpe, 3),
        "max_dd_pct": round(max_dd, 3),
        "price_pnl_pct": round(100.0 * tot_price_ret, 3),
        "funding_pnl_pct": round(100.0 * tot_fund_ret, 3),
        "fee_drag_pct": round(100.0 * tot_fee_ret, 3),
        "avg_daily_turnover": round(tot_turnover / days, 3),
        "avg_gross_leverage": round(tot_gross / float(length - 1), 3),
        "n_rebalances": n_rebal,
        "n_skipped_no_trade": n_skipped,
        "action_counts": action_counts,
    }


def select_cost_aware_policy_on_inner_oof(
    oof_preds: np.ndarray,
    oof_targets: np.ndarray,
    rv_oof: np.ndarray,
    close_oof: np.ndarray,
    fb_oof: np.ndarray,
    fee_rt_bps: float = 6.0,
    symbol_spread_bps_panel: Optional[np.ndarray] = None,
    btc_beta_risk_multiplier: float = 0.0,
    spread_cost_multiplier: float = 0.0,
    impact_bps_at_unit_turnover: float = 0.0,
) -> Dict[str, Any]:
    """Select horizon blend, return calibrator, and risk-aversion strictly on purged inner-train OOF!

    Never touches outer `fold.validation`, `blind_oos`, or `sealed_holdout`.
    """
    blends = {
        "h4_12": (0.5, 0.5, 0.0),
        "h12_only": (0.0, 1.0, 0.0),
        "h12_24": (0.0, 0.4, 0.6),
        "h24_only": (0.0, 0.0, 1.0),
        "h4_12_24": (0.2, 0.35, 0.45),
    }
    horizon_eff_hours = {
        "h4_12": 8.0,
        "h12_only": 12.0,
        "h12_24": 19.2,
        "h24_only": 24.0,
        "h4_12_24": 15.8,
    }

    best_bundle: Optional[Dict[str, Any]] = None
    best_obj = -1e18

    for b_nm, b_w in blends.items():
        score_oof = (
            b_w[0] * oof_preds[:, :, 0]
            + b_w[1] * oof_preds[:, :, 1]
            + b_w[2] * oof_preds[:, :, 2]
        )
        target_oof = (
            b_w[0] * oof_targets[:, :, 0]
            + b_w[1] * oof_targets[:, :, 1]
            + b_w[2] * oof_targets[:, :, 2]
        )
        h_eff = horizon_eff_hours[b_nm]
        for rh in (4, 8, 12):
            cal = fit_causal_return_calibrator(
                oof_scores=score_oof,
                oof_target_bps=target_oof,
                horizon_hours=h_eff,
                rebal_hours=float(rh),
            )
            for risk_av, unc_av in ((0.0015, 0.08), (0.0030, 0.15), (0.0060, 0.25)):
                sim = simulate_cost_aware_xs_portfolio(
                    raw_scores=score_oof,
                    rv72_bps=rv_oof,
                    close=close_oof,
                    funding_bar=fb_oof,
                    calibrator=cal,
                    rebal_hours=rh,
                    fee_rt_bps=fee_rt_bps,
                    risk_aversion=risk_av,
                    uncertainty_aversion=unc_av,
                    btc_beta_risk_multiplier=btc_beta_risk_multiplier,
                    spread_cost_multiplier=spread_cost_multiplier,
                    symbol_spread_bps_panel=symbol_spread_bps_panel,
                    impact_bps_at_unit_turnover=impact_bps_at_unit_turnover,
                )
                obj = sim["sharpe"] + 0.05 * sim["ret_pct"] - 0.20 * sim["max_dd_pct"]
                if obj > best_obj:
                    best_obj = obj
                    best_bundle = {
                        "blend": b_nm,
                        "weights": b_w,
                        "effective_horizon_hours": h_eff,
                        "rebal_hours": rh,
                        "risk_aversion": risk_av,
                        "uncertainty_aversion": unc_av,
                        "turnover_amortization": 0.50,
                        "no_trade_deadband": 0.002,
                        "calibrator": cal,
                        "inner_oof_net_sharpe": sim["sharpe"],
                        "inner_oof_net_ret_pct": sim["ret_pct"],
                    }

    assert best_bundle is not None
    return best_bundle


def triage_historical_factors(
    factor_records: Sequence[Dict[str, Any]],
    regime_signal: Optional[np.ndarray] = None,
) -> Dict[str, Any]:
    """Classify and assemble historical failed/weak factors into a governed joint-learning matrix.

    Failure-reason rules:
      - `weak_standalone` -> admitted with standard L2 penalty (`1.0x`)
      - `sub_cost_standalone` -> admitted as auxiliary predictor (`1.25x` L2 penalty)
      - `collinear_cluster` -> admitted with group-scaled L2 penalty (`cluster_size * 1.5x`)
      - `regime_conditional` -> admitted multiplied by causal `regime_signal` (`1.5x` L2 penalty)
      - `lookahead_contaminated` -> QUARANTINED (never enters feature matrix)
      - `timestamp_corrupted` -> QUARANTINED unless `timestamp_repaired == True` AND `pit_verified == True`
    """
    admitted_arrays: List[np.ndarray] = []
    admitted_meta: List[Dict[str, Any]] = []
    quarantined: List[Dict[str, Any]] = []
    penalties: List[float] = []

    # Count collinear cluster sizes first for grouped shrinkage
    cluster_counts: Dict[str, int] = {}
    for rec in factor_records:
        if rec.get("failure_reason") == "collinear_cluster":
            cid = str(rec.get("cluster_id") or "default_cluster")
            cluster_counts[cid] = cluster_counts.get(cid, 0) + 1

    expected_shape: Optional[Tuple[int, int]] = None
    for rec in factor_records:
        fid = str(rec.get("factor_id") or "").strip()
        if not fid:
            raise ValueError("Historical factor record missing factor_id")
        reason = str(rec.get("failure_reason") or "").strip()
        if reason not in HISTORICAL_FACTOR_DISPOSITIONS:
            raise ValueError(f"Unknown historical factor failure_reason: {reason!r}")

        disposition = HISTORICAL_FACTOR_DISPOSITIONS[reason]
        if reason == "lookahead_contaminated":
            quarantined.append({"factor_id": fid, "reason": reason, "disposition": disposition})
            continue
        if reason == "timestamp_corrupted":
            if not (bool(rec.get("timestamp_repaired")) and bool(rec.get("pit_verified"))):
                quarantined.append({"factor_id": fid, "reason": reason, "disposition": disposition})
                continue
            disposition = "admit_repaired_pit_verified"

        vals = np.asarray(rec["values"], dtype=np.float32)
        if vals.ndim != 2:
            raise ValueError(f"Factor {fid} values must have shape (ns, nb), got {vals.shape}")
        if expected_shape is None:
            expected_shape = vals.shape
        elif vals.shape != expected_shape:
            raise ValueError(f"Factor {fid} shape {vals.shape} != expected {expected_shape}")

        clean = np.nan_to_num(vals.astype(np.float64), nan=0.0)
        if reason == "regime_conditional":
            if regime_signal is None:
                quarantined.append(
                    {"factor_id": fid, "reason": "missing_causal_regime_signal", "disposition": "quarantine_missing_regime"}
                )
                continue
            reg = np.asarray(regime_signal, dtype=np.float64)
            if reg.shape == (expected_shape[1],):
                reg = np.broadcast_to(reg[None, :], expected_shape)
            elif reg.shape != expected_shape:
                raise ValueError(f"regime_signal shape {reg.shape} incompatible with {expected_shape}")
            clean = clean * np.clip(np.nan_to_num(reg, nan=0.0), -3.0, 3.0)

        # Cross-sectionally robust-standardize at each bar (strictly causal at timestamp t)
        med = np.median(clean, axis=0, keepdims=True)
        mad = np.median(np.abs(clean - med), axis=0, keepdims=True) * 1.4826
        sd = np.std(clean, axis=0, keepdims=True)
        scale = np.where(mad > 1e-6, mad, np.where(sd > 1e-6, sd, 1.0))
        z_cs = np.clip((clean - med) / scale, -4.0, 4.0).astype(np.float32)

        if reason == "weak_standalone":
            pen = 1.0
        elif reason == "sub_cost_standalone":
            pen = 1.25
        elif reason == "collinear_cluster":
            cid = str(rec.get("cluster_id") or "default_cluster")
            pen = 1.5 * float(max(1, cluster_counts.get(cid, 1)))
        elif reason == "regime_conditional":
            pen = 1.5
        else:
            pen = 1.25

        admitted_arrays.append(z_cs)
        penalties.append(pen)
        admitted_meta.append(
            {
                "factor_id": fid,
                "failure_reason": reason,
                "disposition": disposition,
                "shrinkage_multiplier": pen,
            }
        )

    matrix = (
        np.stack(admitted_arrays, axis=-1)
        if admitted_arrays
        else np.zeros((expected_shape[0], expected_shape[1], 0) if expected_shape else (0, 0, 0), dtype=np.float32)
    )
    return {
        "feature_tensor": matrix,
        "feature_penalties": np.array(penalties, dtype=np.float64),
        "admitted": admitted_meta,
        "quarantined": quarantined,
    }


def evaluate_incremental_factor_ablation(
    base_tab: np.ndarray,
    extra_tab: np.ndarray,
    y_cs: np.ndarray,
    rv72_bps: np.ndarray,
    close: np.ndarray,
    funding_bar: np.ndarray,
    tr_lo: int,
    tr_hi: int,
    eval_lo: int,
    eval_hi: int,
    extra_penalties: Optional[np.ndarray] = None,
    purge_hours: int = 24,
    fee_rt_bps: float = 6.0,
) -> Dict[str, Any]:
    """Measure incremental net-of-cost return & Sharpe of adding a factor group under identical optimizer rules."""
    if eval_lo < tr_hi + purge_hours:
        raise ValueError(
            f"Evaluation slice [{eval_lo}, {eval_hi}) violates purge gap ({purge_hours}h) after tr_hi={tr_hi}"
        )

    base_fit = fit_purged_cv_xs_ridge(base_tab, y_cs, tr_lo, tr_hi, purge_hours=purge_hours)
    oof_lo, oof_hi = base_fit["oof_slice"]
    base_pol = select_cost_aware_policy_on_inner_oof(
        base_fit["oof_preds"],
        base_fit["oof_targets"],
        rv72_bps[:, oof_lo:oof_hi],
        close[:, oof_lo:oof_hi],
        funding_bar[:, oof_lo:oof_hi],
        fee_rt_bps=fee_rt_bps,
    )
    bw = base_pol["weights"]
    p_base = np.nan_to_num(base_tab[:, eval_lo:eval_hi, :], nan=0.0) @ base_fit["weights"]
    p_base -= np.mean(p_base, axis=0, keepdims=True)
    s_base = bw[0] * p_base[:, :, 0] + bw[1] * p_base[:, :, 1] + bw[2] * p_base[:, :, 2]
    sim_base = simulate_cost_aware_xs_portfolio(
        s_base,
        rv72_bps[:, eval_lo:eval_hi],
        close[:, eval_lo:eval_hi],
        funding_bar[:, eval_lo:eval_hi],
        calibrator=base_pol["calibrator"],
        rebal_hours=base_pol["rebal_hours"],
        fee_rt_bps=fee_rt_bps,
        risk_aversion=base_pol["risk_aversion"],
    )

    if extra_tab.shape[2] == 0:
        return {
            "base_metrics": sim_base,
            "augmented_metrics": sim_base,
            "delta_net_ret_pct": 0.0,
            "delta_net_sharpe": 0.0,
            "retain_factor_group": False,
        }

    joint_tab = np.concatenate([base_tab, extra_tab], axis=-1)
    base_pen = np.ones(base_tab.shape[2], dtype=np.float64)
    ext_pen = (
        np.asarray(extra_penalties, dtype=np.float64)
        if extra_penalties is not None and len(extra_penalties) == extra_tab.shape[2]
        else np.ones(extra_tab.shape[2], dtype=np.float64)
    )
    joint_pen = np.concatenate([base_pen, ext_pen], axis=0)
    aug_fit = fit_purged_cv_xs_ridge(
        joint_tab,
        y_cs,
        tr_lo,
        tr_hi,
        purge_hours=purge_hours,
        feature_penalties=joint_pen,
    )
    a_oof_lo, a_oof_hi = aug_fit["oof_slice"]
    aug_pol = select_cost_aware_policy_on_inner_oof(
        aug_fit["oof_preds"],
        aug_fit["oof_targets"],
        rv72_bps[:, a_oof_lo:a_oof_hi],
        close[:, a_oof_lo:a_oof_hi],
        funding_bar[:, a_oof_lo:a_oof_hi],
        fee_rt_bps=fee_rt_bps,
    )
    aw = aug_pol["weights"]
    p_aug = np.nan_to_num(joint_tab[:, eval_lo:eval_hi, :], nan=0.0) @ aug_fit["weights"]
    p_aug -= np.mean(p_aug, axis=0, keepdims=True)
    s_aug = aw[0] * p_aug[:, :, 0] + aw[1] * p_aug[:, :, 1] + aw[2] * p_aug[:, :, 2]
    sim_aug = simulate_cost_aware_xs_portfolio(
        s_aug,
        rv72_bps[:, eval_lo:eval_hi],
        close[:, eval_lo:eval_hi],
        funding_bar[:, eval_lo:eval_hi],
        calibrator=aug_pol["calibrator"],
        rebal_hours=aug_pol["rebal_hours"],
        fee_rt_bps=fee_rt_bps,
        risk_aversion=aug_pol["risk_aversion"],
    )

    d_ret = round(float(sim_aug["ret_pct"] - sim_base["ret_pct"]), 4)
    d_sh = round(float(sim_aug["sharpe"] - sim_base["sharpe"]), 4)
    return {
        "base_metrics": sim_base,
        "augmented_metrics": sim_aug,
        "delta_net_ret_pct": d_ret,
        "delta_net_sharpe": d_sh,
        "retain_factor_group": bool(d_sh > 0.05 and d_ret >= -0.05),
    }


EULER_MASCHERONI_GAMMA = 0.5772156649015329


def _std_norm_cdf(z: float) -> float:
    return 0.5 * (1.0 + math.erf(float(z) / math.sqrt(2.0)))


def _std_norm_ppf(p: float) -> float:
    """Acklam rational inverse standard normal CDF (max error < 1.15e-9 across (0, 1))."""
    q = min(1.0 - 1e-12, max(1e-12, float(p)))
    a = (
        -3.969683028665376e01,
        2.209460984245205e02,
        -2.759285104469687e02,
        1.383577518672690e02,
        -3.066479806614716e01,
        2.506628277459239e00,
    )
    b = (
        -5.447609879822406e01,
        1.615858368580409e02,
        -1.556989798598866e02,
        6.680131188771972e01,
        -1.328068155288572e01,
    )
    c = (
        -7.784894002430293e-03,
        -3.223964580411365e-01,
        -2.400758277161838e00,
        -2.549732539343734e00,
        4.374664141464968e00,
        2.938163982698783e00,
    )
    d = (
        7.784695709041462e-03,
        3.224671290700398e-01,
        2.445134137142996e00,
        3.754408661907416e00,
    )
    p_low = 0.02425
    p_high = 1.0 - p_low
    if q < p_low:
        r = math.sqrt(-2.0 * math.log(q))
        return (((((c[0] * r + c[1]) * r + c[2]) * r + c[3]) * r + c[4]) * r + c[5]) / (
            (((d[0] * r + d[1]) * r + d[2]) * r + d[3]) * r + 1.0
        )
    if q <= p_high:
        u = q - 0.5
        r = u * u
        return ((((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * u) / (
            ((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1.0
        )
    r = math.sqrt(-2.0 * math.log(1.0 - q))
    return -(((((c[0] * r + c[1]) * r + c[2]) * r + c[3]) * r + c[4]) * r + c[5]) / (
        (((d[0] * r + d[1]) * r + d[2]) * r + d[3]) * r + 1.0
    )


def compute_deflated_sharpe_ratio(
    observed_ann_sharpe: float,
    *,
    effective_trial_count: int,
    n_obs: int = 456,
    obs_per_year: float = 8760.0,
    skewness: float = 0.0,
    kurtosis: float = 3.0,
    cross_trial_sr_std_ann: Optional[float] = None,
    min_dsr_gate: float = 0.65,
) -> Dict[str, Any]:
    """Compute Bailey & Lopez de Prado (2014) Deflated Sharpe Ratio (DSR) on annualized Sharpe inputs.

    Converts annualized Sharpe (`SR_ann`) to per-observation Sharpe (`sr = SR_ann / sqrt(obs_per_year)`),
    evaluates expected maximum null Sharpe `sr0(N_eff)` across `effective_trial_count` trials, and adjusts
    for sample length `n_obs`, skewness `gamma_3`, and kurtosis `gamma_4` (`3.0` for Gaussian).
    """
    n_eff = max(1, int(effective_trial_count))
    t_obs = max(4, int(n_obs))
    ann_factor = math.sqrt(max(float(obs_per_year), 1.0))
    sr_ann = float(observed_ann_sharpe) if math.isfinite(float(observed_ann_sharpe)) else -10.0
    sr_step = sr_ann / ann_factor

    if cross_trial_sr_std_ann is not None and math.isfinite(float(cross_trial_sr_std_ann)) and float(cross_trial_sr_std_ann) > 0.0:
        sigma_sr_step = float(cross_trial_sr_std_ann) / ann_factor
    else:
        sigma_sr_step = 1.0 / math.sqrt(float(max(t_obs - 1, 1)))

    if n_eff <= 1:
        sr0_step = 0.0
    else:
        z1 = _std_norm_ppf(1.0 - 1.0 / float(n_eff))
        z2 = _std_norm_ppf(1.0 - 1.0 / (float(n_eff) * math.e))
        sr0_step = sigma_sr_step * ((1.0 - EULER_MASCHERONI_GAMMA) * z1 + EULER_MASCHERONI_GAMMA * z2)

    g3 = float(skewness) if math.isfinite(float(skewness)) else 0.0
    g4 = max(1.0, float(kurtosis) if math.isfinite(float(kurtosis)) else 3.0)
    var_term = max(1e-8, 1.0 - g3 * sr_step + 0.25 * (g4 - 1.0) * (sr_step * sr_step))
    z_dsr = ((sr_step - sr0_step) * math.sqrt(float(t_obs - 1))) / math.sqrt(var_term)
    dsr = _std_norm_cdf(z_dsr)
    req_z = _std_norm_ppf(min(0.9999, max(0.0001, float(min_dsr_gate))))
    req_sr_ann = (sr0_step + req_z / math.sqrt(float(t_obs - 1))) * ann_factor
    gate_passed = bool(math.isfinite(dsr) and dsr >= float(min_dsr_gate))

    return {
        "gate_passed": gate_passed,
        "effective_trial_count": n_eff,
        "n_obs": t_obs,
        "observed_ann_sharpe": round(sr_ann, 4),
        "expected_max_null_ann_sharpe": round(sr0_step * ann_factor, 4),
        "required_ann_sharpe_hurdle": round(req_sr_ann, 4),
        "deflated_sharpe_ratio": round(float(dsr), 6),
        "min_dsr_gate": round(float(min_dsr_gate), 4),
    }


class SampleExposureLedgerV1:
    """Append-only cross-study sample exposure tracker keyed by `(dataset_snapshot_digest, window_id)`."""

    def __init__(self, entries: Optional[Sequence[Dict[str, Any]]] = None) -> None:
        self._entries: List[Dict[str, Any]] = []
        for e in entries or ():
            self.record_trial(
                study_id=str(e["study_id"]),
                dataset_snapshot_digest=str(e["dataset_snapshot_digest"]),
                window_id=str(e["window_id"]),
                trial_arms=int(e.get("trial_arms", 1)),
            )

    def record_trial(
        self,
        *,
        study_id: str,
        dataset_snapshot_digest: str,
        window_id: str,
        trial_arms: int = 1,
    ) -> Dict[str, Any]:
        if len(dataset_snapshot_digest) != 64:
            raise ValueError("dataset_snapshot_digest must be 64-hex SHA-256")
        rec = {
            "study_id": study_id.strip(),
            "dataset_snapshot_digest": dataset_snapshot_digest,
            "window_id": window_id.strip(),
            "trial_arms": max(1, int(trial_arms)),
        }
        self._entries.append(rec)
        return self.window_exposure(dataset_snapshot_digest, window_id)

    def window_exposure(self, dataset_snapshot_digest: str, window_id: str) -> Dict[str, Any]:
        matched = [
            e
            for e in self._entries
            if e["dataset_snapshot_digest"] == dataset_snapshot_digest and e["window_id"] == window_id.strip()
        ]
        studies = sorted({e["study_id"] for e in matched})
        total_arms = sum(int(e["trial_arms"]) for e in matched)
        return {
            "dataset_snapshot_digest": dataset_snapshot_digest,
            "window_id": window_id.strip(),
            "distinct_study_count": len(studies),
            "studies": studies,
            "effective_trial_count": max(1, total_arms),
        }

    def to_manifest(self) -> Dict[str, Any]:
        payload = {"schema": "monday.sample_exposure_ledger.v1", "entries": list(self._entries)}
        digest = hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        return {**payload, "ledger_sha256": digest}


def build_frozen_xs_allocator_policy_v1(
    *,
    policy_id: str,
    feature_names: Sequence[str],
    horizons_hours: Sequence[int],
    horizon_blend_weights: Sequence[float],
    calibrator: Dict[str, Any],
    optimizer_policy: Dict[str, Any],
    linear_weights: Optional[np.ndarray] = None,
    lgbm_models_by_horizon: Optional[Sequence[Sequence[str]]] = None,
    lgbm_blend_weight: Optional[float] = None,
    one_way_cost_bps: float = 3.0,
) -> Dict[str, Any]:
    """Emit a canonical `monday.xs_allocator_policy.v1` JSON dictionary matching Rust `FrozenXsAllocatorPolicyV1`."""
    f_names = [str(f) for f in feature_names]
    h_hours = [int(h) for h in horizons_hours]
    b_weights = [float(w) for w in horizon_blend_weights]
    n_f = len(f_names)
    n_h = len(h_hours)
    if n_f < 1 or n_h < 1 or len(b_weights) != n_h:
        raise ValueError("Invalid feature_names / horizons_hours / horizon_blend_weights dimensions")
    w_sum = sum(b_weights)
    if w_sum <= 0.0:
        raise ValueError("horizon_blend_weights must sum to positive value")
    b_weights = [round(w / w_sum, 8) for w in b_weights]
    b_weights[-1] = round(1.0 - sum(b_weights[:-1]), 8)

    if linear_weights is not None:
        w_arr = np.nan_to_num(np.asarray(linear_weights, dtype=np.float64), nan=0.0)
        if w_arr.shape != (n_f, n_h):
            raise ValueError(f"linear_weights shape {w_arr.shape} != ({n_f}, {n_h})")
        lin_list = [[round(float(w_arr[i, j]), 8) for j in range(n_h)] for i in range(n_f)]
    else:
        lin_list = [[0.0 for _ in range(n_h)] for _ in range(n_f)]

    cal_block = {
        "effective_slope_step_bps": float(calibrator.get("effective_slope_step_bps", 0.0)),
        "residual_mad_bps": max(0.01, float(calibrator.get("residual_mad_bps", 15.0))),
        "max_abs_mu_bps": max(1.0, float(calibrator.get("max_abs_mu_bps", 200.0))),
        "funding_already_deducted_in_target": bool(
            calibrator.get("funding_already_deducted_in_target", True)
        ),
    }
    rebal_h = int(optimizer_policy.get("rebal_hours", 8))
    opt_block: Dict[str, Any] = {
        "rebalance_interval_millis": max(60_000, rebal_h * 3_600_000),
        "one_way_cost_bps": max(0.0, float(one_way_cost_bps)),
        "risk_aversion": max(1e-6, float(optimizer_policy.get("risk_aversion", 0.0025))),
        "uncertainty_aversion": max(0.0, float(optimizer_policy.get("uncertainty_aversion", 0.25))),
        "turnover_amortization": min(
            2.0, max(0.1, float(optimizer_policy.get("turnover_amortization", 0.50)))
        ),
        "max_symbol_weight": min(0.50, max(0.01, float(optimizer_policy.get("max_weight", 0.12)))),
        "max_gross_leverage": min(
            1.0, max(0.01, float(optimizer_policy.get("max_gross_leverage", 1.0)))
        ),
        "no_trade_deadband": min(
            0.50, max(0.0, float(optimizer_policy.get("no_trade_deadband", 0.002)))
        ),
    }
    for opt_key in (
        "btc_beta_risk_multiplier",
        "spread_cost_multiplier",
        "impact_bps_at_unit_turnover",
    ):
        if optimizer_policy.get(opt_key) is not None:
            opt_block[opt_key] = float(optimizer_policy[opt_key])

    body_no_sha: Dict[str, Any] = {
        "schema_version": XS_ALLOCATOR_POLICY_SCHEMA_V1,
        "policy_id": str(policy_id).strip(),
        "feature_names": f_names,
        "horizons_hours": h_hours,
        "horizon_blend_weights": b_weights,
        "linear_weights": lin_list,
        "calibrator": cal_block,
        "optimizer": opt_block,
    }
    if lgbm_models_by_horizon is not None:
        lgbm_clean = [[str(m) for m in h_models] for h_models in lgbm_models_by_horizon]
        if len(lgbm_clean) != n_h:
            raise ValueError(f"lgbm_models_by_horizon len {len(lgbm_clean)} != {n_h}")
        body_no_sha["lgbm_models_by_horizon"] = lgbm_clean
        body_no_sha["lgbm_blend_weight"] = (
            float(lgbm_blend_weight) if lgbm_blend_weight is not None else 1.0
        )

    pol_sha = hashlib.sha256(
        json.dumps(body_no_sha, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return {
        "schema_version": XS_ALLOCATOR_POLICY_SCHEMA_V1,
        "policy_id": body_no_sha["policy_id"],
        "policy_sha256": pol_sha,
        **{k: v for k, v in body_no_sha.items() if k not in ("schema_version", "policy_id")},
    }


def backflow_learning_directives_and_negative_bundles(
    *,
    directives: Sequence[Dict[str, Any]],
    factor_values_by_id: Dict[str, np.ndarray],
    negative_policy_bundles: Sequence[Dict[str, Any]] = (),
) -> List[Dict[str, Any]]:
    """ deterministically convert MondayV3 `LearningDirective` objects and `NO_PROMOTION` research bundles
    into typed `triage_historical_factors` candidate records with content-addressed provenance.
    """
    records: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()

    def _classify_directive_text(cat: str, summary: str) -> str:
        blob = f"{cat} {summary}".lower()
        if any(tok in blob for tok in ("lookahead", "future", "leak", "未来", "泄漏")):
            return "lookahead_contaminated"
        if any(tok in blob for tok in ("timestamp", "clock", "skew", "late_ingest", "时间戳")):
            return "timestamp_corrupted"
        if any(tok in blob for tok in ("collinear", "redundant", "duplicate", "corr", "共线", "高度相关")):
            return "collinear_cluster"
        if any(tok in blob for tok in ("regime", "conditional", "state", "体制", "特定市场")):
            return "regime_conditional"
        if any(tok in blob for tok in ("fee", "cost", "turnover", "slippage", "手续费", "成本", "换手")):
            return "sub_cost_standalone"
        return "weak_standalone"

    for d in directives:
        props = d.get("properties") if isinstance(d.get("properties"), dict) else d
        fid = str(props.get("factorId") or props.get("directiveId") or "").strip()
        if not fid or fid not in factor_values_by_id or fid in seen_ids:
            continue
        seen_ids.add(fid)
        explicit_reason = str(props.get("failureReason") or "").strip()
        directive_category = " ".join(
            str(x)
            for x in (
                props.get("category"),
                props.get("directiveType"),
                props.get("failureMode"),
                props.get("scope"),
            )
            if x
        )
        directive_text = " ".join(
            str(x)
            for x in (
                props.get("summary"),
                props.get("falsifiedClaim"),
                props.get("title"),
                props.get("ruleText"),
                props.get("lessonSummary"),
            )
            if x
        )
        reason = (
            explicit_reason
            if explicit_reason in HISTORICAL_FACTOR_DISPOSITIONS
            else _classify_directive_text(directive_category, directive_text)
        )
        arr = np.asarray(factor_values_by_id[fid], dtype=np.float32)
        prov_sha = hashlib.sha256(arr.tobytes()).hexdigest()
        records.append(
            {
                "factor_id": fid,
                "failure_reason": reason,
                "cluster_id": props.get("clusterId") or "directive_cluster",
                "timestamp_repaired": bool(props.get("timestampRepaired", False)),
                "pit_verified": bool(props.get("pitVerified", False)),
                "source_directive_id": props.get("directiveId"),
                "values_sha256": prov_sha,
                "values": arr,
            }
        )

    for pb in negative_policy_bundles:
        if pb.get("promotion_status") != "NO_PROMOTION":
            continue
        study_id = str(pb.get("study_id") or "neg_study")
        eval_map = pb.get("independent_evaluation_summary") or {}
        for arm_nm, summary in sorted(eval_map.items()):
            fid = f"{study_id}:{arm_nm}"
            if fid not in factor_values_by_id or fid in seen_ids:
                continue
            seen_ids.add(fid)
            vm = summary.get("val_net_metrics_6bp") or summary.get("val_gate_metrics") or {}
            gross_pos = float(vm.get("price_pnl_pct", 0.0)) + float(vm.get("funding_pnl_pct", 0.0)) > 0.0
            reason = "sub_cost_standalone" if gross_pos else "weak_standalone"
            arr = np.asarray(factor_values_by_id[fid], dtype=np.float32)
            records.append(
                {
                    "factor_id": fid,
                    "failure_reason": reason,
                    "source_policy_bundle_sha256": pb.get("policy_bundle_sha256"),
                    "values_sha256": hashlib.sha256(arr.tobytes()).hexdigest(),
                    "values": arr,
                }
            )
    return records


def build_policy_bundle_v1(
    *,
    study_id: str,
    dataset_snapshot_digest: str,
    sealed_holdout_from: str,
    data_window: Sequence[str],
    symbols: Sequence[str],
    candidate_evaluations: Dict[str, Dict[str, Any]],
    artifact_files_by_arm: Dict[str, Dict[str, Dict[str, Any]]],
    feature_spec: Dict[str, Any],
    min_val_net_sharpe_6bp: float = 0.25,
    min_val_net_ret_6bp_pct: float = 0.0,
    max_val_dd_pct: float = 15.0,
    effective_trial_count: Optional[int] = None,
    val_obs_count: int = 456,
    min_dsr_gate: float = 0.65,
    winning_allocator_policy_sha256: Optional[str] = None,
) -> Dict[str, Any]:
    """Select the winning model arm strictly by purged-validation net-of-cost metrics and emit `PolicyBundleV1`.

    CRITICAL CONSISTENCY INVARIANT:
      1. Winner selection uses ONLY `val_net_metrics_6bp` (purged validation), NEVER blind OOS metrics,
         preventing post-hoc model-selection bias on the blind OOS window.
      2. The exported `winning_artifact_files` and `model_family` match the ACTUAL winning arm
         (Ridge, LightGBM, TCN, XS-Transformer, or Ensemble) — never hardcoded to Transformer.
      3. If NO candidate clears the validation net-Sharpe / net-return / drawdown gates (or if the
         winning arm lacks its serialized artifact files), returns `promotion_status = "NO_PROMOTION"`
         and `promotable = False` fail-closed.
    """
    if not dataset_snapshot_digest or len(dataset_snapshot_digest) != 64:
        raise ValueError("PolicyBundleV1 requires a 64-hex dataset_snapshot_digest")

    all_val_sharpes = [
        float((ev.get("val_net_metrics_6bp") or {}).get("sharpe", 0.0))
        for _, ev in sorted(candidate_evaluations.items())
        if math.isfinite(float((ev.get("val_net_metrics_6bp") or {}).get("sharpe", 0.0)))
    ]
    n_trials_eff = (
        max(len(candidate_evaluations), int(effective_trial_count))
        if effective_trial_count is not None
        else max(1, len(candidate_evaluations))
    )
    sr_std = float(np.std(all_val_sharpes)) if len(all_val_sharpes) >= 3 else None
    shared_sr_std_ann = sr_std if (sr_std is not None and sr_std > 0.05) else None

    def _eval_xs_dsr(sharpe_val: float) -> Dict[str, Any]:
        return compute_deflated_sharpe_ratio(
            sharpe_val,
            effective_trial_count=n_trials_eff,
            n_obs=int(val_obs_count),
            cross_trial_sr_std_ann=shared_sr_std_ann,
            min_dsr_gate=float(min_dsr_gate) if effective_trial_count is not None else 0.0,
        )

    def _check_xs_gates(arm_name: str, ev: Dict[str, Any]) -> List[str]:
        reasons: List[str] = []
        vm = ev.get("val_net_metrics_6bp") or {}
        v_sh = float(vm.get("sharpe", -1e9))
        v_ret = float(vm.get("ret_pct", -1e9))
        v_dd = float(vm.get("max_dd_pct", 100.0))
        if not math.isfinite(v_sh) or v_sh < float(min_val_net_sharpe_6bp):
            reasons.append(f"val_sharpe_6bp_below_gate:{v_sh:.3f}<{min_val_net_sharpe_6bp:.3f}")
        if not math.isfinite(v_ret) or v_ret <= float(min_val_net_ret_6bp_pct):
            reasons.append(f"val_ret_6bp_not_positive:{v_ret:.3f}<={min_val_net_ret_6bp_pct:.3f}")
        if not math.isfinite(v_dd) or v_dd > float(max_val_dd_pct):
            reasons.append(f"val_max_dd_above_gate:{v_dd:.3f}>{max_val_dd_pct:.3f}")
        if not (artifact_files_by_arm.get(arm_name) or {}):
            reasons.append(f"missing_serialized_weights_for_winning_arm:{arm_name}")
        if effective_trial_count is not None:
            dsr_check = _eval_xs_dsr(v_sh)
            if not dsr_check["gate_passed"]:
                reasons.append(
                    f"val_dsr_below_multiple_testing_gate:{dsr_check['deflated_sharpe_ratio']:.4f}<{min_dsr_gate:.4f}(trials={dsr_check['effective_trial_count']})"
                )
        return reasons

    ranked: List[Tuple[float, str, Dict[str, Any]]] = []
    eligible: List[Tuple[float, str, Dict[str, Any]]] = []
    reasons_by_arm: Dict[str, List[str]] = {}
    for arm_name, ev in sorted(candidate_evaluations.items()):
        val_m = ev.get("val_net_metrics_6bp") or {}
        sh = float(val_m.get("sharpe", -1e9))
        ret = float(val_m.get("ret_pct", -1e9))
        dd = float(val_m.get("max_dd_pct", 100.0))
        score = sh + 0.05 * ret - 0.15 * dd
        ranked.append((score, arm_name, ev))
        arm_reasons = _check_xs_gates(arm_name, ev)
        reasons_by_arm[arm_name] = arm_reasons
        if not arm_reasons:
            eligible.append((score, arm_name, ev))

    ranked.sort(key=lambda item: item[0], reverse=True)
    eligible.sort(key=lambda item: item[0], reverse=True)
    rejection_reasons: List[str] = []

    if not ranked:
        rejection_reasons.append("no_candidate_arms_evaluated")
        best_arm = None
        best_ev: Dict[str, Any] = {}
    elif eligible:
        _, best_arm, best_ev = eligible[0]
    else:
        _, best_arm, best_ev = ranked[0]
        rejection_reasons.extend(reasons_by_arm.get(best_arm) or [])

    promotable = len(rejection_reasons) == 0 and best_arm is not None
    status = "PROMOTED_TO_SHADOW_CANDIDATE" if promotable else "NO_PROMOTION"
    winning_files = (artifact_files_by_arm.get(best_arm) or {}) if (promotable and best_arm) else {}

    best_val_sh = float(((best_ev.get("val_net_metrics_6bp") or {}).get("sharpe", 0.0))) if best_arm else 0.0
    mt_summary = _eval_xs_dsr(best_val_sh)

    payload_without_hash: Dict[str, Any] = {
        "schema_version": POLICY_BUNDLE_SCHEMA_V1,
        "study_id": study_id,
        "promotion_status": status,
        "promotable": promotable,
        "rejection_reasons": rejection_reasons,
        "selection_basis": "purged_validation_vip0_maker_slip_6bp",
        "winning_arm": best_arm if promotable else None,
        "best_evaluated_arm": best_arm,
        "model_family": best_ev.get("model_family") if promotable else None,
        "dataset_snapshot_digest": dataset_snapshot_digest,
        "sealed_holdout_from": sealed_holdout_from,
        "data_window": list(data_window),
        "symbols": list(symbols),
        "feature_spec": feature_spec,
        "calibrator": best_ev.get("calibrator") if promotable else None,
        "optimizer_policy": best_ev.get("optimizer_policy") if promotable else None,
        "winning_allocator_policy_sha256": winning_allocator_policy_sha256 if promotable else None,
        "multiple_testing": mt_summary,
        "cost_model": {
            "venue": "bybit",
            "market": "linear",
            "primary_gate_tier": "vip0_maker_slip_6bp",
            "fee_rt_bps": 6.0,
            "one_way_cost_bps": 3.0,
            "funding_deducted_in_return_target": True,
        },
        "risk_constraints": {
            "dollar_neutral": True,
            "max_symbol_weight": float((best_ev.get("optimizer_policy") or {}).get("max_weight", 0.12)),
            "max_gross_leverage": float((best_ev.get("optimizer_policy") or {}).get("max_gross_leverage", 1.0)),
            "max_val_dd_pct_gate": float(max_val_dd_pct),
        },
        "winning_artifact_files": winning_files,
        "independent_evaluation_summary": {
            arm_nm: {
                "model_family": ev.get("model_family"),
                "val_net_metrics_6bp": ev.get("val_net_metrics_6bp"),
                "blind_oos_net_metrics_6bp": ev.get("blind_oos_net_metrics_6bp"),
            }
            for _, arm_nm, ev in ranked
        },
    }
    canonical_bytes = json.dumps(payload_without_hash, sort_keys=True, separators=(",", ":")).encode("utf-8")
    bundle_digest = hashlib.sha256(canonical_bytes).hexdigest()
    return {
        **payload_without_hash,
        "policy_bundle_sha256": bundle_digest,
    }


DEFAULT_SAMPLE_RIDGE_LAMBDA_GRID: Tuple[float, ...] = (
    1.0,
    10.0,
    30.0,
    100.0,
    300.0,
    1000.0,
    3000.0,
    10000.0,
    30000.0,
)


def fit_purged_ts_cv_ridge(
    X_samples: np.ndarray,
    Y_samples: np.ndarray,
    sample_t: np.ndarray,
    purge_bars: int,
    *,
    fit_intercept: bool = False,
    lambda_grid: Sequence[float] = DEFAULT_SAMPLE_RIDGE_LAMBDA_GRID,
    n_splits: int = 3,
    min_train_bars: Optional[int] = None,
    min_val_bars: Optional[int] = None,
    feature_penalties: Optional[np.ndarray] = None,
) -> Dict[str, Any]:
    """Select Ridge L2 shrinkage per target head via expanding purged time-series inner-CV on sample timestamps.

    Strictly uses `(X_samples, Y_samples, sample_t)` inside the training window, enforcing
    `iva_lo - itr_hi >= purge_bars` on every inner split so multi-bar forward labels never
    overlap across inner train/validation boundaries.
    """
    X = np.nan_to_num(np.asarray(X_samples, dtype=np.float64), nan=0.0)
    Y_raw = np.nan_to_num(np.asarray(Y_samples, dtype=np.float64), nan=0.0)
    squeeze_y = Y_raw.ndim == 1
    Y = Y_raw[:, None] if squeeze_y else Y_raw
    t_arr = np.asarray(sample_t, dtype=np.int64)
    if X.ndim != 2 or Y.ndim != 2 or len(X) != len(Y) or len(X) != len(t_arr):
        raise ValueError(
            f"fit_purged_ts_cv_ridge shape mismatch: X={X.shape}, Y={Y.shape}, sample_t={t_arr.shape}"
        )
    if len(X) < 8:
        raise ValueError(f"fit_purged_ts_cv_ridge requires >= 8 samples, got {len(X)}")
    if purge_bars < 0:
        raise ValueError(f"purge_bars must be >= 0, got {purge_bars}")

    n_samples, p_dim = X.shape
    n_heads = Y.shape[1]
    t_min = int(np.min(t_arr))
    t_max = int(np.max(t_arr)) + 1
    span = t_max - t_min
    eff_min_tr = (
        int(min_train_bars)
        if min_train_bars is not None
        else max(8, min(max(purge_bars * 2, 24), max(8, (span - purge_bars) // 2)))
    )
    eff_min_va = (
        int(min_val_bars)
        if min_val_bars is not None
        else max(4, min(max(purge_bars, 12), max(4, (span - purge_bars - eff_min_tr) // max(1, n_splits))))
    )
    splits = build_purged_inner_splits(
        t_min,
        t_max,
        purge_hours=int(purge_bars),
        n_splits=int(n_splits),
        min_train_bars=eff_min_tr,
        min_val_bars=eff_min_va,
    )

    grid = tuple(float(l) for l in lambda_grid)
    sse_by_lam: Dict[float, np.ndarray] = {lam: np.zeros(n_heads, dtype=np.float64) for lam in grid}
    sst_total = np.zeros(n_heads, dtype=np.float64)
    n_oof_rows = 0

    for itr_lo, itr_hi, iva_lo, iva_hi in splits:
        m_tr = (t_arr >= itr_lo) & (t_arr < itr_hi)
        m_va = (t_arr >= iva_lo) & (t_arr < iva_hi)
        if int(m_tr.sum()) < 4 or int(m_va.sum()) < 2:
            continue
        X_in = X[m_tr]
        Y_in = Y[m_tr]
        X_iv = X[m_va]
        Y_iv = Y[m_va]
        if fit_intercept:
            mx = X_in.mean(axis=0, keepdims=True)
            my = Y_in.mean(axis=0, keepdims=True)
            X_in_c = X_in - mx
            Y_in_c = Y_in - my
            X_iv_c = X_iv - mx
        else:
            my = np.zeros((1, n_heads), dtype=np.float64)
            X_in_c = X_in
            Y_in_c = Y_in
            X_iv_c = X_iv

        w_by_lam = _solve_ridge_grid_from_gram(
            X_in_c.T @ X_in_c,
            X_in_c.T @ Y_in_c,
            grid,
            feature_penalties=feature_penalties,
        )
        y_iv_mean = Y_iv.mean(axis=0, keepdims=True)
        sst_total += np.sum((Y_iv - y_iv_mean) ** 2, axis=0)
        n_oof_rows += int(len(Y_iv))
        for lam, w_mat in w_by_lam.items():
            pred_iv = X_iv_c @ w_mat + my
            sse_by_lam[lam] += np.sum((pred_iv - Y_iv) ** 2, axis=0)

    selected_lambdas: List[float] = []
    cv_diagnostics: List[Dict[str, Any]] = []
    for h_i in range(n_heads):
        best_lam = grid[len(grid) // 2]
        best_r2 = -1e18
        per_lam = {}
        denom = max(float(sst_total[h_i]), 1e-12)
        for lam in grid:
            r2 = (1.0 - float(sse_by_lam[lam][h_i]) / denom) if n_oof_rows > 0 else -1.0
            per_lam[str(lam)] = round(r2, 6)
            if r2 > best_r2:
                best_r2 = r2
                best_lam = lam
        selected_lambdas.append(float(best_lam))
        cv_diagnostics.append(
            {
                "head_index": h_i,
                "selected_lambda": float(best_lam),
                "oof_r2": round(float(best_r2), 6) if n_oof_rows > 0 else 0.0,
                "oof_samples": int(n_oof_rows),
                "grid_oof_r2": per_lam,
            }
        )

    if fit_intercept:
        mu_x_full = X.mean(axis=0, keepdims=True)
        mu_y_full = Y.mean(axis=0, keepdims=True)
        Xc_full = X - mu_x_full
        Yc_full = Y - mu_y_full
    else:
        mu_x_full = np.zeros((1, p_dim), dtype=np.float64)
        mu_y_full = np.zeros((1, n_heads), dtype=np.float64)
        Xc_full = X
        Yc_full = Y

    unique_lams = sorted(set(selected_lambdas))
    solved_full = _solve_ridge_grid_from_gram(
        Xc_full.T @ Xc_full,
        Xc_full.T @ Yc_full,
        unique_lams,
        feature_penalties=feature_penalties,
    )
    W_final = np.zeros((p_dim, n_heads), dtype=np.float64)
    for h_i, lam in enumerate(selected_lambdas):
        W_final[:, h_i] = solved_full[lam][:, h_i]
    b_final = (mu_y_full - mu_x_full @ W_final).reshape(-1) if fit_intercept else np.zeros(n_heads, dtype=np.float64)

    return {
        "weights": W_final[:, 0] if squeeze_y else W_final,
        "intercept": float(b_final[0]) if squeeze_y else b_final,
        "selected_lambdas": selected_lambdas,
        "inner_splits": splits,
        "cv_diagnostics": cv_diagnostics,
    }


def build_general_policy_bundle_v1(
    *,
    study_id: str,
    dataset_snapshot_digest: str,
    sealed_holdout_from: str,
    data_window: Sequence[str],
    symbols: Sequence[str],
    selection_basis: str,
    cost_model: Dict[str, Any],
    risk_constraints: Dict[str, Any],
    feature_spec: Dict[str, Any],
    candidate_evaluations: Dict[str, Dict[str, Any]],
    artifact_files_by_arm: Dict[str, Dict[str, Dict[str, Any]]],
    min_val_net_ret_pct: float = 0.0,
    min_val_trades: int = 5,
    max_val_dd_pct: float = 15.0,
    min_val_sharpe: Optional[float] = None,
    effective_trial_count: Optional[int] = None,
    min_dsr_gate: float = 0.65,
    val_obs_count: int = 365,
    sample_exposure_ledger_summary: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Unified `monday.policy_bundle.v1` selector/exporter for multi-arm microstructure & event workers (R27/R29/R30).

    Selects the winning arm strictly by disjoint purged-validation net-of-cost metrics (`val_gate_metrics`),
    never touching blind OOS metrics, and emits `NO_PROMOTION` whenever no arm clears net-of-cost validation gates.
    """
    if not dataset_snapshot_digest or len(dataset_snapshot_digest) != 64:
        raise ValueError("PolicyBundleV1 requires a 64-hex dataset_snapshot_digest")

    gen_val_sharpes = [
        float((ev.get("val_gate_metrics") or {}).get("sharpe", 0.0))
        for _, ev in sorted(candidate_evaluations.items())
        if math.isfinite(float((ev.get("val_gate_metrics") or {}).get("sharpe", 0.0)))
    ]
    gen_trials_eff = (
        max(len(candidate_evaluations), int(effective_trial_count))
        if effective_trial_count is not None
        else max(1, len(candidate_evaluations))
    )
    gen_sr_std = float(np.std(gen_val_sharpes)) if len(gen_val_sharpes) >= 3 else None
    gen_shared_sr_std_ann = gen_sr_std if (gen_sr_std is not None and gen_sr_std > 0.05) else None

    def _eval_gen_dsr(sharpe_val: float) -> Dict[str, Any]:
        return compute_deflated_sharpe_ratio(
            sharpe_val,
            effective_trial_count=gen_trials_eff,
            n_obs=int(val_obs_count),
            cross_trial_sr_std_ann=gen_shared_sr_std_ann,
            min_dsr_gate=float(min_dsr_gate) if effective_trial_count is not None else 0.0,
        )

    def _check_general_gates(arm_name: str, ev: Dict[str, Any]) -> List[str]:
        reasons: List[str] = []
        vm = ev.get("val_gate_metrics") or {}
        v_ret = float(vm.get("ret_pct", -1e9))
        v_dd = float(vm.get("max_dd_pct", 100.0))
        v_n = int(vm.get("n_trades", 0))
        v_sh = float(vm.get("sharpe", -1e9))
        if v_n < int(min_val_trades):
            reasons.append(f"val_trades_below_gate:{v_n}<{int(min_val_trades)}")
        if not math.isfinite(v_ret) or v_ret <= float(min_val_net_ret_pct):
            reasons.append(f"val_net_ret_not_positive:{v_ret:.3f}<={float(min_val_net_ret_pct):.3f}")
        if not math.isfinite(v_dd) or v_dd > float(max_val_dd_pct):
            reasons.append(f"val_max_dd_above_gate:{v_dd:.3f}>{float(max_val_dd_pct):.3f}")
        if min_val_sharpe is not None and (not math.isfinite(v_sh) or v_sh < float(min_val_sharpe)):
            reasons.append(f"val_sharpe_below_gate:{v_sh:.3f}<{float(min_val_sharpe):.3f}")
        if not (artifact_files_by_arm.get(arm_name) or {}):
            reasons.append(f"missing_serialized_weights_for_winning_arm:{arm_name}")
        if effective_trial_count is not None:
            dsr_check = _eval_gen_dsr(v_sh)
            if not dsr_check["gate_passed"]:
                reasons.append(
                    f"val_dsr_below_multiple_testing_gate:{dsr_check['deflated_sharpe_ratio']:.4f}<{min_dsr_gate:.4f}(trials={dsr_check['effective_trial_count']})"
                )
        return reasons

    ranked: List[Tuple[float, str, Dict[str, Any]]] = []
    eligible: List[Tuple[float, str, Dict[str, Any]]] = []
    reasons_by_arm: Dict[str, List[str]] = {}
    for arm_name, ev in sorted(candidate_evaluations.items()):
        vm = ev.get("val_gate_metrics") or {}
        ret = float(vm.get("ret_pct", -1e9))
        dd = float(vm.get("max_dd_pct", 100.0))
        sh = float(vm.get("sharpe", 0.0))
        n_tr = int(vm.get("n_trades", 0))
        score = (ret - 0.35 * dd + 0.10 * sh) if n_tr >= int(min_val_trades) else (-1e6 + ret)
        ranked.append((score, arm_name, ev))
        arm_reasons = _check_general_gates(arm_name, ev)
        reasons_by_arm[arm_name] = arm_reasons
        if not arm_reasons:
            eligible.append((score, arm_name, ev))

    ranked.sort(key=lambda item: item[0], reverse=True)
    eligible.sort(key=lambda item: item[0], reverse=True)
    rejection_reasons: List[str] = []
    if not ranked:
        rejection_reasons.append("no_candidate_arms_evaluated")
        best_arm = None
        best_ev: Dict[str, Any] = {}
    elif eligible:
        _, best_arm, best_ev = eligible[0]
    else:
        _, best_arm, best_ev = ranked[0]
        rejection_reasons.extend(reasons_by_arm.get(best_arm) or [])

    promotable = len(rejection_reasons) == 0 and best_arm is not None
    status = "PROMOTED_TO_SHADOW_CANDIDATE" if promotable else "NO_PROMOTION"
    winning_files = (artifact_files_by_arm.get(best_arm) or {}) if (promotable and best_arm) else {}

    payload_without_hash: Dict[str, Any] = {
        "schema_version": POLICY_BUNDLE_SCHEMA_V1,
        "study_id": study_id,
        "promotion_status": status,
        "promotable": promotable,
        "rejection_reasons": rejection_reasons,
        "selection_basis": selection_basis,
        "winning_arm": best_arm if promotable else None,
        "best_evaluated_arm": best_arm,
        "model_family": best_ev.get("model_family") if promotable else None,
        "dataset_snapshot_digest": dataset_snapshot_digest,
        "sealed_holdout_from": sealed_holdout_from,
        "data_window": list(data_window),
        "symbols": list(symbols),
        "feature_spec": feature_spec,
        "calibrator": best_ev.get("calibrator") if promotable else None,
        "optimizer_policy": best_ev.get("execution_policy") if promotable else None,
        "cost_model": dict(cost_model),
        "risk_constraints": dict(risk_constraints),
        "winning_artifact_files": winning_files,
        "independent_evaluation_summary": {
            arm_nm: {
                "model_family": ev.get("model_family"),
                "val_gate_metrics": ev.get("val_gate_metrics"),
                "blind_oos_metrics": ev.get("blind_oos_metrics"),
            }
            for _, arm_nm, ev in ranked
        },
    }
    canonical_bytes = json.dumps(payload_without_hash, sort_keys=True, separators=(",", ":")).encode("utf-8")
    bundle_digest = hashlib.sha256(canonical_bytes).hexdigest()
    return {
        **payload_without_hash,
        "policy_bundle_sha256": bundle_digest,
    }
