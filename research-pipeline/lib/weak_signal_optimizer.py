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
    raw_slope = max(0.0, sy / (ss + float(ridge_tau) * max(n_valid, 1)))
    step_scale = min(1.0, max(float(rebal_hours), 1.0) / max(float(horizon_hours), 1.0))
    # Conservatively shrink raw slope by 1 / (1 + 1 / max(snr, 1e-3)) via empirical Bayes factor
    r2 = max(0.0, oof_ic * oof_ic)
    eb_shrink = min(1.0, max(0.25, math.sqrt(r2) * 4.0)) if raw_slope > 0.0 else 0.0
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


def project_dollar_neutral_capped_box(
    w_raw: np.ndarray,
    max_weight: float = 0.12,
    max_gross_leverage: float = 1.0,
) -> np.ndarray:
    """Project `w_raw` onto `{sum(w) == 0, |w_i| <= max_weight, sum(|w_i|) <= max_gross_leverage}`.

    CRITICAL DIFFERENCE FROM LEGACY R28:
      Does NOT force `sum(|w_i|) == 1.0`! If `sum(|w_i|) < max_gross_leverage` (including `0.0`),
      the smaller gross exposure is preserved cleanly.
    """
    w = np.nan_to_num(np.asarray(w_raw, dtype=np.float64), nan=0.0).copy()
    n = len(w)
    if n < 2 or max_weight <= 0.0 or max_gross_leverage <= 0.0:
        return np.zeros_like(w)

    cap_w = float(max_weight)
    max_leg = 0.5 * float(max_gross_leverage)

    for _ in range(12):
        w -= float(np.mean(w))
        w = np.clip(w, -cap_w, cap_w)
        pos = w > 1e-12
        neg = w < -1e-12
        if not (np.any(pos) and np.any(neg)):
            if float(np.max(np.abs(w))) <= 1e-11:
                return np.zeros_like(w)
            continue
        sp = float(np.sum(w[pos]))
        sn = float(-np.sum(w[neg]))
        # Target leg size is capped at `max_leg` (<= 0.5 * max_gross), NEVER inflated up to 0.5!
        target_leg = min(sp, sn, max_leg)
        if target_leg <= 1e-11:
            return np.zeros_like(w)
        if sp > target_leg + 1e-12:
            w[pos] *= target_leg / sp
        if sn > target_leg + 1e-12:
            w[neg] *= target_leg / sn
        w = np.clip(w, -cap_w, cap_w)
        if (
            abs(float(np.sum(w))) <= 1e-10
            and float(np.max(np.abs(w))) <= cap_w + 1e-10
            and float(np.sum(np.abs(w))) <= float(max_gross_leverage) + 1e-10
        ):
            break

    pos = w > 1e-12
    neg = w < -1e-12
    if not (np.any(pos) and np.any(neg)):
        return np.zeros_like(w)
    sp = float(np.sum(w[pos]))
    sn = float(-np.sum(w[neg]))
    leg = min(sp, sn, max_leg)
    if leg <= 1e-11:
        return np.zeros_like(w)
    w[pos] *= leg / sp
    w[neg] *= leg / sn
    w[~(pos | neg)] = 0.0
    return w


def _prox_two_point_l1(
    v: np.ndarray,
    w0: np.ndarray,
    tau_turn: float,
    tau_unc: np.ndarray,
) -> np.ndarray:
    """Exact proximal operator of `tau_turn * |w - w0| + tau_unc * |w|` evaluated elementwise.

    Minimizes `0.5 * (w - v)^2 + tau_turn * |w - w0| + tau_unc * |w|` in closed form by testing
    the two kink points `{0, w0}` and the three smooth linear regions `(-inf, lo), (lo, hi), (hi, +inf)`.
    """
    cand_0 = np.zeros_like(v)
    cand_w0 = w0.copy()
    # Smooth regions: derivative = (w - v) + tau_turn * sign(w - w0) + tau_unc * sign(w) = 0
    c_pp = v - tau_turn - tau_unc
    c_mm = v + tau_turn + tau_unc
    c_pm = v - tau_turn + tau_unc
    c_mp = v + tau_turn - tau_unc

    cands = np.stack([cand_0, cand_w0, c_pp, c_mm, c_pm, c_mp], axis=0)  # (6, N)
    objs = (
        0.5 * (cands - v[None, :]) ** 2
        + tau_turn * np.abs(cands - w0[None, :])
        + tau_unc[None, :] * np.abs(cands)
    )
    best_idx = np.argmin(objs, axis=0)
    return cands[best_idx, np.arange(len(v))]


def evaluate_portfolio_objective_bps(
    w: np.ndarray,
    w0: np.ndarray,
    mu_bps: np.ndarray,
    cov_bps2: np.ndarray,
    eff_cost_bps: float,
    uncertainty_bps: np.ndarray,
    risk_aversion: float,
    uncertainty_aversion: float,
) -> float:
    """Evaluate `w^T mu - 0.5 * lambda * w^T Sigma w - C_eff * ||w - w0||_1 - gamma_u * sum(u_i * |w_i|)` in bps."""
    expected_edge = float(np.dot(w, mu_bps))
    risk_pen = 0.5 * float(risk_aversion) * float(w @ (cov_bps2 @ w))
    turn_cost = float(eff_cost_bps) * float(np.sum(np.abs(w - w0)))
    unc_pen = float(uncertainty_aversion) * float(np.sum(uncertainty_bps * np.abs(w)))
    return expected_edge - risk_pen - turn_cost - unc_pen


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
    n_iters: int = 28,
) -> Dict[str, Any]:
    """Deterministic proximal-gradient Cost-Aware Portfolio Optimizer with explicit 5-action comparison.

    Maximizes:
      `w^T mu_step_bps - 0.5 * risk_aversion * w^T Sigma w - eff_cost_bps * ||w - w0||_1 - uncertainty_aversion * u^T |w|`
    subject to:
      `sum(w) == 0`, `|w_i| <= max_weight`, `sum(|w_i|) <= max_gross_leverage`,
      and `w_i == 0` for any non-tradable symbol (`tradable_mask[i] == False`).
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
    cov = np.asarray(cov_step_bps2, dtype=np.float64)
    lam_risk = max(1e-8, float(risk_aversion))
    gamma_u = max(0.0, float(uncertainty_aversion))
    eff_cost = max(0.0, float(one_way_cost_bps)) * max(0.1, min(2.0, float(turnover_amortization)))

    # Smooth Lipschitz constant L = lam_risk * ||Sigma||_2 (bounded tightly via Gershgorin row-sum norm)
    row_abs_sum = float(np.max(np.sum(np.abs(cov), axis=1))) if n > 0 else 1.0
    lip = max(lam_risk * row_abs_sum, 1.0)
    step = 1.0 / lip

    w = w_hold.copy()
    y = w.copy()
    t_fista = 1.0
    tau_turn = step * eff_cost
    tau_unc = step * gamma_u * u

    for _ in range(max(8, int(n_iters))):
        grad_smooth = lam_risk * (cov @ y) - mu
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

    # Apply micro deadband around current holdings before re-projecting
    if no_trade_deadband > 0.0:
        small = np.abs(w - w_hold) < float(no_trade_deadband)
        if np.any(small):
            w = project_dollar_neutral_capped_box(
                np.where(small, w_hold, w),
                max_weight=max_weight,
                max_gross_leverage=max_gross_leverage,
            )

    # Explicitly compare all 5 canonical trade choices against true `w0_raw`:
    #   1. hold_current (`w_hold`)
    #   2. full_exit (`0`)
    #   3. reduce_half (`0.5 * w_hold`)
    #   4. partial_rebalance (`0.5 * w_hold + 0.5 * w`)
    #   5. full_rebalance (`w`)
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
        w_hold, w0_raw, mu, cov, eff_cost, u, lam_risk, gamma_u
    )
    best_turn = float(np.sum(np.abs(w_hold - w0_raw)))

    for act_name, w_c in candidates[1:]:
        obj_c = evaluate_portfolio_objective_bps(
            w_c, w0_raw, mu, cov, eff_cost, u, lam_risk, gamma_u
        )
        turn_c = float(np.sum(np.abs(w_c - w0_raw)))
        # Require strict net improvement (> 1e-6 bps) or identical objective with strictly lower turnover
        if obj_c > best_obj + 1e-6 or (abs(obj_c - best_obj) <= 1e-6 and turn_c < best_turn - 1e-9):
            best_action = act_name
            best_w = w_c
            best_obj = obj_c
            best_turn = turn_c

    gross = float(np.sum(np.abs(best_w)))
    if gross <= 1e-9 and float(np.sum(np.abs(w0_raw))) <= 1e-9:
        best_action = "no_trade"

    return {
        "weights": best_w,
        "action": best_action,
        "objective_bps": round(float(best_obj), 5),
        "expected_gross_edge_bps": round(float(np.dot(best_w, mu)), 5),
        "expected_turn_cost_bps": round(float(eff_cost * best_turn), 5),
        "gross_leverage": round(gross, 6),
        "turnover": round(best_turn, 6),
    }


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
            )
            act = decision["action"]
            action_counts[act] = action_counts.get(act, 0) + 1
            w_new = decision["weights"]
            tgt_notional = w_new * prev_eq
            # Execute trades strictly on tradable symbols; halted/missing-price symbols hold existing qty untouched
            trade_usd = float(np.sum(np.abs(tgt_notional[valid_c0] - notional[valid_c0])))
            if trade_usd / prev_eq > 1e-6:
                fee_usd += fee_one_way_frac * trade_usd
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
            close_usd = float(np.sum(np.abs(end_notional)))
            if close_usd > 1e-12:
                fee_usd += fee_one_way_frac * close_usd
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
) -> Dict[str, Any]:
    """Select horizon blend, return calibrator, and risk-aversion strictly on purged inner-train OOF!

    Never touches outer `fold.validation`, `blind_oos`, or `sealed_holdout`.
    """
    blends = {
        "h12_24": (0.0, 0.4, 0.6),
        "h24_only": (0.0, 0.0, 1.0),
        "h4_12_24": (0.2, 0.35, 0.45),
    }
    horizon_eff_hours = {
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
        for rh in (8, 12):
            cal = fit_causal_return_calibrator(
                oof_scores=score_oof,
                oof_target_bps=target_oof,
                horizon_hours=h_eff,
                rebal_hours=float(rh),
            )
            for risk_av in (0.0015, 0.0030, 0.0060):
                sim = simulate_cost_aware_xs_portfolio(
                    raw_scores=score_oof,
                    rv72_bps=rv_oof,
                    close=close_oof,
                    funding_bar=fb_oof,
                    calibrator=cal,
                    rebal_hours=rh,
                    fee_rt_bps=fee_rt_bps,
                    risk_aversion=risk_av,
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
                        "uncertainty_aversion": 0.25,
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
) -> Dict[str, Any]:
    """Unified `monday.policy_bundle.v1` selector/exporter for multi-arm microstructure & event workers (R27/R29/R30).

    Selects the winning arm strictly by disjoint purged-validation net-of-cost metrics (`val_gate_metrics`),
    never touching blind OOS metrics, and emits `NO_PROMOTION` whenever no arm clears net-of-cost validation gates.
    """
    if not dataset_snapshot_digest or len(dataset_snapshot_digest) != 64:
        raise ValueError("PolicyBundleV1 requires a 64-hex dataset_snapshot_digest")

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
