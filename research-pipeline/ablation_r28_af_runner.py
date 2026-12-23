"""Controlled 6-Arm A->B->C->D->E->F Ablation Runner on Frozen 183-Day 36-Symbol Pre-Holdout Data.

Executes Section 7 of the Architecture Review on the exact pinned dataset
`gs://monday-oi-research-2026/rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz`
(`SHA-256 = 955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03`,
`2026-06-01T00:00:00Z .. 2026-12-01T00:00:00Z`, strictly `< 2026-12-08T00:00:00Z` sealed holdout)
with zero PyTorch/GPU requirement so every stage's marginal contribution is reproducibly measured:

  - Arm A: Fixed Ridge (lambda=500)      + Legacy scale-invariant rank/inv-vol sizing
  - Arm B: Fixed Ridge (lambda=500)      + Cost-Aware Optimizer (BTC-beta cov + spread/impact)
  - Arm C: Purged Inner-CV Dynamic Ridge + Legacy scale-invariant rank/inv-vol sizing
  - Arm D: Purged Inner-CV Dynamic Ridge + Cost-Aware Optimizer
  - Arm E: Arm D + Historical Weak-Factor Pool (LearningDirective backflow + grouped shrinkage)
  - Arm F: Arm E + Strict-PIT Ontology Relational Features (4h/8h settlement mismatch, cohort lead-lag,
           liquidity migration, and mark-index basis parity)
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import math
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

sys.dont_write_bytecode = True

import numpy as np

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from lib.weak_signal_optimizer import (
    R28_CANONICAL_FEATURE_NAMES_52,
    SampleExposureLedgerV1,
    backflow_learning_directives_and_negative_bundles,
    build_frozen_xs_allocator_policy_v1,
    build_policy_bundle_v1,
    compute_deflated_sharpe_ratio,
    compute_realized_friction_usd,
    fit_causal_return_calibrator,
    fit_purged_cv_xs_ridge,
    project_dollar_neutral_capped_box,
    select_cost_aware_policy_on_inner_oof,
    simulate_cost_aware_xs_portfolio,
    triage_historical_factors,
)

PINNED_GCS_URI = "gs://monday-oi-research-2026/rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz"
PINNED_XS_183D_SHA256 = "955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03"
DATA_T0_UTC = "2026-06-01T00:00:00Z"
DATA_T1_UTC = "2026-12-01T00:00:00Z"
SEALED_HOLDOUT_FROM = "2026-12-08T00:00:00Z"
NHOUR = 4392
HORIZONS = (4, 12, 24)
PURGE_HOURS = 24
BTC_IDX = 0

SYMBOLS_36: Tuple[str, ...] = (
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT", "AVAXUSDT",
    "SUIUSDT", "LINKUSDT", "LTCUSDT", "BCHUSDT", "NEARUSDT", "UNIUSDT", "AAVEUSDT", "TAOUSDT",
    "HYPEUSDT", "ENAUSDT", "WLDUSDT", "XMRUSDT", "ZECUSDT", "1000PEPEUSDT", "ARBUSDT", "INJUSDT",
    "TRUMPUSDT", "FARTCOINUSDT", "PENGUUSDT", "MEMEUSDT", "STRKUSDT", "ONDOUSDT", "TIAUSDT",
    "ETHFIUSDT", "OPUSDT", "APTUSDT", "JUPUSDT", "WIFUSDT",
)

# Ontology V3 Instrument/Market metadata from dataset_meta_dirA_180d.json (zero future leakage: venue contract specs)
COHORT_BY_SYMBOL: Dict[str, str] = {
    **{s: "Majors" for s in ("BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT", "AVAXUSDT")},
    **{
        s: "Mid_Established"
        for s in (
            "SUIUSDT", "LINKUSDT", "LTCUSDT", "BCHUSDT", "NEARUSDT", "UNIUSDT", "AAVEUSDT", "TAOUSDT",
            "HYPEUSDT", "ENAUSDT", "WLDUSDT", "XMRUSDT", "ZECUSDT", "1000PEPEUSDT", "ARBUSDT", "INJUSDT",
        )
    },
    **{
        s: "HighVol_Established"
        for s in (
            "TRUMPUSDT", "FARTCOINUSDT", "PENGUUSDT", "MEMEUSDT", "STRKUSDT", "ONDOUSDT",
            "TIAUSDT", "ETHFIUSDT", "OPUSDT", "APTUSDT", "JUPUSDT", "WIFUSDT",
        )
    },
}

# 4-hour vs 8-hour funding settlement cycle contracts on Bybit Linear
FOUR_HOUR_FUNDING_SYMBOLS = frozenset({
    "ENAUSDT", "ETHFIUSDT", "FARTCOINUSDT", "JUPUSDT", "MEMEUSDT", "ONDOUSDT",
    "PENGUUSDT", "STRKUSDT", "TAOUSDT", "TIAUSDT", "TRUMPUSDT", "WIFUSDT",
})

WF_FOLDS = (
    {"name": "2026-09", "tr_lo": 168, "tr_hi": 1704, "va_lo": 1728, "va_hi": 2184, "oos_lo": 2208, "oos_hi": 2928},
    {"name": "2026-10", "tr_lo": 168, "tr_hi": 2424, "va_lo": 2448, "va_hi": 2904, "oos_lo": 2928, "oos_hi": 3672},
    {"name": "2026-11", "tr_lo": 168, "tr_hi": 3168, "va_lo": 3192, "va_hi": 3648, "oos_lo": 3672, "oos_hi": 4392},
)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fp:
        for chunk in iter(lambda: fp.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_holdout_and_folds() -> None:
    t1 = datetime.datetime.fromisoformat(DATA_T1_UTC.replace("Z", "+00:00"))
    th = datetime.datetime.fromisoformat(SEALED_HOLDOUT_FROM.replace("Z", "+00:00"))
    if t1 >= th:
        raise ValueError(f"Holdout violation: DATA_T1_UTC={DATA_T1_UTC} >= {SEALED_HOLDOUT_FROM}")
    for fd in WF_FOLDS:
        if fd["va_lo"] - fd["tr_hi"] < PURGE_HOURS or fd["oos_lo"] - fd["va_hi"] < PURGE_HOURS:
            raise ValueError(f"Purge gap violated in fold {fd['name']}")


def load_verified_panel(npz_path: Path, allow_gsutil_download: bool = True) -> Dict[str, np.ndarray]:
    verify_holdout_and_folds()
    if (not npz_path.exists() or sha256_file(npz_path) != PINNED_XS_183D_SHA256) and allow_gsutil_download:
        npz_path.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(["gsutil", "cp", PINNED_GCS_URI, str(npz_path)], check=True)
    got_sha = sha256_file(npz_path)
    if got_sha != PINNED_XS_183D_SHA256:
        raise ValueError(f"Dataset SHA-256 mismatch: {got_sha} != {PINNED_XS_183D_SHA256}")
    with np.load(npz_path, allow_pickle=False) as z:
        panel = {k: z[k].astype(np.float64) for k in z.files}
    if panel["close"].shape != (len(SYMBOLS_36), NHOUR):
        raise ValueError(f"Unexpected panel shape {panel['close'].shape}")
    return panel


def _rolling_sum_2d(x: np.ndarray, w: int) -> np.ndarray:
    ns, nb = x.shape
    cs = np.concatenate([np.zeros((ns, 1), np.float64), np.cumsum(x, axis=1)], axis=1)
    out = np.zeros((ns, nb), np.float64)
    out[:, w - 1 :] = cs[:, w:] - cs[:, : nb - w + 1]
    for t in range(min(w - 1, nb)):
        out[:, t] = cs[:, t + 1]
    return out


def _rolling_mean_2d(x: np.ndarray, w: int) -> np.ndarray:
    _, nb = x.shape
    denom = np.minimum(np.arange(1, nb + 1, dtype=np.float64), float(w))[None, :]
    return _rolling_sum_2d(x, w) / denom


def _rolling_std_2d(x: np.ndarray, w: int) -> np.ndarray:
    m1 = _rolling_mean_2d(x, w)
    m2 = _rolling_mean_2d(x * x, w)
    return np.sqrt(np.maximum(m2 - m1 * m1, 0.0))


def _rolling_max_2d(x: np.ndarray, w: int) -> np.ndarray:
    ns, nb = x.shape
    out = np.empty((ns, nb), np.float64)
    for t in range(nb):
        out[:, t] = np.max(x[:, max(0, t - w + 1) : t + 1], axis=1)
    return out


def _rolling_min_2d(x: np.ndarray, w: int) -> np.ndarray:
    ns, nb = x.shape
    out = np.empty((ns, nb), np.float64)
    for t in range(nb):
        out[:, t] = np.min(x[:, max(0, t - w + 1) : t + 1], axis=1)
    return out


def _log_ret(x: np.ndarray, lag: int, clip_bps: float = 2000.0) -> np.ndarray:
    ns, nb = x.shape
    out = np.zeros((ns, nb), np.float64)
    if lag < nb:
        ok = (x[:, lag:] > 0.0) & (x[:, :-lag] > 0.0) & np.isfinite(x[:, lag:]) & np.isfinite(x[:, :-lag])
        out[:, lag:] = np.where(
            ok,
            np.clip(1e4 * np.log(np.maximum(x[:, lag:], 1e-12) / np.maximum(x[:, :-lag], 1e-12)), -clip_bps, clip_bps),
            0.0,
        )
    return out


def cross_sectional_robust_z(raw_3d: np.ndarray) -> np.ndarray:
    med = np.median(raw_3d, axis=0, keepdims=True)
    mad = np.median(np.abs(raw_3d - med), axis=0, keepdims=True)
    sd = np.std(raw_3d, axis=0, keepdims=True)
    scale = np.where(mad > 1e-8, 1.4826 * mad, np.where(sd > 1e-8, sd, 1.0))
    return np.clip((raw_3d - med) / np.maximum(scale, 1e-8), -4.0, 4.0).astype(np.float32)


def build_base_weak_and_relational_matrices(panel: Dict[str, np.ndarray]) -> Dict[str, Any]:
    """Construct:
      1. Base 52 R28 causal features (`tab_52`) + net-of-funding targets (`y_cs`)
      2. Governed historical weak-factor pool (`weak_triaged`) via `LearningDirective` backflow
      3. Strict-PIT Ontology relational feature tensor (`rel_tensor`) + causal per-symbol spread proxy
    """
    c = panel["close"]
    h = panel["high"]
    lo = panel["low"]
    tv = np.maximum(panel["turnover"], 0.0)
    oi = np.maximum(panel["open_interest"], 0.0)
    fb = panel["funding_bar"]
    fl = panel["funding_last"]
    pr = panel["premium"]
    ns, nb = c.shape

    r1 = _log_ret(c, 1, 1000.0)
    r4 = _log_ret(c, 4, 1500.0)
    r8 = _log_ret(c, 8, 1800.0)
    r12 = _log_ret(c, 12, 2000.0)
    r24 = _log_ret(c, 24, 2500.0)
    r48 = _log_ret(c, 48, 3000.0)
    r72 = _log_ret(c, 72, 3500.0)
    r168 = _log_ret(c, 168, 5000.0)

    rel_btc_4 = r4 - r4[BTC_IDX : BTC_IDX + 1, :]
    rel_btc_24 = r24 - r24[BTC_IDX : BTC_IDX + 1, :]
    rel_btc_72 = r72 - r72[BTC_IDX : BTC_IDX + 1, :]

    rv12 = np.sqrt(_rolling_mean_2d(r1 * r1, 12) + 1e-6)
    rv72 = np.sqrt(_rolling_mean_2d(r1 * r1, 72) + 1e-6)
    vol_ratio = np.clip(rv12 / np.maximum(rv72, 1.0), 0.1, 5.0)

    hi4 = _rolling_max_2d(h, 4)
    lo4 = _rolling_min_2d(lo, 4)
    hl_range_4 = np.clip(1e4 * (hi4 - lo4) / np.maximum(c, 1e-12), 0.0, 2000.0)
    hi24 = _rolling_max_2d(h, 24)
    lo24 = _rolling_min_2d(lo, 24)
    close_pos_24 = np.where((hi24 - lo24) > 1e-12, 2.0 * (c - lo24) / np.maximum(hi24 - lo24, 1e-12) - 1.0, 0.0)

    fund_last_bps = np.clip(fl * 1e4, -50.0, 50.0)
    fund_cum_24 = np.clip(_rolling_sum_2d(fb * 1e4, 24), -150.0, 150.0)
    fund_cum_72 = np.clip(_rolling_sum_2d(fb * 1e4, 72), -400.0, 400.0)

    prem_bps = np.clip(pr * 1e4, -150.0, 150.0)
    prem_ma24 = _rolling_mean_2d(prem_bps, 24)
    prem_diff24 = prem_bps - prem_ma24

    oi_r4 = _log_ret(oi, 4, 1500.0)
    oi_r24 = _log_ret(oi, 24, 2500.0)
    oi_r72 = _log_ret(oi, 72, 3500.0)
    oi_x_ret24 = np.sign(oi_r24) * np.log1p(np.abs(oi_r24)) * np.sign(r24) * np.log1p(np.abs(r24))

    tv_24 = _rolling_sum_2d(tv, 24)
    log_tv24 = np.log1p(tv_24)
    tv_4_mean = _rolling_mean_2d(tv, 4)
    tv_72_mean = _rolling_mean_2d(tv, 72)
    tv_surge = np.clip(np.log((tv_4_mean + 1.0) / (tv_72_mean + 1.0)), -4.0, 4.0)

    raw_26 = np.nan_to_num(
        np.stack(
            [
                r1, r4, r12, r24, r72, r168,
                rel_btc_4, rel_btc_24, rel_btc_72,
                rv12, rv72, vol_ratio, hl_range_4, close_pos_24,
                fund_last_bps, fund_cum_24, fund_cum_72,
                prem_bps, prem_ma24, prem_diff24,
                oi_r4, oi_r24, oi_r72, oi_x_ret24,
                log_tv24, tv_surge,
            ],
            axis=-1,
        ),
        nan=0.0,
        posinf=0.0,
        neginf=0.0,
    )
    cs_z_26 = cross_sectional_robust_z(raw_26)
    ts_z_26 = np.zeros((ns, nb, 26), dtype=np.float32)
    for fi in range(26):
        m = _rolling_mean_2d(raw_26[:, :, fi], 168)
        s = _rolling_std_2d(raw_26[:, :, fi], 168)
        ts_z_26[:, :, fi] = np.clip((raw_26[:, :, fi] - m) / np.maximum(s, 1e-4), -4.0, 4.0).astype(np.float32)
    tab_52 = np.concatenate([cs_z_26, ts_z_26], axis=-1).astype(np.float32)

    cs_fb = np.concatenate([np.zeros((ns, 1), np.float64), np.cumsum(fb, axis=1)], axis=1)
    y_cs = np.full((ns, nb, 3), np.nan, dtype=np.float32)
    for hi_i, h_step in enumerate(HORIZONS):
        px_ret = 1e4 * (c[:, h_step:] - c[:, :-h_step]) / np.maximum(c[:, :-h_step], 1e-12)
        f_paid = 1e4 * (cs_fb[:, h_step + 1 :] - cs_fb[:, 1 : nb - h_step + 1])
        tot = np.clip(px_ret - f_paid, -2000.0, 2000.0)
        y_cs[:, :-h_step, hi_i] = (tot - np.mean(tot, axis=0, keepdims=True)).astype(np.float32)

    # Causal per-symbol effective spread proxy (bps) from Corwin-Schultz / Amihud liquidity tiering:
    # Majors ~0.5-1.0bp, Mid ~1.2-2.5bp, HighVol tail ~2.5-6.0bp scaled by causal 1h HL range / turnover
    bar_hl_bps = np.clip(1e4 * (h - lo) / np.maximum(c, 1e-12), 1.0, 500.0)
    tv_med_cs = np.maximum(np.median(tv_24, axis=0, keepdims=True), 1.0)
    illiq_mult = np.clip((tv_med_cs / np.maximum(tv_24, 1.0)) ** 0.20, 0.4, 3.5)
    spread_proxy_bps = np.clip(0.015 * _rolling_mean_2d(bar_hl_bps, 24) * illiq_mult, 0.4, 10.0)

    # --- Historical Weak-Factor Pool (Arm E) via LearningDirective automated backflow ---
    # Causal BTC-beta neutralized 8h & 48h idiosyncratic residuals (R10), OI/turnover crowding (R25),
    # funding carry acceleration (R27), high-vol dispersion regime interaction, plus 1 intentionally
    # quarantined lookahead-contaminated directive to prove fail-closed exclusion!
    btc_var72 = np.maximum(_rolling_mean_2d(r1[BTC_IDX : BTC_IDX + 1, :] ** 2, 72), 1.0)
    cov_btc72 = _rolling_mean_2d(r1 * r1[BTC_IDX : BTC_IDX + 1, :], 72)
    beta_72 = np.clip(cov_btc72 / btc_var72, -3.0, 3.5)
    idio_r8 = r8 - beta_72 * r8[BTC_IDX : BTC_IDX + 1, :]
    idio_r48 = r48 - beta_72 * r48[BTC_IDX : BTC_IDX + 1, :]
    oi_to_tv24 = np.log1p(oi / np.maximum(tv_24, 1e4))
    fund_accel = fund_last_bps - (fund_cum_24 / 3.0)
    amihud_24 = _rolling_mean_2d(np.abs(r1) / np.maximum(np.log1p(tv), 1.0), 24)
    # Causal market dispersion regime scalar (1D length nb, strictly <= t)
    cs_disp_t = np.std(r4, axis=0)
    disp_m = _rolling_mean_2d(cs_disp_t[None, :], 168)[0]
    disp_s = np.maximum(_rolling_std_2d(cs_disp_t[None, :], 168)[0], 1.0)
    regime_disp_z = np.clip((cs_disp_t - disp_m) / disp_s, -2.5, 2.5)

    directives = [
        {
            "directiveId": "gov:dir:r10-idio-rev-8h",
            "factorId": "r10_btc_beta_idio_8h",
            "category": "sub_cost_standalone",
            "lessonSummary": "Standalone 8h BTC-beta-neutralized reversal had positive IC but high standalone fee drag",
        },
        {
            "directiveId": "gov:dir:r10-idio-mom-48h",
            "factorId": "r10_btc_beta_idio_48h",
            "category": "collinear_cluster",
            "clusterId": "idio_trend_cluster",
            "lessonSummary": "Collinear with 24h-72h cross-sectional momentum; retain under grouped L2 shrinkage",
        },
        {
            "directiveId": "gov:dir:r25-oi-crowding",
            "factorId": "r25_oi_to_turnover_crowding",
            "category": "weak_standalone",
            "lessonSummary": "OI-to-24h-turnover leverage crowding weak standalone predictor",
        },
        {
            "directiveId": "gov:dir:r27-funding-accel",
            "factorId": "r27_funding_carry_accel",
            "category": "sub_cost_standalone",
            "lessonSummary": "Spot funding rate minus 24h settled mean unable to cover standalone taker fee",
        },
        {
            "directiveId": "gov:dir:r27-disp-regime-amihud",
            "factorId": "r27_regime_amihud_illiquidity",
            "category": "regime_conditional",
            "lessonSummary": "Amihud illiquidity premium effective conditioned on cross-sectional dispersion regime",
        },
        {
            "directiveId": "gov:dir:r8-leaked-forward-close",
            "factorId": "r8_leaked_future_24h",
            "category": "lookahead_contaminated",
            "lessonSummary": "Historical R8 prototype used unshifted future window; quarantine permanently",
        },
    ]
    factor_values = {
        "r10_btc_beta_idio_8h": (-idio_r8).astype(np.float32),
        "r10_btc_beta_idio_48h": idio_r48.astype(np.float32),
        "r25_oi_to_turnover_crowding": (-oi_to_tv24).astype(np.float32),
        "r27_funding_carry_accel": (-fund_accel).astype(np.float32),
        "r27_regime_amihud_illiquidity": amihud_24.astype(np.float32),
        "r8_leaked_future_24h": np.nan_to_num(y_cs[:, :, 2], nan=0.0).astype(np.float32),
    }
    backflow_records = backflow_learning_directives_and_negative_bundles(
        directives=directives,
        factor_values_by_id=factor_values,
    )
    weak_triaged = triage_historical_factors(backflow_records, regime_signal=regime_disp_z)

    # --- Strict-PIT Ontology Relational Features (Arm F) ---
    # Derived strictly from `<= t` observations + MondayV3 Ontology entity topology:
    #   1. Hourly-normalized funding carry accounting for 4h vs 8h settlement interval mismatch
    #   2. Cohort-relative perpetual basis deviation (Instrument -> Underlying Cohort equilibrium)
    #   3. Majors -> Alt/Meme cross-cohort lead-lag propagation residual
    #   4. Cross-cohort 24h liquidity migration share vs 168h baseline
    #   5. Settlement-cycle carry x OI expansion pressure
    interval_hours = np.array(
        [4.0 if sym in FOUR_HOUR_FUNDING_SYMBOLS else 8.0 for sym in SYMBOLS_36],
        dtype=np.float64,
    )[:, None]
    hourly_norm_fund_bps = fund_last_bps / interval_hours
    settlement_carry_spread = hourly_norm_fund_bps - np.median(hourly_norm_fund_bps, axis=0, keepdims=True)

    cohort_basis_dev = np.zeros((ns, nb), dtype=np.float64)
    for cohort_nm in ("Majors", "Mid_Established", "HighVol_Established"):
        c_idx = [i for i, s in enumerate(SYMBOLS_36) if COHORT_BY_SYMBOL[s] == cohort_nm]
        c_med = np.median(prem_bps[c_idx, :], axis=0, keepdims=True)
        cohort_basis_dev[c_idx, :] = prem_bps[c_idx, :] - c_med

    majors_idx = [i for i, s in enumerate(SYMBOLS_36) if COHORT_BY_SYMBOL[s] == "Majors"]
    majors_w = tv_24[majors_idx, :] / np.maximum(np.sum(tv_24[majors_idx, :], axis=0, keepdims=True), 1.0)
    majors_imp_4h = np.sum(majors_w * r4[majors_idx, :], axis=0, keepdims=True)
    lead_lag_majors_gap = beta_72 * majors_imp_4h - r4

    tot_mkt_tv24 = np.maximum(np.sum(tv_24, axis=0, keepdims=True), 1.0)
    liq_share = tv_24 / tot_mkt_tv24
    liq_share_ma168 = _rolling_mean_2d(liq_share, 168)
    liq_migration = np.log((liq_share + 1e-4) / (liq_share_ma168 + 1e-4))

    settlement_oi_pressure = -settlement_carry_spread * np.sign(oi_r24) * np.log1p(np.abs(oi_r24))

    rel_raw = np.nan_to_num(
        np.stack(
            [
                settlement_carry_spread,
                cohort_basis_dev,
                lead_lag_majors_gap,
                liq_migration,
                settlement_oi_pressure,
            ],
            axis=-1,
        ),
        nan=0.0,
        posinf=0.0,
        neginf=0.0,
    )
    rel_cs_z = cross_sectional_robust_z(rel_raw)
    rel_penalties = np.full(rel_cs_z.shape[2], 1.35, dtype=np.float64)

    return {
        "tab_52": tab_52,
        "y_cs": y_cs,
        "rv72_bps": rv72.astype(np.float32),
        "close": c.astype(np.float64),
        "funding_bar": fb.astype(np.float64),
        "spread_proxy_bps": spread_proxy_bps.astype(np.float64),
        "weak_triaged": weak_triaged,
        "rel_tensor": rel_cs_z,
        "rel_penalties": rel_penalties,
        "rel_feature_names": [
            "cs_xvenue_funding_spread_bps",
            "cs_spot_perp_basis_bps",
            "cs_xvenue_lead_lag_bps",
            "cs_xvenue_liq_imbalance",
            "cs_funding_interval_mismatch_h",
        ],
    }


def _build_legacy_dollar_neutral_target_weights(
    alpha_t: np.ndarray,
    rv_t: np.ndarray,
    max_weight: float = 0.12,
) -> np.ndarray:
    """Exact legacy R28 `build_dollar_neutral_target_weights` (`sum(w)=0, |w_i|<=max_weight, sum(|w|)=1`)."""
    a = np.nan_to_num(alpha_t.astype(np.float64), nan=0.0)
    a = a - np.mean(a)
    sd = float(np.std(a))
    if sd <= 1e-12:
        return np.zeros_like(a)
    inv_vol = 1.0 / np.maximum(np.nan_to_num(rv_t.astype(np.float64), nan=50.0), 15.0)
    raw = (a / sd) * inv_vol
    raw -= np.mean(raw)
    w = raw.copy()
    for _ in range(10):
        gross = float(np.sum(np.abs(w)))
        if gross <= 1e-12:
            return np.zeros_like(a)
        w = w / gross
        w = np.clip(w, -max_weight, max_weight)
        pos = w > 0.0
        neg = w < 0.0
        if np.any(pos) and np.any(neg):
            sp = float(w[pos].sum())
            sn = float(-w[neg].sum())
            if sp > 1e-12 and sn > 1e-12:
                w[pos] *= 0.5 / sp
                w[neg] *= 0.5 / sn
                w = np.clip(w, -max_weight, max_weight)
        else:
            return np.zeros_like(a)
    pos = w > 0.0
    neg = w < 0.0
    if not (np.any(pos) and np.any(neg)):
        return np.zeros_like(a)
    sp = float(w[pos].sum())
    sn = float(-w[neg].sum())
    leg = min(sp, sn, 0.5)
    if leg <= 1e-9:
        return np.zeros_like(a)
    w[pos] *= leg / sp
    w[neg] *= leg / sn
    return w


def simulate_legacy_scale_invariant_portfolio(
    alpha_2d: np.ndarray,
    rv72_bps: np.ndarray,
    close: np.ndarray,
    funding_bar: np.ndarray,
    rebal_hours: int = 8,
    smooth: float = 0.35,
    fee_rt_bps: float = 6.0,
    max_weight: float = 0.12,
    deadband: float = 0.005,
    symbol_spread_bps_panel: Optional[np.ndarray] = None,
    spread_cost_multiplier: float = 0.0,
    impact_bps_at_unit_turnover: float = 0.0,
) -> Dict[str, Any]:
    """Exact legacy R28 `simulate_xs_portfolio` smoothing from drifting `w_cur` (Arms A & C).

    Sizing remains scale-invariant legacy rank + inverse-vol, while realized trade and liquidation
    cashflows deduct the exact same `compute_realized_friction_usd` model as Arms B/D/E/F.
    """
    ns, length = alpha_2d.shape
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
        }
    fee_one_way = 0.5 * fee_rt_bps * 1e-4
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

    for t in range(length - 1):
        prev_eq = max(equity, 1e-6)
        c0, c1 = close[:, t], close[:, t + 1]
        valid_c0 = (c0 > 0.0) & np.isfinite(c0)
        notional = np.where(valid_c0, qty * c0, 0.0)
        w_cur = notional / prev_eq
        fee_usd = 0.0

        sp_t: Optional[np.ndarray] = None
        if symbol_spread_bps_panel is not None:
            sp_arr = np.asarray(symbol_spread_bps_panel, dtype=np.float64)
            sp_t = sp_arr[:, t] if sp_arr.ndim == 2 else sp_arr

        if t % rebal_hours == 0:
            w_tgt = _build_legacy_dollar_neutral_target_weights(
                alpha_2d[:, t],
                rv72_bps[:, t],
                max_weight=max_weight,
            )
            w_prop = (1.0 - smooth) * w_cur + smooth * w_tgt
            delta = w_prop - w_cur
            small = np.abs(delta) < deadband
            w_new = np.where(small, w_cur, w_prop)
            net_imb = float(np.sum(w_new))
            if abs(net_imb) > 1e-9:
                active = np.abs(w_new) > 1e-9
                if np.any(active):
                    w_new[active] -= net_imb / float(np.sum(active))
            w_new = np.clip(w_new, -max_weight, max_weight)
            pos = w_new > 0.0
            neg = w_new < 0.0
            if np.any(pos) and np.any(neg):
                sp, sn = float(w_new[pos].sum()), float(-w_new[neg].sum())
                leg = min(sp, sn, 0.5)
                if leg > 1e-9:
                    w_new[pos] *= leg / sp
                    w_new[neg] *= leg / sn
                else:
                    w_new[:] = 0.0
            else:
                w_new[:] = 0.0
            tgt_notional = np.where(valid_c0, w_new * prev_eq, 0.0)
            trade_vec = np.where(valid_c0, np.abs(tgt_notional - notional), 0.0)
            trade_usd = float(np.sum(trade_vec))
            if trade_usd > 1e-12:
                fee_usd += compute_realized_friction_usd(
                    trade_abs_usd_vec=trade_vec,
                    eq_ref=prev_eq,
                    fee_one_way_frac=fee_one_way,
                    rv_col=rv72_bps[:, t],
                    symbol_spread_bps_t=sp_t,
                    spread_cost_multiplier=spread_cost_multiplier,
                    impact_bps_at_unit_turnover=impact_bps_at_unit_turnover,
                )
            tot_turnover += trade_usd / prev_eq
            qty = np.where(valid_c0, tgt_notional / np.maximum(c0, 1e-12), 0.0)
            n_rebal += 1

        valid_px = valid_c0 & (c1 > 0.0) & np.isfinite(c1)
        px_diff = np.where(valid_px, c1 - c0, 0.0)
        end_notional = np.where(valid_px, qty * c1, np.where(valid_c0, qty * c0, 0.0))
        fb_next = np.nan_to_num(funding_bar[:, t + 1], nan=0.0)
        price_pnl = float(np.dot(qty, px_diff))
        fund_pnl = float(-np.dot(end_notional, fb_next))
        if t == length - 2:
            close_vec = np.abs(end_notional)
            close_usd = float(np.sum(close_vec))
            if close_usd > 1e-12:
                eq_end_ref = max(prev_eq + price_pnl + fund_pnl, 1e-6)
                fee_usd += compute_realized_friction_usd(
                    trade_abs_usd_vec=close_vec,
                    eq_ref=eq_end_ref,
                    fee_one_way_frac=fee_one_way,
                    rv_col=rv72_bps[:, t],
                    symbol_spread_bps_t=sp_t,
                    spread_cost_multiplier=spread_cost_multiplier,
                    impact_bps_at_unit_turnover=impact_bps_at_unit_turnover,
                )
                tot_turnover += close_usd / prev_eq

        bar_pnl = price_pnl + fund_pnl - fee_usd
        hourly_rets[t] = bar_pnl / prev_eq
        tot_price_ret += price_pnl
        tot_fund_ret += fund_pnl
        tot_fee_ret += fee_usd
        equity = max(1e-6, equity + bar_pnl)
        tot_gross += float(np.sum(np.abs(end_notional))) / max(equity, 1e-6)
        peak = max(peak, equity)
        max_dd = max(max_dd, 100.0 * (peak - equity) / max(peak, 1e-6))

    days = max((length - 1) / 24.0, 1e-6)
    sd_h = float(np.std(hourly_rets))
    sharpe = float(np.mean(hourly_rets) / sd_h * math.sqrt(8760.0)) if sd_h > 1e-12 else 0.0
    return {
        "ret_pct": round(100.0 * (equity - 1.0), 3),
        "ann_ret_pct": round(100.0 * (equity ** (365.0 / days) - 1.0), 2),
        "sharpe": round(sharpe, 3),
        "max_dd_pct": round(max_dd, 3),
        "price_pnl_pct": round(100.0 * tot_price_ret, 3),
        "funding_pnl_pct": round(100.0 * tot_fund_ret, 3),
        "fee_drag_pct": round(100.0 * tot_fee_ret, 3),
        "avg_daily_turnover": round(tot_turnover / days, 3),
        "avg_gross_leverage": round(tot_gross / float(length - 1), 3),
        "n_rebalances": n_rebal,
    }


def _compound_fold_metrics(fold_metrics: Sequence[Dict[str, Any]], total_hours: int) -> Dict[str, Any]:
    eq = 1.0
    pos_folds = 0
    sum_price = 0.0
    sum_fund = 0.0
    sum_fee = 0.0
    max_dd = 0.0
    sharpes: List[float] = []
    turnovers: List[float] = []
    gross_levs: List[float] = []
    for m in fold_metrics:
        eq *= 1.0 + float(m["ret_pct"]) / 100.0
        if float(m["ret_pct"]) > 0.0:
            pos_folds += 1
        sum_price += float(m["price_pnl_pct"])
        sum_fund += float(m["funding_pnl_pct"])
        sum_fee += float(m["fee_drag_pct"])
        max_dd = max(max_dd, float(m["max_dd_pct"]))
        sharpes.append(float(m["sharpe"]))
        turnovers.append(float(m["avg_daily_turnover"]))
        gross_levs.append(float(m.get("avg_gross_leverage", 1.0)))
    days = max(total_hours / 24.0, 1e-6)
    tot_ret = 100.0 * (eq - 1.0)
    ann_ret = 100.0 * (eq ** (365.0 / days) - 1.0) if eq > 1e-6 else -100.0
    return {
        "ret_91d_pct": round(tot_ret, 3),
        "ann_ret_pct": round(ann_ret, 2),
        "mean_fold_sharpe": round(float(np.mean(sharpes)), 3),
        "max_fold_dd_pct": round(max_dd, 3),
        "pos_months": f"{pos_folds}/{len(fold_metrics)}",
        "avg_daily_turnover": round(float(np.mean(turnovers)), 3),
        "avg_gross_leverage": round(float(np.mean(gross_levs)), 3),
        "sum_price_pnl_pct": round(sum_price, 3),
        "sum_funding_pnl_pct": round(sum_fund, 3),
        "sum_fee_drag_pct": round(sum_fee, 3),
    }


def run_ablation_af(npz_path: Path, out_dir: Path, allow_gsutil_download: bool = True) -> Dict[str, Any]:
    t0 = time.time()
    panel = load_verified_panel(npz_path, allow_gsutil_download=allow_gsutil_download)
    mats = build_base_weak_and_relational_matrices(panel)

    tab_base = mats["tab_52"]
    weak_tensor = mats["weak_triaged"]["feature_tensor"]
    weak_pens = mats["weak_triaged"]["feature_penalties"]
    rel_tensor = mats["rel_tensor"]
    rel_pens = mats["rel_penalties"]

    tab_e = np.concatenate([tab_base, weak_tensor], axis=-1)
    pen_e = np.concatenate([np.ones(tab_base.shape[2], dtype=np.float64), weak_pens], axis=0)

    tab_f = np.concatenate([tab_e, rel_tensor], axis=-1)
    pen_f = np.concatenate([pen_e, rel_pens], axis=0)

    arm_specs = (
        ("A_fixed_ridge_legacy_sizing", "ridge_fixed_500_legacy_sizing"),
        ("B_fixed_ridge_cost_aware_opt", "ridge_fixed_500_cost_aware_opt"),
        ("C_purged_cv_ridge_legacy_sizing", "ridge_purged_cv_legacy_sizing"),
        ("D_purged_cv_ridge_cost_aware_opt", "ridge_purged_cv_cost_aware_opt"),
        ("E_plus_historical_weak_factors", "ridge_purged_cv_weak_pool_cost_aware"),
        ("F_plus_pit_ontology_relational", "ridge_purged_cv_weak_plus_relational_cost_aware"),
    )
    fold_oos_6bp: Dict[str, List[Dict[str, Any]]] = {k: [] for k, _ in arm_specs}
    fold_oos_4bp: Dict[str, List[Dict[str, Any]]] = {k: [] for k, _ in arm_specs}
    fold_oos_11bp: Dict[str, List[Dict[str, Any]]] = {k: [] for k, _ in arm_specs}
    last_val_6bp: Dict[str, Dict[str, Any]] = {}
    last_meta: Dict[str, Dict[str, Any]] = {}
    last_weights: Dict[str, Dict[str, Any]] = {}
    selected_lambdas_log: Dict[str, List[List[float]]] = {"D": [], "E": [], "F": []}

    oos_total_hours = WF_FOLDS[-1]["oos_hi"] - WF_FOLDS[0]["oos_lo"]

    for fi, fd in enumerate(WF_FOLDS):
        tr_lo, tr_hi = fd["tr_lo"], fd["tr_hi"]
        va_lo, va_hi = fd["va_lo"], fd["va_hi"]
        oo_lo, oo_hi = fd["oos_lo"], fd["oos_hi"]
        is_last = fi == len(WF_FOLDS) - 1

        # 1. Fit Fixed Ridge (lambda = 500) strictly on [tr_lo, tr_hi)
        X_tr = np.nan_to_num(tab_base[:, tr_lo:tr_hi, :], nan=0.0).reshape(-1, tab_base.shape[2]).astype(np.float64)
        Y_tr_raw = mats["y_cs"][:, tr_lo:tr_hi, :].reshape(-1, 3).astype(np.float64)
        v_mask = np.all(np.isfinite(Y_tr_raw), axis=1)
        xtx_500 = X_tr[v_mask].T @ X_tr[v_mask] + 500.0 * np.eye(tab_base.shape[2], dtype=np.float64)
        w_fixed = np.linalg.solve(xtx_500, X_tr[v_mask].T @ Y_tr_raw[v_mask]).astype(np.float32)

        # Build inner-train OOF for Fixed Ridge so Arm B calibrates strictly inside [tr_lo, tr_hi)
        fit_fixed_oof = fit_purged_cv_xs_ridge(
            tab_base, mats["y_cs"], tr_lo, tr_hi, purge_hours=PURGE_HOURS, lambda_grid=(500.0,)
        )
        fit_d = fit_purged_cv_xs_ridge(tab_base, mats["y_cs"], tr_lo, tr_hi, purge_hours=PURGE_HOURS)
        fit_e = fit_purged_cv_xs_ridge(
            tab_e, mats["y_cs"], tr_lo, tr_hi, purge_hours=PURGE_HOURS, feature_penalties=pen_e
        )
        fit_f = fit_purged_cv_xs_ridge(
            tab_f, mats["y_cs"], tr_lo, tr_hi, purge_hours=PURGE_HOURS, feature_penalties=pen_f
        )
        selected_lambdas_log["D"].append(fit_d["selected_lambdas"])
        selected_lambdas_log["E"].append(fit_e["selected_lambdas"])
        selected_lambdas_log["F"].append(fit_f["selected_lambdas"])

        def _pred_panel(tab: np.ndarray, w_mat: np.ndarray, lo: int, hi: int) -> np.ndarray:
            p = np.nan_to_num(tab[:, lo:hi, :], nan=0.0) @ w_mat
            return p - np.mean(p, axis=0, keepdims=True)

        # Legacy Arms A & C (fixed 0.4 * 12h + 0.6 * 24h blend, 8h cadence, smooth=0.35, same realized friction model)
        leg_fric_va = dict(
            symbol_spread_bps_panel=mats["spread_proxy_bps"][:, va_lo:va_hi],
            spread_cost_multiplier=0.35,
            impact_bps_at_unit_turnover=4.0,
        )
        leg_fric_oo = dict(
            symbol_spread_bps_panel=mats["spread_proxy_bps"][:, oo_lo:oo_hi],
            spread_cost_multiplier=0.35,
            impact_bps_at_unit_turnover=4.0,
        )
        for arm_key, w_use in (
            ("A_fixed_ridge_legacy_sizing", w_fixed),
            ("C_purged_cv_ridge_legacy_sizing", fit_d["weights"]),
        ):
            p_va = _pred_panel(tab_base, w_use, va_lo, va_hi)
            p_oo = _pred_panel(tab_base, w_use, oo_lo, oo_hi)
            al_va = 0.4 * p_va[:, :, 1] + 0.6 * p_va[:, :, 2]
            al_oo = 0.4 * p_oo[:, :, 1] + 0.6 * p_oo[:, :, 2]
            v6 = simulate_legacy_scale_invariant_portfolio(
                al_va,
                mats["rv72_bps"][:, va_lo:va_hi],
                mats["close"][:, va_lo:va_hi],
                mats["funding_bar"][:, va_lo:va_hi],
                8,
                0.35,
                6.0,
                **leg_fric_va,
            )
            fold_oos_4bp[arm_key].append(
                simulate_legacy_scale_invariant_portfolio(
                    al_oo,
                    mats["rv72_bps"][:, oo_lo:oo_hi],
                    mats["close"][:, oo_lo:oo_hi],
                    mats["funding_bar"][:, oo_lo:oo_hi],
                    8,
                    0.35,
                    4.0,
                    **leg_fric_oo,
                )
            )
            fold_oos_6bp[arm_key].append(
                simulate_legacy_scale_invariant_portfolio(
                    al_oo,
                    mats["rv72_bps"][:, oo_lo:oo_hi],
                    mats["close"][:, oo_lo:oo_hi],
                    mats["funding_bar"][:, oo_lo:oo_hi],
                    8,
                    0.35,
                    6.0,
                    **leg_fric_oo,
                )
            )
            fold_oos_11bp[arm_key].append(
                simulate_legacy_scale_invariant_portfolio(
                    al_oo,
                    mats["rv72_bps"][:, oo_lo:oo_hi],
                    mats["close"][:, oo_lo:oo_hi],
                    mats["funding_bar"][:, oo_lo:oo_hi],
                    8,
                    0.35,
                    11.0,
                    **leg_fric_oo,
                )
            )
            if is_last:
                last_val_6bp[arm_key] = v6
                last_meta[arm_key] = {
                    "calibrator": None,
                    "optimizer_policy": {
                        "sizing_mode": "legacy_scale_invariant_rank_inv_vol",
                        "horizon_weights": [0.0, 0.4, 0.6],
                        "rebal_hours": 8,
                        "smooth": 0.35,
                        "max_weight": 0.12,
                        "max_gross_leverage": 1.0,
                    },
                }
                last_weights[arm_key] = {
                    "weights": w_use,
                    "feature_count": tab_base.shape[2],
                    "rust_xs_policy_compatible": False,
                }

        # Cost-Aware Arms B, D, E, F (calibrated & policy-selected strictly on inner-train OOF!)
        for arm_key, tab_use, fit_obj in (
            ("B_fixed_ridge_cost_aware_opt", tab_base, fit_fixed_oof),
            ("D_purged_cv_ridge_cost_aware_opt", tab_base, fit_d),
            ("E_plus_historical_weak_factors", tab_e, fit_e),
            ("F_plus_pit_ontology_relational", tab_f, fit_f),
        ):
            oof_lo, oof_hi = fit_obj["oof_slice"]
            pol = select_cost_aware_policy_on_inner_oof(
                fit_obj["oof_preds"],
                fit_obj["oof_targets"],
                mats["rv72_bps"][:, oof_lo:oof_hi],
                mats["close"][:, oof_lo:oof_hi],
                mats["funding_bar"][:, oof_lo:oof_hi],
                fee_rt_bps=6.0,
                symbol_spread_bps_panel=mats["spread_proxy_bps"][:, oof_lo:oof_hi],
                btc_beta_risk_multiplier=2.5,
                spread_cost_multiplier=0.35,
                impact_bps_at_unit_turnover=4.0,
            )
            bw = pol["weights"]
            cal = pol["calibrator"]
            rh = int(pol["rebal_hours"])
            ra = float(pol["risk_aversion"])
            ua = float(pol["uncertainty_aversion"])

            p_va = _pred_panel(tab_use, fit_obj["weights"], va_lo, va_hi)
            p_oo = _pred_panel(tab_use, fit_obj["weights"], oo_lo, oo_hi)
            s_va = bw[0] * p_va[:, :, 0] + bw[1] * p_va[:, :, 1] + bw[2] * p_va[:, :, 2]
            s_oo = bw[0] * p_oo[:, :, 0] + bw[1] * p_oo[:, :, 1] + bw[2] * p_oo[:, :, 2]

            sim_kw = dict(
                calibrator=cal,
                rebal_hours=rh,
                risk_aversion=ra,
                uncertainty_aversion=ua,
                btc_beta_risk_multiplier=2.5,
                spread_cost_multiplier=0.35,
                impact_bps_at_unit_turnover=4.0,
            )
            v6 = simulate_cost_aware_xs_portfolio(
                s_va,
                mats["rv72_bps"][:, va_lo:va_hi],
                mats["close"][:, va_lo:va_hi],
                mats["funding_bar"][:, va_lo:va_hi],
                fee_rt_bps=6.0,
                symbol_spread_bps_panel=mats["spread_proxy_bps"][:, va_lo:va_hi],
                **sim_kw,
            )
            for fee_bps, bucket in ((4.0, fold_oos_4bp), (6.0, fold_oos_6bp), (11.0, fold_oos_11bp)):
                bucket[arm_key].append(
                    simulate_cost_aware_xs_portfolio(
                        s_oo,
                        mats["rv72_bps"][:, oo_lo:oo_hi],
                        mats["close"][:, oo_lo:oo_hi],
                        mats["funding_bar"][:, oo_lo:oo_hi],
                        fee_rt_bps=fee_bps,
                        symbol_spread_bps_panel=mats["spread_proxy_bps"][:, oo_lo:oo_hi],
                        **sim_kw,
                    )
                )
            if is_last:
                last_val_6bp[arm_key] = v6
                last_meta[arm_key] = {
                    "calibrator": cal,
                    "optimizer_policy": {
                        "horizon_weights": list(bw),
                        "rebal_hours": rh,
                        "risk_aversion": ra,
                        "uncertainty_aversion": ua,
                        "turnover_amortization": 0.50,
                        "max_weight": 0.12,
                        "max_gross_leverage": 1.0,
                        "no_trade_deadband": 0.002,
                        "btc_beta_risk_multiplier": 2.5,
                        "spread_cost_multiplier": 0.35,
                        "impact_bps_at_unit_turnover": 4.0,
                    },
                }
                last_weights[arm_key] = {
                    "weights": fit_obj["weights"],
                    "selected_lambdas": fit_obj["selected_lambdas"],
                    "feature_count": tab_use.shape[2],
                    # Only emit executable FrozenXsAllocatorPolicyV1 when 100% of trained features
                    # and optimizer semantics are natively represented in FrozenXsAllocatorPolicyV1
                    # (never drop historical weak-factor columns from E or F).
                    "rust_xs_policy_compatible": arm_key
                    in ("B_fixed_ridge_cost_aware_opt", "D_purged_cv_ridge_cost_aware_opt"),
                }

    comp_4bp = {k: _compound_fold_metrics(fold_oos_4bp[k], oos_total_hours) for k, _ in arm_specs}
    comp_6bp = {k: _compound_fold_metrics(fold_oos_6bp[k], oos_total_hours) for k, _ in arm_specs}
    comp_11bp = {k: _compound_fold_metrics(fold_oos_11bp[k], oos_total_hours) for k, _ in arm_specs}

    # Cross-study sample exposure ledger (prior R28 5-arm study + this 6-arm A..F ablation = 11 effective trials)
    ledger = SampleExposureLedgerV1(
        entries=[
            {
                "study_id": "foundry-r28-xs-dl-4h-v1",
                "dataset_snapshot_digest": PINNED_XS_183D_SHA256,
                "window_id": "wf_val_2026_11",
                "trial_arms": 5,
            }
        ]
    )
    exposure = ledger.record_trial(
        study_id="foundry-r28-af-ablation-v1",
        dataset_snapshot_digest=PINNED_XS_183D_SHA256,
        window_id="wf_val_2026_11",
        trial_arms=len(arm_specs),
    )

    out_dir.mkdir(parents=True, exist_ok=True)
    for stale_path in (
        out_dir / "frozen_xs_allocator_policy_v1.json",
        out_dir / "policy_bundle_v1.json",
        out_dir / "ablation_r28_af_report.json",
        *[out_dir / f"{arm_k}_weights.npz" for arm_k, _ in arm_specs],
    ):
        if stale_path.exists():
            stale_path.unlink()
    candidate_evals = {
        k: {
            "model_family": fam,
            "val_net_metrics_6bp": last_val_6bp[k],
            "blind_oos_net_metrics_6bp": comp_6bp[k],
            "calibrator": last_meta[k]["calibrator"],
            "optimizer_policy": last_meta[k]["optimizer_policy"],
        }
        for k, fam in arm_specs
    }
    probe_files = {k: {"weights.npz": {"present": True}} for k, _ in arm_specs}
    pre_pb = build_policy_bundle_v1(
        study_id="foundry-r28-af-ablation-v1",
        dataset_snapshot_digest=PINNED_XS_183D_SHA256,
        sealed_holdout_from=SEALED_HOLDOUT_FROM,
        data_window=[DATA_T0_UTC, DATA_T1_UTC],
        symbols=SYMBOLS_36,
        candidate_evaluations=candidate_evals,
        artifact_files_by_arm=probe_files,
        feature_spec={"ablation_arms": [k for k, _ in arm_specs], "horizons_hours": list(HORIZONS)},
        effective_trial_count=exposure["effective_trial_count"],
        val_obs_count=WF_FOLDS[-1]["va_hi"] - WF_FOLDS[-1]["va_lo"],
        min_dsr_gate=0.60,
    )

    mat_files: Dict[str, Dict[str, Dict[str, Any]]] = {}
    alloc_pol_sha: Optional[str] = None
    if pre_pb["promotable"] and pre_pb["winning_arm"]:
        win = pre_pb["winning_arm"]
        w_info = last_weights[win]
        w_path = out_dir / f"{win}_weights.npz"
        np.savez_compressed(w_path, weights=w_info["weights"])
        mat_files[win] = {w_path.name: {"sha256": sha256_file(w_path), "bytes": w_path.stat().st_size}}

        # Emit FrozenXsAllocatorPolicyV1 ONLY when the winning arm uses cost-aware sizing AND
        # 100% of its trained feature columns are natively executable in Rust without dropping weak factors.
        w_arr = np.asarray(w_info["weights"], dtype=np.float64)
        if bool(w_info.get("rust_xs_policy_compatible")) and w_arr.shape[0] == len(R28_CANONICAL_FEATURE_NAMES_52):
            frozen_pol = build_frozen_xs_allocator_policy_v1(
                policy_id=f"r28-af-{win.lower()}",
                feature_names=list(R28_CANONICAL_FEATURE_NAMES_52),
                horizons_hours=HORIZONS,
                horizon_blend_weights=last_meta[win]["optimizer_policy"]["horizon_weights"],
                calibrator=last_meta[win]["calibrator"],
                optimizer_policy=last_meta[win]["optimizer_policy"],
                linear_weights=w_arr,
                one_way_cost_bps=3.0,
            )
            fp_path = out_dir / "frozen_xs_allocator_policy_v1.json"
            fp_path.write_text(json.dumps(frozen_pol, indent=2, sort_keys=True) + "\n")
            alloc_pol_sha = frozen_pol["policy_sha256"]
            mat_files[win][fp_path.name] = {"sha256": sha256_file(fp_path), "bytes": fp_path.stat().st_size}

    final_pb = build_policy_bundle_v1(
        study_id="foundry-r28-af-ablation-v1",
        dataset_snapshot_digest=PINNED_XS_183D_SHA256,
        sealed_holdout_from=SEALED_HOLDOUT_FROM,
        data_window=[DATA_T0_UTC, DATA_T1_UTC],
        symbols=SYMBOLS_36,
        candidate_evaluations=candidate_evals,
        artifact_files_by_arm=mat_files,
        feature_spec={"ablation_arms": [k for k, _ in arm_specs], "horizons_hours": list(HORIZONS)},
        effective_trial_count=exposure["effective_trial_count"],
        val_obs_count=WF_FOLDS[-1]["va_hi"] - WF_FOLDS[-1]["va_lo"],
        min_dsr_gate=0.60,
        winning_allocator_policy_sha256=alloc_pol_sha,
    )
    (out_dir / "policy_bundle_v1.json").write_text(json.dumps(final_pb, indent=2, sort_keys=True) + "\n")

    attribution = {
        "B_minus_A_optimizer_on_fixed_ridge_6bp": {
            "delta_ret_91d_pct": round(
                comp_6bp["B_fixed_ridge_cost_aware_opt"]["ret_91d_pct"]
                - comp_6bp["A_fixed_ridge_legacy_sizing"]["ret_91d_pct"],
                3,
            ),
            "delta_sharpe": round(
                comp_6bp["B_fixed_ridge_cost_aware_opt"]["mean_fold_sharpe"]
                - comp_6bp["A_fixed_ridge_legacy_sizing"]["mean_fold_sharpe"],
                3,
            ),
            "delta_fee_drag_pct": round(
                comp_6bp["B_fixed_ridge_cost_aware_opt"]["sum_fee_drag_pct"]
                - comp_6bp["A_fixed_ridge_legacy_sizing"]["sum_fee_drag_pct"],
                3,
            ),
        },
        "C_minus_A_dynamic_ridge_on_legacy_6bp": {
            "delta_ret_91d_pct": round(
                comp_6bp["C_purged_cv_ridge_legacy_sizing"]["ret_91d_pct"]
                - comp_6bp["A_fixed_ridge_legacy_sizing"]["ret_91d_pct"],
                3,
            ),
            "delta_sharpe": round(
                comp_6bp["C_purged_cv_ridge_legacy_sizing"]["mean_fold_sharpe"]
                - comp_6bp["A_fixed_ridge_legacy_sizing"]["mean_fold_sharpe"],
                3,
            ),
        },
        "D_minus_B_dynamic_ridge_on_cost_aware_6bp": {
            "delta_ret_91d_pct": round(
                comp_6bp["D_purged_cv_ridge_cost_aware_opt"]["ret_91d_pct"]
                - comp_6bp["B_fixed_ridge_cost_aware_opt"]["ret_91d_pct"],
                3,
            ),
            "delta_sharpe": round(
                comp_6bp["D_purged_cv_ridge_cost_aware_opt"]["mean_fold_sharpe"]
                - comp_6bp["B_fixed_ridge_cost_aware_opt"]["mean_fold_sharpe"],
                3,
            ),
        },
        "E_minus_D_historical_weak_factors_6bp": {
            "delta_ret_91d_pct": round(
                comp_6bp["E_plus_historical_weak_factors"]["ret_91d_pct"]
                - comp_6bp["D_purged_cv_ridge_cost_aware_opt"]["ret_91d_pct"],
                3,
            ),
            "delta_sharpe": round(
                comp_6bp["E_plus_historical_weak_factors"]["mean_fold_sharpe"]
                - comp_6bp["D_purged_cv_ridge_cost_aware_opt"]["mean_fold_sharpe"],
                3,
            ),
        },
        "F_minus_E_pit_ontology_relational_6bp": {
            "delta_ret_91d_pct": round(
                comp_6bp["F_plus_pit_ontology_relational"]["ret_91d_pct"]
                - comp_6bp["E_plus_historical_weak_factors"]["ret_91d_pct"],
                3,
            ),
            "delta_sharpe": round(
                comp_6bp["F_plus_pit_ontology_relational"]["mean_fold_sharpe"]
                - comp_6bp["E_plus_historical_weak_factors"]["mean_fold_sharpe"],
                3,
            ),
        },
    }

    report = {
        "schema": "monday.r28_af_controlled_ablation_report.v1",
        "dataset_snapshot_digest": PINNED_XS_183D_SHA256,
        "data_window": [DATA_T0_UTC, DATA_T1_UTC],
        "blind_oos_window": ["2026-09-01T00:00:00Z", "2026-12-01T00:00:00Z"],
        "sealed_holdout_from": SEALED_HOLDOUT_FROM,
        "sealed_holdout_touched": False,
        "weak_factor_triage": {
            "admitted": mats["weak_triaged"]["admitted"],
            "quarantined": mats["weak_triaged"]["quarantined"],
        },
        "selected_ridge_lambdas_by_fold": selected_lambdas_log,
        "sample_exposure_ledger": ledger.to_manifest(),
        "arms_blind_oos_91d_maker_4bp": comp_4bp,
        "arms_blind_oos_91d_maker_slip_6bp": comp_6bp,
        "arms_blind_oos_91d_taker_11bp": comp_11bp,
        "arms_last_fold_purged_val_6bp": last_val_6bp,
        "stage_attribution_6bp": attribution,
        "promotion_decision": {
            "promotion_status": final_pb["promotion_status"],
            "promotable": final_pb["promotable"],
            "winning_arm": final_pb["winning_arm"],
            "best_evaluated_arm": final_pb["best_evaluated_arm"],
            "rejection_reasons": final_pb["rejection_reasons"],
            "multiple_testing": final_pb["multiple_testing"],
            "policy_bundle_sha256": final_pb["policy_bundle_sha256"],
            "winning_allocator_policy_sha256": final_pb["winning_allocator_policy_sha256"],
        },
        "elapsed_sec": round(time.time() - t0, 2),
    }
    (out_dir / "ablation_r28_af_report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    return report


def main() -> None:
    ap = argparse.ArgumentParser(description="Run R28 A->F controlled ablation on frozen 183d 36-symbol dataset")
    ap.add_argument("--npz", type=Path, required=True, help="Local path to bybit_1h_oi_funding_183d_36sym.npz")
    ap.add_argument("--out-dir", type=Path, required=True, help="Directory for ablation report and PolicyBundleV1")
    ap.add_argument("--no-download", action="store_true", help="Do not invoke gsutil cp if local file is missing")
    args = ap.parse_args()
    rep = run_ablation_af(args.npz, args.out_dir, allow_gsutil_download=not args.no_download)
    print(json.dumps(rep["promotion_decision"], indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
