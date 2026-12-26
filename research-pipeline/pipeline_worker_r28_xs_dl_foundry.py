"""RSI-R28 Non-Rigid 4h-24h Cross-Sectional Pure ML/DL Long-Short Portfolio Worker (`workerMode="monday_xs_dl_4h_v1"`).

Eliminates both rigid "-200bp wick-catching / 60m TTL" rules AND the VIP0 short-horizon fee wall (`30s-2m` gross
4bp << VIP0 11bp taker) by modeling 4h-24h cross-sectional total returns (Price minus realized Funding carry)
across 36 liquid Bybit perpetual futures over 183 full days (`2026-06-01T00:00:00Z..2026-12-01T00:00:00Z`,
strictly < `2026-12-08T00:00:00Z` sealed holdout):
  - Dataset: `gs://monday-oi-research-2026/rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz`
    (`SHA-256 = 955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03`), 100% OHLCV + Open Interest +
    Premium Basis + exact realized `funding_bar` settlements.
  - Validation: 3-Fold Expanding Purged Walk-Forward (`24h` purge gap >= max target horizon) evaluating
    3 full blind calendar OOS months (`2026-09`, `2026-10`, `2026-11`, 91 days = 2,184 hours).
  - 5 Controlled Non-Rigid Continuous Portfolio Arms (zero hardcoded price rules, 100% dollar-neutral):
      * `arm0_zerofit_xs_ridge`           — L2 Ridge baseline on 52 causal cross-sectional + temporal features
      * `arm1_lgbm_xs_3seed`              — 3-Seed LightGBM on 52 causal features `[y_cs_4h, y_cs_12h, y_cs_24h]`
      * `arm2_temporal_tcn_3seed`         — 3-Seed PyTorch GPU 1D Dilated TCN on raw `(26 x 48h)` sequences
      * `arm3_xs_asset_transformer_3seed` — 3-Seed PyTorch GPU Cross-Asset Transformer attending across all 36 coins
      * `arm4_hetero_xs_dl_lgbm_ensemble` — 50% Pure DL (`Temporal-TCN + XS-Asset-Transformer`) + 50% LightGBM
  - Execution Accounting: Strictly causal hourly mark-to-market dollar-neutral portfolio with inverse-vol scaling,
    position cap (`|w_i| <= 0.12`), turnover-smoothing + no-trade deadband, exact realized hourly `funding_bar`
    cashflows, explicit terminal liquidation fee, and full fee sweep (`0bp`, VIP0 Maker `4bp RT`, Maker+Slip `6bp RT`,
    VIP0 Taker `11bp RT`).
"""
import datetime
import hashlib
import json
import math
import os
import shutil
import sys
import tarfile
import time
import urllib.parse
from pathlib import Path

try:
    import lightgbm as lgb
except ModuleNotFoundError:
    lgb = None
import numpy as np
import requests
import torch
import torch.nn as nn
import torch.nn.functional as F

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from lib.weak_signal_optimizer import (
    build_policy_bundle_v1,
    fit_causal_return_calibrator,
    fit_purged_cv_xs_ridge,
    select_cost_aware_policy_on_inner_oof,
    simulate_cost_aware_xs_portfolio,
)

PINNED_GCS_BUCKET = os.environ.get("MONDAY_GCS_BUCKET", "monday-oi-research-2026")
PINNED_XS_183D_OBJECT = "rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz"
PINNED_XS_183D_SHA256 = "955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03"
DATA_T0_UTC = "2026-06-01T00:00:00Z"
DATA_T1_UTC = "2026-12-01T00:00:00Z"
SEALED_HOLDOUT_FROM = "2026-12-08T00:00:00Z"

NHOUR = 4392
SEQ_LEN = 48  # 48 hours of raw hourly cross-sectional history
N_RAW_FEATS = 26
HORIZONS = (4, 12, 24)  # 4h, 12h, 24h cross-sectional total return targets
PURGE_HOURS = 24

SYMBOLS_36 = [
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT", "AVAXUSDT",
    "SUIUSDT", "LINKUSDT", "LTCUSDT", "BCHUSDT", "NEARUSDT", "UNIUSDT", "AAVEUSDT", "TAOUSDT",
    "HYPEUSDT", "ENAUSDT", "WLDUSDT", "XMRUSDT", "ZECUSDT", "1000PEPEUSDT", "ARBUSDT", "INJUSDT",
    "TRUMPUSDT", "FARTCOINUSDT", "PENGUUSDT", "MEMEUSDT", "STRKUSDT", "ONDOUSDT", "TIAUSDT",
    "ETHFIUSDT", "OPUSDT", "APTUSDT", "JUPUSDT", "WIFUSDT",
]
BTC_IDX = 0

# 3-Fold Expanding Purged Walk-Forward tiling 3 full blind OOS months: Sep, Oct, Nov 2026 (91 days = 2,184 hours)
WF_FOLDS = (
    {"name": "2026-09", "tr_lo": 168, "tr_hi": 1704, "va_lo": 1728, "va_hi": 2184, "oos_lo": 2208, "oos_hi": 2928},
    {"name": "2026-10", "tr_lo": 168, "tr_hi": 2424, "va_lo": 2448, "va_hi": 2904, "oos_lo": 2928, "oos_hi": 3672},
    {"name": "2026-11", "tr_lo": 168, "tr_hi": 3168, "va_lo": 3192, "va_hi": 3648, "oos_lo": 3672, "oos_hi": 4392},
)


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def _parse_utc_ms(iso: str) -> int:
    return int(datetime.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()) * 1000


def verify_window_before_sealed_holdout(end_utc: str = DATA_T1_UTC, sealed_holdout_from: str = SEALED_HOLDOUT_FROM):
    if _parse_utc_ms(end_utc) > _parse_utc_ms(sealed_holdout_from):
        raise ValueError(f"Holdout boundary violation: end_utc={end_utc} exceeds sealed_holdout_from={sealed_holdout_from}")


def verify_requested_xs_digest(req_digest: str) -> str:
    if not req_digest or str(req_digest).strip() != PINNED_XS_183D_SHA256:
        raise ValueError(
            f"Requested datasetSnapshotDigest {req_digest!r} does not match pinned 183d OI+Funding dataset '{PINNED_XS_183D_SHA256}'"
        )
    return PINNED_XS_183D_SHA256


def verify_purged_folds(folds: tuple = WF_FOLDS, max_horizon: int = max(HORIZONS)):
    for fd in folds:
        if fd["va_lo"] - fd["tr_hi"] < max_horizon:
            raise ValueError(f"Fold {fd['name']} train->val purge gap {fd['va_lo'] - fd['tr_hi']} < {max_horizon}")
        if fd["oos_lo"] - fd["va_hi"] < max_horizon:
            raise ValueError(f"Fold {fd['name']} val->oos purge gap {fd['oos_lo'] - fd['va_hi']} < {max_horizon}")
        if not (fd["tr_lo"] < fd["tr_hi"] < fd["va_lo"] < fd["va_hi"] < fd["oos_lo"] < fd["oos_hi"]):
            raise ValueError(f"Fold {fd['name']} has invalid temporal ordering")


def load_pinned_183d_panel(data_dir: Path, tok: str) -> dict:
    verify_window_before_sealed_holdout(DATA_T1_UTC, SEALED_HOLDOUT_FROM)
    local_npz = data_dir / "bybit_1h_oi_funding_183d_36sym.npz"
    if not local_npz.exists() or sha256_file(local_npz) != PINNED_XS_183D_SHA256:
        url = f"https://storage.googleapis.com/storage/v1/b/{PINNED_GCS_BUCKET}/o/{urllib.parse.quote(PINNED_XS_183D_OBJECT, safe='')}?alt=media"
        r = requests.get(url, headers={"Authorization": f"Bearer {tok}"}, timeout=120)
        r.raise_for_status()
        local_npz.write_bytes(r.content)
        got = sha256_file(local_npz)
        if got != PINNED_XS_183D_SHA256:
            raise ValueError(f"Downloaded 183d dataset SHA mismatch: {got} != {PINNED_XS_183D_SHA256}")
    z = np.load(local_npz, allow_pickle=False)
    panel = {k: z[k].astype(np.float64) for k in z.files}
    if panel["close"].shape != (len(SYMBOLS_36), NHOUR):
        raise ValueError(f"Unexpected panel shape {panel['close'].shape}; expected ({len(SYMBOLS_36)}, {NHOUR})")
    return panel


def _rolling_sum_2d(x: np.ndarray, w: int) -> np.ndarray:
    """Strictly causal rolling sum over [t - w + 1 .. t]."""
    ns, nb = x.shape
    cs = np.concatenate([np.zeros((ns, 1), np.float64), np.cumsum(x, axis=1)], axis=1)
    out = np.zeros((ns, nb), np.float64)
    out[:, w - 1:] = cs[:, w:] - cs[:, :nb - w + 1]
    for t in range(min(w - 1, nb)):
        out[:, t] = cs[:, t + 1]
    return out


def _rolling_mean_2d(x: np.ndarray, w: int) -> np.ndarray:
    ns, nb = x.shape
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
        lo = max(0, t - w + 1)
        out[:, t] = np.max(x[:, lo:t + 1], axis=1)
    return out


def _rolling_min_2d(x: np.ndarray, w: int) -> np.ndarray:
    ns, nb = x.shape
    out = np.empty((ns, nb), np.float64)
    for t in range(nb):
        lo = max(0, t - w + 1)
        out[:, t] = np.min(x[:, lo:t + 1], axis=1)
    return out


def _log_ret(x: np.ndarray, lag: int, clip_bps: float = 2000.0) -> np.ndarray:
    ns, nb = x.shape
    out = np.zeros((ns, nb), np.float64)
    if lag < nb:
        ok = (x[:, lag:] > 0.0) & (x[:, :-lag] > 0.0) & np.isfinite(x[:, lag:]) & np.isfinite(x[:, :-lag])
        out[:, lag:] = np.where(ok, np.clip(1e4 * np.log(np.maximum(x[:, lag:], 1e-12) / np.maximum(x[:, :-lag], 1e-12)), -clip_bps, clip_bps), 0.0)
    return out


def cross_sectional_robust_z(raw_3d: np.ndarray) -> np.ndarray:
    """Strictly causal cross-sectional robust z-score across symbols at each timestamp t (zero time leakage)."""
    med = np.median(raw_3d, axis=0, keepdims=True)
    mad = np.median(np.abs(raw_3d - med), axis=0, keepdims=True)
    sd = np.std(raw_3d, axis=0, keepdims=True)
    scale = np.where(mad > 1e-8, 1.4826 * mad, np.where(sd > 1e-8, sd, 1.0))
    return np.clip((raw_3d - med) / np.maximum(scale, 1e-8), -4.0, 4.0).astype(np.float32)


def build_causal_xs_features_and_targets(panel: dict) -> dict:
    """Build 26 strictly causal raw factors, 52 combined (CS-z + TS-z) tabular features, and total-return CS targets."""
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
    r12 = _log_ret(c, 12, 2000.0)
    r24 = _log_ret(c, 24, 2500.0)
    r72 = _log_ret(c, 72, 3500.0)
    r168 = _log_ret(c, 168, 5000.0)

    rel_btc_4 = r4 - r4[BTC_IDX:BTC_IDX + 1, :]
    rel_btc_24 = r24 - r24[BTC_IDX:BTC_IDX + 1, :]
    rel_btc_72 = r72 - r72[BTC_IDX:BTC_IDX + 1, :]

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

    raw_26 = np.stack([
        r1, r4, r12, r24, r72, r168,
        rel_btc_4, rel_btc_24, rel_btc_72,
        rv12, rv72, vol_ratio, hl_range_4, close_pos_24,
        fund_last_bps, fund_cum_24, fund_cum_72,
        prem_bps, prem_ma24, prem_diff24,
        oi_r4, oi_r24, oi_r72, oi_x_ret24,
        log_tv24, tv_surge,
    ], axis=-1)
    raw_26 = np.nan_to_num(raw_26, nan=0.0, posinf=0.0, neginf=0.0)

    # 1. Cross-sectional robust z-score across 36 coins at every hour t (zero lookahead)
    cs_z_26 = cross_sectional_robust_z(raw_26)

    # 2. Causal 168h (7d) per-symbol time-series z-score (zero lookahead)
    ts_z_26 = np.zeros((ns, nb, N_RAW_FEATS), dtype=np.float32)
    for fi in range(N_RAW_FEATS):
        m = _rolling_mean_2d(raw_26[:, :, fi], 168)
        s = _rolling_std_2d(raw_26[:, :, fi], 168)
        ts_z_26[:, :, fi] = np.clip((raw_26[:, :, fi] - m) / np.maximum(s, 1e-4), -4.0, 4.0).astype(np.float32)

    tab_52 = np.concatenate([cs_z_26, ts_z_26], axis=-1).astype(np.float32)

    # Multi-horizon cross-sectional total return targets (Price return minus realized Funding paid, minus CS mean) in bps
    cs_fb = np.concatenate([np.zeros((ns, 1), np.float64), np.cumsum(fb, axis=1)], axis=1)
    y_cs = np.full((ns, nb, 3), np.nan, dtype=np.float32)
    y_tot = np.full((ns, nb, 3), np.nan, dtype=np.float32)
    for hi_i, h_step in enumerate(HORIZONS):
        px_ret = 1e4 * (c[:, h_step:] - c[:, :-h_step]) / np.maximum(c[:, :-h_step], 1e-12)
        # Funding settled over bars t+1 .. t+h_step (cs_fb[:, k] = sum(fb[:, 0..k-1]))
        f_paid = 1e4 * (cs_fb[:, h_step + 1:] - cs_fb[:, 1:nb - h_step + 1])
        tot = np.clip(px_ret - f_paid, -2000.0, 2000.0)
        y_tot[:, :-h_step, hi_i] = tot.astype(np.float32)
        y_cs[:, :-h_step, hi_i] = (tot - np.mean(tot, axis=0, keepdims=True)).astype(np.float32)

    return {
        "cs_z_26": cs_z_26,
        "tab_52": tab_52,
        "y_cs": y_cs,
        "y_tot": y_tot,
        "rv72_bps": rv72.astype(np.float32),
        "close": c.astype(np.float64),
        "funding_bar": fb.astype(np.float64),
    }


def _average_ranks(x: np.ndarray) -> np.ndarray:
    n = len(x)
    if n == 0:
        return np.zeros(0, dtype=np.float64)
    order = np.argsort(x, kind="mergesort")
    xs = x[order]
    ranks_sorted = np.empty(n, dtype=np.float64)
    edges = np.concatenate(([0], np.flatnonzero(xs[1:] != xs[:-1]) + 1, [n]))
    for i in range(len(edges) - 1):
        lo, hi = int(edges[i]), int(edges[i + 1])
        ranks_sorted[lo:hi] = 0.5 * (lo + hi - 1)
    ranks = np.empty(n, dtype=np.float64)
    ranks[order] = ranks_sorted
    return ranks


def compute_xs_ic_metrics(pred: np.ndarray, actual: np.ndarray, step: int = 4) -> dict:
    """Compute cross-sectional Pearson IC, tie-aware Spearman RankIC, ICIR, and Top-6 minus Bottom-6 bps."""
    ns, L = pred.shape
    ics, rics, spread_bps = [], [], []
    for t in range(0, L, step):
        p = pred[:, t].astype(np.float64)
        a = actual[:, t].astype(np.float64)
        m = np.isfinite(p) & np.isfinite(a)
        if int(m.sum()) < 10:
            continue
        p, a = p[m], a[m]
        pc, ac = p - p.mean(), a - a.mean()
        den = math.sqrt(float((pc @ pc) * (ac @ ac)))
        ic = float((pc @ ac) / den) if den > 1e-12 else 0.0
        rp, ra = _average_ranks(p), _average_ranks(a)
        rp -= rp.mean()
        ra -= ra.mean()
        rden = math.sqrt(float((rp @ rp) * (ra @ ra)))
        ric = float((rp @ ra) / rden) if rden > 1e-12 else 0.0
        ics.append(ic)
        rics.append(ric)
        k = max(2, len(p) // 6)
        ord_p = np.argsort(p)
        spread_bps.append(float(a[ord_p[-k:]].mean() - a[ord_p[:k]].mean()))
    if not ics:
        return {"mean_ic": 0.0, "mean_rank_ic": 0.0, "icir": 0.0, "top6_bot6_bps": 0.0, "n_eval_steps": 0}
    ic_arr = np.array(ics, np.float64)
    ric_arr = np.array(rics, np.float64)
    ic_sd = float(np.std(ic_arr))
    return {
        "mean_ic": round(float(np.mean(ic_arr)), 5),
        "mean_rank_ic": round(float(np.mean(ric_arr)), 5),
        "icir": round(float(np.mean(ic_arr)) / ic_sd, 3) if ic_sd > 1e-12 else 0.0,
        "top6_bot6_bps": round(float(np.mean(spread_bps)), 2),
        "n_eval_steps": len(ics),
    }


def build_dollar_neutral_target_weights(alpha_t: np.ndarray, rv_t: np.ndarray, max_weight: float = 0.12) -> np.ndarray:
    """Convert continuous alpha vector into a 100% dollar-neutral, inverse-vol-scaled, capped portfolio (`sum(w)=0, sum(|w|)=1`)."""
    a = np.nan_to_num(alpha_t.astype(np.float64), nan=0.0)
    a = a - np.mean(a)
    sd = float(np.std(a))
    if sd <= 1e-12:
        return np.zeros_like(a)
    # Inverse-vol scaling keeps high-vol memes from dominating variance without hardcoded coin exclusions
    inv_vol = 1.0 / np.maximum(np.nan_to_num(rv_t.astype(np.float64), nan=50.0), 15.0)
    raw = (a / sd) * inv_vol
    raw -= np.mean(raw)
    # Iterative projection onto {sum(w)=0, |w_i|<=max_weight, sum(|w|)=1}
    w = raw.copy()
    for _ in range(10):
        gross = float(np.sum(np.abs(w)))
        if gross <= 1e-12:
            return np.zeros_like(a)
        w = w / gross
        w = np.clip(w, -max_weight, max_weight)
        # Re-balance long and short legs independently to exact +0.5 / -0.5 if both sides exist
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
    # Final exact dollar-neutral check after last clip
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


def simulate_xs_portfolio(
    alpha: np.ndarray,
    rv72: np.ndarray,
    close: np.ndarray,
    funding_bar: np.ndarray,
    rebal_hours: int,
    smooth: float,
    fee_rt_bps: float,
    deadband: float = 0.005,
    max_weight: float = 0.12,
) -> dict:
    """Strictly causal hourly mark-to-market dollar-neutral portfolio simulator with exact funding & terminal exit fees.

    Timing contract (zero lookahead):
      - At end of bar `t` (`t in 0..L-2`), observe `alpha[:, t]` and `rv72[:, t]`.
      - If `t % rebal_hours == 0`, update portfolio weights `w` with smoothing + deadband and pay one-way fee
        `(fee_rt_bps / 2.0) * 1e-4 * sum(|w_new - w_prev|)`.
      - Over bar `t + 1` (from `close[:, t]` to `close[:, t + 1]`), earn exact MTM price return
        `sum(w * (close[:, t + 1] - close[:, t]) / close[:, t])` minus exact realized funding paid
        `sum(w * funding_bar[:, t + 1])`.
      - At slice end (`t = L - 1`), explicitly charge closing turnover fee `(fee_rt_bps / 2.0) * 1e-4 * sum(|w|)`
        to flatten remaining positions cleanly.
    """
    ns, L = alpha.shape
    if L < 2:
        return {
            "ret_pct": 0.0, "ann_ret_pct": 0.0, "sharpe": 0.0, "max_dd_pct": 0.0,
            "price_pnl_pct": 0.0, "funding_pnl_pct": 0.0, "fee_drag_pct": 0.0,
            "avg_daily_turnover": 0.0, "avg_gross_leverage": 0.0, "n_rebalances": 0,
        }
    fee_one_way = 0.5 * fee_rt_bps * 1e-4
    qty = np.zeros(ns, dtype=np.float64)  # Actual signed coin quantities held (drifts naturally between scheduled rebalances!)
    equity = 1.0
    peak = 1.0
    max_dd = 0.0
    hourly_rets = np.zeros(L - 1, dtype=np.float64)
    tot_price_ret = 0.0
    tot_fund_ret = 0.0
    tot_fee_ret = 0.0
    tot_turnover = 0.0
    tot_gross = 0.0
    n_rebal = 0

    for t in range(L - 1):
        prev_eq = max(equity, 1e-6)
        c0 = close[:, t]
        c1 = close[:, t + 1]
        valid_c0 = (c0 > 0.0) & np.isfinite(c0)
        notional = np.where(valid_c0, qty * c0, 0.0)
        w_cur = notional / prev_eq
        fee_usd = 0.0

        if t % rebal_hours == 0:
            w_tgt = build_dollar_neutral_target_weights(alpha[:, t], rv72[:, t], max_weight=max_weight)
            w_prop = (1.0 - smooth) * w_cur + smooth * w_tgt
            # No-trade deadband suppresses tiny churn against actual drifting weights
            delta = w_prop - w_cur
            small = np.abs(delta) < deadband
            w_new = np.where(small, w_cur, w_prop)
            # Unconditionally project every scheduled rebalance onto {|w_i|<=max_weight, sum(w)=0, sum(|w|)<=1}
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
            trade_usd = float(np.sum(np.abs(tgt_notional - notional)))
            fee_usd += fee_one_way * trade_usd
            tot_turnover += trade_usd / prev_eq
            qty = np.where(valid_c0, tgt_notional / np.maximum(c0, 1e-12), 0.0)
            n_rebal += 1

        # Exact mark-to-market price PnL + realized funding cashflow on held coin quantities over bar t -> t+1
        valid_px = valid_c0 & (c1 > 0.0) & np.isfinite(c1)
        px_diff = np.where(valid_px, c1 - c0, 0.0)
        end_notional = np.where(valid_px, qty * c1, np.where(valid_c0, qty * c0, 0.0))
        fb_next = np.nan_to_num(funding_bar[:, t + 1], nan=0.0)
        price_pnl_usd = float(np.dot(qty, px_diff))
        fund_pnl_usd = float(-np.dot(end_notional, fb_next))  # Longs pay positive funding; Shorts RECEIVE positive funding!

        # Charge terminal flattening fee on the final bar using actual end-of-slice held notionals
        if t == L - 2:
            close_usd = float(np.sum(np.abs(end_notional)))
            fee_usd += fee_one_way * close_usd
            tot_turnover += close_usd / prev_eq

        bar_pnl_usd = price_pnl_usd + fund_pnl_usd - fee_usd
        bar_r = bar_pnl_usd / prev_eq
        hourly_rets[t] = bar_r
        # Accumulate exact USD cashflows relative to starting capital (1.0) so price + funding - fee reconciles with ret_pct
        tot_price_ret += price_pnl_usd
        tot_fund_ret += fund_pnl_usd
        tot_fee_ret += fee_usd

        equity = max(1e-6, equity + bar_pnl_usd)
        tot_gross += float(np.sum(np.abs(end_notional))) / max(equity, 1e-6)
        peak = max(peak, equity)
        max_dd = max(max_dd, 100.0 * (peak - equity) / max(peak, 1e-6))

    days = max((L - 1) / 24.0, 1e-6)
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
        "avg_gross_leverage": round(tot_gross / float(L - 1), 3),
        "n_rebalances": n_rebal,
    }


class TemporalXSTCNNet(nn.Module):
    """Pure 1D Dilated Temporal ConvNet over raw `(26 x 48h)` cross-sectionally standardized per-coin history."""

    def __init__(self, in_ch: int = N_RAW_FEATS, d: int = 48, dropout: float = 0.25):
        super().__init__()
        self.stem = nn.Sequential(nn.Conv1d(in_ch, d, kernel_size=3, padding=1), nn.BatchNorm1d(d), nn.SiLU())
        self.blocks = nn.ModuleList([
            nn.Sequential(
                nn.Conv1d(d, d, kernel_size=3, padding=dil, dilation=dil), nn.BatchNorm1d(d), nn.SiLU(), nn.Dropout(dropout),
                nn.Conv1d(d, d, kernel_size=3, padding=dil, dilation=dil), nn.BatchNorm1d(d),
            )
            for dil in (1, 2, 4, 8)
        ])
        self.attn = nn.Linear(d, 1)
        self.head = nn.Sequential(
            nn.Linear(d * 2, 64), nn.LayerNorm(64), nn.SiLU(), nn.Dropout(dropout),
            nn.Linear(64, 3),
        )

    def forward(self, x):
        # x: (B, 26, 48)
        h = self.stem(x)
        for blk in self.blocks:
            h = F.silu(h + blk(h))
        ht = h.transpose(1, 2)
        w = torch.softmax(self.attn(ht), dim=1)
        pooled = torch.cat([(ht * w).sum(dim=1), h[:, :, -1]], dim=-1)
        return self.head(pooled)


class CrossAssetTransformerNet(nn.Module):
    """Cross-Asset + Temporal Transformer attending simultaneously across ALL 36 coins at timestamp `t`."""

    def __init__(self, in_ch: int = N_RAW_FEATS, tab_dim: int = 52, d_model: int = 64, nhead: int = 4, dropout: float = 0.25):
        super().__init__()
        # Per-symbol causal temporal encoder over 48h sequence
        self.temp_conv = nn.Sequential(
            nn.Conv1d(in_ch, d_model, kernel_size=4, stride=2, padding=1), nn.SiLU(),  # 48 -> 24
            nn.Conv1d(d_model, d_model, kernel_size=4, stride=2, padding=1), nn.SiLU(),  # 24 -> 12
            nn.Conv1d(d_model, d_model, kernel_size=3, stride=2, padding=1), nn.SiLU(),  # 12 -> 6
        )
        self.tab_proj = nn.Sequential(nn.Linear(tab_dim, d_model), nn.LayerNorm(d_model), nn.SiLU())
        self.fuse = nn.Sequential(nn.Linear(d_model * 2, d_model), nn.LayerNorm(d_model), nn.SiLU(), nn.Dropout(dropout))
        # Multi-head Self-Attention ACROSS ALL 36 COINS simultaneously!
        enc_layer = nn.TransformerEncoderLayer(
            d_model=d_model, nhead=nhead, dim_feedforward=d_model * 2,
            dropout=dropout, activation="gelu", batch_first=True, norm_first=True,
        )
        self.xs_encoder = nn.TransformerEncoder(enc_layer, num_layers=2)
        self.head = nn.Sequential(
            nn.Linear(d_model, 48), nn.LayerNorm(48), nn.SiLU(), nn.Dropout(dropout),
            nn.Linear(48, 3),
        )

    def forward(self, x_seq, x_tab):
        # x_seq: (B_t, S, 26, 48), x_tab: (B_t, S, 52)
        B, S, C, L = x_seq.shape
        ht = self.temp_conv(x_seq.reshape(B * S, C, L))
        ht = ht.mean(dim=-1).reshape(B, S, -1)
        hf = self.fuse(torch.cat([ht, self.tab_proj(x_tab)], dim=-1))
        hxs = self.xs_encoder(hf)
        out = self.head(hxs)
        # Enforce zero cross-sectional mean natively in architecture
        return out - out.mean(dim=1, keepdim=True)


def _gather_coin_seq_panel(cs_z_26: np.ndarray, ts: np.ndarray) -> np.ndarray:
    """Gather (B_t, 36, 26, 48) strictly causal sequences ending at timestamps `ts`."""
    offsets = np.arange(-SEQ_LEN + 1, 1, dtype=np.int32)[None, :]  # (1, 48)
    idx_t = ts[:, None] + offsets  # (B_t, 48)
    # cs_z_26[:, idx_t, :] -> (36, B_t, 48, 26) -> transpose to (B_t, 36, 26, 48)
    return np.transpose(cs_z_26[:, idx_t, :], (1, 0, 3, 2)).astype(np.float32, copy=False)


def _xs_ic_huber_loss(pr: torch.Tensor, yb: torch.Tensor) -> torch.Tensor:
    """Differentiable cross-sectional IC + Huber hybrid loss across all 36 coins at each timestamp."""
    # pr, yb: (B_t, S, 3), scaled by 100 bps
    huber = (
        0.25 * F.huber_loss(pr[:, :, 0], yb[:, :, 0], delta=1.5)
        + 0.35 * F.huber_loss(pr[:, :, 1], yb[:, :, 1], delta=2.0)
        + 0.40 * F.huber_loss(pr[:, :, 2], yb[:, :, 2], delta=2.5)
    )
    weights = (0.25, 0.35, 0.40)
    ic_loss = torch.zeros((), device=pr.device, dtype=pr.dtype)
    for hi_i, w_h in enumerate(weights):
        p = pr[:, :, hi_i]
        y = yb[:, :, hi_i]
        pc = p - p.mean(dim=1, keepdim=True)
        yc = y - y.mean(dim=1, keepdim=True)
        corr = (pc * yc).sum(dim=1) / (torch.sqrt((pc * pc).sum(dim=1) * (yc * yc).sum(dim=1) + 1e-6))
        ic_loss = ic_loss + w_h * (1.0 - corr.mean())
    return 0.5 * huber + 0.5 * ic_loss


def train_tcn_fold_seed(cs_z_26: np.ndarray, y_cs: np.ndarray, tr_lo: int, tr_hi: int, va_lo: int, va_hi: int, seed: int, device, epochs: int = 18):
    torch.manual_seed(seed)
    np.random.seed(seed)
    model = TemporalXSTCNNet().to(device)
    opt = torch.optim.AdamW(model.parameters(), lr=1.2e-3, weight_decay=3e-2)
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=epochs)
    tr_ts = np.arange(max(tr_lo, SEQ_LEN), tr_hi, dtype=np.int32)
    va_ts = np.arange(va_lo, va_hi, dtype=np.int32)
    rng = np.random.default_rng(seed)
    best_vl, best_st = 1e9, None
    bs = 32
    for _ in range(epochs):
        model.train()
        perm = rng.permutation(len(tr_ts))
        for i in range(0, len(tr_ts), bs):
            t_b = tr_ts[perm[i:i + bs]]
            xs = torch.from_numpy(_gather_coin_seq_panel(cs_z_26, t_b)).to(device)  # (B, S, 26, 48)
            yb = torch.from_numpy(np.transpose(y_cs[:, t_b, :], (1, 0, 2)) / 100.0).to(device)
            B, S, C, L = xs.shape
            opt.zero_grad(set_to_none=True)
            pr = model(xs.reshape(B * S, C, L)).reshape(B, S, 3)
            pr = pr - pr.mean(dim=1, keepdim=True)
            loss = _xs_ic_huber_loss(pr, yb)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            opt.step()
        sched.step()
        model.eval()
        vls = []
        with torch.no_grad():
            for i in range(0, len(va_ts), 64):
                t_b = va_ts[i:i + 64]
                xs = torch.from_numpy(_gather_coin_seq_panel(cs_z_26, t_b)).to(device)
                yb = torch.from_numpy(np.transpose(y_cs[:, t_b, :], (1, 0, 2)) / 100.0).to(device)
                B, S, C, L = xs.shape
                pr = model(xs.reshape(B * S, C, L)).reshape(B, S, 3)
                pr = pr - pr.mean(dim=1, keepdim=True)
                vls.append(float(_xs_ic_huber_loss(pr, yb).item()))
        vl = float(np.mean(vls))
        if vl < best_vl:
            best_vl = vl
            best_st = {k: v.cpu().clone() for k, v in model.state_dict().items()}
    model.load_state_dict({k: v.to(device) for k, v in best_st.items()})
    model.eval()
    return model, best_vl


def predict_tcn_slice(model, cs_z_26: np.ndarray, lo: int, hi: int, device) -> np.ndarray:
    ts = np.arange(lo, hi, dtype=np.int32)
    ns = cs_z_26.shape[0]
    out = np.zeros((ns, hi - lo, 3), dtype=np.float32)
    model.eval()
    with torch.no_grad():
        for i in range(0, len(ts), 64):
            t_b = ts[i:i + 64]
            xs = torch.from_numpy(_gather_coin_seq_panel(cs_z_26, t_b)).to(device)
            B, S, C, L = xs.shape
            pr = model(xs.reshape(B * S, C, L)).reshape(B, S, 3)
            pr = (pr - pr.mean(dim=1, keepdim=True)) * 100.0
            out[:, i:i + len(t_b), :] = np.transpose(pr.cpu().numpy(), (1, 0, 2))
    return out


def train_xstfm_fold_seed(cs_z_26: np.ndarray, tab_52: np.ndarray, y_cs: np.ndarray, tr_lo: int, tr_hi: int, va_lo: int, va_hi: int, seed: int, device, epochs: int = 18):
    torch.manual_seed(seed)
    np.random.seed(seed)
    model = CrossAssetTransformerNet().to(device)
    opt = torch.optim.AdamW(model.parameters(), lr=1.0e-3, weight_decay=3e-2)
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=epochs)
    tr_ts = np.arange(max(tr_lo, SEQ_LEN), tr_hi, dtype=np.int32)
    va_ts = np.arange(va_lo, va_hi, dtype=np.int32)
    rng = np.random.default_rng(seed)
    best_vl, best_st = 1e9, None
    bs = 32
    for _ in range(epochs):
        model.train()
        perm = rng.permutation(len(tr_ts))
        for i in range(0, len(tr_ts), bs):
            t_b = tr_ts[perm[i:i + bs]]
            xs = torch.from_numpy(_gather_coin_seq_panel(cs_z_26, t_b)).to(device)
            xt = torch.from_numpy(np.transpose(tab_52[:, t_b, :], (1, 0, 2))).to(device)
            yb = torch.from_numpy(np.transpose(y_cs[:, t_b, :], (1, 0, 2)) / 100.0).to(device)
            opt.zero_grad(set_to_none=True)
            pr = model(xs, xt)
            loss = _xs_ic_huber_loss(pr, yb)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            opt.step()
        sched.step()
        model.eval()
        vls = []
        with torch.no_grad():
            for i in range(0, len(va_ts), 64):
                t_b = va_ts[i:i + 64]
                xs = torch.from_numpy(_gather_coin_seq_panel(cs_z_26, t_b)).to(device)
                xt = torch.from_numpy(np.transpose(tab_52[:, t_b, :], (1, 0, 2))).to(device)
                yb = torch.from_numpy(np.transpose(y_cs[:, t_b, :], (1, 0, 2)) / 100.0).to(device)
                vls.append(float(_xs_ic_huber_loss(model(xs, xt), yb).item()))
        vl = float(np.mean(vls))
        if vl < best_vl:
            best_vl = vl
            best_st = {k: v.cpu().clone() for k, v in model.state_dict().items()}
    model.load_state_dict({k: v.to(device) for k, v in best_st.items()})
    model.eval()
    return model, best_vl


def predict_xstfm_slice(model, cs_z_26: np.ndarray, tab_52: np.ndarray, lo: int, hi: int, device) -> np.ndarray:
    ts = np.arange(lo, hi, dtype=np.int32)
    ns = cs_z_26.shape[0]
    out = np.zeros((ns, hi - lo, 3), dtype=np.float32)
    model.eval()
    with torch.no_grad():
        for i in range(0, len(ts), 64):
            t_b = ts[i:i + 64]
            xs = torch.from_numpy(_gather_coin_seq_panel(cs_z_26, t_b)).to(device)
            xt = torch.from_numpy(np.transpose(tab_52[:, t_b, :], (1, 0, 2))).to(device)
            pr = model(xs, xt) * 100.0
            out[:, i:i + len(t_b), :] = np.transpose(pr.cpu().numpy(), (1, 0, 2))
    return out


def select_portfolio_params_on_val(pred_va: np.ndarray, rv_va: np.ndarray, close_va: np.ndarray, fb_va: np.ndarray) -> dict:
    """Select horizon blend, rebalance period, and turnover smoothing strictly on purged Val (never touching OOS)."""
    blends = {
        "h12_24": (0.0, 0.4, 0.6),
        "h24_only": (0.0, 0.0, 1.0),
        "h4_12_24": (0.2, 0.35, 0.45),
    }
    best_cfg = {"blend": "h12_24", "weights": (0.0, 0.4, 0.6), "rebal_hours": 8, "smooth": 0.35}
    best_obj = -1e9
    for b_nm, b_w in blends.items():
        al = b_w[0] * pred_va[:, :, 0] + b_w[1] * pred_va[:, :, 1] + b_w[2] * pred_va[:, :, 2]
        for rh in (4, 8, 12):
            for sm in (0.25, 0.40, 0.60):
                sim = simulate_xs_portfolio(al, rv_va, close_va, fb_va, rebal_hours=rh, smooth=sm, fee_rt_bps=4.0)
                obj = sim["sharpe"] - 0.15 * sim["max_dd_pct"]
                if obj > best_obj:
                    best_obj = obj
                    best_cfg = {"blend": b_nm, "weights": b_w, "rebal_hours": rh, "smooth": sm, "val_sharpe_4bp": sim["sharpe"], "val_ret_4bp": sim["ret_pct"]}
    return best_cfg


def export_r28_policy_artifacts(
    bdir: Path,
    *,
    study_id: str,
    verified_ds: str,
    seeds: list,
    candidate_evaluations: dict,
    raw_model_state_by_arm: dict,
    min_val_net_sharpe_6bp: float = 0.25,
    min_val_net_ret_6bp_pct: float = 0.0,
    max_val_dd_pct: float = 15.0,
    feats: dict | None = None,
    code_commit_sha: str | None = None,
) -> dict:
    """Serialize ONLY the validation-selected winning arm's weights + `policy_bundle_v1.json` + manifest.

    If no candidate passes the purged validation net-of-cost gates, emits `promotion_status="NO_PROMOTION"`
    with zero deployable model weight files so unverified or losing Transformer weights are never exported.
    Always resets `bdir` cleanly first so reruns never leak stale weights from prior runs.
    """
    if bdir.exists():
        shutil.rmtree(bdir)
    bdir.mkdir(parents=True, exist_ok=True)
    seed_arr = np.array(seeds, dtype=np.int32)

    alloc_policy_sha: list = [None]

    def _materialize_arm_files(arm_name: str, emit_frozen_policy: bool = True) -> dict:
        from lib.weak_signal_optimizer import (
            R28_CANONICAL_FEATURE_NAMES_52,
            build_frozen_xs_allocator_policy_v1,
        )

        state = raw_model_state_by_arm.get(arm_name)
        if not state:
            return {}
        ev = candidate_evaluations.get(arm_name) or {}
        cal = ev.get("calibrator") or {
            "effective_slope_step_bps": 1.0,
            "residual_mad_bps": 15.0,
            "max_abs_mu_bps": 200.0,
            "funding_already_deducted_in_target": True,
        }
        opt_pol = ev.get("optimizer_policy") or {
            "horizon_weights": [0.0, 0.4, 0.6],
            "rebal_hours": 8,
            "max_weight": 0.12,
            "max_gross_leverage": 1.0,
        }
        bw = opt_pol.get("horizon_weights") or [0.0, 0.4, 0.6]
        written = {}
        if arm_name in ("arm0_zerofit_xs_ridge", "arm0b_purged_cv_xs_ridge"):
            fname = f"r28_{arm_name}_weights.npz"
            fpath = bdir / fname
            w_arr = np.asarray(state["weights"], dtype=np.float32)
            np.savez_compressed(
                fpath,
                weights=w_arr,
                lambdas=np.asarray(state["lambdas"], dtype=np.float64),
            )
            written[fname] = {"sha256": sha256_file(fpath), "bytes": fpath.stat().st_size}
            if emit_frozen_policy and w_arr.shape == (len(R28_CANONICAL_FEATURE_NAMES_52), len(HORIZONS)):
                frozen_doc = build_frozen_xs_allocator_policy_v1(
                    policy_id=f"{study_id}-{arm_name}",
                    feature_names=R28_CANONICAL_FEATURE_NAMES_52,
                    horizons_hours=HORIZONS,
                    horizon_blend_weights=bw,
                    calibrator=cal,
                    optimizer_policy=opt_pol,
                    linear_weights=w_arr,
                    one_way_cost_bps=3.0,
                )
                fp = bdir / "frozen_xs_allocator_policy_v1.json"
                fp.write_text(json.dumps(frozen_doc, indent=2, sort_keys=True) + "\n")
                alloc_policy_sha[0] = frozen_doc["policy_sha256"]
                written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name == "arm1_lgbm_xs_3seed":
            fname = "r28_arm1_lgbm_xs_3seed.json"
            fpath = bdir / fname
            models_dict = state["models"]
            fpath.write_text(json.dumps({"seeds": list(seeds), "models": models_dict}, sort_keys=True) + "\n")
            written[fname] = {"sha256": sha256_file(fpath), "bytes": fpath.stat().st_size}
            if emit_frozen_policy and isinstance(models_dict, dict):
                by_h = [
                    [models_dict[f"s{sd}_h{h_val}"] for sd in seeds if f"s{sd}_h{h_val}" in models_dict]
                    for h_val in HORIZONS
                ]
                if all(len(hm) > 0 for hm in by_h):
                    frozen_doc = build_frozen_xs_allocator_policy_v1(
                        policy_id=f"{study_id}-{arm_name}",
                        feature_names=R28_CANONICAL_FEATURE_NAMES_52,
                        horizons_hours=HORIZONS,
                        horizon_blend_weights=bw,
                        calibrator=cal,
                        optimizer_policy=opt_pol,
                        lgbm_models_by_horizon=by_h,
                        lgbm_blend_weight=1.0,
                        one_way_cost_bps=3.0,
                    )
                    fp = bdir / "frozen_xs_allocator_policy_v1.json"
                    fp.write_text(json.dumps(frozen_doc, indent=2, sort_keys=True) + "\n")
                    alloc_policy_sha[0] = frozen_doc["policy_sha256"]
                    written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name == "arm2_temporal_tcn_3seed":
            fname = "r28_arm2_temporal_tcn_3seed.npz"
            fpath = bdir / fname
            flat = {f"{k}_{pk.replace('.', '_')}": v for k, sd_d in state["state_dicts"].items() for pk, v in sd_d.items()}
            np.savez_compressed(fpath, seeds=seed_arr, **flat)
            written[fname] = {"sha256": sha256_file(fpath), "bytes": fpath.stat().st_size}
        elif arm_name == "arm3_xs_asset_transformer_3seed":
            fname = "r28_xs_asset_transformer_3seed.npz"
            fpath = bdir / fname
            flat = {f"{k}_{pk.replace('.', '_')}": v for k, sd_d in state["state_dicts"].items() for pk, v in sd_d.items()}
            np.savez_compressed(fpath, seeds=seed_arr, **flat)
            written[fname] = {"sha256": sha256_file(fpath), "bytes": fpath.stat().st_size}
        elif arm_name == "arm4_hetero_xs_dl_lgbm_ensemble":
            for sub_arm in ("arm1_lgbm_xs_3seed", "arm2_temporal_tcn_3seed", "arm3_xs_asset_transformer_3seed"):
                sub_files = _materialize_arm_files(sub_arm, emit_frozen_policy=False)
                if not sub_files:
                    return {}
                written.update(sub_files)
        return written

    # Rank candidates strictly by purged validation net-of-cost metrics before writing weight files
    probe_availability = {
        arm_nm: ({"placeholder": {"present": True}} if raw_model_state_by_arm.get(arm_nm) else {})
        for arm_nm in candidate_evaluations
    }
    feature_spec = {
        "feature_version": "r28_xs_causal_52_v1",
        "raw_channels": N_RAW_FEATS,
        "tabular_dim": 52,
        "sequence_hours": SEQ_LEN,
        "horizons_hours": list(HORIZONS),
        "cs_robust_z_clip": 4.0,
        "ts_z_lookback_hours": 168,
    }
    pre_decision = build_policy_bundle_v1(
        study_id=study_id,
        dataset_snapshot_digest=verified_ds,
        sealed_holdout_from=SEALED_HOLDOUT_FROM,
        data_window=[DATA_T0_UTC, DATA_T1_UTC],
        symbols=SYMBOLS_36,
        candidate_evaluations=candidate_evaluations,
        artifact_files_by_arm=probe_availability,
        feature_spec=feature_spec,
        min_val_net_sharpe_6bp=min_val_net_sharpe_6bp,
        min_val_net_ret_6bp_pct=min_val_net_ret_6bp_pct,
        max_val_dd_pct=max_val_dd_pct,
    )

    materialized_by_arm = {}
    if pre_decision["promotable"] and pre_decision["winning_arm"]:
        win_arm = pre_decision["winning_arm"]
        materialized_by_arm[win_arm] = _materialize_arm_files(win_arm)

    policy_bundle = build_policy_bundle_v1(
        study_id=study_id,
        dataset_snapshot_digest=verified_ds,
        sealed_holdout_from=SEALED_HOLDOUT_FROM,
        data_window=[DATA_T0_UTC, DATA_T1_UTC],
        symbols=SYMBOLS_36,
        candidate_evaluations=candidate_evaluations,
        artifact_files_by_arm=materialized_by_arm,
        feature_spec=feature_spec,
        min_val_net_sharpe_6bp=min_val_net_sharpe_6bp,
        min_val_net_ret_6bp_pct=min_val_net_ret_6bp_pct,
        max_val_dd_pct=max_val_dd_pct,
        winning_allocator_policy_sha256=alloc_policy_sha[0],
    )
    pb_path = bdir / "policy_bundle_v1.json"
    pb_path.write_text(json.dumps(policy_bundle, indent=2, sort_keys=True) + "\n")

    factor_lineage_manifest = None
    factor_lineage_path = None
    if feats is not None and ("tab_52" in feats or "cs_z_26" in feats):
        v3_rsi_dir = HERE / "v3-rsi"
        if str(v3_rsi_dir) not in sys.path:
            sys.path.insert(0, str(v3_rsi_dir))
        from r28_factor_lineage import emit_r28_factor_lineage_manifest_from_materialized

        # Distinguish ALL executed arms (in-memory trained/evaluated) vs ONLY the winning arm whose files exported to disk
        executed_arm_names_all = sorted((candidate_evaluations or {}).keys())
        executed_arm_files = {}
        for arm_nm, files_map in materialized_by_arm.items():
            arm_entries = []
            for fname, fmeta in sorted((files_map or {}).items()):
                fpath = bdir / fname
                if isinstance(fmeta, dict) and fpath.is_file():
                    role = (
                        "policy_artifact"
                        if "policy" in fname.lower()
                        else ("predictions" if "pred" in fname.lower() else "model_weights")
                    )
                    arm_entries.append((fpath, role))
            if arm_entries:
                executed_arm_files[arm_nm] = arm_entries

        # Never self-attest via env/arg commit SHA; pass strictly as declared_code_commit_sha verified against live git+disk
        env_commit = (os.environ.get("MONDAY_CODE_COMMIT_SHA") or "").strip() or None
        factor_lineage_path, factor_lineage_manifest = emit_r28_factor_lineage_manifest_from_materialized(
            bdir,
            study_id=study_id,
            dataset_snapshot_digest=verified_ds,
            feats=feats,
            executed_arm_files=executed_arm_files,
            executed_arm_names=executed_arm_names_all,
            winning_arm=policy_bundle.get("winning_arm"),
            winner_only_export=bool(policy_bundle.get("promotable") and policy_bundle.get("winning_arm")),
            declared_code_commit_sha=code_commit_sha or env_commit,
            expected_tracked_rel_path="research-pipeline/pipeline_worker_r28_xs_dl_foundry.py",
        )

    all_files = {
        pb_path.name: {"sha256": sha256_file(pb_path), "bytes": pb_path.stat().st_size},
        **({factor_lineage_path.name: {"sha256": sha256_file(factor_lineage_path), "bytes": factor_lineage_path.stat().st_size}} if factor_lineage_path else {}),
        **policy_bundle["winning_artifact_files"],
    }
    manifest = {
        "schema_version": "monday.shadow_bundle_r28_xs_dl_manifest.v2",
        "study_id": study_id,
        "model_id": f"r28_{policy_bundle['winning_arm']}" if policy_bundle["promotable"] else "NO_PROMOTION",
        "promotion_status": policy_bundle["promotion_status"],
        "promotable": policy_bundle["promotable"],
        "winning_arm": policy_bundle["winning_arm"],
        "model_family": policy_bundle["model_family"],
        "policy_bundle_sha256": policy_bundle["policy_bundle_sha256"],
        "dataset_snapshot_digest": verified_ds,
        "sealed_holdout_from": SEALED_HOLDOUT_FROM,
        "data_window": [DATA_T0_UTC, DATA_T1_UTC],
        "symbols": SYMBOLS_36,
        "seeds": seeds,
        "verified": True,
        "files": all_files,
    }
    man_path = bdir / "shadow_manifest_r28.json"
    man_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return {
        "policy_bundle": policy_bundle,
        "manifest": manifest,
        "manifest_path": man_path,
        "policy_bundle_path": pb_path,
        "factor_lineage_manifest": factor_lineage_manifest,
        "factor_lineage_path": factor_lineage_path,
    }


def main():
    t0 = time.time()
    job = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    inp = job.get("input") or {}
    verified_ds = verify_requested_xs_digest(inp.get("datasetSnapshotDigest", ""))
    verify_window_before_sealed_holdout(DATA_T1_UTC, SEALED_HOLDOUT_FROM)
    verify_purged_folds(WF_FOLDS, max(HORIZONS))

    hp = inp.get("hyperparameters") or {}
    seeds = [int(x) for x in hp.get("seeds", [42, 137, 2026])]
    dl_epochs = int(hp.get("dl_epochs", 18))
    study_id = str(inp.get("targetVersion") or "foundry-r28-xs-dl-4h-v1")

    assert torch.cuda.is_available(), "CUDA Tesla T4 GPU required on Colab!"
    device = torch.device("cuda")
    gpu_name = torch.cuda.get_device_name(0)
    print(f"[R28] GPU={gpu_name} seeds={seeds} epochs={dl_epochs} folds={len(WF_FOLDS)}", flush=True)

    tok = Path(os.environ["GCS_TOKEN_FILE"]).read_text(encoding="utf-8").strip()
    data_dir = Path("/content/rsi_pipeline/data_xs_183d")
    data_dir.mkdir(parents=True, exist_ok=True)
    panel = load_pinned_183d_panel(data_dir, tok)
    feats = build_causal_xs_features_and_targets(panel)

    ns = len(SYMBOLS_36)
    arm_names = (
        "arm0_zerofit_xs_ridge",
        "arm0b_purged_cv_xs_ridge",
        "arm1_lgbm_xs_3seed",
        "arm2_temporal_tcn_3seed",
        "arm3_xs_asset_transformer_3seed",
        "arm4_hetero_xs_dl_lgbm_ensemble",
    )
    arm_families = {
        "arm0_zerofit_xs_ridge": "ridge_fixed_l2",
        "arm0b_purged_cv_xs_ridge": "ridge_purged_inner_cv",
        "arm1_lgbm_xs_3seed": "lightgbm_3seed",
        "arm2_temporal_tcn_3seed": "temporal_tcn_3seed",
        "arm3_xs_asset_transformer_3seed": "xs_asset_transformer_3seed",
        "arm4_hetero_xs_dl_lgbm_ensemble": "hetero_dl_lgbm_ensemble",
    }

    oos_start = WF_FOLDS[0]["oos_lo"]
    oos_end = WF_FOLDS[-1]["oos_hi"]
    oos_len = oos_end - oos_start
    stitched_preds = {nm: np.zeros((ns, oos_len, 3), dtype=np.float32) for nm in arm_names}
    stitched_alpha = {nm: np.zeros((ns, oos_len), dtype=np.float32) for nm in arm_names}
    fold_reports = {nm: [] for nm in arm_names}
    fold_cfgs = {nm: [] for nm in arm_names}
    last_fold_raw_models = {}
    last_fold_val_cost_aware = {}
    last_fold_policy_meta = {}

    for fi, fd in enumerate(WF_FOLDS):
        tf0 = time.time()
        tr_lo, tr_hi = fd["tr_lo"], fd["tr_hi"]
        va_lo, va_hi = fd["va_lo"], fd["va_hi"]
        oo_lo, oo_hi = fd["oos_lo"], fd["oos_hi"]
        is_last_fold = fi == len(WF_FOLDS) - 1
        print(f"[R28] Fold {fi + 1}/{len(WF_FOLDS)} ({fd['name']}): train=[{tr_lo},{tr_hi}) val=[{va_lo},{va_hi}) blind_oos=[{oo_lo},{oo_hi})", flush=True)

        X_tr = feats["tab_52"][:, tr_lo:tr_hi, :].reshape(-1, 52)
        Y_tr = feats["y_cs"][:, tr_lo:tr_hi, :].reshape(-1, 3)
        X_va = feats["tab_52"][:, va_lo:va_hi, :].reshape(-1, 52)
        X_oo = feats["tab_52"][:, oo_lo:oo_hi, :].reshape(-1, 52)

        # Arm 0: Unguided fixed-regularization Ridge control (lambda=500)
        XtX = (X_tr.T @ X_tr).astype(np.float64) + 500.0 * np.eye(52, dtype=np.float64)
        W_r = np.linalg.solve(XtX, (X_tr.T @ Y_tr).astype(np.float64)).astype(np.float32)
        pr_va_0 = (feats["tab_52"][:, va_lo:va_hi, :] @ W_r)
        pr_oo_0 = (feats["tab_52"][:, oo_lo:oo_hi, :] @ W_r)
        pr_va_0 -= pr_va_0.mean(axis=0, keepdims=True)
        pr_oo_0 -= pr_oo_0.mean(axis=0, keepdims=True)
        if is_last_fold:
            last_fold_raw_models["arm0_zerofit_xs_ridge"] = {"weights": W_r, "lambdas": [500.0, 500.0, 500.0]}

        # Arm 0b: Dynamic Purged Inner-CV Ridge (strictly within [tr_lo, tr_hi), 24h purge gap)
        cv_ridge = fit_purged_cv_xs_ridge(feats["tab_52"], feats["y_cs"], tr_lo, tr_hi, purge_hours=PURGE_HOURS)
        W_cv = cv_ridge["weights"]
        pr_va_0b = (feats["tab_52"][:, va_lo:va_hi, :] @ W_cv)
        pr_oo_0b = (feats["tab_52"][:, oo_lo:oo_hi, :] @ W_cv)
        pr_va_0b -= pr_va_0b.mean(axis=0, keepdims=True)
        pr_oo_0b -= pr_oo_0b.mean(axis=0, keepdims=True)
        if is_last_fold:
            last_fold_raw_models["arm0b_purged_cv_xs_ridge"] = {
                "weights": W_cv,
                "lambdas": cv_ridge["selected_lambdas"],
            }

        # Arm 1: 3-Seed LightGBM
        if lgb is None:
            raise RuntimeError("lightgbm is required to train arm1_lgbm_xs_3seed")
        pr_va_1 = np.zeros((ns, va_hi - va_lo, 3), dtype=np.float32)
        pr_oo_1 = np.zeros((ns, oo_hi - oo_lo, 3), dtype=np.float32)
        lgbm_strs = {}
        for sd in seeds:
            for hi_i in range(3):
                mdl = lgb.LGBMRegressor(
                    objective="huber", alpha=150.0,
                    n_estimators=220, learning_rate=0.035, max_depth=4, num_leaves=15,
                    min_child_samples=150, subsample=0.8, subsample_freq=1, colsample_bytree=0.7,
                    reg_alpha=5.0, reg_lambda=25.0, random_state=sd + hi_i * 11, verbose=-1, n_jobs=max(4, os.cpu_count() or 4),
                ).fit(X_tr, Y_tr[:, hi_i])
                pr_va_1[:, :, hi_i] += mdl.predict(X_va).reshape(ns, va_hi - va_lo) / len(seeds)
                pr_oo_1[:, :, hi_i] += mdl.predict(X_oo).reshape(ns, oo_hi - oo_lo) / len(seeds)
                if is_last_fold:
                    lgbm_strs[f"s{sd}_h{HORIZONS[hi_i]}"] = mdl.booster_.model_to_string()
        pr_va_1 -= pr_va_1.mean(axis=0, keepdims=True)
        pr_oo_1 -= pr_oo_1.mean(axis=0, keepdims=True)
        if is_last_fold:
            last_fold_raw_models["arm1_lgbm_xs_3seed"] = {"models": lgbm_strs}

        # Arm 2: 3-Seed GPU Temporal TCN
        pr_va_2 = np.zeros_like(pr_va_1)
        pr_oo_2 = np.zeros_like(pr_oo_1)
        tcn_states = {}
        for sd in seeds:
            mdl_tcn, _ = train_tcn_fold_seed(feats["cs_z_26"], feats["y_cs"], tr_lo, tr_hi, va_lo, va_hi, sd, device, epochs=dl_epochs)
            pr_va_2 += predict_tcn_slice(mdl_tcn, feats["cs_z_26"], va_lo, va_hi, device) / len(seeds)
            pr_oo_2 += predict_tcn_slice(mdl_tcn, feats["cs_z_26"], oo_lo, oo_hi, device) / len(seeds)
            if is_last_fold:
                tcn_states[f"tcn_s{sd}"] = {k: v.detach().cpu().numpy() for k, v in mdl_tcn.state_dict().items()}
        if is_last_fold:
            last_fold_raw_models["arm2_temporal_tcn_3seed"] = {"state_dicts": tcn_states}

        # Arm 3: 3-Seed GPU Cross-Asset Transformer
        pr_va_3 = np.zeros_like(pr_va_1)
        pr_oo_3 = np.zeros_like(pr_oo_1)
        xstfm_states = {}
        for sd in seeds:
            mdl_xs, _ = train_xstfm_fold_seed(feats["cs_z_26"], feats["tab_52"], feats["y_cs"], tr_lo, tr_hi, va_lo, va_hi, sd, device, epochs=dl_epochs)
            pr_va_3 += predict_xstfm_slice(mdl_xs, feats["cs_z_26"], feats["tab_52"], va_lo, va_hi, device) / len(seeds)
            pr_oo_3 += predict_xstfm_slice(mdl_xs, feats["cs_z_26"], feats["tab_52"], oo_lo, oo_hi, device) / len(seeds)
            if is_last_fold:
                xstfm_states[f"xstfm_s{sd}"] = {k: v.detach().cpu().numpy() for k, v in mdl_xs.state_dict().items()}
        if is_last_fold:
            last_fold_raw_models["arm3_xs_asset_transformer_3seed"] = {"state_dicts": xstfm_states}
            last_fold_raw_models["arm4_hetero_xs_dl_lgbm_ensemble"] = {"ensemble": True}

        # Arm 4: Heterogeneous 50% Pure DL (TCN + XS-Transformer) + 50% LightGBM
        pr_va_4 = 0.25 * pr_va_2 + 0.25 * pr_va_3 + 0.50 * pr_va_1
        pr_oo_4 = 0.25 * pr_oo_2 + 0.25 * pr_oo_3 + 0.50 * pr_oo_1

        fold_preds = {
            "arm0_zerofit_xs_ridge": (pr_va_0, pr_oo_0),
            "arm0b_purged_cv_xs_ridge": (pr_va_0b, pr_oo_0b),
            "arm1_lgbm_xs_3seed": (pr_va_1, pr_oo_1),
            "arm2_temporal_tcn_3seed": (pr_va_2, pr_oo_2),
            "arm3_xs_asset_transformer_3seed": (pr_va_3, pr_oo_3),
            "arm4_hetero_xs_dl_lgbm_ensemble": (pr_va_4, pr_oo_4),
        }

        off_lo, off_hi = oo_lo - oos_start, oo_hi - oos_start
        va_len = va_hi - va_lo
        cal_split = max(48, va_len // 2)
        cal_end = max(24, cal_split - PURGE_HOURS)
        for nm in arm_names:
            p_va, p_oo = fold_preds[nm]
            # Fit policy parameters (blend, rebalance interval, calibrator) strictly BEFORE the promotion gate window:
            # - arm0b selects everything on inner-train OOF, leaving full [va_lo, va_hi) untouched for promotion gating.
            # - other arms select blend/rebal/calibrator strictly on [0, cal_end) of val (with PURGE_HOURS gap before cal_split)
            #   and evaluate promotion gates strictly on the disjoint [cal_split, va_len) window!
            if nm == "arm0b_purged_cv_xs_ridge":
                cfg = select_portfolio_params_on_val(
                    p_va, feats["rv72_bps"][:, va_lo:va_hi], feats["close"][:, va_lo:va_hi], feats["funding_bar"][:, va_lo:va_hi],
                )
            else:
                cfg = select_portfolio_params_on_val(
                    p_va[:, :cal_end, :],
                    feats["rv72_bps"][:, va_lo : va_lo + cal_end],
                    feats["close"][:, va_lo : va_lo + cal_end],
                    feats["funding_bar"][:, va_lo : va_lo + cal_end],
                )
            bw = cfg["weights"]
            al_va = bw[0] * p_va[:, :, 0] + bw[1] * p_va[:, :, 1] + bw[2] * p_va[:, :, 2]
            al_oo = bw[0] * p_oo[:, :, 0] + bw[1] * p_oo[:, :, 1] + bw[2] * p_oo[:, :, 2]
            stitched_preds[nm][:, off_lo:off_hi, :] = p_oo
            stitched_alpha[nm][:, off_lo:off_hi] = al_oo
            fold_cfgs[nm].append({"fold": fd["name"], **{k: v for k, v in cfg.items() if k != "weights"}})

            if nm == "arm0b_purged_cv_xs_ridge":
                oof_lo, oof_hi = cv_ridge["oof_slice"]
                ca_pol = select_cost_aware_policy_on_inner_oof(
                    cv_ridge["oof_preds"],
                    cv_ridge["oof_targets"],
                    feats["rv72_bps"][:, oof_lo:oof_hi],
                    feats["close"][:, oof_lo:oof_hi],
                    feats["funding_bar"][:, oof_lo:oof_hi],
                    fee_rt_bps=6.0,
                )
                cal_fold = ca_pol["calibrator"]
                ca_rh = ca_pol["rebal_hours"]
                ca_ra = ca_pol["risk_aversion"]
                cbw = ca_pol["weights"]
                al_va_ca = cbw[0] * p_va[:, :, 0] + cbw[1] * p_va[:, :, 1] + cbw[2] * p_va[:, :, 2]
                al_oo_ca = cbw[0] * p_oo[:, :, 0] + cbw[1] * p_oo[:, :, 1] + cbw[2] * p_oo[:, :, 2]
                val_eval_slice = slice(0, va_len)
            else:
                va_tgt = (
                    bw[0] * feats["y_cs"][:, va_lo:va_hi, 0]
                    + bw[1] * feats["y_cs"][:, va_lo:va_hi, 1]
                    + bw[2] * feats["y_cs"][:, va_lo:va_hi, 2]
                )
                eff_horizon_hours = float(
                    bw[0] * HORIZONS[0] + bw[1] * HORIZONS[1] + bw[2] * HORIZONS[2]
                )
                cal_fold = fit_causal_return_calibrator(
                    al_va[:, :cal_end],
                    va_tgt[:, :cal_end],
                    horizon_hours=eff_horizon_hours,
                    rebal_hours=float(cfg["rebal_hours"]),
                )
                ca_rh = cfg["rebal_hours"]
                ca_ra = 0.0025
                cbw = bw
                al_va_ca = al_va
                al_oo_ca = al_oo
                val_eval_slice = slice(cal_split, va_len)

            val_ca_6 = simulate_cost_aware_xs_portfolio(
                al_va_ca[:, val_eval_slice],
                feats["rv72_bps"][:, va_lo:va_hi][:, val_eval_slice],
                feats["close"][:, va_lo:va_hi][:, val_eval_slice],
                feats["funding_bar"][:, va_lo:va_hi][:, val_eval_slice],
                calibrator=cal_fold,
                rebal_hours=ca_rh,
                fee_rt_bps=6.0,
                risk_aversion=ca_ra,
            )
            oo_ca_4 = simulate_cost_aware_xs_portfolio(
                al_oo_ca, feats["rv72_bps"][:, oo_lo:oo_hi], feats["close"][:, oo_lo:oo_hi], feats["funding_bar"][:, oo_lo:oo_hi],
                calibrator=cal_fold, rebal_hours=ca_rh, fee_rt_bps=4.0, risk_aversion=ca_ra,
            )
            oo_ca_6 = simulate_cost_aware_xs_portfolio(
                al_oo_ca, feats["rv72_bps"][:, oo_lo:oo_hi], feats["close"][:, oo_lo:oo_hi], feats["funding_bar"][:, oo_lo:oo_hi],
                calibrator=cal_fold, rebal_hours=ca_rh, fee_rt_bps=6.0, risk_aversion=ca_ra,
            )
            oo_ca_11 = simulate_cost_aware_xs_portfolio(
                al_oo_ca, feats["rv72_bps"][:, oo_lo:oo_hi], feats["close"][:, oo_lo:oo_hi], feats["funding_bar"][:, oo_lo:oo_hi],
                calibrator=cal_fold, rebal_hours=ca_rh, fee_rt_bps=11.0, risk_aversion=ca_ra,
            )

            if is_last_fold:
                last_fold_val_cost_aware[nm] = val_ca_6
                last_fold_policy_meta[nm] = {
                    "calibrator": cal_fold,
                    "optimizer_policy": {
                        "horizon_weights": list(cbw),
                        "rebal_hours": ca_rh,
                        "risk_aversion": ca_ra,
                        "uncertainty_aversion": 0.25,
                        "turnover_amortization": 0.50,
                        "max_weight": 0.12,
                        "max_gross_leverage": 1.0,
                        "no_trade_deadband": 0.002,
                    },
                }

            # Evaluate blind fold month across all fee tiers (legacy rule + cost-aware optimizer side by side)
            oo_sim_0 = simulate_xs_portfolio(al_oo, feats["rv72_bps"][:, oo_lo:oo_hi], feats["close"][:, oo_lo:oo_hi], feats["funding_bar"][:, oo_lo:oo_hi], cfg["rebal_hours"], cfg["smooth"], fee_rt_bps=0.0)
            oo_sim_4 = simulate_xs_portfolio(al_oo, feats["rv72_bps"][:, oo_lo:oo_hi], feats["close"][:, oo_lo:oo_hi], feats["funding_bar"][:, oo_lo:oo_hi], cfg["rebal_hours"], cfg["smooth"], fee_rt_bps=4.0)
            oo_sim_6 = simulate_xs_portfolio(al_oo, feats["rv72_bps"][:, oo_lo:oo_hi], feats["close"][:, oo_lo:oo_hi], feats["funding_bar"][:, oo_lo:oo_hi], cfg["rebal_hours"], cfg["smooth"], fee_rt_bps=6.0)
            oo_sim_11 = simulate_xs_portfolio(al_oo, feats["rv72_bps"][:, oo_lo:oo_hi], feats["close"][:, oo_lo:oo_hi], feats["funding_bar"][:, oo_lo:oo_hi], cfg["rebal_hours"], cfg["smooth"], fee_rt_bps=11.0)
            fold_reports[nm].append({
                "fold": fd["name"],
                "val_cfg": {k: v for k, v in cfg.items() if k != "weights"},
                "val_cost_aware_6bp": val_ca_6,
                "oos_ic_24h": compute_xs_ic_metrics(p_oo[:, :, 2], feats["y_cs"][:, oo_lo:oo_hi, 2], step=4),
                "oos_0bp": oo_sim_0,
                "oos_vip0_maker_4bp": oo_sim_4,
                "oos_vip0_maker_slip_6bp": oo_sim_6,
                "oos_vip0_taker_11bp": oo_sim_11,
                "oos_cost_aware_maker_4bp": oo_ca_4,
                "oos_cost_aware_maker_slip_6bp": oo_ca_6,
                "oos_cost_aware_taker_11bp": oo_ca_11,
            })
        print(f"  completed fold {fd['name']} in {time.time() - tf0:.1f}s", flush=True)

    # Aggregate full 3-month blind OOS (Sep + Oct + Nov 2026 = 91 full days = 2,184 hours)
    arms_out = {}
    for nm in arm_names:
        p_all = stitched_preds[nm]
        ic_all = {
            f"{h_s}h": compute_xs_ic_metrics(p_all[:, :, i], feats["y_cs"][:, oos_start:oos_end, i], step=4)
            for i, h_s in enumerate(HORIZONS)
        }
        # Compounded 3-month blind OOS across folds (using each fold's own val-selected rebal/smooth cleanly without re-tuning!)
        # Report both per-fold compounded summary AND fixed-cadence stitched continuous portfolio (8h, smooth=0.35)
        comp_summary = {}
        for tier_key in (
            "oos_0bp",
            "oos_vip0_maker_4bp",
            "oos_vip0_maker_slip_6bp",
            "oos_vip0_taker_11bp",
            "oos_cost_aware_maker_4bp",
            "oos_cost_aware_maker_slip_6bp",
            "oos_cost_aware_taker_11bp",
        ):
            eq = 1.0
            pos_m = 0
            sum_price = 0.0
            sum_fund = 0.0
            sum_fee = 0.0
            max_fold_dd = 0.0
            sharpes = []
            for fr in fold_reports[nm]:
                m = fr[tier_key]
                eq *= 1.0 + m["ret_pct"] / 100.0
                if m["ret_pct"] > 0.0:
                    pos_m += 1
                sum_price += m["price_pnl_pct"]
                sum_fund += m["funding_pnl_pct"]
                sum_fee += m["fee_drag_pct"]
                max_fold_dd = max(max_fold_dd, m["max_dd_pct"])
                sharpes.append(m["sharpe"])
            tot_ret = 100.0 * (eq - 1.0)
            oos_days_exact = max(float(oos_end - oos_start) / 24.0, 1e-6)
            ann_ret = 100.0 * (eq ** (365.0 / oos_days_exact) - 1.0) if eq > 1e-6 else -100.0
            comp_summary[tier_key] = {
                "ret_91d_pct": round(tot_ret, 3),
                "ann_ret_pct": round(ann_ret, 2),
                "mean_fold_sharpe": round(float(np.mean(sharpes)), 3),
                "max_fold_dd_pct": round(max_fold_dd, 3),
                "pos_months": f"{pos_m}/{len(WF_FOLDS)}",
                "sum_price_pnl_pct": round(sum_price, 3),
                "sum_funding_pnl_pct": round(sum_fund, 3),
                "sum_fee_drag_pct": round(sum_fee, 3),
            }

        # Continuous 91-day stitched portfolio with val-selected blend (8h, smooth=0.35) AND zero-val-tuning fixed blend (0.4*12h+0.6*24h)
        al_fixed_91d = 0.4 * p_all[:, :, 1] + 0.6 * p_all[:, :, 2]
        stitched_91d = {
            "0bp": simulate_xs_portfolio(stitched_alpha[nm], feats["rv72_bps"][:, oos_start:oos_end], feats["close"][:, oos_start:oos_end], feats["funding_bar"][:, oos_start:oos_end], 8, 0.35, 0.0),
            "vip0_maker_4bp": simulate_xs_portfolio(stitched_alpha[nm], feats["rv72_bps"][:, oos_start:oos_end], feats["close"][:, oos_start:oos_end], feats["funding_bar"][:, oos_start:oos_end], 8, 0.35, 4.0),
            "vip0_maker_slip_6bp": simulate_xs_portfolio(stitched_alpha[nm], feats["rv72_bps"][:, oos_start:oos_end], feats["close"][:, oos_start:oos_end], feats["funding_bar"][:, oos_start:oos_end], 8, 0.35, 6.0),
            "vip0_taker_11bp": simulate_xs_portfolio(stitched_alpha[nm], feats["rv72_bps"][:, oos_start:oos_end], feats["close"][:, oos_start:oos_end], feats["funding_bar"][:, oos_start:oos_end], 8, 0.35, 11.0),
        }
        stitched_91d_zero_tuning = {
            "0bp": simulate_xs_portfolio(al_fixed_91d, feats["rv72_bps"][:, oos_start:oos_end], feats["close"][:, oos_start:oos_end], feats["funding_bar"][:, oos_start:oos_end], 8, 0.35, 0.0),
            "vip0_maker_4bp": simulate_xs_portfolio(al_fixed_91d, feats["rv72_bps"][:, oos_start:oos_end], feats["close"][:, oos_start:oos_end], feats["funding_bar"][:, oos_start:oos_end], 8, 0.35, 4.0),
            "vip0_maker_slip_6bp": simulate_xs_portfolio(al_fixed_91d, feats["rv72_bps"][:, oos_start:oos_end], feats["close"][:, oos_start:oos_end], feats["funding_bar"][:, oos_start:oos_end], 8, 0.35, 6.0),
            "vip0_taker_11bp": simulate_xs_portfolio(al_fixed_91d, feats["rv72_bps"][:, oos_start:oos_end], feats["close"][:, oos_start:oos_end], feats["funding_bar"][:, oos_start:oos_end], 8, 0.35, 11.0),
        }

        arms_out[nm] = {
            "blind_91d_xs_ic": ic_all,
            "blind_91d_val_selected_compounded": comp_summary,
            "blind_91d_stitched_8h_smooth035": stitched_91d,
            "blind_91d_zero_tuning_h12_24": stitched_91d_zero_tuning,
            "folds": fold_reports[nm],
        }
        m4 = stitched_91d["vip0_maker_4bp"]
        m11 = stitched_91d["vip0_taker_11bp"]
        print(
            f"  [{nm:32s}] 91d IC(4h/12h/24h)=({ic_all['4h']['mean_ic']:+.4f}/{ic_all['12h']['mean_ic']:+.4f}/{ic_all['24h']['mean_ic']:+.4f}) "
            f"RankIC24h={ic_all['24h']['mean_rank_ic']:+.4f} Top6-Bot6={ic_all['24h']['top6_bot6_bps']:+.1f}bp | "
            f"8h Maker4bp={m4['ret_pct']:+.2f}%(Sh={m4['sharpe']:+.2f},DD={m4['max_dd_pct']:.2f}%) "
            f"Taker11bp={m11['ret_pct']:+.2f}%(Sh={m11['sharpe']:+.2f})",
            flush=True,
        )

    # Export PolicyBundleV1 matching the ACTUAL purged-validation winning model (or NO_PROMOTION fail-closed)
    candidate_evaluations = {
        nm: {
            "model_family": arm_families[nm],
            "val_net_metrics_6bp": last_fold_val_cost_aware[nm],
            "blind_oos_net_metrics_6bp": arms_out[nm]["blind_91d_val_selected_compounded"]["oos_cost_aware_maker_slip_6bp"],
            "calibrator": last_fold_policy_meta[nm]["calibrator"],
            "optimizer_policy": last_fold_policy_meta[nm]["optimizer_policy"],
        }
        for nm in arm_names
    }
    bdir = Path("/content/shadow_bundle_r28")
    exported = export_r28_policy_artifacts(
        bdir,
        study_id=study_id,
        verified_ds=verified_ds,
        seeds=seeds,
        candidate_evaluations=candidate_evaluations,
        raw_model_state_by_arm=last_fold_raw_models,
        feats=feats,
    )
    man_path = exported["manifest_path"]
    policy_bundle = exported["policy_bundle"]
    tar_path = Path("/content/shadow_bundle_r28.tar.gz")
    with tarfile.open(tar_path, "w:gz") as tf:
        tf.add(bdir, arcname="shadow_bundle_r28")
    tar_sha = sha256_file(tar_path)

    out = {
        "workerMode": "monday_xs_dl_4h_v1",
        "datasetSnapshotDigest": verified_ds,
        "sealedHoldoutFrom": SEALED_HOLDOUT_FROM,
        "dataWindow": [DATA_T0_UTC, DATA_T1_UTC],
        "oosWindow": ["2026-09-01T00:00:00Z", "2026-12-01T00:00:00Z"],
        "oosDays": 91,
        "gpuDevice": gpu_name,
        "torchVersion": torch.__version__,
        "cudaVersion": torch.version.cuda,
        "promotionStatus": policy_bundle["promotion_status"],
        "promotable": policy_bundle["promotable"],
        "winningArm": policy_bundle["winning_arm"],
        "policyBundleSha256": policy_bundle["policy_bundle_sha256"],
        "manifestSha256": sha256_file(man_path),
        "bundleTarSha256": tar_sha,
        "bundleTarBytes": tar_path.stat().st_size,
        "arms": arms_out,
        "elapsedSec": round(time.time() - t0, 2),
    }
    Path("/content/aip_job_output.json").write_text(json.dumps(out, indent=2, sort_keys=True) + "\n")
    print(f"FOUNDRY_R28_XS_DL_OK {gpu_name} sha={tar_sha[:16]} elapsed={out['elapsedSec']}s", flush=True)


if __name__ == "__main__":
    main()
