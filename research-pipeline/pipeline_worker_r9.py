"""RSI-R9 Colab Worker: Orthogonal Dollar-Neutral Alpha Study (Funding/Basis Carry, Multi-Day CS Momentum, Regularized CS ML).

Obeys ALL R1-R8 LearningDirectives:
- Established_All 36 liquid Bybit USDT perps only (no WideSpread_NewAlts).
- Slow horizons (24h, 72h) dollar-neutral (50% Long / 50% Short = 1.0x gross) to avoid R5 directional beta blowup and VIP0 high-turnover cost wall.
- Exact realized 8h funding cashflows included (long pays positive funding, short receives positive funding).
- Explicit VIP0 Taker (6.5 bps/side incl half-spread), Mixed (4.25 bps/side), and Maker (2.0 bps/side) cost tiers.
- Fixed small regularized ML set (Ridge, shallow LightGBM, 50/50 Ensemble) — zero grid-search overfitting.
- Strict train (Jun-Aug) / val (Sep-Oct 15) / test (Oct 18-Nov 30) with 48h purge; >=2026-12-08 100% sealed untouched.
"""
import datetime
import hashlib
import json
import math
import os
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

import lightgbm as lgb
import numpy as np
from sklearn.linear_model import Ridge


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def load_pinned_npz(cfg: dict, data_dir: Path):
    ds = cfg["dataset"]
    npz_path = data_dir / Path(ds["object"]).name
    meta_path = data_dir / Path(ds["meta_object"]).name
    tok_file = os.environ.get("GCS_TOKEN_FILE", "")
    if not npz_path.exists():
        if Path(ds.get("local_cache_npz", "")).exists():
            npz_path = Path(ds["local_cache_npz"])
            meta_path = Path(ds["local_cache_meta"])
        else:
            tok = Path(tok_file).read_text().strip()
            for obj, dst in [(ds["object"], npz_path), (ds["meta_object"], meta_path)]:
                url = (
                    f"https://storage.googleapis.com/storage/v1/b/{ds['bucket']}/o/"
                    f"{urllib.parse.quote(obj, safe='')}?alt=media"
                )
                req = urllib.request.Request(url, headers={"Authorization": f"Bearer {tok}"})
                with urllib.request.urlopen(req, timeout=120) as resp:
                    dst.write_bytes(resp.read())
    got_sha = sha256_file(npz_path)
    assert got_sha == ds["sha256"], f"SHA mismatch: got {got_sha}, expected {ds['sha256']}"
    z = np.load(npz_path, allow_pickle=True)
    meta = json.loads(meta_path.read_text())
    return {k: z[k].astype(np.float64) for k in z.files}, meta, got_sha


def utc_to_idx(iso_s: str, t0_ms: int) -> int:
    dt = datetime.datetime.fromisoformat(iso_s.replace("Z", "+00:00"))
    ms = int(dt.timestamp() * 1000)
    return int(round((ms - t0_ms) / 3_600_000))


def cs_rank_norm(mat: np.ndarray) -> np.ndarray:
    """Cross-sectional rank normalized to [-1, +1] per bar (axis=0 is symbol)."""
    n_sym, T = mat.shape
    out = np.full((n_sym, T), np.nan, dtype=np.float64)
    for t in range(T):
        col = mat[:, t]
        valid = np.isfinite(col)
        m = int(valid.sum())
        if m < 6:
            continue
        vals = col[valid]
        order = np.argsort(vals, kind="mergesort")
        ranks = np.empty(m, dtype=np.float64)
        ranks[order] = np.linspace(-1.0, 1.0, m)
        out[valid, t] = ranks
    return out


def rolling_mean(x: np.ndarray, w: int) -> np.ndarray:
    n_sym, T = x.shape
    out = np.full((n_sym, T), np.nan, dtype=np.float64)
    cs = np.cumsum(np.where(np.isfinite(x), x, 0.0), axis=1)
    cnt = np.cumsum(np.isfinite(x).astype(np.float64), axis=1)
    out[:, w - 1] = np.where(cnt[:, w - 1] > 0, cs[:, w - 1] / np.maximum(cnt[:, w - 1], 1.0), np.nan)
    if T > w:
        s = cs[:, w:] - cs[:, :-w]
        c = cnt[:, w:] - cnt[:, :-w]
        out[:, w:] = np.where(c > 0, s / np.maximum(c, 1.0), np.nan)
    return out


def rolling_std(x: np.ndarray, w: int) -> np.ndarray:
    m1 = rolling_mean(x, w)
    m2 = rolling_mean(x * x, w)
    var = np.maximum(m2 - m1 * m1, 0.0)
    return np.sqrt(var)


def rolling_max(x: np.ndarray, w: int) -> np.ndarray:
    n_sym, T = x.shape
    out = np.full((n_sym, T), np.nan, dtype=np.float64)
    for t in range(w - 1, T):
        out[:, t] = np.nanmax(x[:, t - w + 1 : t + 1], axis=1)
    return out


def build_features(arrs: dict, symbols: list) -> tuple[dict, np.ndarray]:
    """Strictly causal (<= t) hourly feature panel of shape (n_sym, T)."""
    close = arrs["close"]
    high = arrs["high"]
    low = arrs["low"]
    turnover = np.log1p(np.maximum(arrs["turnover"], 0.0))
    oi = np.where(arrs["open_interest"] > 0, arrs["open_interest"], np.nan)
    f_last = arrs["funding_last"]
    f_bar = arrs["funding_bar"]
    prem = arrs["premium"]
    n_sym, T = close.shape

    ret1 = np.full_like(close, np.nan)
    ret1[:, 1:] = close[:, 1:] / np.maximum(close[:, :-1], 1e-12) - 1.0

    def lag_ret(h: int) -> np.ndarray:
        r = np.full_like(close, np.nan)
        r[:, h:] = close[:, h:] / np.maximum(close[:, :-h], 1e-12) - 1.0
        return r

    def lag_pct(x: np.ndarray, h: int) -> np.ndarray:
        r = np.full_like(x, np.nan)
        r[:, h:] = x[:, h:] / np.maximum(x[:, :-h], 1e-12) - 1.0
        return r

    ret_24 = lag_ret(24)
    ret_72 = lag_ret(72)
    ret_168 = lag_ret(168)
    ret_336 = lag_ret(336)
    ret_168_ex24 = np.full_like(close, np.nan)
    ret_168_ex24[:, 168:] = close[:, 144:-24] / np.maximum(close[:, :-168], 1e-12) - 1.0
    ret_336_ex24 = np.full_like(close, np.nan)
    ret_336_ex24[:, 336:] = close[:, 312:-24] / np.maximum(close[:, :-336], 1e-12) - 1.0

    rv_24 = rolling_std(ret1, 24) + 1e-6
    rv_72 = rolling_std(ret1, 72) + 1e-6
    rv_168 = rolling_std(ret1, 168) + 1e-6
    vol_ratio = rv_24 / rv_168

    # BTC residual return (72h, 168h)
    btc_idx = symbols.index("BTCUSDT") if "BTCUSDT" in symbols else 0
    btc_ret_72 = ret_72[btc_idx : btc_idx + 1, :]
    btc_ret_168 = ret_168[btc_idx : btc_idx + 1, :]
    rel_btc_72 = ret_72 - btc_ret_72
    rel_btc_168 = ret_168 - btc_ret_168

    # Funding & basis carry features (negative funding = longs GET PAID -> bullish carry score)
    fund_24 = rolling_mean(f_last, 24)
    fund_72 = rolling_mean(f_last, 72)
    fund_168 = rolling_mean(f_last, 168)
    fund_sum_72 = rolling_mean(f_bar, 72) * 72.0
    prem_24 = rolling_mean(prem, 24)
    prem_72 = rolling_mean(prem, 72)

    # OI & turnover crowding
    oi_chg_24 = lag_pct(oi, 24)
    oi_chg_72 = lag_pct(oi, 72)
    oi_chg_168 = lag_pct(oi, 168)
    turn_24 = rolling_mean(turnover, 24)
    turn_168 = rolling_mean(turnover, 168)
    turn_rel = turn_24 - turn_168

    # Drawdown from 7d high & range breakout
    hi_168 = rolling_max(high, 168)
    dd_168 = close / np.maximum(hi_168, 1e-12) - 1.0
    ma_72 = rolling_mean(close, 72)
    breakout_72 = (close - ma_72) / np.maximum(ma_72 * rv_72, 1e-12)

    raw_feats = {
        "ret_24": ret_24,
        "ret_72": ret_72,
        "ret_168_ex24_vol": ret_168_ex24 / rv_168,
        "ret_336_ex24_vol": ret_336_ex24 / rv_168,
        "rel_btc_72": rel_btc_72,
        "rel_btc_168": rel_btc_168,
        "neg_fund_24": -fund_24,
        "neg_fund_72": -fund_72,
        "neg_fund_168": -fund_168,
        "neg_fund_sum_72": -fund_sum_72,
        "neg_prem_24": -prem_24,
        "neg_prem_72": -prem_72,
        "oi_chg_24": oi_chg_24,
        "oi_chg_72": oi_chg_72,
        "oi_chg_168": oi_chg_168,
        "vol_ratio_24_168": vol_ratio,
        "turn_rel_24_168": turn_rel,
        "dd_168": dd_168,
        "breakout_72": breakout_72,
    }
    # Cross-sectionally rank-normalize every feature to [-1, +1]
    cs_feats = {k: cs_rank_norm(v) for k, v in raw_feats.items()}

    # Stage 0 Zero-Fit Physics composite scores (parameter-free!)
    zf_scores = {
        "ZF_C1_FundingCarry": 0.4 * cs_feats["neg_fund_24"] + 0.4 * cs_feats["neg_fund_72"] + 0.2 * cs_feats["neg_prem_72"],
        "ZF_C1b_PureFunding72h": cs_feats["neg_fund_72"],
        "ZF_C2_Mom7d_ex1d": cs_feats["ret_168_ex24_vol"],
        "ZF_C3_Mom14d_ex1d": cs_feats["ret_336_ex24_vol"],
        "ZF_C4_VolCompBreakout": (-cs_feats["vol_ratio_24_168"]) * 0.35 + cs_feats["breakout_72"] * 0.65,
        "ZF_C5_OI_CarryBlend": 0.45 * cs_feats["neg_fund_72"] + 0.30 * cs_feats["neg_prem_72"] - 0.25 * cs_feats["oi_chg_72"],
        "ZF_C6_CarryPlusMom14d": 0.50 * (0.5 * cs_feats["neg_fund_72"] + 0.5 * cs_feats["neg_prem_72"]) + 0.50 * cs_feats["ret_336_ex24_vol"],
    }
    return cs_feats, zf_scores, ret1[btc_idx]


def block_bootstrap_p(daily_rets: np.ndarray, n_boot: int = 2000, block_len: int = 3, seed: int = 42) -> float:
    x = np.asarray(daily_rets, dtype=np.float64)
    x = x[np.isfinite(x)]
    n = len(x)
    if n < 5:
        return 1.0
    rng = np.random.default_rng(seed)
    n_blocks = int(math.ceil(n / block_len))
    starts = rng.integers(0, max(1, n - block_len + 1), size=(n_boot, n_blocks))
    means = np.empty(n_boot, dtype=np.float64)
    for b in range(n_boot):
        idx = np.concatenate([np.arange(s, min(s + block_len, n)) for s in starts[b]])[:n]
        means[b] = x[idx].mean()
    return float(np.mean(means <= 0.0))


def newey_west_t(daily_rets: np.ndarray, lag: int = 3) -> float:
    x = np.asarray(daily_rets, dtype=np.float64)
    x = x[np.isfinite(x)]
    n = len(x)
    if n < 5:
        return 0.0
    mu = x.mean()
    e = x - mu
    gamma0 = np.dot(e, e) / n
    var = gamma0
    for l in range(1, min(lag, n - 1) + 1):
        w = 1.0 - l / (lag + 1.0)
        gl = np.dot(e[l:], e[:-l]) / n
        var += 2.0 * w * gl
    se = math.sqrt(max(var, 1e-18) / n)
    return float(mu / se)


def simulate_dollar_neutral(
    scores: np.ndarray,
    close: np.ndarray,
    funding_bar: np.ndarray,
    btc_ret1: np.ndarray,
    symbols: list,
    t_start: int,
    t_end: int,
    horizon_h: int,
    top_k: int,
    buffer_k: int,
    cost_tiers: dict,
    t0_ms: int,
) -> dict:
    """Exact hourly mark-to-market dollar-neutral simulation with buffer hysteresis & realized 8h funding."""
    n_sym, T = close.shape
    t_end = min(t_end, T - 1)
    rebal_hours = list(range(t_start, t_end, horizon_h))
    if len(rebal_hours) < 2:
        return {"error": "insufficient_bars"}

    # Build target weights w[n_sym, n_steps] at each rebalance hour
    w_hist = np.zeros((n_sym, len(rebal_hours)), dtype=np.float64)
    long_set = set()
    short_set = set()
    turnovers = []

    for step, t in enumerate(rebal_hours):
        sc = scores[:, t]
        valid = [i for i in range(n_sym) if np.isfinite(sc[i]) and close[i, t] > 0]
        if len(valid) < 2 * top_k:
            if step > 0:
                w_hist[:, step] = w_hist[:, step - 1]
            turnovers.append(0.0)
            continue
        order_desc = sorted(valid, key=lambda i: sc[i], reverse=True)
        order_asc = list(reversed(order_desc))
        top_buf = set(order_desc[:buffer_k])
        bot_buf = set(order_asc[:buffer_k])

        # Hysteresis: keep existing longs still in top buffer_k; fill rest from top order_desc
        new_long = [i for i in order_desc if i in long_set and i in top_buf][:top_k]
        for i in order_desc:
            if len(new_long) >= top_k:
                break
            if i not in new_long:
                new_long.append(i)
        new_long_set = set(new_long)

        new_short = [i for i in order_asc if i in short_set and i in bot_buf and i not in new_long_set][:top_k]
        for i in order_asc:
            if len(new_short) >= top_k:
                break
            if i not in new_short and i not in new_long_set:
                new_short.append(i)

        w = np.zeros(n_sym, dtype=np.float64)
        for i in new_long:
            w[i] = 0.5 / top_k
        for i in new_short:
            w[i] = -0.5 / top_k
        prev_w = w_hist[:, step - 1] if step > 0 else np.zeros(n_sym)
        turnovers.append(float(np.abs(w - prev_w).sum()))
        w_hist[:, step] = w
        long_set = set(new_long)
        short_set = set(new_short)

    # Compute hourly price + funding PnL, then aggregate to UTC daily returns per cost tier
    sym_gross_pnl = np.zeros(n_sym, dtype=np.float64)
    sym_price_pnl = np.zeros(n_sym, dtype=np.float64)
    sym_fund_pnl = np.zeros(n_sym, dtype=np.float64)

    daily_price = {}
    daily_fund = {}
    daily_turn = {}
    daily_btc = {}

    for step, t in enumerate(rebal_hours):
        w = w_hist[:, step]
        t_next = min(t + horizon_h, t_end)
        # Assign turnover cost to day of rebalance hour t
        day_t = datetime.datetime.fromtimestamp((t0_ms + t * 3_600_000) / 1000, datetime.timezone.utc).strftime("%Y-%m-%d")
        daily_turn[day_t] = daily_turn.get(day_t, 0.0) + turnovers[step]
        for h in range(t + 1, t_next + 1):
            day_h = datetime.datetime.fromtimestamp((t0_ms + h * 3_600_000) / 1000, datetime.timezone.utc).strftime("%Y-%m-%d")
            r_px = close[:, h] / np.maximum(close[:, h - 1], 1e-12) - 1.0
            r_px = np.where(np.isfinite(r_px), r_px, 0.0)
            p_pnl = w * r_px
            # Realized funding cashflow: Long (+w) pays positive funding, Short (-w) receives positive funding
            f_pnl = -w * np.where(np.isfinite(funding_bar[:, h]), funding_bar[:, h], 0.0)
            sym_price_pnl += p_pnl
            sym_fund_pnl += f_pnl
            sym_gross_pnl += p_pnl + f_pnl
            daily_price[day_h] = daily_price.get(day_h, 0.0) + float(p_pnl.sum())
            daily_fund[day_h] = daily_fund.get(day_h, 0.0) + float(f_pnl.sum())
            b = btc_ret1[h] if np.isfinite(btc_ret1[h]) else 0.0
            daily_btc[day_h] = daily_btc.get(day_h, 0.0) + float(b)

    days = sorted(daily_price.keys())
    n_days = len(days)
    arr_px = np.array([daily_price[d] for d in days])
    arr_fd = np.array([daily_fund[d] for d in days])
    arr_tr = np.array([daily_turn.get(d, 0.0) for d in days])
    arr_btc = np.array([daily_btc.get(d, 0.0) for d in days])
    avg_daily_turnover = float(arr_tr.mean()) if n_days > 0 else 0.0

    # Leave-top-2-coins-out gross attribution (anti single-coin concentration check)
    sym_order = np.argsort(sym_gross_pnl)[::-1]
    top2_syms = [(symbols[i], round(float(sym_gross_pnl[i] * 100.0), 3)) for i in sym_order[:2]]
    gross_total = float(sym_gross_pnl.sum())
    gross_ex_top2 = float(sym_gross_pnl[sym_order[2:]].sum())

    tier_metrics = {}
    for tier_name, one_way_bps in cost_tiers.items():
        net_daily = arr_px + arr_fd - arr_tr * (one_way_bps / 10_000.0)
        eq = np.cumprod(1.0 + net_daily)
        peak = np.maximum.accumulate(np.concatenate([[1.0], eq]))[1:]
        dd = 1.0 - eq / np.maximum(peak, 1e-12)
        tot_ret = float(eq[-1] - 1.0) if n_days > 0 else 0.0
        mu = float(net_daily.mean()) if n_days > 0 else 0.0
        sd = float(net_daily.std(ddof=1)) if n_days > 1 else 0.0
        sharpe = float((mu / sd) * math.sqrt(365.0)) if sd > 1e-12 else 0.0
        btc_corr = float(np.corrcoef(net_daily, arr_btc)[0, 1]) if (n_days > 3 and arr_btc.std() > 1e-12 and sd > 1e-12) else 0.0
        # Net ex-top2 approximation: subtract top-2 coins' gross PnL from total return
        cost_total = float((arr_tr * (one_way_bps / 10_000.0)).sum())
        net_ex_top2_pct = round((gross_ex_top2 - cost_total) * 100.0, 2)
        tier_metrics[tier_name] = {
            "total_return_pct": round(tot_ret * 100.0, 2),
            "price_return_pct": round(float(arr_px.sum()) * 100.0, 2),
            "funding_return_pct": round(float(arr_fd.sum()) * 100.0, 2),
            "cost_drag_pct": round(cost_total * 100.0, 2),
            "ann_sharpe": round(sharpe, 2),
            "max_dd_pct": round(float(dd.max()) * 100.0 if n_days > 0 else 0.0, 2),
            "win_day_pct": round(float((net_daily > 0).mean()) * 100.0 if n_days > 0 else 0.0, 1),
            "daily_p_le_0": round(block_bootstrap_p(net_daily), 4),
            "nw_tstat": round(newey_west_t(net_daily), 2),
            "btc_corr": round(btc_corr, 3),
            "net_ex_top2_pct": net_ex_top2_pct,
            "n_days": n_days,
            "daily_returns": [round(float(v), 6) for v in net_daily],
        }

    return {
        "days": days,
        "avg_daily_turnover": round(avg_daily_turnover, 3),
        "top2_symbols_gross_pct": top2_syms,
        "gross_total_pct": round(gross_total * 100.0, 2),
        "gross_ex_top2_pct": round(gross_ex_top2 * 100.0, 2),
        "tiers": tier_metrics,
    }


def train_and_score_ml(
    cs_feats: dict,
    close: np.ndarray,
    funding_bar: np.ndarray,
    t_train0: int,
    t_train1: int,
    t_val0: int,
    t_val1: int,
    t_test0: int,
    t_test1: int,
    horizon_h: int,
    seed: int = 42,
) -> dict:
    """Train Ridge & shallow LightGBM strictly on [t_train0, t_train1 - horizon_h], score whole timeline causally."""
    feat_names = sorted(cs_feats.keys())
    n_sym, T = close.shape
    F = len(feat_names)
    X_all = np.stack([cs_feats[k] for k in feat_names], axis=-1)  # (n_sym, T, F)

    # Forward total return over horizon_h: price return + funding cashflow (for long position)
    fwd_ret = np.full((n_sym, T), np.nan, dtype=np.float64)
    for t in range(0, T - horizon_h):
        px_r = close[:, t + horizon_h] / np.maximum(close[:, t], 1e-12) - 1.0
        fd_r = -np.nansum(funding_bar[:, t + 1 : t + horizon_h + 1], axis=1)
        tot = px_r + fd_r
        valid = np.isfinite(tot)
        if valid.sum() >= 6:
            # Cross-sectionally demeaned & winsorized target (pure relative alpha!)
            mu = np.nanmean(tot)
            sd = np.nanstd(tot) + 1e-6
            fwd_ret[:, t] = np.clip((tot - mu) / sd, -3.0, 3.0)

    # Sample non-overlapping / stride-6h training rows strictly inside train (respecting horizon purge!)
    tr_end = min(t_train1 - horizon_h, T - horizon_h)
    X_tr_list, y_tr_list = [], []
    for t in range(t_train0, tr_end, 6):
        xt = X_all[:, t, :]
        yt = fwd_ret[:, t]
        mask = np.isfinite(yt) & np.all(np.isfinite(xt), axis=1)
        if mask.sum() >= 6:
            X_tr_list.append(xt[mask])
            y_tr_list.append(yt[mask])
    X_tr = np.vstack(X_tr_list)
    y_tr = np.concatenate(y_tr_list)

    # Model 1: Regularized Ridge
    ridge = Ridge(alpha=200.0)
    ridge.fit(X_tr, y_tr)

    # Model 2: Shallow Regularized LightGBM (anti-overfit per LD-RSI-R4-01)
    gbm = lgb.LGBMRegressor(
        n_estimators=120,
        learning_rate=0.03,
        max_depth=3,
        num_leaves=7,
        min_child_samples=80,
        subsample=0.7,
        subsample_freq=1,
        colsample_bytree=0.6,
        reg_alpha=5.0,
        reg_lambda=25.0,
        random_state=seed,
        verbose=-1,
        n_jobs=2,
    )
    gbm.fit(X_tr, y_tr)

    # Score full panel (only evaluate on val & test in caller)
    flat_X = X_all.reshape(-1, F)
    valid_flat = np.all(np.isfinite(flat_X), axis=1)
    s_ridge = np.full(n_sym * T, np.nan, dtype=np.float64)
    s_gbm = np.full(n_sym * T, np.nan, dtype=np.float64)
    s_ridge[valid_flat] = ridge.predict(flat_X[valid_flat])
    s_gbm[valid_flat] = gbm.predict(flat_X[valid_flat])

    s_ridge = cs_rank_norm(s_ridge.reshape(n_sym, T))
    s_gbm = cs_rank_norm(s_gbm.reshape(n_sym, T))
    s_ens = 0.5 * s_ridge + 0.5 * s_gbm

    # Top feature weights for interpretability
    ridge_imp = sorted(zip(feat_names, [round(float(c), 4) for c in ridge.coef_]), key=lambda x: abs(x[1]), reverse=True)[:8]
    gbm_imp = sorted(zip(feat_names, [int(c) for c in gbm.feature_importances_]), key=lambda x: x[1], reverse=True)[:8]

    return {
        "scores": {
            "ML_Ridge": s_ridge,
            "ML_LightGBM": s_gbm,
            "ML_Ensemble": s_ens,
        },
        "n_train_rows": int(len(y_tr)),
        "ridge_top_coefs": ridge_imp,
        "gbm_top_splits": gbm_imp,
    }


def main():
    t0_wall = time.time()
    cfg_path = Path(sys.argv[1])
    cfg = json.loads(cfg_path.read_text())
    out_dir = Path(os.environ.get("RSI_PIPE_OUT", "/tmp/rsi_r9_out"))
    data_dir = Path(os.environ.get("RSI_PIPE_DATA", "/tmp/rsi_r9_data"))
    out_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    print(f"[RSI-R9] Loading pinned 183d 1h OI/Funding dataset...", flush=True)
    arrs, meta, ds_sha = load_pinned_npz(cfg, data_dir)
    symbols = list(meta["SYMBOLS"])
    t0_ms = int(meta["T0_MS"])
    n_sym, T = arrs["close"].shape
    print(f"[RSI-R9] Loaded {n_sym} symbols x {T} hours (sha={ds_sha[:16]})", flush=True)

    sp = cfg["splits"]
    t_tr0 = max(int(sp["warmup_hours"]), utc_to_idx(sp["train"][0], t0_ms))
    t_tr1 = utc_to_idx(sp["train"][1], t0_ms)
    t_va0 = utc_to_idx(sp["val"][0], t0_ms)
    t_va1 = utc_to_idx(sp["val"][1], t0_ms)
    t_te0 = utc_to_idx(sp["test"][0], t0_ms)
    t_te1 = min(T - 1, utc_to_idx(sp["test"][1], t0_ms))
    print(f"[RSI-R9] Splits: train=[{t_tr0},{t_tr1}) val=[{t_va0},{t_va1}) test=[{t_te0},{t_te1})", flush=True)

    cs_feats, zf_scores, btc_ret1 = build_features(arrs, symbols)

    r9_cfg = cfg["r9"]
    cost_tiers = r9_cfg["costs_one_way_bps"]
    top_k = r9_cfg["top_k_grid"][0]
    buf_k = r9_cfg["buffer_k"]

    stage0_results = {}
    ml_results = {}
    all_candidates = []

    for h in r9_cfg["horizons_h"]:
        print(f"[RSI-R9] === Horizon {h}h: Stage 0 Zero-Fit Physics Gate ===", flush=True)
        for name, sc in zf_scores.items():
            key = f"{name}__H{h}h"
            val_sim = simulate_dollar_neutral(sc, arrs["close"], arrs["funding_bar"], btc_ret1, symbols, t_va0, t_va1, h, top_k, buf_k, cost_tiers, t0_ms)
            test_sim = simulate_dollar_neutral(sc, arrs["close"], arrs["funding_bar"], btc_ret1, symbols, t_te0, t_te1, h, top_k, buf_k, cost_tiers, t0_ms)
            stage0_results[key] = {
                "horizon_h": h,
                "family": name,
                "val": {k: v for k, v in val_sim.items() if k != "days"},
                "test": {k: v for k, v in test_sim.items() if k != "days"},
            }
            vm = val_sim["tiers"]["vip0_mixed"]
            tm = test_sim["tiers"]["vip0_mixed"]
            tt = test_sim["tiers"]["vip0_taker"]
            print(
                f"  {key:30s} | val(mixed)={vm['total_return_pct']:+6.2f}% Sh={vm['ann_sharpe']:+5.2f} "
                f"| test(mixed)={tm['total_return_pct']:+6.2f}% Sh={tm['ann_sharpe']:+5.2f} DD={tm['max_dd_pct']:4.1f}% "
                f"p={tm['daily_p_le_0']:.3f} fd={tm['funding_return_pct']:+.2f}% ex2={tm['net_ex_top2_pct']:+.2f}% "
                f"| taker={tt['total_return_pct']:+6.2f}%",
                flush=True,
            )
            all_candidates.append(("zero_fit", key, h, val_sim, test_sim))

        print(f"[RSI-R9] === Horizon {h}h: Stage 1 Regularized Cross-Sectional ML ===", flush=True)
        ml_out = train_and_score_ml(cs_feats, arrs["close"], arrs["funding_bar"], t_tr0, t_tr1, t_va0, t_va1, t_te0, t_te1, h, seed=r9_cfg["seed"])
        for mname, sc in ml_out["scores"].items():
            key = f"{mname}__H{h}h"
            val_sim = simulate_dollar_neutral(sc, arrs["close"], arrs["funding_bar"], btc_ret1, symbols, t_va0, t_va1, h, top_k, buf_k, cost_tiers, t0_ms)
            test_sim = simulate_dollar_neutral(sc, arrs["close"], arrs["funding_bar"], btc_ret1, symbols, t_te0, t_te1, h, top_k, buf_k, cost_tiers, t0_ms)
            ml_results[key] = {
                "horizon_h": h,
                "model": mname,
                "n_train_rows": ml_out["n_train_rows"],
                "ridge_top_coefs": ml_out["ridge_top_coefs"] if mname == "ML_Ridge" else [],
                "gbm_top_splits": ml_out["gbm_top_splits"] if mname == "ML_LightGBM" else [],
                "val": {k: v for k, v in val_sim.items() if k != "days"},
                "test": {k: v for k, v in test_sim.items() if k != "days"},
            }
            vm = val_sim["tiers"]["vip0_mixed"]
            tm = test_sim["tiers"]["vip0_mixed"]
            tt = test_sim["tiers"]["vip0_taker"]
            print(
                f"  {key:30s} | val(mixed)={vm['total_return_pct']:+6.2f}% Sh={vm['ann_sharpe']:+5.2f} "
                f"| test(mixed)={tm['total_return_pct']:+6.2f}% Sh={tm['ann_sharpe']:+5.2f} DD={tm['max_dd_pct']:4.1f}% "
                f"p={tm['daily_p_le_0']:.3f} fd={tm['funding_return_pct']:+.2f}% ex2={tm['net_ex_top2_pct']:+.2f}% "
                f"| taker={tt['total_return_pct']:+6.2f}%",
                flush=True,
            )
            all_candidates.append(("ml", key, h, val_sim, test_sim))

    # Pre-registered Val Selection (strictly by val vip0_mixed Sharpe — NO test peeking!)
    best_stage, best_key, best_h, best_val, best_test = max(
        all_candidates, key=lambda x: x[3]["tiers"]["vip0_mixed"]["ann_sharpe"]
    )
    bt_mixed = best_test["tiers"]["vip0_mixed"]
    bt_taker = best_test["tiers"]["vip0_taker"]
    bv_mixed = best_val["tiers"]["vip0_mixed"]

    # Strict R9 Pass Gates on the Val-selected candidate
    r9_gates = {
        "val_mixed_sharpe_gt_1.0": bv_mixed["ann_sharpe"] > 1.0,
        "test_mixed_return_gt_2pct": bt_mixed["total_return_pct"] > 2.0,
        "test_mixed_sharpe_gt_1.5": bt_mixed["ann_sharpe"] > 1.5,
        "test_mixed_dd_lt_8pct": bt_mixed["max_dd_pct"] < 8.0,
        "test_daily_p_lt_0.10": bt_mixed["daily_p_le_0"] < 0.10,
        "test_ex_top2_positive": bt_mixed["net_ex_top2_pct"] > 0.0,
        "test_abs_btc_corr_lt_0.35": abs(bt_mixed["btc_corr"]) < 0.35,
    }
    r9_pass = all(r9_gates.values())

    # Strip verbose daily_returns from non-selected rows to keep JSON compact
    def slim(d: dict) -> dict:
        out = {}
        for k, v in d.items():
            row = dict(v)
            for sp_k in ("val", "test"):
                sp_copy = dict(row[sp_k])
                tiers_copy = {}
                for tn, tv in sp_copy["tiers"].items():
                    tv2 = dict(tv)
                    if k != best_key:
                        tv2.pop("daily_returns", None)
                    tiers_copy[tn] = tv2
                sp_copy["tiers"] = tiers_copy
                row[sp_k] = sp_copy
            out[k] = row
        return out

    # Also summarize how many total candidates were positive in BOTH val and test
    both_pos_mixed = [
        {
            "key": k,
            "stage": st,
            "val_ret": v["tiers"]["vip0_mixed"]["total_return_pct"],
            "val_sh": v["tiers"]["vip0_mixed"]["ann_sharpe"],
            "test_ret": t["tiers"]["vip0_mixed"]["total_return_pct"],
            "test_sh": t["tiers"]["vip0_mixed"]["ann_sharpe"],
            "test_dd": t["tiers"]["vip0_mixed"]["max_dd_pct"],
            "test_p": t["tiers"]["vip0_mixed"]["daily_p_le_0"],
            "test_ex2": t["tiers"]["vip0_mixed"]["net_ex_top2_pct"],
            "test_btc_corr": t["tiers"]["vip0_mixed"]["btc_corr"],
            "test_taker_ret": t["tiers"]["vip0_taker"]["total_return_pct"],
            "test_maker_ret": t["tiers"]["vip0_maker"]["total_return_pct"],
        }
        for st, k, _, v, t in all_candidates
        if v["tiers"]["vip0_mixed"]["total_return_pct"] > 0 and t["tiers"]["vip0_mixed"]["total_return_pct"] > 0
    ]

    result = {
        "study_id": cfg["study_id"],
        "title": cfg["title"],
        "completed_at_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "elapsed_s": round(time.time() - t0_wall, 1),
        "dataset_sha256": ds_sha,
        "fresh_forward_holdout_from": cfg["dataset"]["fresh_forward_holdout_from"],
        "val_selected": {
            "stage": best_stage,
            "key": best_key,
            "horizon_h": best_h,
            "val_mixed": {k: v for k, v in bv_mixed.items() if k != "daily_returns"},
            "test_mixed": {k: v for k, v in bt_mixed.items() if k != "daily_returns"},
            "test_taker": {k: v for k, v in bt_taker.items() if k != "daily_returns"},
            "test_maker": {k: v for k, v in best_test["tiers"]["vip0_maker"].items() if k != "daily_returns"},
            "test_top2_symbols_gross_pct": best_test["top2_symbols_gross_pct"],
            "test_avg_daily_turnover": best_test["avg_daily_turnover"],
        },
        "r9_gates": r9_gates,
        "r9_pass": r9_pass,
        "both_val_and_test_positive_mixed": both_pos_mixed,
        "stage0_zero_fit": slim(stage0_results),
        "stage1_ml": slim(ml_results),
    }

    (out_dir / "rsi_r9_results.json").write_text(json.dumps(result, indent=2))
    print(f"[RSI-R9] DONE in {result['elapsed_s']}s | val_selected={best_key} | r9_pass={r9_pass}", flush=True)
    print(f"[RSI-R9] Gates: {json.dumps(r9_gates)}", flush=True)


if __name__ == "__main__":
    main()
