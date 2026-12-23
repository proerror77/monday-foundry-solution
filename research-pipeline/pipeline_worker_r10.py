"""RSI-R10 Colab Worker: Beta-Neutralized & Risk-Capped ML_Ridge__H72h Honest Alpha Audit.

Directly tests the R9 hypothesis:
- Does ML_Ridge__H72h retain statistically significant OOS VIP0 alpha AFTER stripping its -0.44 negative BTC beta
  (via causal 14d rolling BTC-beta projection or explicit BTCUSDT perp overlay hedge) and capping single-coin risk,
  OR was R9 alpha just disguised short-junk negative beta?
- Strictly causal (<= t), exact 8h funding cashflows, VIP0 Taker/Mixed/Maker fees, >=2026-12-08 100% sealed untouched.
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

import numpy as np

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from lib.weak_signal_optimizer import fit_purged_ts_cv_ridge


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
    return int(round((int(dt.timestamp() * 1000) - t0_ms) / 3_600_000))


def cs_rank_norm(mat: np.ndarray) -> np.ndarray:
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
    return np.sqrt(np.maximum(m2 - m1 * m1, 0.0))


def rolling_max(x: np.ndarray, w: int) -> np.ndarray:
    n_sym, T = x.shape
    out = np.full((n_sym, T), np.nan, dtype=np.float64)
    for t in range(w - 1, T):
        out[:, t] = np.nanmax(x[:, t - w + 1 : t + 1], axis=1)
    return out


def rolling_btc_beta(ret1: np.ndarray, btc_idx: int, w: int = 336) -> np.ndarray:
    """Strictly causal rolling beta of each symbol to BTCUSDT over trailing w hours."""
    n_sym, T = ret1.shape
    rb = np.where(np.isfinite(ret1[btc_idx : btc_idx + 1, :]), ret1[btc_idx : btc_idx + 1, :], 0.0)
    ri = np.where(np.isfinite(ret1), ret1, 0.0)
    mb = rolling_mean(rb, w)
    mi = rolling_mean(ri, w)
    cov = rolling_mean(ri * rb, w) - mi * mb
    varb = np.maximum(rolling_mean(rb * rb, w) - mb * mb, 1e-10)
    beta = np.clip(cov / varb, 0.1, 3.5)
    beta[btc_idx, :] = 1.0
    return beta


def build_features_and_risk(arrs: dict, symbols: list, vol_w: int, beta_w: int):
    close = arrs["close"]
    high = arrs["high"]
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
    ret_168_ex24 = np.full_like(close, np.nan)
    ret_168_ex24[:, 168:] = close[:, 144:-24] / np.maximum(close[:, :-168], 1e-12) - 1.0
    ret_336_ex24 = np.full_like(close, np.nan)
    ret_336_ex24[:, 336:] = close[:, 312:-24] / np.maximum(close[:, :-336], 1e-12) - 1.0

    rv_24 = rolling_std(ret1, 24) + 1e-6
    rv_72 = rolling_std(ret1, 72) + 1e-6
    rv_168 = rolling_std(ret1, vol_w) + 1e-6
    vol_ratio = rv_24 / rv_168

    btc_idx = symbols.index("BTCUSDT") if "BTCUSDT" in symbols else 0
    rel_btc_72 = ret_72 - ret_72[btc_idx : btc_idx + 1, :]
    rel_btc_168 = ret_168 - ret_168[btc_idx : btc_idx + 1, :]
    btc_beta = rolling_btc_beta(ret1, btc_idx, w=beta_w)

    fund_24 = rolling_mean(f_last, 24)
    fund_72 = rolling_mean(f_last, 72)
    fund_168 = rolling_mean(f_last, 168)
    fund_sum_72 = rolling_mean(f_bar, 72) * 72.0
    prem_24 = rolling_mean(prem, 24)
    prem_72 = rolling_mean(prem, 72)

    oi_chg_24 = lag_pct(oi, 24)
    oi_chg_72 = lag_pct(oi, 72)
    oi_chg_168 = lag_pct(oi, 168)
    turn_rel = rolling_mean(turnover, 24) - rolling_mean(turnover, 168)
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
    cs_feats = {k: cs_rank_norm(v) for k, v in raw_feats.items()}
    return cs_feats, rv_168, btc_beta, ret1[btc_idx], btc_idx


def train_ridge_scores(
    cs_feats: dict,
    feat_subset: list,
    close: np.ndarray,
    funding_bar: np.ndarray,
    btc_beta: np.ndarray,
    btc_idx: int,
    t_tr0: int,
    t_tr1: int,
    horizon_h: int,
    alpha: float | None = None,
    beta_resid_target: bool = False,
) -> tuple[np.ndarray, list, float]:
    n_sym, T = close.shape
    F = len(feat_subset)
    X_all = np.stack([cs_feats[k] for k in feat_subset], axis=-1)

    fwd_ret = np.full((n_sym, T), np.nan, dtype=np.float64)
    for t in range(0, T - horizon_h):
        px_r = close[:, t + horizon_h] / np.maximum(close[:, t], 1e-12) - 1.0
        fd_r = -np.nansum(funding_bar[:, t + 1 : t + horizon_h + 1], axis=1)
        tot = px_r + fd_r
        if beta_resid_target:
            # Strip BTC beta return from training label so Ridge learns pure idiosyncratic alpha!
            btc_r = px_r[btc_idx] + fd_r[btc_idx]
            if np.isfinite(btc_r):
                tot = tot - btc_beta[:, t] * btc_r
        valid = np.isfinite(tot)
        if valid.sum() >= 6:
            mu = np.nanmean(tot)
            sd = np.nanstd(tot) + 1e-6
            fwd_ret[:, t] = np.clip((tot - mu) / sd, -3.0, 3.0)

    tr_end = min(t_tr1 - horizon_h, T - horizon_h)
    X_tr_list, y_tr_list, t_tr_list = [], [], []
    for t in range(t_tr0, tr_end, 6):
        xt = X_all[:, t, :]
        yt = fwd_ret[:, t]
        mask = np.isfinite(yt) & np.all(np.isfinite(xt), axis=1)
        cnt = int(mask.sum())
        if cnt >= 6:
            X_tr_list.append(xt[mask])
            y_tr_list.append(yt[mask])
            t_tr_list.append(np.full(cnt, t, dtype=np.int64))
    X_tr = np.vstack(X_tr_list)
    y_tr = np.concatenate(y_tr_list)
    t_tr = np.concatenate(t_tr_list)

    if alpha is None or float(alpha) <= 0.0:
        cv_fit = fit_purged_ts_cv_ridge(
            X_tr,
            y_tr,
            t_tr,
            purge_bars=int(horizon_h),
            fit_intercept=True,
        )
        coef_vec = np.asarray(cv_fit["weights"], dtype=np.float64)
        intercept_val = float(cv_fit["intercept"])
        selected_alpha = float(cv_fit["selected_lambdas"][0])
    else:
        selected_alpha = float(alpha)
        mu_x = X_tr.mean(axis=0, keepdims=True)
        mu_y = float(y_tr.mean())
        Xc = X_tr - mu_x
        yc = y_tr - mu_y
        coef_vec = np.linalg.solve(Xc.T @ Xc + selected_alpha * np.eye(F, dtype=np.float64), Xc.T @ yc)
        intercept_val = float(mu_y - (mu_x @ coef_vec).item())

    flat_X = X_all.reshape(-1, F)
    valid_flat = np.all(np.isfinite(flat_X), axis=1)
    s = np.full(n_sym * T, np.nan, dtype=np.float64)
    s[valid_flat] = flat_X[valid_flat] @ coef_vec + intercept_val
    coefs = sorted(zip(feat_subset, [round(float(c), 4) for c in coef_vec]), key=lambda x: abs(x[1]), reverse=True)[:8]
    return cs_rank_norm(s.reshape(n_sym, T)), coefs, selected_alpha


def cap_and_renorm_leg(w_leg: np.ndarray, target_sum: float, cap: float) -> np.ndarray:
    """Iteratively cap positive weights at `cap` while preserving sum == target_sum."""
    w = np.maximum(w_leg.copy(), 0.0)
    s = w.sum()
    if s <= 1e-12:
        return w
    w = w * (target_sum / s)
    for _ in range(10):
        over = w > cap + 1e-12
        if not np.any(over):
            break
        excess = (w[over] - cap).sum()
        w[over] = cap
        under = (~over) & (w > 1e-12)
        if not np.any(under):
            break
        w[under] += excess * (w[under] / w[under].sum())
    return w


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
    var = np.dot(e, e) / n
    for l in range(1, min(lag, n - 1) + 1):
        var += 2.0 * (1.0 - l / (lag + 1.0)) * (np.dot(e[l:], e[:-l]) / n)
    return float(mu / math.sqrt(max(var, 1e-18) / n))


def simulate_arm(
    scores: np.ndarray,
    close: np.ndarray,
    funding_bar: np.ndarray,
    rv_168: np.ndarray,
    btc_beta: np.ndarray,
    btc_ret1: np.ndarray,
    btc_idx: int,
    symbols: list,
    t_start: int,
    t_end: int,
    horizon_h: int,
    top_k: int,
    buffer_k: int,
    mode: str,
    cap: float,
    cost_tiers: dict,
    t0_ms: int,
) -> dict:
    """Modes: eq_w, inv_vol, beta_proj, btc_overlay."""
    n_sym, T = close.shape
    t_end = min(t_end, T - 1)
    rebal_hours = list(range(t_start, t_end, horizon_h))
    w_hist = np.zeros((n_sym, len(rebal_hours)), dtype=np.float64)
    long_set, short_set = set(), set()
    turnovers = []
    ex_ante_betas = []

    for step, t in enumerate(rebal_hours):
        sc = scores[:, t]
        valid = [i for i in range(n_sym) if np.isfinite(sc[i]) and close[i, t] > 0 and np.isfinite(rv_168[i, t])]
        if len(valid) < 2 * top_k:
            if step > 0:
                w_hist[:, step] = w_hist[:, step - 1]
            turnovers.append(0.0)
            ex_ante_betas.append(0.0)
            continue
        order_desc = sorted(valid, key=lambda i: sc[i], reverse=True)
        order_asc = list(reversed(order_desc))
        top_buf = set(order_desc[:buffer_k])
        bot_buf = set(order_asc[:buffer_k])

        new_long = [i for i in order_desc if i in long_set and i in top_buf][:top_k]
        for i in order_desc:
            if len(new_long) >= top_k:
                break
            if i not in new_long:
                new_long.append(i)
        nl_set = set(new_long)
        new_short = [i for i in order_asc if i in short_set and i in bot_buf and i not in nl_set][:top_k]
        for i in order_asc:
            if len(new_short) >= top_k:
                break
            if i not in new_short and i not in nl_set:
                new_short.append(i)

        w_l = np.zeros(n_sym)
        w_s = np.zeros(n_sym)
        if mode == "eq_w":
            for i in new_long:
                w_l[i] = 0.5 / top_k
            for i in new_short:
                w_s[i] = 0.5 / top_k
        else:
            for i in new_long:
                w_l[i] = 1.0 / max(rv_168[i, t], 1e-4)
            for i in new_short:
                w_s[i] = 1.0 / max(rv_168[i, t], 1e-4)
            w_l = cap_and_renorm_leg(w_l, 0.5, cap)
            w_s = cap_and_renorm_leg(w_s, 0.5, cap)

        w = w_l - w_s
        betas_t = btc_beta[:, t]

        if mode == "beta_proj":
            # Balance long-leg and short-leg total beta to 0 while keeping gross exposure = 1.0
            bl = float(np.dot(w_l, betas_t))
            bs = float(np.dot(w_s, betas_t))
            if bl > 1e-6 and bs > 1e-6:
                # Scale legs inversely to their average beta so w_l*beta == w_s*beta, keeping sum(|w|)=1.0
                fl = bs / (bl + bs)
                fs = bl / (bl + bs)
                w_l = cap_and_renorm_leg(w_l, fl, cap)
                w_s = cap_and_renorm_leg(w_s, fs, cap)
                w = w_l - w_s
        elif mode == "btc_overlay":
            net_beta = float(np.dot(w, betas_t))
            # Hedge residual net beta using BTCUSDT perp (beta=1.0), renormalize gross exposure to 1.0
            hedge = np.clip(-net_beta, -0.5, 0.5)
            w[btc_idx] += hedge
            gross = float(np.abs(w).sum())
            if gross > 1e-9:
                w = w / gross

        prev_w = w_hist[:, step - 1] if step > 0 else np.zeros(n_sym)
        turnovers.append(float(np.abs(w - prev_w).sum()))
        ex_ante_betas.append(float(np.dot(w, betas_t)))
        w_hist[:, step] = w
        long_set, short_set = set(new_long), set(new_short)

    sym_gross_pnl = np.zeros(n_sym)
    daily_price, daily_fund, daily_turn, daily_btc = {}, {}, {}, {}

    for step, t in enumerate(rebal_hours):
        w = w_hist[:, step]
        t_next = min(t + horizon_h, t_end)
        day_t = datetime.datetime.fromtimestamp((t0_ms + t * 3_600_000) / 1000, datetime.timezone.utc).strftime("%Y-%m-%d")
        daily_turn[day_t] = daily_turn.get(day_t, 0.0) + turnovers[step]
        for h in range(t + 1, t_next + 1):
            day_h = datetime.datetime.fromtimestamp((t0_ms + h * 3_600_000) / 1000, datetime.timezone.utc).strftime("%Y-%m-%d")
            r_px = close[:, h] / np.maximum(close[:, h - 1], 1e-12) - 1.0
            r_px = np.where(np.isfinite(r_px), r_px, 0.0)
            p_pnl = w * r_px
            f_pnl = -w * np.where(np.isfinite(funding_bar[:, h]), funding_bar[:, h], 0.0)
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

    sym_order = np.argsort(sym_gross_pnl)[::-1]
    top2_syms = [(symbols[i], round(float(sym_gross_pnl[i] * 100.0), 3)) for i in sym_order[:2]]
    gross_ex_top2 = float(sym_gross_pnl[sym_order[2:]].sum())

    tiers = {}
    for tn, one_way_bps in cost_tiers.items():
        net_daily = arr_px + arr_fd - arr_tr * (one_way_bps / 10_000.0)
        eq = np.cumprod(1.0 + net_daily)
        peak = np.maximum.accumulate(np.concatenate([[1.0], eq]))[1:]
        dd = 1.0 - eq / np.maximum(peak, 1e-12)
        mu = float(net_daily.mean()) if n_days > 0 else 0.0
        sd = float(net_daily.std(ddof=1)) if n_days > 1 else 0.0
        sh = float((mu / sd) * math.sqrt(365.0)) if sd > 1e-12 else 0.0
        btc_corr = float(np.corrcoef(net_daily, arr_btc)[0, 1]) if (n_days > 3 and arr_btc.std() > 1e-12 and sd > 1e-12) else 0.0
        cost_tot = float((arr_tr * (one_way_bps / 10_000.0)).sum())
        tiers[tn] = {
            "total_return_pct": round(float(eq[-1] - 1.0) * 100.0, 2),
            "price_return_pct": round(float(arr_px.sum()) * 100.0, 2),
            "funding_return_pct": round(float(arr_fd.sum()) * 100.0, 2),
            "cost_drag_pct": round(cost_tot * 100.0, 2),
            "ann_sharpe": round(sh, 2),
            "max_dd_pct": round(float(dd.max()) * 100.0, 2),
            "win_day_pct": round(float((net_daily > 0).mean()) * 100.0, 1),
            "daily_p_le_0": round(block_bootstrap_p(net_daily), 4),
            "nw_tstat": round(newey_west_t(net_daily), 2),
            "btc_corr": round(btc_corr, 3),
            "net_ex_top2_pct": round((gross_ex_top2 - cost_tot) * 100.0, 2),
            "n_days": n_days,
        }

    return {
        "mean_ex_ante_beta": round(float(np.mean(ex_ante_betas)), 3),
        "avg_daily_turnover": round(float(arr_tr.mean()), 3),
        "top2_symbols_gross_pct": top2_syms,
        "tiers": tiers,
    }


def main():
    t0_wall = time.time()
    cfg_path = Path(sys.argv[1])
    cfg = json.loads(cfg_path.read_text())
    out_dir = Path(os.environ.get("RSI_PIPE_OUT", "/tmp/rsi_r10_out"))
    data_dir = Path(os.environ.get("RSI_PIPE_DATA", "/tmp/rsi_r10_data"))
    out_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    arrs, meta, ds_sha = load_pinned_npz(cfg, data_dir)
    symbols = list(meta["SYMBOLS"])
    t0_ms = int(meta["T0_MS"])
    n_sym, T = arrs["close"].shape
    sp = cfg["splits"]
    t_tr0 = max(int(sp["warmup_hours"]), utc_to_idx(sp["train"][0], t0_ms))
    t_tr1 = utc_to_idx(sp["train"][1], t0_ms)
    t_va0 = utc_to_idx(sp["val"][0], t0_ms)
    t_va1 = utc_to_idx(sp["val"][1], t0_ms)
    t_te0 = utc_to_idx(sp["test"][0], t0_ms)
    t_te1 = min(T - 1, utc_to_idx(sp["test"][1], t0_ms))

    r10 = cfg["r10"]
    h = int(r10["horizon_h"])
    alpha = float(r10["ridge_alpha"])
    costs = r10["costs_one_way_bps"]

    cs_feats, rv_168, btc_beta, btc_ret1, btc_idx = build_features_and_risk(
        arrs, symbols, vol_w=int(r10["vol_window_h"]), beta_w=int(r10["beta_window_h"])
    )
    all_feats = sorted(cs_feats.keys())
    no_voldd_feats = [f for f in all_feats if f not in ("dd_168", "vol_ratio_24_168")]

    print(f"[RSI-R10] Training Ridge variants on [{t_tr0},{t_tr1}) (H={h}h, control_alpha={alpha} + purged inner-CV)...", flush=True)
    sc_ctrl_fixed, coef_ctrl_fixed, _ = train_ridge_scores(cs_feats, all_feats, arrs["close"], arrs["funding_bar"], btc_beta, btc_idx, t_tr0, t_tr1, h, alpha, beta_resid_target=False)
    sc_full, coef_full, sel_alpha_full = train_ridge_scores(cs_feats, all_feats, arrs["close"], arrs["funding_bar"], btc_beta, btc_idx, t_tr0, t_tr1, h, None, beta_resid_target=False)
    sc_bresid, coef_bresid, sel_alpha_bresid = train_ridge_scores(cs_feats, all_feats, arrs["close"], arrs["funding_bar"], btc_beta, btc_idx, t_tr0, t_tr1, h, None, beta_resid_target=True)
    sc_novoldd, coef_novoldd, sel_alpha_novoldd = train_ridge_scores(cs_feats, no_voldd_feats, arrs["close"], arrs["funding_bar"], btc_beta, btc_idx, t_tr0, t_tr1, h, None, beta_resid_target=True)

    arms_spec = [
        ("A0_Baseline_EqW_K6", sc_ctrl_fixed, 6, 8, "eq_w", 0.25),
        ("A1_InvVol_K6_Cap12", sc_full, 6, 8, "inv_vol", 0.12),
        ("A2_InvVol_K8_Cap10", sc_full, 8, 10, "inv_vol", 0.10),
        ("A3_BetaProj_K8_Cap10", sc_full, 8, 10, "beta_proj", 0.10),
        ("A4_BtcOverlay_K8_Cap10", sc_full, 8, 10, "btc_overlay", 0.10),
        ("A5_BetaResidTarget_BetaProj_K8", sc_bresid, 8, 10, "beta_proj", 0.10),
        ("A6_BetaResidTarget_BtcOverlay_K8", sc_bresid, 8, 10, "btc_overlay", 0.10),
        ("A7_NoVolDD_BetaProj_K8", sc_novoldd, 8, 10, "beta_proj", 0.10),
    ]

    arms_out = {}
    for name, sc, k, bk, mode, cap in arms_spec:
        val_r = simulate_arm(sc, arrs["close"], arrs["funding_bar"], rv_168, btc_beta, btc_ret1, btc_idx, symbols, t_va0, t_va1, h, k, bk, mode, cap, costs, t0_ms)
        test_r = simulate_arm(sc, arrs["close"], arrs["funding_bar"], rv_168, btc_beta, btc_ret1, btc_idx, symbols, t_te0, t_te1, h, k, bk, mode, cap, costs, t0_ms)
        arms_out[name] = {"val": val_r, "test": test_r}
        vm = val_r["tiers"]["vip0_mixed"]
        tm = test_r["tiers"]["vip0_mixed"]
        tt = test_r["tiers"]["vip0_taker"]
        print(
            f"  {name:34s} | val={vm['total_return_pct']:+6.2f}% Sh={vm['ann_sharpe']:+5.2f} DD={vm['max_dd_pct']:4.1f}% bCorr={vm['btc_corr']:+.2f} "
            f"| test={tm['total_return_pct']:+6.2f}% Sh={tm['ann_sharpe']:+5.2f} DD={tm['max_dd_pct']:4.1f}% p={tm['daily_p_le_0']:.3f} "
            f"bCorr={tm['btc_corr']:+.2f} ex2={tm['net_ex_top2_pct']:+.2f}% | taker={tt['total_return_pct']:+6.2f}%",
            flush=True,
        )

    # Select best beta-neutral arm strictly by Val Sharpe among neutralized arms (A3..A7)
    neut_names = [a[0] for a in arms_spec if a[0].startswith(("A3_", "A4_", "A5_", "A6_", "A7_"))]
    best_name = max(neut_names, key=lambda n: arms_out[n]["val"]["tiers"]["vip0_mixed"]["ann_sharpe"])
    bv = arms_out[best_name]["val"]["tiers"]["vip0_mixed"]
    bt = arms_out[best_name]["test"]["tiers"]["vip0_mixed"]
    btt = arms_out[best_name]["test"]["tiers"]["vip0_taker"]

    r10_gates = {
        "val_mixed_sharpe_gt_1.0": bv["ann_sharpe"] > 1.0,
        "val_max_dd_lt_7pct": bv["max_dd_pct"] < 7.0,
        "val_abs_btc_corr_lt_0.30": abs(bv["btc_corr"]) < 0.30,
        "test_mixed_return_gt_2pct": bt["total_return_pct"] > 2.0,
        "test_mixed_sharpe_gt_1.5": bt["ann_sharpe"] > 1.5,
        "test_max_dd_lt_6pct": bt["max_dd_pct"] < 6.0,
        "test_daily_p_lt_0.10": bt["daily_p_le_0"] < 0.10,
        "test_ex_top2_positive": bt["net_ex_top2_pct"] > 0.0,
        "test_abs_btc_corr_lt_0.25": abs(bt["btc_corr"]) < 0.25,
        "test_taker_return_gt_1pct": btt["total_return_pct"] > 1.0,
    }
    r10_pass = all(r10_gates.values())

    res = {
        "study_id": cfg["study_id"],
        "title": cfg["title"],
        "completed_at_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "elapsed_s": round(time.time() - t0_wall, 1),
        "dataset_sha256": ds_sha,
        "fresh_forward_holdout_from": cfg["dataset"]["fresh_forward_holdout_from"],
        "ridge_selected_alphas": {
            "control_fixed": alpha,
            "full_raw_target": sel_alpha_full,
            "full_beta_resid_target": sel_alpha_bresid,
            "no_voldd_beta_resid_target": sel_alpha_novoldd,
        },
        "ridge_coefs": {
            "control_fixed_raw_target": coef_ctrl_fixed,
            "full_raw_target": coef_full,
            "full_beta_resid_target": coef_bresid,
            "no_voldd_beta_resid_target": coef_novoldd,
        },
        "val_selected_neutral_arm": best_name,
        "r10_gates": r10_gates,
        "r10_pass": r10_pass,
        "arms": arms_out,
    }
    (out_dir / "rsi_r10_results.json").write_text(json.dumps(res, indent=2))
    print(f"[RSI-R10] DONE in {res['elapsed_s']}s | val_selected={best_name} | r10_pass={r10_pass}", flush=True)
    print(f"[RSI-R10] Gates: {json.dumps(r10_gates)}", flush=True)
    print("@@STAGE_OK pipeline@@", flush=True)


if __name__ == "__main__":
    main()
