"""Strictly causal 1-minute wick-catching event extractor, multi-exit simulator, and feature/tensor factory.

Zero-leakage invariants:
  1. Passive limit orders for bar `t` are placed at `open[t] * (1 +- depth)` (no intra-bar lookahead).
  2. Strict trade-through fill (`low[t] < P_bid` for long; `high[t] > P_ask` for short); worst-case
     adverse tiebreak if both sides pierce in bar `t`.
  3. ZERO same-bar TP cheating: TP and hard SL can ONLY trigger strictly on bars `j >= t + 1`.
     If both SL and TP trigger on the same bar `j`, worst-case SL triggers first.
  4. `X_pre` and `X_seq` use ONLY bars `<= t - 1` (deciding BEFORE bar `t` whether to rest the order).
  5. `X_post` adds fill-bar `t` information (observed at `close[t]`) strictly to decide whether to
     trigger a post-fill early-knife-cut at `close[t + 1]` (paying full taker fallback cost `9.5 bps`).
"""
import numpy as np
try:
    from numba import njit
except ImportError:
    def njit(*args, **kwargs):
        def wrap(fn):
            return fn
        return wrap


PRE_FEATURE_NAMES = [
    "is_long",
    "r1m", "r5m", "r15m", "r60m", "r240m", "r1440m",
    "dir_r5m", "dir_r15m", "dir_r60m", "dir_r240m",
    "atr15_bps", "atr60_bps", "atr240_bps",
    "atr_ratio_15_240", "atr_ratio_60_1440",
    "depth_over_atr60", "depth_over_atr240",
    "z_close_60m", "z_close_240m",
    "dd_from_240m_hi", "rally_from_240m_lo",
    "consec_adverse_bars",
    "log_tv_60m", "log_tv_1440m", "tv_surge_5_60", "tv_surge_15_240", "tv_rank_cs",
    "btc_r5m", "btc_r15m", "btc_r60m", "btc_r240m",
    "btc_abs_r15m", "btc_atr60_bps", "btc_vol_ratio_15_240", "btc_dir_r15m",
    "cs_frac_down_5m", "cs_frac_down_15m", "cs_frac_down_60m",
    "cs_med_r15m", "cs_disp_15m",
    "sym_rel_btc_15m", "sym_rel_btc_60m",
    "recent_wicks_5m", "recent_wicks_15m", "recent_wicks_60m",
    "hour_sin", "hour_cos", "dow_sin", "dow_cos",
]

POST_EXTRA_NAMES = [
    "sim_fills_same_bar",
    "sim_fills_same_side_bar",
    "fill_bar_btc_ret_bps",
    "fill_bar_btc_range_bps",
    "fill_bar_cs_med_ret_bps",
    "fill_bar_rebound_bps",
    "fill_bar_overshoot_bps",
    "fill_bar_tv_surge",
    "fill_bar_wick_ratio",
    "fill_bar_body_dir_bps",
]


@njit(cache=True)
def _eval_exit_path(
    t, side, fill_px, tp_px, ttl_bars, sl_bps,
    H, L, C, fee_pas, fee_fb
):
    """Evaluate strictly causal exit starting at bar j = t + 1."""
    nbar = C.shape[0]
    end_j = min(t + ttl_bars, nbar - 1)
    sl_px = 0.0
    if sl_bps > 0.0:
        if side == 1:
            sl_px = fill_px * (1.0 - sl_bps * 1e-4)
        else:
            sl_px = fill_px * (1.0 + sl_bps * 1e-4)

    for j in range(t + 1, end_j + 1):
        # Worst-case: check SL before TP on the same bar!
        if sl_bps > 0.0:
            if side == 1 and L[j] <= sl_px:
                gross = -sl_bps
                return gross - fee_fb, j, -1
            if side == -1 and H[j] >= sl_px:
                gross = -sl_bps
                return gross - fee_fb, j, -1
        # Strict trade-through passive TP
        if side == 1 and H[j] > tp_px:
            gross = 1e4 * (tp_px - fill_px) / fill_px
            return gross - fee_pas, j, 1
        if side == -1 and L[j] < tp_px:
            gross = 1e4 * (fill_px - tp_px) / fill_px
            return gross - fee_pas, j, 1

    # Timeout fallback at close[end_j]
    ex_px = C[end_j]
    if side == 1:
        gross = 1e4 * (ex_px - fill_px) / fill_px
    else:
        gross = 1e4 * (fill_px - ex_px) / fill_px
    return gross - fee_fb, end_j, 0


@njit(cache=True)
def _extract_symbol_events(
    lo, hi,
    O, H, L, C, warm_ok,
    depth_bps, tp_frac, ttl_bars,
    fee_vip0_pas, fee_vip0_fb,
    fee_zero_pas, fee_zero_fb,
    sl1_bps, sl2_bps
):
    """Extract non-overlapping strict trade-through events for 1 symbol over [lo, hi)."""
    nbar = O.shape[0]
    max_n = (hi - lo) + 1
    out_t = np.empty(max_n, np.int64)
    out_sd = np.empty(max_n, np.int8)
    out_fill = np.empty(max_n, np.float64)
    out_exbar_nosl = np.empty(max_n, np.int64)
    out_exbar_sl1 = np.empty(max_n, np.int64)
    out_exbar_sl2 = np.empty(max_n, np.int64)
    out_v_nosl = np.empty(max_n, np.float64)
    out_z_nosl = np.empty(max_n, np.float64)
    out_v_sl1 = np.empty(max_n, np.float64)
    out_v_sl2 = np.empty(max_n, np.float64)
    out_v_cut1 = np.empty(max_n, np.float64)
    out_hit_nosl = np.empty(max_n, np.int8)

    n = 0
    t = lo
    d_frac = depth_bps * 1e-4
    while t < hi:
        if not warm_ok[t]:
            t += 1
            continue
        o0 = O[t]
        h0 = H[t]
        l0 = L[t]
        c0 = C[t]
        if not (o0 > 0.0 and h0 >= l0 and l0 > 0.0 and c0 > 0.0):
            t += 1
            continue
        if t + ttl_bars + 2 >= nbar:
            break

        p_bid = o0 * (1.0 - d_frac)
        p_ask = o0 * (1.0 + d_frac)
        hit_b = l0 < p_bid
        hit_a = h0 > p_ask
        if not (hit_b or hit_a):
            t += 1
            continue

        # Worst-case double-hit tiebreak: adverse side fills
        if hit_b and hit_a:
            side = 1 if c0 < o0 else -1
        elif hit_b:
            side = 1
        else:
            side = -1

        fill_px = p_bid if side == 1 else p_ask
        tp_px = fill_px + tp_frac * (o0 - fill_px)

        v_nosl, ex_nosl, hit_nosl = _eval_exit_path(
            t, side, fill_px, tp_px, ttl_bars, 0.0, H, L, C, fee_vip0_pas, fee_vip0_fb
        )
        z_nosl, _, _ = _eval_exit_path(
            t, side, fill_px, tp_px, ttl_bars, 0.0, H, L, C, fee_zero_pas, fee_zero_fb
        )
        v_sl1, ex_sl1, _ = _eval_exit_path(
            t, side, fill_px, tp_px, ttl_bars, sl1_bps, H, L, C, fee_vip0_pas, fee_vip0_fb
        )
        v_sl2, ex_sl2, _ = _eval_exit_path(
            t, side, fill_px, tp_px, ttl_bars, sl2_bps, H, L, C, fee_vip0_pas, fee_vip0_fb
        )

        # Conservative early-knife-cut exit at close[t+1] (full 1-minute reaction delay after close[t])
        c1 = C[t + 1]
        if side == 1:
            g_cut1 = 1e4 * (c1 - fill_px) / fill_px
        else:
            g_cut1 = 1e4 * (fill_px - c1) / fill_px
        v_cut1 = g_cut1 - fee_vip0_fb

        out_t[n] = t
        out_sd[n] = side
        out_fill[n] = fill_px
        out_exbar_nosl[n] = ex_nosl
        out_exbar_sl1[n] = ex_sl1
        out_exbar_sl2[n] = ex_sl2
        out_v_nosl[n] = v_nosl
        out_z_nosl[n] = z_nosl
        out_v_sl1[n] = v_sl1
        out_v_sl2[n] = v_sl2
        out_v_cut1[n] = v_cut1
        out_hit_nosl[n] = hit_nosl
        n += 1

        # Strictly non-overlapping per symbol: advance past longest exit
        t = ex_nosl + 1

    return (
        out_t[:n], out_sd[:n], out_fill[:n],
        out_exbar_nosl[:n], out_exbar_sl1[:n], out_exbar_sl2[:n],
        out_v_nosl[:n], out_z_nosl[:n], out_v_sl1[:n], out_v_sl2[:n],
        out_v_cut1[:n], out_hit_nosl[:n]
    )


def _rolling_mean_causal(arr2d: np.ndarray, win: int) -> np.ndarray:
    """Strictly causal rolling mean over [t - win, t - 1] (zero bar-t leakage)."""
    ns, nbar = arr2d.shape
    out = np.full((ns, nbar), np.nan, np.float32)
    valid = np.isfinite(arr2d)
    cs = np.concatenate([np.zeros((ns, 1), np.float64), np.cumsum(np.where(valid, arr2d, 0.0), axis=1)], axis=1)
    cc = np.concatenate([np.zeros((ns, 1), np.int32), np.cumsum(valid.astype(np.int32), axis=1)], axis=1)
    # At index t >= win, window is [t-win .. t-1] -> cs[:, t] - cs[:, t-win]
    cnt = cc[:, win:nbar] - cc[:, :nbar - win]
    sm = cs[:, win:nbar] - cs[:, :nbar - win]
    min_req = max(1, int(0.6 * win))
    out[:, win:] = np.where(cnt >= min_req, sm / np.maximum(cnt, 1), np.nan).astype(np.float32)
    return out


def _rolling_std_causal(arr2d: np.ndarray, win: int) -> np.ndarray:
    """Strictly causal rolling std over [t - win, t - 1]."""
    m1 = _rolling_mean_causal(arr2d, win).astype(np.float64)
    m2 = _rolling_mean_causal(arr2d * arr2d, win).astype(np.float64)
    var = np.maximum(m2 - m1 * m1, 1e-12)
    return np.sqrt(var).astype(np.float32)


def _rolling_max_min_causal(arr2d: np.ndarray, win: int):
    """Fast chunked causal rolling max & min over [t-win .. t-1] using stride blocks (15m resolution)."""
    ns, nbar = arr2d.shape
    # Exact causal via numpy sliding_window_view on padded array is fast for 36 x 263k if done in chunks of 16 bars?
    # Even simpler and exact: downsample-free causal loop in numba!
    return _numba_roll_max_min(arr2d, win)


@njit(cache=True)
def _numba_roll_max_min(arr2d, win):
    ns, nbar = arr2d.shape
    rmax = np.full((ns, nbar), np.nan, np.float32)
    rmin = np.full((ns, nbar), np.nan, np.float32)
    for s in range(ns):
        # Monotonic deque for O(N) exact rolling max/min
        dq_max = np.empty(nbar, np.int64)
        dq_min = np.empty(nbar, np.int64)
        h_max = 0
        t_max = 0
        h_min = 0
        t_min = 0
        for t in range(nbar):
            if t >= win:
                while h_max < t_max and dq_max[h_max] < t - win:
                    h_max += 1
                while h_min < t_min and dq_min[h_min] < t - win:
                    h_min += 1
                if h_max < t_max:
                    rmax[s, t] = arr2d[s, dq_max[h_max]]
                if h_min < t_min:
                    rmin[s, t] = arr2d[s, dq_min[h_min]]
            v = arr2d[s, t]
            if np.isfinite(v) and v > 0.0:
                while t_max > h_max and arr2d[s, dq_max[t_max - 1]] <= v:
                    t_max -= 1
                dq_max[t_max] = t
                t_max += 1
                while t_min > h_min and arr2d[s, dq_min[t_min - 1]] >= v:
                    t_min -= 1
                dq_min[t_min] = t
                t_min += 1
    return rmax, rmin


@njit(cache=True)
def _consec_signed_bars(O, C):
    """At bar t, count consecutive red (<0) or green (>0) bars ending strictly at t-1."""
    ns, nbar = O.shape
    out = np.zeros((ns, nbar), np.float32)
    for s in range(ns):
        streak = 0.0
        for t in range(1, nbar):
            out[s, t] = streak
            if C[s, t] > O[s, t]:
                streak = streak + 1.0 if streak > 0 else 1.0
            elif C[s, t] < O[s, t]:
                streak = streak - 1.0 if streak < 0 else -1.0
            else:
                streak = 0.0
    return out


def precompute_panel_cache(ds: dict, cfg: dict, log_fn=print) -> dict:
    """Precompute all strictly causal (<= t-1) market panels once across the 36-symbol universe."""
    O, H, L, C, TV = ds["O"], ds["H"], ds["L"], ds["C"], ds["TV"]
    ns, nbar = O.shape
    btc_idx = ds["btc_idx"]
    warmup_bars = int(cfg["universe"].get("warmup_days", 14)) * 1440

    valid = np.isfinite(O) & (O > 0) & (H >= L) & (L > 0) & (C > 0)
    warm_ok = np.zeros((ns, nbar), np.bool_)
    for s in range(ns):
        nz = np.nonzero(valid[s])[0]
        if len(nz) > warmup_bars:
            warm_ok[s, nz[0] + warmup_bars:] = True

    lc = np.log(np.where(valid, C.astype(np.float64), np.nan))
    hl_bps = np.where(valid, 1e4 * (H - L) / np.maximum(O, 1e-12), np.nan).astype(np.float32)
    body_bps = np.where(valid, 1e4 * (C - O) / np.maximum(O, 1e-12), np.nan).astype(np.float32)
    ret1m_raw = np.full((ns, nbar), np.nan, np.float32)
    ret1m_raw[:, 1:] = (1e4 * (lc[:, 1:] - lc[:, :-1])).astype(np.float32)

    def causal_ret(h: int) -> np.ndarray:
        """Return over [t-1-h .. t-1] in bps (strictly <= t-1)."""
        arr = np.full((ns, nbar), np.nan, np.float32)
        arr[:, h + 1:] = (1e4 * (lc[:, h:-1] - lc[:, :-h - 1])).astype(np.float32)
        return arr

    log_fn("Precomputing causal multi-horizon returns, ATRs, turnover & cross-sectional panels...")
    r1m = causal_ret(1)
    r5m = causal_ret(5)
    r15m = causal_ret(15)
    r60m = causal_ret(60)
    r240m = causal_ret(240)
    r1440m = causal_ret(1440)

    atr15 = _rolling_mean_causal(hl_bps, 15)
    atr60 = _rolling_mean_causal(hl_bps, 60)
    atr240 = _rolling_mean_causal(hl_bps, 240)
    atr1440 = _rolling_mean_causal(hl_bps, 1440)

    c_mean60 = _rolling_mean_causal(C, 60)
    c_std60 = _rolling_std_causal(C, 60)
    c_mean240 = _rolling_mean_causal(C, 240)
    c_std240 = _rolling_std_causal(C, 240)
    c_prev = np.full((ns, nbar), np.nan, np.float32)
    c_prev[:, 1:] = C[:, :-1]
    z60 = np.clip((c_prev - c_mean60) / np.maximum(c_std60, 1e-8), -10.0, 10.0).astype(np.float32)
    z240 = np.clip((c_prev - c_mean240) / np.maximum(c_std240, 1e-8), -10.0, 10.0).astype(np.float32)

    hi240, lo240 = _rolling_max_min_causal(H, 240)[0], _rolling_max_min_causal(L, 240)[1]
    dd240 = np.where(hi240 > 0, 1e4 * (c_prev - hi240) / hi240, np.nan).astype(np.float32)
    rl240 = np.where(lo240 > 0, 1e4 * (c_prev - lo240) / lo240, np.nan).astype(np.float32)
    consec = _consec_signed_bars(O, C)

    tv_safe = np.where(valid & np.isfinite(TV) & (TV >= 0), TV, np.nan).astype(np.float32)
    tv5 = _rolling_mean_causal(tv_safe, 5)
    tv15 = _rolling_mean_causal(tv_safe, 15)
    tv60 = _rolling_mean_causal(tv_safe, 60)
    tv240 = _rolling_mean_causal(tv_safe, 240)
    tv1440 = _rolling_mean_causal(tv_safe, 1440)
    log_tv_1m = np.log1p(np.maximum(np.nan_to_num(tv_safe, nan=0.0), 0.0)).astype(np.float32)
    log_tv_1440_m = _rolling_mean_causal(log_tv_1m, 1440)

    # Cross-sectional liquidity rank per bar (causal from tv1440)
    tv_rank = np.zeros((ns, nbar), np.float32)
    order = np.argsort(np.nan_to_num(tv1440, nan=-1.0), axis=0)
    ranks = np.empty_like(order, dtype=np.float32)
    cols = np.arange(nbar)[None, :]
    ranks[order, cols] = np.arange(ns, dtype=np.float32)[:, None] / max(ns - 1, 1)
    tv_rank[:] = ranks

    # Cross-sectional market stress (strictly <= t-1)
    cs_frac_down_5m = np.nanmean((r5m < 0).astype(np.float32), axis=0)
    cs_frac_down_15m = np.nanmean((r15m < 0).astype(np.float32), axis=0)
    cs_frac_down_60m = np.nanmean((r60m < 0).astype(np.float32), axis=0)
    cs_med_r15m = np.nanmedian(r15m, axis=0).astype(np.float32)
    cs_disp_15m = np.nanstd(r15m, axis=0).astype(np.float32)
    cs_med_ret1m_raw = np.nanmedian(ret1m_raw, axis=0).astype(np.float32)

    # Recent deep wick counts across all 36 symbols (bar-level <= t-1)
    # Count how many symbols had |low/open - 1| >= 120 bps or |high/open - 1| >= 120 bps in bars <= t-1
    wick120_bar = (
        valid & (
            ((O - L) / np.maximum(O, 1e-12) >= 0.012) |
            ((H - O) / np.maximum(O, 1e-12) >= 0.012)
        )
    ).sum(axis=0).astype(np.float32)
    cs_w = np.concatenate([[0.0], np.cumsum(wick120_bar)])
    recent_w5 = np.zeros(nbar, np.float32)
    recent_w15 = np.zeros(nbar, np.float32)
    recent_w60 = np.zeros(nbar, np.float32)
    recent_w5[5:] = cs_w[5:-1] - cs_w[:-6]
    recent_w15[15:] = cs_w[15:-1] - cs_w[:-16]
    recent_w60[60:] = cs_w[60:-1] - cs_w[:-61]

    # Calendar features from bar index & t0_ms
    ts_sec = (ds["t0_ms"] // 1000) + np.arange(nbar, dtype=np.int64) * 60
    hour = ((ts_sec % 86400) / 3600.0).astype(np.float32)
    dow = (((ts_sec // 86400) + 3) % 7).astype(np.float32)  # 1970-01-01 was Thursday (3)
    hour_sin = np.sin(2.0 * np.pi * hour / 24.0).astype(np.float32)
    hour_cos = np.cos(2.0 * np.pi * hour / 24.0).astype(np.float32)
    dow_sin = np.sin(2.0 * np.pi * dow / 7.0).astype(np.float32)
    dow_cos = np.cos(2.0 * np.pi * dow / 7.0).astype(np.float32)

    # Bar-t raw returns across CS for post-fill features (strictly observed at close[t])
    bar_ret_bps = body_bps
    cs_med_bar_ret = np.nanmedian(bar_ret_bps, axis=0).astype(np.float32)

    return {
        "warm_ok": warm_ok, "btc_idx": btc_idx,
        "O": O, "H": H, "L": L, "C": C, "TV": tv_safe,
        "hl_bps": hl_bps, "body_bps": body_bps, "ret1m_raw": ret1m_raw,
        "r1m": r1m, "r5m": r5m, "r15m": r15m, "r60m": r60m, "r240m": r240m, "r1440m": r1440m,
        "atr15": atr15, "atr60": atr60, "atr240": atr240, "atr1440": atr1440,
        "z60": z60, "z240": z240, "dd240": dd240, "rl240": rl240, "consec": consec,
        "tv5": tv5, "tv15": tv15, "tv60": tv60, "tv240": tv240, "tv1440": tv1440,
        "log_tv_1m": log_tv_1m, "log_tv_1440_m": log_tv_1440_m, "tv_rank": tv_rank,
        "cs_frac_down_5m": cs_frac_down_5m, "cs_frac_down_15m": cs_frac_down_15m,
        "cs_frac_down_60m": cs_frac_down_60m, "cs_med_r15m": cs_med_r15m, "cs_disp_15m": cs_disp_15m,
        "cs_med_ret1m_raw": cs_med_ret1m_raw,
        "recent_w5": recent_w5, "recent_w15": recent_w15, "recent_w60": recent_w60,
        "hour_sin": hour_sin, "hour_cos": hour_cos, "dow_sin": dow_sin, "dow_cos": dow_cos,
        "cs_med_bar_ret": cs_med_bar_ret,
    }


def extract_depth_dataset(ds: dict, cache: dict, cfg: dict, depth_bps: float) -> dict:
    """Extract all events, pre-trade features (<=t-1), post-fill features (<=close[t]), and 60-bar tensors."""
    O, H, L, C = cache["O"], cache["H"], cache["L"], cache["C"]
    warm_ok = cache["warm_ok"]
    ns, nbar = O.shape
    btc = cache["btc_idx"]
    strat = cfg["strategy"]
    costs = strat["costs"]
    tp_frac = float(strat["tp_frac"])
    ttl_bars = int(strat["ttl_bars"])
    sl_vals = [x for x in strat["sl_bps_grid"] if x is not None]
    sl1 = float(sl_vals[0]) if len(sl_vals) >= 1 else 250.0
    sl2 = float(sl_vals[1]) if len(sl_vals) >= 2 else 400.0
    seq_len = int(cfg["ml"]["seq_len"])

    splits = ds["splits"]
    all_t, all_sym, all_sd, all_fill = [], [], [], []
    all_ex_nosl, all_ex_sl1, all_ex_sl2 = [], [], []
    all_v_nosl, all_z_nosl, all_v_sl1, all_v_sl2, all_v_cut1, all_hit = [], [], [], [], [], []
    all_split_id = []  # 0=train, 1=val, 2=test

    for sp_id, sp_name in enumerate(("train", "val", "test")):
        lo, hi = splits[sp_name]
        lo = max(lo, seq_len + 1445)
        for s in range(ns):
            res = _extract_symbol_events(
                lo, hi, O[s], H[s], L[s], C[s], warm_ok[s],
                depth_bps, tp_frac, ttl_bars,
                float(costs["vip0_passive_rt_bps"]), float(costs["vip0_fallback_rt_bps"]),
                float(costs["zero_passive_rt_bps"]), float(costs["zero_fallback_rt_bps"]),
                sl1, sl2,
            )
            ot = res[0]
            if len(ot) == 0:
                continue
            all_t.append(ot)
            all_sym.append(np.full(len(ot), s, np.int16))
            all_sd.append(res[1])
            all_fill.append(res[2])
            all_ex_nosl.append(res[3])
            all_ex_sl1.append(res[4])
            all_ex_sl2.append(res[5])
            all_v_nosl.append(res[6])
            all_z_nosl.append(res[7])
            all_v_sl1.append(res[8])
            all_v_sl2.append(res[9])
            all_v_cut1.append(res[10])
            all_hit.append(res[11])
            all_split_id.append(np.full(len(ot), sp_id, np.int8))

    if not all_t:
        raise RuntimeError(f"Zero events extracted at depth={depth_bps}")

    ev_t = np.concatenate(all_t)
    ev_sym = np.concatenate(all_sym)
    ev_sd = np.concatenate(all_sd)
    ev_fill = np.concatenate(all_fill)
    ex_nosl = np.concatenate(all_ex_nosl)
    ex_sl1 = np.concatenate(all_ex_sl1)
    ex_sl2 = np.concatenate(all_ex_sl2)
    v_nosl = np.concatenate(all_v_nosl)
    z_nosl = np.concatenate(all_z_nosl)
    v_sl1 = np.concatenate(all_v_sl1)
    v_sl2 = np.concatenate(all_v_sl2)
    v_cut1 = np.concatenate(all_v_cut1)
    hit_nosl = np.concatenate(all_hit)
    split_id = np.concatenate(all_split_id)

    # Sort chronologically (tie-break deterministically by symbol)
    order = np.lexsort((ev_sym, ev_t))
    ev_t = ev_t[order]
    ev_sym = ev_sym[order]
    ev_sd = ev_sd[order]
    ev_fill = ev_fill[order]
    ex_nosl = ex_nosl[order]
    ex_sl1 = ex_sl1[order]
    ex_sl2 = ex_sl2[order]
    v_nosl = v_nosl[order]
    z_nosl = z_nosl[order]
    v_sl1 = v_sl1[order]
    v_sl2 = v_sl2[order]
    v_cut1 = v_cut1[order]
    hit_nosl = hit_nosl[order]
    split_id = split_id[order]

    N = len(ev_t)
    s_idx = ev_sym
    t_idx = ev_t
    sd_f = ev_sd.astype(np.float32)

    # Build X_pre (strictly <= t-1)
    def g2(name):
        return cache[name][s_idx, t_idx].astype(np.float32)

    def g1(name):
        return cache[name][t_idx].astype(np.float32)

    def gbtc(name):
        return cache[name][btc, t_idx].astype(np.float32)

    r1m = g2("r1m")
    r5m = g2("r5m")
    r15m = g2("r15m")
    r60m = g2("r60m")
    r240m = g2("r240m")
    r1440m = g2("r1440m")
    atr15 = g2("atr15")
    atr60 = g2("atr60")
    atr240 = g2("atr240")
    atr1440 = g2("atr1440")
    tv5 = g2("tv5")
    tv15 = g2("tv15")
    tv60 = g2("tv60")
    tv240 = g2("tv240")
    tv1440 = g2("tv1440")
    btc_r5 = gbtc("r5m")
    btc_r15 = gbtc("r15m")
    btc_r60 = gbtc("r60m")
    btc_r240 = gbtc("r240m")
    btc_atr15 = gbtc("atr15")
    btc_atr60 = gbtc("atr60")
    btc_atr240 = gbtc("atr240")

    X_pre = np.column_stack([
        (ev_sd == 1).astype(np.float32),
        r1m, r5m, r15m, r60m, r240m, r1440m,
        sd_f * r5m, sd_f * r15m, sd_f * r60m, sd_f * r240m,
        atr15, atr60, atr240,
        atr15 / np.maximum(atr240, 1.0),
        atr60 / np.maximum(atr1440, 1.0),
        depth_bps / np.maximum(atr60, 1.0),
        depth_bps / np.maximum(atr240, 1.0),
        g2("z60"), g2("z240"),
        g2("dd240"), g2("rl240"),
        sd_f * g2("consec"),
        np.log1p(np.maximum(tv60, 0.0)),
        np.log1p(np.maximum(tv1440, 0.0)),
        np.log1p(np.maximum(tv5, 0.0)) - np.log1p(np.maximum(tv60, 0.0)),
        np.log1p(np.maximum(tv15, 0.0)) - np.log1p(np.maximum(tv240, 0.0)),
        g2("tv_rank"),
        btc_r5, btc_r15, btc_r60, btc_r240,
        np.abs(btc_r15), btc_atr60,
        btc_atr15 / np.maximum(btc_atr240, 1.0),
        sd_f * btc_r15,
        g1("cs_frac_down_5m"), g1("cs_frac_down_15m"), g1("cs_frac_down_60m"),
        g1("cs_med_r15m"), g1("cs_disp_15m"),
        r15m - btc_r15, r60m - btc_r60,
        g1("recent_w5"), g1("recent_w15"), g1("recent_w60"),
        g1("hour_sin"), g1("hour_cos"), g1("dow_sin"), g1("dow_cos"),
    ]).astype(np.float32)
    X_pre = np.nan_to_num(X_pre, nan=0.0, posinf=0.0, neginf=0.0)
    assert X_pre.shape[1] == len(PRE_FEATURE_NAMES)

    # Build X_post_extra (observed at close[t], strictly for post-fill t+1 early-knife-cut!)
    # Count simultaneous fills on exact same bar t
    bar_counts = np.bincount(ev_t, minlength=nbar)
    sim_same_bar = bar_counts[ev_t].astype(np.float32)
    bar_counts_long = np.bincount(ev_t[ev_sd == 1], minlength=nbar)
    bar_counts_short = np.bincount(ev_t[ev_sd == -1], minlength=nbar)
    sim_same_side = np.where(ev_sd == 1, bar_counts_long[ev_t], bar_counts_short[ev_t]).astype(np.float32)

    o_t = O[s_idx, t_idx].astype(np.float64)
    h_t = H[s_idx, t_idx].astype(np.float64)
    l_t = L[s_idx, t_idx].astype(np.float64)
    c_t = C[s_idx, t_idx].astype(np.float64)
    tv_t = np.nan_to_num(cache["TV"][s_idx, t_idx], nan=0.0).astype(np.float64)
    rebound_bps = np.where(
        ev_sd == 1,
        1e4 * (c_t - ev_fill) / ev_fill,
        1e4 * (ev_fill - c_t) / ev_fill,
    )
    overshoot_bps = np.where(
        ev_sd == 1,
        1e4 * (ev_fill - l_t) / ev_fill,
        1e4 * (h_t - ev_fill) / ev_fill,
    )
    rng_t = np.maximum(h_t - l_t, 1e-12)
    wick_ratio = np.where(
        ev_sd == 1,
        (np.minimum(o_t, c_t) - l_t) / rng_t,
        (h_t - np.maximum(o_t, c_t)) / rng_t,
    )
    body_dir_bps = sd_f * (1e4 * (c_t - o_t) / np.maximum(o_t, 1e-12))

    X_post_extra = np.column_stack([
        sim_same_bar,
        sim_same_side,
        cache["body_bps"][btc, t_idx],
        cache["hl_bps"][btc, t_idx],
        cache["cs_med_bar_ret"][t_idx],
        rebound_bps,
        overshoot_bps,
        np.log1p(np.maximum(tv_t, 0.0)) - np.log1p(np.maximum(tv60, 0.0)),
        wick_ratio,
        body_dir_bps,
    ]).astype(np.float32)
    X_post_extra = np.nan_to_num(X_post_extra, nan=0.0, posinf=0.0, neginf=0.0)
    assert X_post_extra.shape[1] == len(POST_EXTRA_NAMES)
    X_post = np.concatenate([X_pre, X_post_extra], axis=1)

    # Build 60-bar sequence tensor X_seq [N, 8, seq_len] strictly over [t - seq_len .. t - 1]
    X_seq = np.zeros((N, 8, seq_len), np.float32)
    ret1m = np.nan_to_num(cache["ret1m_raw"], nan=0.0)
    hl1m = np.nan_to_num(cache["hl_bps"], nan=0.0)
    body1m = np.nan_to_num(cache["body_bps"], nan=0.0)
    ltv1m = np.nan_to_num(cache["log_tv_1m"] - np.nan_to_num(cache["log_tv_1440_m"], nan=0.0), nan=0.0)
    btc_ret1m = ret1m[btc]
    btc_hl1m = hl1m[btc]
    cs_ret1m = np.nan_to_num(cache["cs_med_ret1m_raw"], nan=0.0)

    for i in range(N):
        s = int(s_idx[i])
        t = int(t_idx[i])
        a = t - seq_len
        b = t  # exclusive -> strictly [t-seq_len .. t-1]!
        X_seq[i, 0] = np.clip(ret1m[s, a:b] / 50.0, -10.0, 10.0)
        X_seq[i, 1] = np.clip(hl1m[s, a:b] / 50.0, 0.0, 15.0)
        X_seq[i, 2] = np.clip(body1m[s, a:b] / 50.0, -10.0, 10.0)
        X_seq[i, 3] = np.clip(ltv1m[s, a:b], -6.0, 6.0)
        X_seq[i, 4] = np.clip(btc_ret1m[a:b] / 30.0, -10.0, 10.0)
        X_seq[i, 5] = np.clip(btc_hl1m[a:b] / 30.0, 0.0, 15.0)
        X_seq[i, 6] = np.clip(cs_ret1m[a:b] / 30.0, -10.0, 10.0)
        X_seq[i, 7] = float(ev_sd[i])

    return {
        "depth_bps": depth_bps,
        "sl1_bps": sl1,
        "sl2_bps": sl2,
        "t": ev_t,
        "sym": ev_sym,
        "side": ev_sd,
        "ex_nosl": ex_nosl,
        "ex_sl1": ex_sl1,
        "ex_sl2": ex_sl2,
        "v_nosl": v_nosl,
        "z_nosl": z_nosl,
        "v_sl1": v_sl1,
        "v_sl2": v_sl2,
        "v_cut1": v_cut1,
        "hit_nosl": hit_nosl,
        "split_id": split_id,
        "X_pre": X_pre,
        "X_post": X_post,
        "X_seq": X_seq,
    }
