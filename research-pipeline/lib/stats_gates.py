"""Statistical significance tests (24h daily-block bootstrap + paired ML-lift) and portfolio risk simulator."""
import math
import numpy as np


def daily_block_bootstrap(t_bars: np.ndarray, vals: np.ndarray, n_boot: int = 4000, seed: int = 42) -> dict:
    """24-hour calendar-day block bootstrap for mean trade return (bps)."""
    n = len(vals)
    if n == 0:
        return {"mean": 0.0, "ci95_lo": 0.0, "ci95_hi": 0.0, "p_le_0": 1.0, "n_days": 0}
    days = (t_bars // 1440).astype(np.int64)
    uniq, inv = np.unique(days, return_inverse=True)
    nd = len(uniq)
    d_sum = np.bincount(inv, weights=vals, minlength=nd).astype(np.float64)
    d_cnt = np.bincount(inv, minlength=nd).astype(np.float64)
    mean_v = float(vals.mean())
    if nd < 3:
        return {"mean": round(mean_v, 3), "ci95_lo": round(mean_v, 3), "ci95_hi": round(mean_v, 3),
                "p_le_0": 1.0 if mean_v <= 0 else 0.0, "n_days": int(nd)}

    rng = np.random.default_rng(seed)
    idx = rng.integers(0, nd, size=(n_boot, nd))
    bs_sum = d_sum[idx].sum(axis=1)
    bs_cnt = np.maximum(d_cnt[idx].sum(axis=1), 1.0)
    bs_mean = bs_sum / bs_cnt
    lo, hi = np.quantile(bs_mean, [0.025, 0.975])
    p_le_0 = float(np.mean(bs_mean <= 0.0))
    return {
        "mean": round(mean_v, 3),
        "ci95_lo": round(float(lo), 3),
        "ci95_hi": round(float(hi), 3),
        "p_le_0": round(p_le_0, 4),
        "n_days": int(nd),
    }


def paired_ml_lift_bootstrap(
    all_t: np.ndarray,
    base_vals: np.ndarray,
    ml_mask: np.ndarray,
    ml_vals: np.ndarray,
    n_boot: int = 4000,
    seed: int = 123,
) -> dict:
    """Paired 24h daily-block bootstrap testing whether ML beats Zero-Fit baseline on the exact same days."""
    if len(all_t) == 0 or ml_mask.sum() == 0:
        return {"delta_mean_bps": 0.0, "ci95_lo": 0.0, "ci95_hi": 0.0, "p_lift_le_0": 1.0}
    days = (all_t // 1440).astype(np.int64)
    uniq, inv = np.unique(days, return_inverse=True)
    nd = len(uniq)
    b_sum = np.bincount(inv, weights=base_vals, minlength=nd).astype(np.float64)
    b_cnt = np.bincount(inv, minlength=nd).astype(np.float64)
    m_sum = np.bincount(inv, weights=np.where(ml_mask, ml_vals, 0.0), minlength=nd).astype(np.float64)
    m_cnt = np.bincount(inv, weights=ml_mask.astype(np.float64), minlength=nd).astype(np.float64)

    obs_delta = float(ml_vals[ml_mask].mean() - base_vals.mean())
    if nd < 3:
        return {"delta_mean_bps": round(obs_delta, 3), "ci95_lo": round(obs_delta, 3),
                "ci95_hi": round(obs_delta, 3), "p_lift_le_0": 1.0 if obs_delta <= 0 else 0.0}

    rng = np.random.default_rng(seed)
    idx = rng.integers(0, nd, size=(n_boot, nd))
    bm = b_sum[idx].sum(axis=1) / np.maximum(b_cnt[idx].sum(axis=1), 1.0)
    mc = m_cnt[idx].sum(axis=1)
    mm = np.where(mc > 0, m_sum[idx].sum(axis=1) / np.maximum(mc, 1.0), 0.0)
    diff = mm - bm
    lo, hi = np.quantile(diff, [0.025, 0.975])
    return {
        "delta_mean_bps": round(obs_delta, 3),
        "ci95_lo": round(float(lo), 3),
        "ci95_hi": round(float(hi), 3),
        "p_lift_le_0": round(float(np.mean(diff <= 0.0)), 4),
    }


def evaluate_trade_metrics(
    t_bars: np.ndarray,
    syms: np.ndarray,
    vals: np.ndarray,
    test_half_months: list,
    n_boot: int = 4000,
    seed: int = 42,
) -> dict:
    """Compute trade-level mean, win rate, ex-best-symbol, ex-best-day, half-months, and 24h block CI."""
    n = len(vals)
    if n == 0:
        return {
            "n_trades": 0, "n_symbols": 0, "mean_bps": 0.0, "median_bps": 0.0,
            "win_rate": 0.0, "worst_trade_bps": 0.0, "ci95_lo": 0.0, "ci95_hi": 0.0,
            "p_le_0": 1.0, "ex_best_sym_bps": 0.0, "ex_best_day_bps": 0.0,
            "pos_symbols": 0, "pos_half_months": 0, "half_months": {},
        }

    bb = daily_block_bootstrap(t_bars, vals, n_boot=n_boot, seed=seed)

    # Ex-best-symbol
    usym, sinv = np.unique(syms, return_inverse=True)
    sym_tot = np.bincount(sinv, weights=vals, minlength=len(usym))
    pos_syms = int(np.sum(sym_tot > 0))
    if len(usym) > 1:
        best_s = usym[int(np.argmax(sym_tot))]
        ex_best_sym = float(vals[syms != best_s].mean()) if np.any(syms != best_s) else 0.0
    else:
        ex_best_sym = 0.0

    # Ex-best-day
    days = (t_bars // 1440).astype(np.int64)
    uday, dinv = np.unique(days, return_inverse=True)
    day_tot = np.bincount(dinv, weights=vals, minlength=len(uday))
    if len(uday) > 1:
        best_d = uday[int(np.argmax(day_tot))]
        ex_best_day = float(vals[days != best_d].mean()) if np.any(days != best_d) else 0.0
    else:
        ex_best_day = 0.0

    # Half-months (only relevant for test, harmless elsewhere)
    hm_out = {}
    pos_hm = 0
    for hname, hlo, hhi in test_half_months:
        m = (t_bars >= hlo) & (t_bars < hhi)
        if np.any(m):
            mv = float(vals[m].mean())
            hm_out[hname] = {"n": int(m.sum()), "mean_bps": round(mv, 2)}
            if mv > 0:
                pos_hm += 1
        else:
            hm_out[hname] = {"n": 0, "mean_bps": 0.0}

    return {
        "n_trades": int(n),
        "n_symbols": int(len(usym)),
        "pos_symbols": pos_syms,
        "mean_bps": round(float(vals.mean()), 2),
        "median_bps": round(float(np.median(vals)), 2),
        "win_rate": round(float(np.mean(vals > 0.0)), 4),
        "worst_trade_bps": round(float(vals.min()), 1),
        "ci95_lo": round(bb["ci95_lo"], 2),
        "ci95_hi": round(bb["ci95_hi"], 2),
        "p_le_0": bb["p_le_0"],
        "ex_best_sym_bps": round(ex_best_sym, 2),
        "ex_best_day_bps": round(ex_best_day, 2),
        "pos_half_months": pos_hm,
        "half_months": hm_out,
    }


def simulate_portfolio(
    t_bars: np.ndarray,
    ex_bars: np.ndarray,
    syms: np.ndarray,
    net_bps: np.ndarray,
    scores: np.ndarray,
    split_lo: int,
    split_hi: int,
    max_concurrent: int = 4,
    leverage: float = 1.0,
    initial_capital: float = 1000.0,
    live_scale: float = 189.0,
) -> dict:
    """Chronological concurrency-capped portfolio equity simulator.

    Rules:
      - At most `max_concurrent` positions open simultaneously across all 36 symbols, and at most 1 per symbol.
      - If multiple candidate fills occur on the exact same bar `t`, sort by `scores` descending (deterministic
        tiebreak by symbol id) and admit up to free slots.
      - Each admitted trade allocates `leverage / max_concurrent` of current equity (e.g. 25% at 1x, 50% at 2x).
      - PnL is realized at `ex_bar` into the daily return bucket `ex_bar // 1440`.
    """
    n = len(t_bars)
    start_day = split_lo // 1440
    end_day = max(start_day, (split_hi - 1) // 1440)
    n_cal_days = (end_day - start_day) + 1

    if n == 0:
        return {
            "admitted_trades": 0, "skipped_by_cap": 0,
            "total_return_pct": 0.0, "cagr_pct": 0.0,
            "ann_sharpe": 0.0, "max_dd_pct": 0.0, "calmar": 0.0,
            "worst_day_pct": 0.0, "profit_factor": 0.0, "win_rate": 0.0,
            "end_equity_1000": initial_capital, "end_equity_189": live_scale,
            "daily_p_le_0": 1.0, "daily_ci95_lo_pct": 0.0,
            "admitted_mask": np.zeros(0, np.bool_),
        }

    # Group by entry bar t chronologically, within same bar sort by score descending
    order = np.lexsort((syms, -scores, t_bars))
    active = []  # list of (exit_bar, sym, dollar_pnl_frac_slot)
    equity = initial_capital
    peak = initial_capital
    max_dd = 0.0
    slot_w = leverage / float(max_concurrent)

    admitted_mask = np.zeros(n, np.bool_)
    daily_pnl = np.zeros(n_cal_days, np.float64)
    daily_eq_start = np.full(n_cal_days, initial_capital, np.float64)
    admitted_rets = []
    skipped = 0

    def settle_up_to(curr_bar: int):
        nonlocal equity, peak, max_dd, active
        still = []
        # Settle in chronological exit_bar order
        exiting = [a for a in active if a[0] <= curr_bar]
        still = [a for a in active if a[0] > curr_bar]
        exiting.sort(key=lambda x: x[0])
        for ex_b, _s, pnl_usd in exiting:
            equity = max(1.0, equity + pnl_usd)
            if equity > peak:
                peak = equity
            dd = (peak - equity) / peak
            if dd > max_dd:
                max_dd = dd
            d_idx = min(max(0, int(ex_b // 1440) - start_day), n_cal_days - 1)
            daily_pnl[d_idx] += pnl_usd
        active = still

    last_day_idx = 0
    for idx in order:
        tb = int(t_bars[idx])
        eb = int(ex_bars[idx])
        s = int(syms[idx])
        settle_up_to(tb)

        d_now = min(max(0, (tb // 1440) - start_day), n_cal_days - 1)
        while last_day_idx <= d_now:
            daily_eq_start[last_day_idx] = equity
            last_day_idx += 1

        # Enforce hard concurrency cap and 1-per-symbol cap
        if len(active) >= max_concurrent or any(a[1] == s for a in active):
            skipped += 1
            continue

        admitted_mask[idx] = True
        trade_ret = float(net_bps[idx]) * 1e-4
        pnl_usd = equity * slot_w * trade_ret
        admitted_rets.append(trade_ret * slot_w)
        active.append((eb, s, pnl_usd))

    # Settle all remaining open trades
    settle_up_to(10**12)
    while last_day_idx < n_cal_days:
        daily_eq_start[last_day_idx] = equity
        last_day_idx += 1

    # Compute calendar-day return series (including 0-trade days for honest annualized Sharpe!)
    day_rets = np.zeros(n_cal_days, np.float64)
    eq_run = initial_capital
    for d in range(n_cal_days):
        day_rets[d] = daily_pnl[d] / max(eq_run, 1.0)
        eq_run = max(1.0, eq_run + daily_pnl[d])

    tot_ret = (equity / initial_capital) - 1.0
    ann_factor = 365.0 / max(n_cal_days, 1)
    if equity > 0 and initial_capital > 0:
        log_cagr = min(max(math.log(equity / initial_capital) * ann_factor, -20.0), 6.0)
        cagr = math.exp(log_cagr) - 1.0
    else:
        cagr = -1.0
    sd = float(np.std(day_rets, ddof=1)) if n_cal_days > 1 else 0.0
    ann_sharpe = (float(np.mean(day_rets)) / sd) * math.sqrt(365.0) if sd > 1e-12 else 0.0
    calmar = cagr / max(max_dd, 1e-6) if max_dd > 1e-6 else (10.0 if tot_ret > 0 else 0.0)

    ar = np.array(admitted_rets, dtype=np.float64)
    gains = float(ar[ar > 0].sum()) if len(ar) else 0.0
    losses = float(-ar[ar < 0].sum()) if len(ar) else 0.0
    pf = gains / max(losses, 1e-9) if gains > 0 else 0.0

    # Daily-return bootstrap significance
    rng = np.random.default_rng(77)
    b_idx = rng.integers(0, n_cal_days, size=(4000, n_cal_days))
    b_means = day_rets[b_idx].mean(axis=1)
    d_lo = float(np.quantile(b_means, 0.025))
    d_p = float(np.mean(b_means <= 0.0))

    return {
        "admitted_trades": int(admitted_mask.sum()),
        "skipped_by_cap": int(skipped),
        "total_return_pct": round(100.0 * tot_ret, 2),
        "cagr_pct": round(100.0 * min(cagr, 99.99), 1),
        "ann_sharpe": round(ann_sharpe, 2),
        "max_dd_pct": round(100.0 * max_dd, 2),
        "calmar": round(calmar, 2),
        "worst_day_pct": round(100.0 * float(day_rets.min()), 2),
        "profit_factor": round(pf, 2),
        "win_rate": round(float(np.mean(ar > 0.0)) if len(ar) else 0.0, 4),
        "end_equity_1000": round(equity, 2),
        "end_equity_189": round(live_scale * (equity / initial_capital), 2),
        "daily_p_le_0": round(d_p, 4),
        "daily_ci95_lo_pct": round(100.0 * d_lo, 4),
        "admitted_mask": admitted_mask,
    }
