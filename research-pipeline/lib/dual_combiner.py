"""Clean Strategy B (LD-RSI-R4-01 compliant: NO tight SL, NO 240-combo grid search) + Dual-Strategy (A+B) Combiner."""
import numpy as np
from scipy.stats import pearsonr, spearmanr

from lib.dirA_engine import daily_series_stats
from lib.events_and_features import PRE_FEATURE_NAMES, extract_depth_dataset, precompute_panel_cache
from lib.ml_models import fit_pretrade_suite
from lib.stats_gates import evaluate_trade_metrics, paired_ml_lift_bootstrap, simulate_portfolio


def _portfolio_daily_series(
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
) -> np.ndarray:
    """Return exact calendar-day return series aligned to [split_lo//1440 .. (split_hi-1)//1440]."""
    start_day = split_lo // 1440
    end_day = max(start_day, (split_hi - 1) // 1440)
    ndays = (end_day - start_day) + 1
    if len(t_bars) == 0:
        return np.zeros(ndays, np.float64)

    order = np.lexsort((syms, -scores, t_bars))
    active = []
    equity = initial_capital
    slot_w = leverage / float(max_concurrent)
    daily_pnl = np.zeros(ndays, np.float64)

    def settle(curr_bar: int):
        nonlocal equity, active
        exiting = [a for a in active if a[0] <= curr_bar]
        still = [a for a in active if a[0] > curr_bar]
        exiting.sort(key=lambda x: x[0])
        for ex_b, _s, pnl_usd in exiting:
            equity = max(1.0, equity + pnl_usd)
            d = min(max(0, int(ex_b // 1440) - start_day), ndays - 1)
            daily_pnl[d] += pnl_usd
        active = still

    for idx in order:
        tb = int(t_bars[idx])
        eb = int(ex_bars[idx])
        s = int(syms[idx])
        settle(tb)
        if len(active) >= max_concurrent or any(a[1] == s for a in active):
            continue
        pnl_usd = equity * slot_w * float(net_bps[idx]) * 1e-4
        active.append((eb, s, pnl_usd))
    settle(10**12)

    day_rets = np.zeros(ndays, np.float64)
    eq_run = initial_capital
    for d in range(ndays):
        day_rets[d] = daily_pnl[d] / max(eq_run, 1.0)
        eq_run = max(1.0, eq_run + daily_pnl[d])
    return day_rets


def run_clean_dirB_sleeve(ds_1m: dict, cfg: dict, log_fn=print) -> dict:
    """Run clean Strategy B (LD-RSI-R4-01 compliant: NO tight SL, fixed Top-50% regularized GBDT, max_concurrent=4)."""
    cache = precompute_panel_cache(ds_1m, cfg, log_fn=log_fn)
    va_lo, va_hi = ds_1m["splits"]["val"]
    te_lo, te_hi = ds_1m["splits"]["test"]
    hm = ds_1m["test_half_months"]
    max_conc = int(cfg["portfolio"]["max_concurrent"])

    # Clean, tiny, pre-registered Strategy B candidates (LD-RSI-R4-01: NO tight SL, NO TCN overfitting, fixed Top-50%)
    specs = [
        ("bps_200__both", 200.0, "both"),
        ("bps_200__long_only", 200.0, "long_only"),
        ("bps_120__long_only", 120.0, "long_only"),
    ]
    ev_cache = {}
    for _name, d_bps, _sm in specs:
        if d_bps not in ev_cache:
            ev_cache[d_bps] = extract_depth_dataset(ds_1m, cache, cfg, d_bps)

    ml_cfg_b = dict(cfg["ml"])
    ml_cfg_b["models"] = ["logistic", "lgbm", "histgbdt", "ensemble"]
    ml_cfg_b["tcn_epochs"] = 0  # Disabled per LD-RSI-R4-01 (tabular GBDTs dominate rare events)

    sleeves = {}
    for sname, d_bps, sm in specs:
        ev = ev_cache[d_bps]
        keep = (ev["side"] == 1) if sm == "long_only" else np.ones(len(ev["t"]), np.bool_)
        t, sym, ex, v = ev["t"][keep], ev["sym"][keep], ev["ex_nosl"][keep], ev["v_nosl"][keep]
        sp, X_pre, X_seq = ev["split_id"][keep], ev["X_pre"][keep], ev["X_seq"][keep]
        m_va, m_te = sp == 1, sp == 2

        # Fit regularized tabular suite (tcn_epochs=0 per LD-RSI-R4-01)
        suite = fit_pretrade_suite(X_pre, X_seq, v, sp, PRE_FEATURE_NAMES, ml_cfg_b, log_fn=lambda m: None)

        # Clean fixed Top-50% GBDT Ensemble (lgbm + histgbdt rank average, zero val grid search!)
        def rank01(x):
            o = np.argsort(x, kind="mergesort")
            r = np.empty(len(x), np.float64)
            r[o] = np.linspace(0.0, 1.0, len(x))
            return r

        sc_va = 0.5 * rank01(suite["scores"]["lgbm"]["val"]) + 0.5 * rank01(suite["scores"]["histgbdt"]["val"])
        sc_te = 0.5 * rank01(suite["scores"]["lgbm"]["test"]) + 0.5 * rank01(suite["scores"]["histgbdt"]["test"])
        # Use raw model scores (not rank-on-test!) so threshold frozen from `val` is 100% causal!
        raw_va = 0.5 * suite["scores"]["lgbm"]["val"] + 0.5 * suite["scores"]["histgbdt"]["val"]
        raw_te = 0.5 * suite["scores"]["lgbm"]["test"] + 0.5 * suite["scores"]["histgbdt"]["test"]
        thr50 = float(np.quantile(raw_va, 0.50))
        sel_va = raw_va >= thr50
        sel_te = raw_te >= thr50

        d_va = _portfolio_daily_series(t[m_va][sel_va], ex[m_va][sel_va], sym[m_va][sel_va],
                                       v[m_va][sel_va], raw_va[sel_va], va_lo, va_hi, max_conc, 1.0)
        d_te = _portfolio_daily_series(t[m_te][sel_te], ex[m_te][sel_te], sym[m_te][sel_te],
                                       v[m_te][sel_te], raw_te[sel_te], te_lo, te_hi, max_conc, 1.0)
        tm_te = evaluate_trade_metrics(t[m_te][sel_te], sym[m_te][sel_te], v[m_te][sel_te], hm, n_boot=4000)
        lift_te = paired_ml_lift_bootstrap(t[m_te], v[m_te], sel_te, v[m_te], n_boot=4000)

        st_va = daily_series_stats(d_va)
        st_te = daily_series_stats(d_te)
        sleeves[sname] = {
            "val_daily_stats": st_va,
            "test_daily_stats": st_te,
            "test_trades": tm_te,
            "test_paired_lift": lift_te,
            "val_day_rets": d_va,
            "test_day_rets": d_te,
        }
        log_fn(
            f"  DirB clean GBDT-Top50 `{sname}` (no-SL, cap4): "
            f"val Sh={st_va['ann_sharpe']:+.2f} ret={st_va['total_return_pct']:+.1f}% DD={st_va['max_dd_pct']:.1f}% | "
            f"TEST n={tm_te['n_trades']} mean={tm_te['mean_bps']:+.1f}bp (p={tm_te['p_le_0']:.4f}) lift={lift_te['delta_mean_bps']:+.1f}bp (p={lift_te['p_lift_le_0']:.4f}) | "
            f"PF1x ret={st_te['total_return_pct']:+.1f}% Sh={st_te['ann_sharpe']:+.2f} DD={st_te['max_dd_pct']:.1f}%"
        )

    best_b_key = max(sleeves.keys(), key=lambda k: sleeves[k]["val_daily_stats"]["ann_sharpe"])
    return {"sleeves": sleeves, "selected_dirB_key": best_b_key}


def combine_dual_portfolio(
    label: str,
    rA_val: np.ndarray, rA_test: np.ndarray,
    rB_val: np.ndarray, rB_test: np.ndarray,
) -> dict:
    """Align daily return vectors of Strategy A and Strategy B, measure correlation, and evaluate combined portfolios."""
    nv = min(len(rA_val), len(rB_val))
    nt = min(len(rA_test), len(rB_test))
    a_v, b_v = rA_val[:nv], rB_val[:nv]
    a_t, b_t = rA_test[:nt], rB_test[:nt]

    def _corrs(x, y):
        if np.std(x) < 1e-12 or np.std(y) < 1e-12:
            return {"pearson": 0.0, "spearman": 0.0}
        pr, _ = pearsonr(x, y)
        sr, _ = spearmanr(x, y)
        return {
            "pearson": round(float(0.0 if not np.isfinite(pr) else pr), 4),
            "spearman": round(float(0.0 if not np.isfinite(sr) else sr), 4),
        }

    corr_val = _corrs(a_v, b_v)
    corr_test = _corrs(a_t, b_t)

    # Inverse-vol risk parity weights strictly estimated on `val` (zero test peeking!)
    vol_a = max(float(np.std(a_v, ddof=1)), 1e-4)
    vol_b = max(float(np.std(b_v, ddof=1)), 1e-4)
    inv_a, inv_b = 1.0 / vol_a, 1.0 / vol_b
    w_a_rp = inv_a / (inv_a + inv_b)
    w_b_rp = inv_b / (inv_a + inv_b)

    combos = {
        "standalone_A_1x": a_t,
        "standalone_B_1x": b_t,
        "dual_50_50_1x": 0.5 * a_t + 0.5 * b_t,
        "dual_risk_parity_1x": w_a_rp * a_t + w_b_rp * b_t,
        "dual_stacked_2x": a_t + b_t,
    }
    stats = {k: daily_series_stats(v) for k, v in combos.items()}

    # Paired bootstrap: does risk-parity dual beat standalone B on Sharpe?
    rng = np.random.default_rng(99)
    idx = rng.integers(0, nt, size=(4000, nt))

    def _bs_sharpe(arr):
        m = arr[idx].mean(axis=1)
        s = arr[idx].std(axis=1, ddof=1)
        return np.where(s > 1e-12, (m / s) * np.sqrt(365.0), 0.0)

    sh_rp = _bs_sharpe(combos["dual_risk_parity_1x"])
    sh_b = _bs_sharpe(b_t)
    sh_a = _bs_sharpe(a_t)
    p_rp_beats_b = round(float(np.mean((sh_rp - sh_b) <= 0.0)), 4)
    p_rp_beats_a = round(float(np.mean((sh_rp - sh_a) <= 0.0)), 4)

    return {
        "label": label,
        "n_val_days": int(nv),
        "n_test_days": int(nt),
        "corr_val": corr_val,
        "corr_test": corr_test,
        "risk_parity_weights_from_val": {"w_A": round(w_a_rp, 3), "w_B": round(w_b_rp, 3)},
        "portfolios_test": stats,
        "paired_p_rp_sharpe_beats_B": p_rp_beats_b,
        "paired_p_rp_sharpe_beats_A": p_rp_beats_a,
    }
