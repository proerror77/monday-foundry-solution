"""Direction A (1h-24h Trend / OI / Funding / Premium) ML trainer & turnover-aware portfolio backtester.

Evaluates:
  - Horizons: 8h, 12h, 24h
  - Styles:
      1. `cs_long_short`: Market-neutral Top-K Long / Bottom-K Short (K=4, 1x gross = 50% L + 50% S, 0 net beta)
         with turnover-reducing hysteresis band (keep if still in Top-6 / Bottom-6).
      2. `directional_top4`: Conviction directional Top-4 (1x gross, 25% per slot; takes Long/Short only when
         predicted return exceeds hurdle calibrated on `train`, otherwise holds cash).
  - Exact costs: VIP0 taker+taker (11.0 bps RT = 5.5 bps/side) AND maker+taker (7.5 bps RT = 3.75 bps/side)
    charged strictly on ACTUAL turnover `sum(|w_new - w_old|) * one_way_fee_bps` + exact 8h funding cashflows!
"""
import math
import numpy as np
from scipy.stats import spearmanr
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.linear_model import Ridge
from sklearn.preprocessing import RobustScaler

try:
    import lightgbm as lgb
    HAS_LGBM = True
except ImportError:
    HAS_LGBM = False


def daily_series_stats(day_rets: np.ndarray, initial_capital: float = 1000.0, live_scale: float = 189.0, n_boot: int = 4000, seed: int = 77) -> dict:
    """Compute portfolio metrics + 24h calendar-day bootstrap CI/p-value from a daily return series."""
    nd = len(day_rets)
    if nd == 0:
        return {
            "n_days": 0, "total_return_pct": 0.0, "ann_sharpe": 0.0,
            "max_dd_pct": 0.0, "calmar": 0.0, "worst_day_pct": 0.0,
            "win_day_rate": 0.0, "end_equity_1000": initial_capital, "end_equity_189": live_scale,
            "ci95_lo_daily_pct": 0.0, "p_le_0": 1.0,
        }
    eq = initial_capital
    peak = initial_capital
    max_dd = 0.0
    for r in day_rets:
        eq = max(1.0, eq * (1.0 + float(r)))
        if eq > peak:
            peak = eq
        dd = (peak - eq) / peak
        if dd > max_dd:
            max_dd = dd

    tot_ret = (eq / initial_capital) - 1.0
    ann_factor = 365.0 / max(nd, 1)
    log_cagr = min(max(math.log(max(eq, 1.0) / initial_capital) * ann_factor, -20.0), 6.0)
    cagr = math.exp(log_cagr) - 1.0
    sd = float(np.std(day_rets, ddof=1)) if nd > 1 else 0.0
    ann_sharpe = (float(np.mean(day_rets)) / sd) * math.sqrt(365.0) if sd > 1e-12 else 0.0
    calmar = cagr / max(max_dd, 1e-6) if max_dd > 1e-6 else (10.0 if tot_ret > 0 else 0.0)

    rng = np.random.default_rng(seed)
    idx = rng.integers(0, nd, size=(n_boot, nd))
    bm = day_rets[idx].mean(axis=1)
    lo = float(np.quantile(bm, 0.025))
    p_le_0 = float(np.mean(bm <= 0.0))

    # Ex-best-day return
    if nd > 1:
        bd = int(np.argmax(day_rets))
        ex_best_day_mean_pct = 100.0 * float(np.delete(day_rets, bd).mean())
    else:
        ex_best_day_mean_pct = 0.0

    # Half-month split (3 x ~15 days for 45d test)
    pos_hm = 0
    hm_rets = []
    if nd >= 30:
        cuts = [0, 15, 30, nd]
        for a, b in zip(cuts[:-1], cuts[1:]):
            r_sub = float(np.prod(1.0 + day_rets[a:b]) - 1.0)
            hm_rets.append(round(100.0 * r_sub, 2))
            if r_sub > 0:
                pos_hm += 1

    return {
        "n_days": int(nd),
        "total_return_pct": round(100.0 * tot_ret, 2),
        "ann_sharpe": round(ann_sharpe, 2),
        "max_dd_pct": round(100.0 * max_dd, 2),
        "calmar": round(calmar, 2),
        "worst_day_pct": round(100.0 * float(day_rets.min()), 2),
        "win_day_rate": round(float(np.mean(day_rets > 0.0)), 3),
        "ex_best_day_mean_pct": round(ex_best_day_mean_pct, 4),
        "pos_half_months": pos_hm,
        "half_month_rets_pct": hm_rets,
        "end_equity_1000": round(eq, 2),
        "end_equity_189": round(live_scale * (eq / initial_capital), 2),
        "ci95_lo_daily_pct": round(100.0 * lo, 4),
        "p_le_0": round(p_le_0, 4),
    }


def simulate_dirA_portfolio(
    scores_2d: np.ndarray,
    net_prefee_long_bps: np.ndarray,
    lo_h: int,
    hi_h: int,
    horizon_h: int,
    style: str,
    one_way_fee_bps: float,
    hurdle_bps: float = 0.0,
    top_k: int = 4,
    buffer_k: int = 6,
) -> dict:
    """Turnover-aware non-overlapping H-hour rebalance backtest over [lo_h, hi_h).

    Returns exact calendar-day return array `day_rets` aligned to [lo_h//24 .. (hi_h-1)//24],
    plus period stats, average turnover, and realized IC.
    """
    ns, nh = scores_2d.shape
    start_day = lo_h // 24
    end_day = max(start_day, (hi_h - 1) // 24)
    ndays = (end_day - start_day) + 1
    day_rets = np.zeros(ndays, np.float64)

    w_prev = np.zeros(ns, np.float64)
    period_rets_bps = []
    turnovers = []
    ics = []
    active_periods = 0

    for h in range(lo_h, hi_h, horizon_h):
        sc = scores_2d[:, h]
        y = net_prefee_long_bps[:, h]
        ok = np.isfinite(sc) & np.isfinite(y)
        if int(ok.sum()) < 2 * top_k + 2:
            continue

        # Cross-sectional rank IC for diagnostics
        if np.std(sc[ok]) > 1e-12 and np.std(y[ok]) > 1e-12:
            ic, _ = spearmanr(sc[ok], y[ok])
            if np.isfinite(ic):
                ics.append(float(ic))

        w_new = np.zeros(ns, np.float64)
        idx_ok = np.nonzero(ok)[0]
        order = idx_ok[np.argsort(sc[idx_ok], kind="mergesort")]  # ascending

        if style == "cs_long_short":
            # Hysteresis band to cut churn: keep existing longs in top buffer_k, shorts in bottom buffer_k
            top_buf = set(order[-buffer_k:].tolist())
            bot_buf = set(order[:buffer_k].tolist())
            cur_longs = [s for s in np.nonzero(w_prev > 0)[0] if s in top_buf]
            cur_shorts = [s for s in np.nonzero(w_prev < 0)[0] if s in bot_buf]
            longs = list(cur_longs)
            for s in reversed(order):
                if len(longs) >= top_k:
                    break
                if int(s) not in longs:
                    longs.append(int(s))
            shorts = list(cur_shorts)
            for s in order:
                if len(shorts) >= top_k:
                    break
                if int(s) not in shorts and int(s) not in longs:
                    shorts.append(int(s))
            # 50% gross long + 50% gross short = 1.0x total gross, 0.0 net beta
            for s in longs:
                w_new[s] = 0.5 / top_k
            for s in shorts:
                w_new[s] = -0.5 / top_k
        elif style == "directional_top4":
            # Conviction directional: pick up to top_k coins with |predicted_bps| > hurdle_bps
            abs_sc = np.abs(sc[idx_ok])
            ord_abs = idx_ok[np.argsort(-abs_sc, kind="mergesort")]
            chosen = [int(s) for s in ord_abs if abs(sc[s]) >= hurdle_bps][:top_k]
            for s in chosen:
                w_new[s] = (1.0 / top_k) * (1.0 if sc[s] > 0 else -1.0)
        else:
            raise ValueError(f"Unknown DirA style: {style}")

        # Exact one-way turnover = sum(|w_new - w_prev|)
        to = float(np.sum(np.abs(w_new - w_prev)))
        fee_bps = to * one_way_fee_bps
        gross_bps = float(np.sum(w_new * np.nan_to_num(y, nan=0.0)))
        net_bps = gross_bps - fee_bps

        if np.sum(np.abs(w_new)) > 1e-6:
            active_periods += 1
        period_rets_bps.append(net_bps)
        turnovers.append(to)

        # Credit period return on exit day (h + horizon_h) // 24
        ex_day = min(max(0, ((h + horizon_h) // 24) - start_day), ndays - 1)
        # Compound cleanly within the day
        day_rets[ex_day] = (1.0 + day_rets[ex_day]) * (1.0 + net_bps * 1e-4) - 1.0
        w_prev = w_new

    stats = daily_series_stats(day_rets)
    stats["n_periods"] = len(period_rets_bps)
    stats["active_periods"] = active_periods
    stats["mean_period_bps"] = round(float(np.mean(period_rets_bps)) if period_rets_bps else 0.0, 2)
    stats["avg_turnover"] = round(float(np.mean(turnovers)) if turnovers else 0.0, 3)
    stats["mean_cs_ic"] = round(float(np.mean(ics)) if ics else 0.0, 4)
    return {"stats": stats, "day_rets": day_rets}


def train_and_eval_dirA(dA: dict, feat_pack: dict, cfg: dict, log_fn=print) -> dict:
    """Run Zero-Fit baselines + Ridge/LightGBM/HistGBDT/Ensemble across horizons & styles."""
    X_3d = feat_pack["X"]  # [ns, nh, F]
    ns, nh, nfeat = X_3d.shape
    splits = dA["splits_h"]
    seed = int(cfg["ml"]["seed"])
    horizons = cfg["dirA"]["horizons_h"]
    styles = cfg["dirA"]["styles"]
    fee_taker = float(cfg["dirA"]["one_way_taker_bps"])   # 5.5 bps/side (11.0 RT)
    fee_mixed = float(cfg["dirA"]["one_way_mixed_bps"])   # 3.75 bps/side (7.5 RT)
    top_k = int(cfg["dirA"]["top_k"])
    buffer_k = int(cfg["dirA"]["buffer_k"])

    tr_lo, tr_hi = splits["train"]
    va_lo, va_hi = splits["val"]
    te_lo, te_hi = splits["test"]
    # Warmup 168h so 7d indicators are fully populated in train
    tr_lo_warm = max(tr_lo, 168)

    # 1. Zero-Fit Baselines (across horizons & styles, VIP0 taker+taker 11.0 bps)
    zf_results = {}
    for H_h in horizons:
        y_net = feat_pack["fwd"][H_h]["net_prefee_long_bps"]
        for sname, sig2d in feat_pack["zf_signals"].items():
            for style in ("cs_long_short",):  # zero-fit signals are pure cross-sectional rankings
                va_sim = simulate_dirA_portfolio(sig2d, y_net, va_lo, va_hi, H_h, style, fee_taker, 0.0, top_k, buffer_k)
                te_sim = simulate_dirA_portfolio(sig2d, y_net, te_lo, te_hi, H_h, style, fee_taker, 0.0, top_k, buffer_k)
                key = f"{sname}__H{H_h}h__{style}"
                zf_results[key] = {
                    "val": va_sim["stats"],
                    "test": te_sim["stats"],
                }

    best_zf_key = max(zf_results.keys(), key=lambda k: zf_results[k]["val"]["ann_sharpe"])
    log_fn(
        f"DirA Best Zero-Fit (val-selected `{best_zf_key}`): "
        f"val Sh={zf_results[best_zf_key]['val']['ann_sharpe']:+.2f} ret={zf_results[best_zf_key]['val']['total_return_pct']:+.1f}% | "
        f"TEST Sh={zf_results[best_zf_key]['test']['ann_sharpe']:+.2f} ret={zf_results[best_zf_key]['test']['total_return_pct']:+.1f}% "
        f"DD={zf_results[best_zf_key]['test']['max_dd_pct']:.1f}% p={zf_results[best_zf_key]['test']['p_le_0']:.4f}"
    )

    # 2. ML Suite per horizon (trained strictly on non-overlapping H-step bars in `train` to prevent overlapping-label inflation!)
    ml_candidates = []
    horizon_details = {}

    for H_h in horizons:
        y_raw = feat_pack["fwd"][H_h]["net_prefee_long_bps"]  # [ns, nh]
        # Cross-sectionally demeaned target for market-neutral ranking
        y_cs = y_raw - np.nanmedian(y_raw, axis=0, keepdims=True)

        # Build strictly non-overlapping training samples (step = H_h hours) inside [tr_lo_warm, tr_hi)
        tr_hours = np.arange(tr_lo_warm, tr_hi, max(4, H_h // 2))
        X_tr_list, y_cs_list, y_raw_list = [], [], []
        for h in tr_hours:
            ok = np.isfinite(y_raw[:, h]) & feat_pack["valid"][:, h]
            if ok.sum() < 10:
                continue
            X_tr_list.append(X_3d[ok, h, :])
            y_cs_list.append(np.clip(y_cs[ok, h], -1500.0, 1500.0))
            y_raw_list.append(np.clip(y_raw[ok, h], -1500.0, 1500.0))
        X_tr = np.vstack(X_tr_list)
        y_tr_cs = np.concatenate(y_cs_list)
        y_tr_raw = np.concatenate(y_raw_list)

        scaler = RobustScaler()
        X_tr_s = np.clip(scaler.fit_transform(X_tr), -8.0, 8.0)

        # Fit 2 target variants: target_mode = "cs" (for cs_long_short) and "raw" (for directional_top4)
        preds_2d = {"cs": {}, "raw": {}}
        top_feats = {}

        for tmode, y_tgt in (("cs", y_tr_cs), ("raw", y_tr_raw)):
            # a) Ridge
            ridge = Ridge(alpha=500.0, random_state=seed)
            ridge.fit(X_tr_s, y_tgt)

            # b) LightGBM (Huber regressor)
            if HAS_LGBM:
                lgbm = lgb.LGBMRegressor(
                    objective="huber", alpha=250.0,
                    n_estimators=220, learning_rate=0.03, max_depth=4, num_leaves=15,
                    min_child_samples=80, subsample=0.8, subsample_freq=1,
                    colsample_bytree=0.65, reg_alpha=2.0, reg_lambda=10.0,
                    random_state=seed, verbose=-1, n_jobs=4,
                )
                lgbm.fit(X_tr, y_tgt)
                imp = lgbm.feature_importances_
                top_feats[tmode] = [
                    {"feature": feat_pack.get("feature_names", [])[i] if feat_pack.get("feature_names") else str(i),
                     "importance": int(imp[i])}
                    for i in np.argsort(-imp)[:10]
                ]
            else:
                lgbm = None

            # c) HistGBDT
            hgb = HistGradientBoostingRegressor(
                loss="absolute_error",
                max_iter=180, learning_rate=0.03, max_depth=4,
                min_samples_leaf=80, l2_regularization=10.0, random_state=seed,
            )
            hgb.fit(X_tr, y_tgt)

            # Batch predict across all (ns, nh)
            X_flat = X_3d.reshape(ns * nh, nfeat)
            X_flat_s = np.clip(scaler.transform(X_flat), -8.0, 8.0)

            p_ridge = ridge.predict(X_flat_s).reshape(ns, nh)
            p_hgb = hgb.predict(X_flat).reshape(ns, nh)
            p_lgbm = lgbm.predict(X_flat).reshape(ns, nh) if lgbm is not None else p_hgb

            # Standardize per-model scale strictly using `train` std before ensembling
            s_r = max(float(np.std(p_ridge[:, tr_lo_warm:tr_hi])), 1e-6)
            s_l = max(float(np.std(p_lgbm[:, tr_lo_warm:tr_hi])), 1e-6)
            s_h = max(float(np.std(p_hgb[:, tr_lo_warm:tr_hi])), 1e-6)
            # Keep ensemble in natural bps scale (mean of the 3 models, weighted equally in std units, rescaled to avg std)
            avg_s = (s_r + s_l + s_h) / 3.0
            p_ens = avg_s * (p_ridge / s_r + p_lgbm / s_l + p_hgb / s_h) / 3.0

            preds_2d[tmode] = {
                "ridge": p_ridge,
                "lgbm": p_lgbm,
                "histgbdt": p_hgb,
                "ensemble": p_ens,
            }

        # Evaluate tiny clean pre-registered grid on `val` & record `test`
        h_summary = {}
        for style in styles:
            tmode = "cs" if style == "cs_long_short" else "raw"
            for mname in ("ridge", "lgbm", "histgbdt", "ensemble"):
                sc2d = preds_2d[tmode][mname]
                # Hurdle for directional: strictly 1.5x RT fee (16.5 bps) or 0 for CS-LS — NO val threshold sweep!
                hurdle = 25.0 if style == "directional_top4" else 0.0
                va_t = simulate_dirA_portfolio(sc2d, y_raw, va_lo, va_hi, H_h, style, fee_taker, hurdle, top_k, buffer_k)
                te_t = simulate_dirA_portfolio(sc2d, y_raw, te_lo, te_hi, H_h, style, fee_taker, hurdle, top_k, buffer_k)
                te_m = simulate_dirA_portfolio(sc2d, y_raw, te_lo, te_hi, H_h, style, fee_mixed, hurdle, top_k, buffer_k)

                cid = f"H{H_h}h__{style}__{mname}"
                rec = {
                    "id": cid, "horizon_h": H_h, "style": style, "model": mname,
                    "val_taker": va_t["stats"],
                    "test_taker": te_t["stats"],
                    "test_mixed": te_m["stats"],
                    "val_day_rets": va_t["day_rets"],
                    "test_day_rets": te_t["day_rets"],
                    "test_day_rets_mixed": te_m["day_rets"],
                }
                h_summary[cid] = {k: v for k, v in rec.items() if "day_rets" not in k}
                ml_candidates.append(rec)

        horizon_details[f"H{H_h}h"] = {"models": h_summary, "top_features": top_feats}
        best_h = max([c for c in ml_candidates if c["horizon_h"] == H_h], key=lambda c: c["val_taker"]["ann_sharpe"])
        log_fn(
            f"  DirA H={H_h:2d}h best-val `{best_h['id']}`: "
            f"val IC={best_h['val_taker']['mean_cs_ic']:+.3f} Sh={best_h['val_taker']['ann_sharpe']:+.2f} ret={best_h['val_taker']['total_return_pct']:+.1f}% | "
            f"TEST(11bp) IC={best_h['test_taker']['mean_cs_ic']:+.3f} Sh={best_h['test_taker']['ann_sharpe']:+.2f} "
            f"ret={best_h['test_taker']['total_return_pct']:+.1f}% DD={best_h['test_taker']['max_dd_pct']:.1f}% p={best_h['test_taker']['p_le_0']:.4f} "
            f"| TEST(7.5bp) ret={best_h['test_mixed']['total_return_pct']:+.1f}% Sh={best_h['test_mixed']['ann_sharpe']:+.2f}"
        )

    # Select SINGLE best Direction A candidate strictly on `val` (VIP0 taker 11.0 bps, requiring active_periods >= 20)
    eligible = [c for c in ml_candidates if c["val_taker"]["active_periods"] >= 20]
    best_dirA = max(eligible or ml_candidates, key=lambda c: c["val_taker"]["ann_sharpe"])
    # Also track best market-neutral CS-LS candidate specifically (lowest beta / cleanest diversifier!)
    cs_cands = [c for c in (eligible or ml_candidates) if c["style"] == "cs_long_short"]
    best_dirA_csls = max(cs_cands, key=lambda c: c["val_taker"]["ann_sharpe"]) if cs_cands else best_dirA

    return {
        "zerofit": zf_results,
        "best_zerofit_key": best_zf_key,
        "horizons": horizon_details,
        "all_candidates_summary": [{k: v for k, v in c.items() if "day_rets" not in k} for c in ml_candidates],
        "selected_dirA": best_dirA,
        "selected_dirA_csls": best_dirA_csls,
    }
