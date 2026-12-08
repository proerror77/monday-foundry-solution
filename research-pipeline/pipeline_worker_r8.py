"""RSI-R8 Hardened Strategy B Pipeline Worker (`LD-RSI-R7-01` Structural Fixes):
  1. Cross-market systemic waterfall circuit breaker (100% causal <= t-1, 60m cooldown)
  2. Wide catastrophic tail stop (-8.0% / -10.0%; NO tight -2.5%/-4.0% SL per LD-RSI-R4-01)
  3. Drift-proof rolling causal quantile threshold (`rolling_q50` over trailing 200 scores)
  4. Pooled multi-depth Long-Only GBDT training (`bps_120 + bps_160 + bps_200` + `depth_bps` feature)

Evaluates cleanly on:
  - `val` (44d Sep-Oct 2026) -> selects (cb_mode, sl_mode) ONCE
  - `test` (45d Oct-Nov 2026) -> ONE-SHOT OOS evaluation
  - `stress_dec1_7` (6.5d Dec 1-7 incl. Dec 4 -15% waterfall) -> out-of-training stress replay ONLY (NOT a fresh holdout!)
  - `>= 2026-12-08T00:00:00Z` -> 100% SEALED UNTOUCHED for fresh forward Paper/Holdout validation!

Exports frozen portable `strategy_b_gbdt_v2.json` trained strictly on Jun-Nov 2026 (ZERO Dec data).
"""
import datetime
import hashlib
import json
import os
import sys
import time
import urllib.parse
from pathlib import Path

import lightgbm as lgb
import numpy as np
import requests

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from lib.dataset import load_pinned_dataset
from lib.events_and_features import (
    PRE_FEATURE_NAMES,
    extract_depth_dataset,
    precompute_panel_cache,
)
from lib.stats_gates import (
    evaluate_trade_metrics,
    paired_ml_lift_bootstrap,
    simulate_portfolio,
)

POOLED_FEATURE_NAMES = PRE_FEATURE_NAMES + ["depth_bps"]


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def compute_waterfall_breaker_mask(cache: dict, mode: str, cooldown_bars: int = 60) -> np.ndarray:
    """Strictly causal (<= t-1) cross-market systemic waterfall circuit breaker mask (True = HALT new Long bids)."""
    btc = cache["btc_idx"]
    nbar = cache["O"].shape[1]
    if mode == "cb_off":
        return np.zeros(nbar, np.bool_)

    rw15 = cache["recent_w15"]
    btc_r15 = np.nan_to_num(cache["r15m"][btc], nan=0.0)
    btc_r60 = np.nan_to_num(cache["r60m"][btc], nan=0.0)
    cs_fd15 = np.nan_to_num(cache["cs_frac_down_15m"], nan=0.0)
    cs_med15 = np.nan_to_num(cache["cs_med_r15m"], nan=0.0)

    if mode == "cb_moderate":
        trig = (rw15 >= 8.0) | (btc_r15 <= -150.0) | (btc_r60 <= -250.0) | ((cs_fd15 >= 0.90) & (cs_med15 <= -80.0))
    elif mode == "cb_strict":
        trig = (rw15 >= 5.0) | (btc_r15 <= -100.0) | (btc_r60 <= -180.0) | ((cs_fd15 >= 0.85) & (cs_med15 <= -60.0))
    else:
        raise ValueError(f"Unknown breaker mode: {mode}")

    # Apply causal cooldown: if trig[t] is True, block [t .. t + cooldown_bars - 1]
    blocked = np.zeros(nbar, np.bool_)
    idx = np.nonzero(trig)[0]
    for i in idx:
        blocked[i:min(nbar, i + cooldown_bars)] = True
    return blocked


def rolling_causal_mask(scores: np.ndarray, seed_scores: np.ndarray, window: int = 200, q: float = 0.50) -> np.ndarray:
    """Strictly causal rolling quantile filter: event i passes iff scores[i] >= quantile(past `window` scores, q)."""
    n = len(scores)
    if n == 0:
        return np.zeros(0, np.bool_)
    buf = list(seed_scores[-window:]) if len(seed_scores) else []
    mask = np.zeros(n, np.bool_)
    for i in range(n):
        sc = float(scores[i])
        if len(buf) >= 20:
            thr = float(np.quantile(buf[-window:], q))
            mask[i] = sc >= thr
        else:
            mask[i] = True
        buf.append(sc)
    return mask


def fit_pooled_gbdt(X_tr: np.ndarray, y_tr: np.ndarray, seed: int = 42) -> dict:
    """Fit portable 3-model LightGBM ensemble (Standard Clf + ExtraTrees Clf + Huber Reg) on pooled Long-Only events."""
    y_b = (y_tr > 0.0).astype(np.int32)
    y_r = np.clip(y_tr, -600.0, 400.0)
    min_leaf = max(30, min(80, len(X_tr) // 45))

    clf_std = lgb.LGBMClassifier(
        n_estimators=220, learning_rate=0.03, max_depth=4, num_leaves=15,
        min_child_samples=min_leaf, subsample=0.8, subsample_freq=1,
        colsample_bytree=0.7, reg_alpha=1.5, reg_lambda=8.0,
        random_state=seed, verbose=-1, n_jobs=4,
    )
    clf_std.fit(X_tr, y_b)

    clf_et = lgb.LGBMClassifier(
        extra_trees=True,
        n_estimators=240, learning_rate=0.03, max_depth=4, num_leaves=15,
        min_child_samples=min_leaf, subsample=0.8, subsample_freq=1,
        colsample_bytree=0.55, reg_alpha=2.0, reg_lambda=10.0,
        random_state=seed + 101, verbose=-1, n_jobs=4,
    )
    clf_et.fit(X_tr, y_b)

    reg_hub = lgb.LGBMRegressor(
        objective="huber", alpha=150.0,
        n_estimators=220, learning_rate=0.03, max_depth=4, num_leaves=15,
        min_child_samples=min_leaf, subsample=0.8, subsample_freq=1,
        colsample_bytree=0.7, reg_alpha=1.5, reg_lambda=8.0,
        random_state=seed + 7, verbose=-1, n_jobs=4,
    )
    reg_hub.fit(X_tr, y_r)

    return {
        "clf_std": clf_std.booster_,
        "clf_et": clf_et.booster_,
        "reg_hub": reg_hub.booster_,
        "train_n": int(len(X_tr)),
    }


def score_pooled(model: dict, X: np.ndarray) -> np.ndarray:
    if len(X) == 0:
        return np.zeros(0, np.float64)
    p1 = model["clf_std"].predict(X)
    p2 = model["clf_et"].predict(X)
    r1 = 0.5 + 0.5 * np.tanh(model["reg_hub"].predict(X) / 100.0)
    return (p1 + p2 + r1) / 3.0


def load_stress_dec1_7(cfg: dict, ds_180: dict, data_dir: Path, log_fn=print) -> dict:
    """Download pinned Dec 1-7 1m stress dataset and prepend 1,520 Nov 30 warmup bars."""
    sc = cfg["stress_dec1_7"]
    npz_path = data_dir / Path(sc["object"]).name
    if not npz_path.exists():
        tok_file = os.environ.get("GCS_TOKEN_FILE", "")
        token = Path(tok_file).read_text().strip()
        enc = urllib.parse.quote(sc["object"], safe="")
        url = f"https://storage.googleapis.com/storage/v1/b/{sc['bucket']}/o/{enc}?alt=media&generation={sc['generation']}"
        r = requests.get(url, headers={"Authorization": f"Bearer {token}"}, timeout=180)
        r.raise_for_status()
        npz_path.write_bytes(r.content)
    assert sha256_file(npz_path) == sc["sha256"], "Stress Dec 1-7 NPZ SHA mismatch"

    z = np.load(npz_path)
    n_warm = 1520
    n_s = z["open"].shape[1]
    O = np.ascontiguousarray(np.concatenate([ds_180["O"][:, -n_warm:], z["open"]], axis=1), np.float32)
    H = np.ascontiguousarray(np.concatenate([ds_180["H"][:, -n_warm:], z["high"]], axis=1), np.float32)
    L = np.ascontiguousarray(np.concatenate([ds_180["L"][:, -n_warm:], z["low"]], axis=1), np.float32)
    C = np.ascontiguousarray(np.concatenate([ds_180["C"][:, -n_warm:], z["close"]], axis=1), np.float32)
    TV = np.ascontiguousarray(np.concatenate([ds_180["TV"][:, -n_warm:], z["turnover"]], axis=1), np.float32)

    t0_s_ms = int(datetime.datetime.fromisoformat(sc["t0_utc"].replace("Z", "+00:00")).timestamp()) * 1000
    dec7_bar = n_warm + 6 * 1440
    nbar = n_warm + n_s
    log_fn(f"Loaded burned Dec 1-7 stress replay ({n_s} bars + {n_warm} Nov 30 warmup bars; NEVER trained on)")
    return {
        "O": O, "H": H, "L": L, "C": C, "TV": TV,
        "symbols": ds_180["symbols"], "btc_idx": ds_180["btc_idx"],
        "t0_ms": t0_s_ms - n_warm * 60_000, "nbar": nbar,
        "n_warm": n_warm,
        "splits": {"train": (1505, 1505), "val": (1505, 1505), "test": (n_warm, nbar - 65)},
        "test_half_months": [
            ("Dec1-3", n_warm, n_warm + 3 * 1440),
            ("Dec4-6", n_warm + 3 * 1440, dec7_bar),
            ("Dec7", dec7_bar, nbar),
        ],
    }


def extract_long_only_pooled(ds: dict, cache: dict, cfg: dict, depths: list, split_filter=None) -> dict:
    """Extract Long-Only events across multiple depths and append `depth_bps` as feature #51."""
    by_depth = {}
    for d in depths:
        ev = extract_depth_dataset(ds, cache, cfg, float(d))
        keep = ev["side"] == 1
        if split_filter is not None:
            keep = keep & (ev["split_id"] == split_filter)
        X_aug = np.column_stack([ev["X_pre"][keep], np.full(int(keep.sum()), float(d), np.float32)])
        by_depth[int(d)] = {
            "t": ev["t"][keep],
            "sym": ev["sym"][keep],
            "ex_none": ev["ex_nosl"][keep],
            "ex_sl800": ev["ex_sl1"][keep],
            "ex_sl1000": ev["ex_sl2"][keep],
            "v_none": ev["v_nosl"][keep],
            "v_sl800": ev["v_sl1"][keep],
            "v_sl1000": ev["v_sl2"][keep],
            "split_id": ev["split_id"][keep],
            "X": X_aug,
        }
    return by_depth


def main():
    t0 = time.time()
    cfg_path = Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / "configs/rsi_r8_hardened_wick.json"
    out_root = Path(os.environ.get("RSI_PIPE_OUT", str(HERE / "out")))
    data_dir = Path(os.environ.get("RSI_PIPE_DATA", str(HERE / "data")))
    out_root.mkdir(parents=True, exist_ok=True)
    log_fp = open(out_root / "pipeline_worker_r8.log", "w")

    def log(msg):
        line = f"[{datetime.datetime.now(datetime.timezone.utc).strftime('%H:%M:%S')}] {msg}"
        print(line, flush=True)
        log_fp.write(line + "\n")
        log_fp.flush()

    cfg = json.loads(cfg_path.read_text())
    log(f"Starting RSI-R8 Hardened Strategy B Pipeline: {cfg['study_id']}")

    ds = load_pinned_dataset(cfg, data_dir, log_fn=log)
    cache = precompute_panel_cache(ds, cfg, log_fn=log)
    depths = [float(x) for x in cfg["strategy"]["depths_bps"]]
    ev180 = extract_long_only_pooled(ds, cache, cfg, depths)

    # Also load Dec 1-7 stress replay (zero listing warmup needed, all 36 established since Jun)
    cfg_stress = json.loads(json.dumps(cfg))
    cfg_stress["universe"]["warmup_days"] = 0
    ds_stress = load_stress_dec1_7(cfg, ds, data_dir, log_fn=log)
    cache_stress = precompute_panel_cache(ds_stress, cfg_stress, log_fn=log)
    ev_stress = extract_long_only_pooled(ds_stress, cache_stress, cfg_stress, depths, split_filter=2)

    # 1. Fit pooled multi-depth GBDT strictly on `train` (Jun 1..Aug 31) for honest `val` & `test` evaluation!
    X_tr_pool = np.vstack([ev180[int(d)]["X"][ev180[int(d)]["split_id"] == 0] for d in depths])
    y_tr_pool = np.concatenate([ev180[int(d)]["v_none"][ev180[int(d)]["split_id"] == 0] for d in depths])
    model_tr = fit_pooled_gbdt(X_tr_pool, y_tr_pool, seed=int(cfg["ml"]["seed"]))
    log(f"Fitted pooled multi-depth GBDT on `train` (Jun-Aug): N={model_tr['train_n']:,} Long-Only events across {depths}")

    # Precompute circuit breaker masks on 180d & Dec 1-7 stress
    cb_modes = ("cb_off", "cb_moderate", "cb_strict")
    sl_modes = ("none", "sl800", "sl1000")
    cb_180 = {m: compute_waterfall_breaker_mask(cache, m, cooldown_bars=60) for m in cb_modes}
    cb_str = {m: compute_waterfall_breaker_mask(cache_stress, m, cooldown_bars=60) for m in cb_modes}
    for m in cb_modes:
        log(f"  Breaker `{m}` halt rate: 180d={100*cb_180[m].mean():.2f}% | Dec1-7 stress={100*cb_str[m].mean():.2f}%")

    win_q = int(cfg["ml"]["rolling_quantile_window"])
    q_lvl = float(cfg["ml"]["rolling_quantile_q"])
    max_conc = int(cfg["portfolio"]["max_concurrent"])
    va_lo, va_hi = ds["splits"]["val"]
    te_lo, te_hi = ds["splits"]["test"]
    st_lo, st_hi = ds_stress["splits"]["test"]

    def eval_combo_on_split(model, ev_dict, cb_mask, split_id_val, split_lo, split_hi, sl_mode, thr_mode,
                            seed_scores_by_depth, eval_depths=(120, 200), half_months=None):
        """Evaluate combined (bps_120 + bps_200) and per-depth sleeves under (cb_mode, sl_mode, thr_mode)."""
        per_d = {}
        comb_t, comb_ex, comb_sym, comb_v, comb_sc = [], [], [], [], []
        all_t_base, all_v_base, all_sel = [], [], []
        new_seeds = {}

        for d in eval_depths:
            ed = ev_dict[d]
            m_sp = (ed["split_id"] == split_id_val) if split_id_val is not None else np.ones(len(ed["t"]), np.bool_)
            t = ed["t"][m_sp]
            sym = ed["sym"][m_sp]
            v = ed[f"v_{sl_mode}"][m_sp]
            ex = ed[f"ex_{sl_mode}"][m_sp]
            X = ed["X"][m_sp]

            # Apply causal waterfall circuit breaker FIRST (before scoring/admitting!)
            cb_ok = ~cb_mask[t]
            t_cb, sym_cb, v_cb, ex_cb, X_cb = t[cb_ok], sym[cb_ok], v[cb_ok], ex[cb_ok], X[cb_ok]
            sc_cb = score_pooled(model, X_cb)
            new_seeds[d] = sc_cb

            seed_sc = seed_scores_by_depth[d]
            if thr_mode == "rolling_q50":
                sel = rolling_causal_mask(sc_cb, seed_sc, window=win_q, q=q_lvl)
            elif thr_mode == "static_q50":
                thr = float(np.quantile(seed_sc, q_lvl)) if len(seed_sc) else 0.5
                sel = sc_cb >= thr
            elif thr_mode == "zerofit":
                sel = np.ones(len(sc_cb), np.bool_)
            else:
                raise ValueError(thr_mode)

            tm = evaluate_trade_metrics(t_cb[sel], sym_cb[sel], v_cb[sel], half_months or [], n_boot=2000)
            pf = simulate_portfolio(t_cb[sel], ex_cb[sel], sym_cb[sel], v_cb[sel], sc_cb[sel],
                                    split_lo, split_hi, max_concurrent=max_conc, leverage=1.0)
            pf.pop("admitted_mask", None)
            lf = paired_ml_lift_bootstrap(t_cb, v_cb, sel, v_cb, n_boot=2000) if thr_mode != "zerofit" else {"delta_mean_bps": 0.0, "p_lift_le_0": 1.0}
            per_d[f"bps_{d}__long_only"] = {
                "n_raw": int(len(t)),
                "n_after_cb": int(len(t_cb)),
                "cb_blocked_pct": round(100.0 * (1.0 - len(t_cb) / max(len(t), 1)), 1),
                "pass_rate_pct": round(100.0 * float(sel.mean()) if len(sel) else 0.0, 1),
                "trades": tm,
                "lift_vs_cb_zf": lf,
                "pf1x": pf,
            }
            prio = 10.0 if d >= 200 else 0.0
            comb_t.append(t_cb[sel]); comb_ex.append(ex_cb[sel]); comb_sym.append(sym_cb[sel])
            comb_v.append(v_cb[sel]); comb_sc.append(sc_cb[sel] + prio)
            all_t_base.append(t); all_v_base.append(v)

        ct = np.concatenate(comb_t); cex = np.concatenate(comb_ex); csym = np.concatenate(comb_sym)
        cv = np.concatenate(comb_v); csc = np.concatenate(comb_sc)
        pf1 = simulate_portfolio(ct, cex, csym, cv, csc, split_lo, split_hi, max_concurrent=max_conc, leverage=1.0)
        adm = pf1.pop("admitted_mask")
        pf2 = simulate_portfolio(ct, cex, csym, cv, csc, split_lo, split_hi, max_concurrent=max_conc, leverage=2.0)
        pf2.pop("admitted_mask", None)
        ctm = evaluate_trade_metrics(ct[adm], csym[adm], cv[adm], half_months or [], n_boot=2000)
        return {
            "per_depth": per_d,
            "combined_admitted": ctm,
            "combined_pf1x": pf1,
            "combined_pf2x": pf2,
            "scores_out": new_seeds,
        }

    # Seed trailing scores strictly from `train` (for `val`), and from `val` (for `test`)
    tr_seeds = {d: score_pooled(model_tr, ev180[d]["X"][ev180[d]["split_id"] == 0]) for d in (120, 160, 200)}

    # 2. Clean 9-config hardening ablation on `val` -> `test` (using rolling_q50 vs static_q50 vs zerofit)
    ablation = {}
    val_ranking = []
    log("\n=== [Stage 1/3] Hardening Ablation on `val` (Sep-Oct) & ONE-SHOT `test` (Oct-Nov) ===")
    for cb_m in cb_modes:
        for sl_m in sl_modes:
            for thr_m in ("rolling_q50", "static_q50", "zerofit"):
                # Only run static_q50 & zerofit on key rows to keep report crisp, run rolling_q50 on full 3x3
                if thr_m != "rolling_q50" and not (cb_m in ("cb_off", "cb_moderate") and sl_m in ("none", "sl800")):
                    continue
                val_r = eval_combo_on_split(model_tr, ev180, cb_180[cb_m], 1, va_lo, va_hi, sl_m, thr_m, tr_seeds, (120, 200))
                te_r = eval_combo_on_split(model_tr, ev180, cb_180[cb_m], 2, te_lo, te_hi, sl_m, thr_m, val_r["scores_out"], (120, 200), ds["test_half_months"])
                val_r.pop("scores_out", None)
                te_r.pop("scores_out", None)

                key = f"{cb_m}__{sl_m}__{thr_m}"
                ablation[key] = {"val": val_r, "test": te_r}
                vp = val_r["combined_pf1x"]
                tp = te_r["combined_pf1x"]
                t120 = te_r["per_depth"]["bps_120__long_only"]
                t200 = te_r["per_depth"]["bps_200__long_only"]
                log(
                    f"  [{key:30s}] VAL(ret={vp['total_return_pct']:+5.1f}% Sh={vp['ann_sharpe']:+5.2f} DD={vp['max_dd_pct']:4.1f}%) | "
                    f"TEST(ret={tp['total_return_pct']:+5.1f}% Sh={tp['ann_sharpe']:+5.2f} DD={tp['max_dd_pct']:4.1f}% p={tp['daily_p_le_0']:.4f} "
                    f"| b120={t120['trades']['mean_bps']:+5.1f}bp[pass={t120['pass_rate_pct']:4.1f}%] b200={t200['trades']['mean_bps']:+5.1f}bp[pass={t200['pass_rate_pct']:4.1f}%])"
                )
                if thr_m == "rolling_q50" and cb_m != "cb_off" and sl_m != "none":
                    # Pre-registered selection among hardened configs strictly on `val` (DD-penalized Sharpe)
                    obj = vp["ann_sharpe"] - max(0.0, vp["max_dd_pct"] - 5.0) * 0.5
                    val_ranking.append((obj, cb_m, sl_m, key))

    val_ranking.sort(key=lambda x: -x[0])
    best_obj, sel_cb, sel_sl, sel_key = val_ranking[0]
    log(f"\n>>> VAL-SELECTED HARDENED CONFIG: `{sel_key}` (cb={sel_cb}, sl={sel_sl}, val_obj={best_obj:.2f})")

    # 3. Freeze production `strategy_b_gbdt_v2.json` strictly on Jun-Nov (train+val fit -> Nov rolling seed; ZERO Dec data!)
    log("\n=== [Stage 2/3] Freezing Production `strategy_b_gbdt_v2.json` (Jun-Nov ONLY; ZERO Dec data!) ===")
    X_fit_v2 = np.vstack([ev180[int(d)]["X"][(ev180[int(d)]["split_id"] == 0) | (ev180[int(d)]["split_id"] == 1)] for d in depths])
    y_fit_v2 = np.concatenate([ev180[int(d)]["v_none"][(ev180[int(d)]["split_id"] == 0) | (ev180[int(d)]["split_id"] == 1)] for d in depths])
    model_v2 = fit_pooled_gbdt(X_fit_v2, y_fit_v2, seed=int(cfg["ml"]["seed"]))
    # Calibration trailing scores strictly from Oct 17..Nov 30 (test split, NEVER Dec!)
    nov_seeds_v2 = {}
    for d in (120, 160, 200):
        ed = ev180[d]
        m_nov = ed["split_id"] == 2
        cb_ok = ~cb_180[sel_cb][ed["t"][m_nov]]
        sc_nov = score_pooled(model_v2, ed["X"][m_nov][cb_ok])
        nov_seeds_v2[d] = sc_nov

    # 4. Out-of-Training Stress Replay on Burned Dec 1-7 Waterfall (comparing R7-unhardened vs R8-hardened!)
    log("\n=== [Stage 3/3] Dec 1-7 Waterfall Stress Replay (Burned R7 Window; Frozen v2 Model, ZERO Dec Training) ===")
    stress_results = {}
    for label, cb_m, sl_m, thr_m in (
        ("unhardened_baseline_static", "cb_off", "none", "static_q50"),
        ("hardened_val_selected_rolling", sel_cb, sel_sl, "rolling_q50"),
        ("hardened_cb_moderate_sl800_rolling", "cb_moderate", "sl800", "rolling_q50"),
        ("hardened_cb_strict_sl800_rolling", "cb_strict", "sl800", "rolling_q50"),
        ("hardened_val_selected_b120_only", sel_cb, sel_sl, "rolling_q50"),
    ):
        ev_d = (120,) if "b120_only" in label else (120, 200)
        sr = eval_combo_on_split(model_v2, ev_stress, cb_str[cb_m], 2, st_lo, st_hi, sl_m, thr_m, nov_seeds_v2, ev_d, ds_stress["test_half_months"])
        sr.pop("scores_out", None)
        stress_results[label] = sr
        sp1 = sr["combined_pf1x"]
        stm = sr["combined_admitted"]
        b120_s = sr["per_depth"]["bps_120__long_only"]
        b200_s = sr["per_depth"].get("bps_200__long_only")
        b200_txt = f" b200={b200_s['trades']['mean_bps']:+5.1f}bp(n={b200_s['trades']['n_trades']},pass={b200_s['pass_rate_pct']:4.1f}%)" if b200_s else ""
        log(
            f"  [STRESS {label:34s}] n={stm['n_trades']:3d} mean={stm['mean_bps']:+5.1f}bp win={100*stm['win_rate']:4.1f}% worst={stm['worst_trade_bps']:+6.1f}bp "
            f"| PF1x: ret={sp1['total_return_pct']:+5.2f}% DD={sp1['max_dd_pct']:4.2f}% ($189->${sp1['end_equity_189']:.1f}) "
            f"| b120={b120_s['trades']['mean_bps']:+5.1f}bp(pass={b120_s['pass_rate_pct']:4.1f}%){b200_txt}"
        )

    # Save frozen portable strategy_b_gbdt_v2.json
    model_dir = out_root / "model_v2"
    model_dir.mkdir(parents=True, exist_ok=True)
    bundle_v2 = {
        "model_id": "strategy_b_gbdt_v2",
        "created_at_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "training_dataset_sha256": ds["sha256"],
        "training_window_utc": ["2026-06-01T00:00:00Z", "2026-10-16T00:00:00Z"],
        "seed_calibration_window_utc": ["2026-10-17T00:00:00Z", "2026-12-01T00:00:00Z"],
        "fresh_forward_holdout_from": cfg["dataset"]["sealed_holdout_from"],
        "symbols": ds["symbols"],
        "feature_names": POOLED_FEATURE_NAMES,
        "policy": {
            "side": "long_only",
            "depths_bps": [200.0, 120.0],
            "tp_frac": 1.0,
            "ttl_bars": 60,
            "catastrophic_sl_bps": 800.0 if sel_sl == "sl800" else 1000.0,
            "circuit_breaker_mode": sel_cb,
            "circuit_breaker_cooldown_bars": 60,
            "threshold_mode": "rolling_causal_quantile",
            "rolling_window": win_q,
            "rolling_q": q_lvl,
            "max_concurrent": max_conc,
            "leverage": 1.0,
        },
        "pooled_model": {
            "train_n": model_v2["train_n"],
            "lgbm_clf_std_model": model_v2["clf_std"].model_to_string(),
            "lgbm_clf_et_model": model_v2["clf_et"].model_to_string(),
            "lgbm_reg_huber_model": model_v2["reg_hub"].model_to_string(),
        },
        "rolling_seed_scores": {
            f"bps_{d}__long_only": [round(float(x), 6) for x in nov_seeds_v2[d][-win_q:]]
            for d in (120, 200)
        },
    }
    raw_v2 = (json.dumps(bundle_v2, indent=2) + "\n").encode()
    v2_sha = sha256_bytes(raw_v2)
    (model_dir / "strategy_b_gbdt_v2.json").write_bytes(raw_v2)
    (model_dir / "model_manifest_v2.json").write_text(json.dumps({
        "model_id": "strategy_b_gbdt_v2",
        "model_file": "strategy_b_gbdt_v2.json",
        "model_sha256": v2_sha,
        "model_size_bytes": len(raw_v2),
        "selected_cb": sel_cb,
        "selected_sl": sel_sl,
        "created_at_utc": bundle_v2["created_at_utc"],
    }, indent=2, sort_keys=True) + "\n")

    # Pre-registered R8 hardening success check (on Oct-Nov OOS `test` + Dec 1-7 stress improvement)
    sel_te = ablation[sel_key]["test"]["combined_pf1x"]
    sel_st = stress_results["hardened_val_selected_rolling"]["combined_pf1x"]
    unh_st = stress_results["unhardened_baseline_static"]["combined_pf1x"]
    r8_gates = {
        "oct_nov_test_ret_gt_5pct": sel_te["total_return_pct"] > 5.0,
        "oct_nov_test_sharpe_gt_2.5": sel_te["ann_sharpe"] > 2.5,
        "oct_nov_test_dd_lt_5pct": sel_te["max_dd_pct"] < 5.0,
        "oct_nov_test_p_lt_0.05": sel_te["daily_p_le_0"] < 0.05,
        "dec1_7_stress_dd_cut_below_6pct": sel_st["max_dd_pct"] < 6.0,
        "dec1_7_stress_beats_unhardened": sel_st["total_return_pct"] > unh_st["total_return_pct"],
    }
    r8_pass = all(r8_gates.values())

    summary = {
        "study_id": cfg["study_id"],
        "title": cfg["title"],
        "completed_at_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "elapsed_s": round(time.time() - t0, 1),
        "dataset_sha256": ds["sha256"],
        "fresh_forward_holdout_from": cfg["dataset"]["sealed_holdout_from"],
        "frozen_model_v2_sha256": v2_sha,
        "selected_hardening": {"key": sel_key, "cb_mode": sel_cb, "sl_mode": sel_sl},
        "r8_gates": r8_gates,
        "r8_pass": r8_pass,
        "ablation_oct_nov": ablation,
        "stress_replay_dec1_7": stress_results,
    }
    res_path = out_root / "rsi_r8_results.json"
    res_path.write_text(json.dumps(summary, indent=2) + "\n")
    log(f"\nSaved {res_path} | model_v2 sha={v2_sha[:16]} | r8_pass={r8_pass} ({r8_gates}) | elapsed={summary['elapsed_s']}s")
    log("@@STAGE_OK pipeline@@")
    log_fp.close()


if __name__ == "__main__":
    main()
