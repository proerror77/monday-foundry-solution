"""Unified Config-Driven RSI Quant ML Pipeline Worker (runs on Colab T4 GPU or local CPU).

Executes end-to-end with zero lookahead and zero manual stops:
  1. Verified pinned GCS dataset load + sealed holdout guard
  2. Strictly causal multi-horizon + cross-sectional panel & 60-bar sequence tensor extraction
  3. Multi-model GPU/CPU ML suite (Logistic, LightGBM, HistGBDT, PyTorch DualBranchTCN, Ensemble)
     + Post-Fill Early-Knife-Cut classifier (features <= close[t], acts at close[t+1])
  4. Strict `val`-only selection of (model, keep_frac, hard_sl, post_fill_cut_thr)
  5. ONE-SHOT `test` evaluation:
     - Trade-level 24h daily-block bootstrap 95% CI, p-value, ex-best-symbol, ex-best-day, half-months
     - Paired 24h daily-block ML-vs-ZeroFit significance lift test (`p_lift_le_0`)
     - Chronological concurrency-capped portfolio equity ($1,000 & $189 live-scale, max 4 slots, 1x & 2x)
"""
import datetime
import hashlib
import json
import os
import sys
import time
from pathlib import Path

import numpy as np

# Ensure local lib/ is importable whether run locally or uploaded to /content/rsi_pipeline
HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from lib.dataset import load_pinned_dataset
from lib.events_and_features import (
    POST_EXTRA_NAMES,
    PRE_FEATURE_NAMES,
    extract_depth_dataset,
    precompute_panel_cache,
)
from lib.ml_models import fit_postfill_knifecut_model, fit_pretrade_suite
from lib.stats_gates import (
    evaluate_trade_metrics,
    paired_ml_lift_bootstrap,
    simulate_portfolio,
)


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def run_cell(
    depth_bps: float,
    sides_mode: str,
    ev: dict,
    ds: dict,
    cfg: dict,
    log_fn=print,
) -> dict:
    """Run full Zero-Fit -> ML/DL GPU -> Post-Fill Cut -> Portfolio Risk -> One-Shot Test for one cell."""
    if sides_mode == "long_only":
        keep = ev["side"] == 1
    else:
        keep = np.ones(len(ev["t"]), np.bool_)

    t = ev["t"][keep]
    sym = ev["sym"][keep]
    ex_nosl = ev["ex_nosl"][keep]
    ex_sl1 = ev["ex_sl1"][keep]
    ex_sl2 = ev["ex_sl2"][keep]
    v_nosl = ev["v_nosl"][keep]
    z_nosl = ev["z_nosl"][keep]
    v_sl1 = ev["v_sl1"][keep]
    v_sl2 = ev["v_sl2"][keep]
    v_cut1 = ev["v_cut1"][keep]
    sp = ev["split_id"][keep]
    X_pre = ev["X_pre"][keep]
    X_post = ev["X_post"][keep]
    X_seq = ev["X_seq"][keep]

    m_tr = sp == 0
    m_va = sp == 1
    m_te = sp == 2
    n_tr, n_va, n_te = int(m_tr.sum()), int(m_va.sum()), int(m_te.sum())
    log_fn(f"\n=== Cell depth={depth_bps:.0f}bps | sides={sides_mode} | train={n_tr} val={n_va} test={n_te} ===")

    g_cfg = cfg["gates"]
    p_cfg = cfg["portfolio"]
    ml_cfg = cfg["ml"]
    n_boot = int(g_cfg["bootstrap_iters"])
    max_conc = int(p_cfg["max_concurrent"])
    init_cap = float(p_cfg["initial_capital_usd"])
    live_cap = float(p_cfg["live_scale_usd"])
    hm = ds["test_half_months"]
    va_lo, va_hi = ds["splits"]["val"]
    te_lo, te_hi = ds["splits"]["test"]

    # Map SL options
    sl_map = {
        "none": (v_nosl, ex_nosl),
        f"sl{int(ev['sl1_bps'])}": (v_sl1, ex_sl1),
        f"sl{int(ev['sl2_bps'])}": (v_sl2, ex_sl2),
    }

    # 1. Zero-Fit baselines (raw & portfolio-capped across SL grid)
    zf_baselines = {}
    for sl_name, (v_arr, ex_arr) in sl_map.items():
        tr_m = evaluate_trade_metrics(t[m_tr], sym[m_tr], v_arr[m_tr], hm, n_boot=1000)
        va_m = evaluate_trade_metrics(t[m_va], sym[m_va], v_arr[m_va], hm, n_boot=2000)
        te_m = evaluate_trade_metrics(t[m_te], sym[m_te], v_arr[m_te], hm, n_boot=n_boot)
        # Zero-Fit portfolio ranking uses deterministic causal liquidity rank (`tv_rank_cs`, col 27)
        zf_rank_va = X_pre[m_va, 27]
        zf_rank_te = X_pre[m_te, 27]
        pf_va = simulate_portfolio(t[m_va], ex_arr[m_va], sym[m_va], v_arr[m_va], zf_rank_va,
                                   va_lo, va_hi, max_conc, 1.0, init_cap, live_cap)
        pf_te_1x = simulate_portfolio(t[m_te], ex_arr[m_te], sym[m_te], v_arr[m_te], zf_rank_te,
                                      te_lo, te_hi, max_conc, 1.0, init_cap, live_cap)
        pf_te_2x = simulate_portfolio(t[m_te], ex_arr[m_te], sym[m_te], v_arr[m_te], zf_rank_te,
                                      te_lo, te_hi, max_conc, 2.0, init_cap, live_cap)
        for pfd in (pf_va, pf_te_1x, pf_te_2x):
            pfd.pop("admitted_mask", None)
        zf_baselines[sl_name] = {
            "train": tr_m, "val": va_m, "test": te_m,
            "val_portfolio_1x": pf_va,
            "test_portfolio_1x": pf_te_1x,
            "test_portfolio_2x": pf_te_2x,
        }
    log_fn(
        f"  Zero-Fit(none) test: mean={zf_baselines['none']['test']['mean_bps']:+.2f}bp "
        f"CI=[{zf_baselines['none']['test']['ci95_lo']:+.1f},{zf_baselines['none']['test']['ci95_hi']:+.1f}] "
        f"p={zf_baselines['none']['test']['p_le_0']:.4f} | PF(1x,cap4): ret={zf_baselines['none']['test_portfolio_1x']['total_return_pct']:+.2f}% "
        f"Sh={zf_baselines['none']['test_portfolio_1x']['ann_sharpe']:.2f} DD={zf_baselines['none']['test_portfolio_1x']['max_dd_pct']:.2f}%"
    )

    # 2. Fit Pre-Trade ML/DL Suite strictly on `train` (target = primary no-SL VIP0 net)
    pre_suite = fit_pretrade_suite(X_pre, X_seq, v_nosl, sp, PRE_FEATURE_NAMES, ml_cfg, log_fn=log_fn)

    # 3. Fit Post-Fill Early-Knife-Cut model strictly on `train` (features <= close[t])
    post_names = PRE_FEATURE_NAMES + POST_EXTRA_NAMES
    post_cut = fit_postfill_knifecut_model(X_post, v_nosl, v_cut1, sp, post_names, seed=int(ml_cfg["seed"]))
    log_fn(f"  Post-Fill Knife-Cut AUC: val={post_cut['val_auc']:.3f} | test={post_cut['test_auc']:.3f}")

    # 4. Strict `val`-only selection of (model, keep_frac, sl_name, cut_thr)
    #    Pre-registered objective on `val`: maximize portfolio annualized Sharpe (with drawdown penalty),
    #    requiring sufficient `val` trades so threshold cannot overfit to 5 lucky trades.
    min_val_trades = 45 if depth_bps >= 200.0 else 90
    keep_grid = ml_cfg["keep_frac_grid"]
    cut_grid = [None] + list(ml_cfg["post_fill_cut_thresholds"])

    best_val_obj = -1e9
    best_policy = None
    val_leaderboard = []

    for mname in ml_cfg["models"]:
        sc_va = pre_suite["scores"][mname]["val"]
        for kf in keep_grid:
            thr = float(np.quantile(sc_va, 1.0 - kf)) if kf < 1.0 else -1e9
            sel_va = sc_va >= thr
            if int(sel_va.sum()) < min_val_trades:
                continue
            for sl_name, (v_arr, ex_arr) in sl_map.items():
                v_va_base = v_arr[m_va]
                ex_va_base = ex_arr[m_va]
                for c_thr in cut_grid:
                    if c_thr is None:
                        v_eff = v_va_base[sel_va]
                        ex_eff = ex_va_base[sel_va]
                    else:
                        do_cut = post_cut["probs"]["val"][sel_va] >= c_thr
                        v_eff = np.where(do_cut, v_cut1[m_va][sel_va], v_va_base[sel_va])
                        ex_eff = np.where(do_cut, t[m_va][sel_va] + 1, ex_va_base[sel_va])

                    pf = simulate_portfolio(
                        t[m_va][sel_va], ex_eff, sym[m_va][sel_va], v_eff, sc_va[sel_va],
                        va_lo, va_hi, max_conc, 1.0, init_cap, live_cap
                    )
                    if pf["admitted_trades"] < min_val_trades:
                        continue
                    # Risk-adjusted objective strictly on `val`
                    dd_pen = max(0.0, pf["max_dd_pct"] - 10.0) * 0.25
                    obj = pf["ann_sharpe"] - dd_pen
                    val_leaderboard.append({
                        "model": mname, "keep_frac": kf, "sl": sl_name, "cut_thr": c_thr,
                        "val_trades": pf["admitted_trades"], "val_ret_pct": pf["total_return_pct"],
                        "val_sharpe": pf["ann_sharpe"], "val_dd_pct": pf["max_dd_pct"], "val_obj": round(obj, 3),
                    })
                    if obj > best_val_obj:
                        best_val_obj = obj
                        best_policy = {
                            "model": mname, "keep_frac": kf, "sl": sl_name, "cut_thr": c_thr,
                            "score_threshold_from_val": thr,
                        }

    # Fallback if strict min_val_trades filtered all
    if best_policy is None:
        best_policy = {"model": "ensemble", "keep_frac": 0.50, "sl": "none", "cut_thr": None,
                       "score_threshold_from_val": float(np.quantile(pre_suite["scores"]["ensemble"]["val"], 0.50))}

    val_leaderboard.sort(key=lambda r: -r["val_obj"])

    # 5. ONE-SHOT Evaluation on `test` using FROZEN `best_policy` (using threshold frozen from `val`!)
    def eval_policy_on_test(policy: dict) -> dict:
        mname = policy["model"]
        kf = policy["keep_frac"]
        sl_name = policy["sl"]
        c_thr = policy["cut_thr"]
        thr = policy["score_threshold_from_val"]

        sc_te = pre_suite["scores"][mname]["test"]
        sel_te = sc_te >= thr
        # If val distribution shifted so severely that <10 trades pass, record honestly (no re-fitting!)
        v_arr, ex_arr = sl_map[sl_name]
        v_te_base = v_arr[m_te]
        ex_te_base = ex_arr[m_te]
        if c_thr is None:
            do_cut_all = np.zeros(n_te, np.bool_)
        else:
            do_cut_all = post_cut["probs"]["test"] >= c_thr

        v_te_all = np.where(do_cut_all, v_cut1[m_te], v_te_base)
        ex_te_all = np.where(do_cut_all, t[m_te] + 1, ex_te_base)

        tm = evaluate_trade_metrics(t[m_te][sel_te], sym[m_te][sel_te], v_te_all[sel_te], hm, n_boot=n_boot)
        # Paired lift vs Zero-Fit (no-SL baseline) on EXACT same `test` days!
        lift_vs_nosl = paired_ml_lift_bootstrap(t[m_te], v_nosl[m_te], sel_te, v_te_all, n_boot=n_boot)
        # Also paired lift vs Zero-Fit with SAME SL
        lift_vs_samesl = paired_ml_lift_bootstrap(t[m_te], v_te_base, sel_te, v_te_all, n_boot=n_boot)

        pf1 = simulate_portfolio(t[m_te][sel_te], ex_te_all[sel_te], sym[m_te][sel_te],
                                 v_te_all[sel_te], sc_te[sel_te], te_lo, te_hi, max_conc, 1.0, init_cap, live_cap)
        pf2 = simulate_portfolio(t[m_te][sel_te], ex_te_all[sel_te], sym[m_te][sel_te],
                                 v_te_all[sel_te], sc_te[sel_te], te_lo, te_hi, max_conc, 2.0, init_cap, live_cap)
        pf1.pop("admitted_mask", None)
        pf2.pop("admitted_mask", None)

        min_tr_gate = int(g_cfg["min_test_trades_deep"] if depth_bps >= 200.0 else g_cfg["min_test_trades_high_freq"])
        gate_checks = {
            "n_trades_ok": tm["n_trades"] >= min_tr_gate,
            "n_symbols_ok": tm["n_symbols"] >= int(g_cfg["min_test_symbols"]),
            "mean_gt_0": tm["mean_bps"] > 0.0,
            "ci95_lo_gt_0": tm["ci95_lo"] > 0.0,
            "ex_best_sym_gt_0": tm["ex_best_sym_bps"] > 0.0,
            "ex_best_day_gt_0": tm["ex_best_day_bps"] > 0.0,
            "pos_hm_ok": tm["pos_half_months"] >= int(g_cfg["min_pos_half_months"]),
            "pf_sharpe_ok": pf1["ann_sharpe"] >= float(g_cfg["min_portfolio_sharpe"]),
            "pf_dd_ok": pf1["max_dd_pct"] <= float(g_cfg["max_portfolio_dd_pct"]),
        }
        gate_pass = all(gate_checks.values())
        return {
            "policy": policy,
            "cut_rate_on_selected": round(float(do_cut_all[sel_te].mean()) if sel_te.sum() else 0.0, 4),
            "test_trades": tm,
            "paired_lift_vs_zerofit_nosl": lift_vs_nosl,
            "paired_lift_vs_zerofit_samesl": lift_vs_samesl,
            "test_portfolio_1x": pf1,
            "test_portfolio_2x": pf2,
            "gate_checks": gate_checks,
            "gate_pass": gate_pass,
        }

    selected_test = eval_policy_on_test(best_policy)

    # Also evaluate each model's clean top-50% filter (no-SL, no-cut) transparently for full ablation visibility
    model_top50_ablation = {}
    for mname in ml_cfg["models"]:
        sc_va = pre_suite["scores"][mname]["val"]
        thr50 = float(np.quantile(sc_va, 0.50))
        pol50 = {"model": mname, "keep_frac": 0.50, "sl": "none", "cut_thr": None, "score_threshold_from_val": thr50}
        res50 = eval_policy_on_test(pol50)
        model_top50_ablation[mname] = {
            "test_n": res50["test_trades"]["n_trades"],
            "test_mean_bps": res50["test_trades"]["mean_bps"],
            "test_ci95_lo": res50["test_trades"]["ci95_lo"],
            "test_p_le_0": res50["test_trades"]["p_le_0"],
            "lift_bps": res50["paired_lift_vs_zerofit_nosl"]["delta_mean_bps"],
            "lift_p": res50["paired_lift_vs_zerofit_nosl"]["p_lift_le_0"],
            "pf1x_ret_pct": res50["test_portfolio_1x"]["total_return_pct"],
            "pf1x_sharpe": res50["test_portfolio_1x"]["ann_sharpe"],
            "pf1x_dd_pct": res50["test_portfolio_1x"]["max_dd_pct"],
        }

    st = selected_test
    log_fn(
        f"  SELECTED ({best_policy['model']} kf={best_policy['keep_frac']} {best_policy['sl']} cut={best_policy['cut_thr']}) "
        f"-> TEST: n={st['test_trades']['n_trades']} mean={st['test_trades']['mean_bps']:+.2f}bp "
        f"CI=[{st['test_trades']['ci95_lo']:+.1f},{st['test_trades']['ci95_hi']:+.1f}] p={st['test_trades']['p_le_0']:.4f} "
        f"| Lift={st['paired_lift_vs_zerofit_nosl']['delta_mean_bps']:+.2f}bp (p_lift={st['paired_lift_vs_zerofit_nosl']['p_lift_le_0']:.4f}) "
        f"| PF(1x): ret={st['test_portfolio_1x']['total_return_pct']:+.2f}% Sh={st['test_portfolio_1x']['ann_sharpe']:.2f} "
        f"DD={st['test_portfolio_1x']['max_dd_pct']:.2f}% | PASS={st['gate_pass']}"
    )

    return {
        "depth_bps": depth_bps,
        "sides_mode": sides_mode,
        "counts": {"train": n_tr, "val": n_va, "test": n_te},
        "zerofit_baselines": zf_baselines,
        "model_diagnostics": pre_suite["diagnostics"],
        "top_pre_features": pre_suite["top_features"],
        "tcn_device": pre_suite["tcn_device"],
        "postfill_knifecut": {
            "val_auc": post_cut["val_auc"],
            "test_auc": post_cut["test_auc"],
            "top_features": post_cut["top_features"],
        },
        "val_top5": val_leaderboard[:5],
        "selected_test": selected_test,
        "model_top50_ablation": model_top50_ablation,
    }


def main():
    t0 = time.time()
    cfg_path = Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / "configs/rsi_r4_ml_wick_180d.json"
    out_root = Path(os.environ.get("RSI_PIPE_OUT", str(HERE / "out")))
    data_dir = Path(os.environ.get("RSI_PIPE_DATA", str(HERE / "data")))
    out_root.mkdir(parents=True, exist_ok=True)
    log_fp = open(out_root / "pipeline_worker.log", "w")

    def log(msg):
        line = f"[{datetime.datetime.now(datetime.timezone.utc).strftime('%H:%M:%S')}] {msg}"
        print(line, flush=True)
        log_fp.write(line + "\n")
        log_fp.flush()

    cfg = json.loads(cfg_path.read_text())
    log(f"Starting Unified RSI ML Pipeline: {cfg['study_id']}")
    try:
        import torch
        log(f"PyTorch {torch.__version__} | CUDA available={torch.cuda.is_available()}"
            + (f" ({torch.cuda.get_device_name(0)})" if torch.cuda.is_available() else ""))
    except Exception as exc:
        log(f"PyTorch status: {exc}")

    ds = load_pinned_dataset(cfg, data_dir, log_fn=log)
    cache = precompute_panel_cache(ds, cfg, log_fn=log)

    cells = {}
    for depth_bps in cfg["strategy"]["depths_bps"]:
        log(f"\n>>> Extracting events + features + 60-bar tensors at depth={depth_bps:.0f} bps...")
        ev = extract_depth_dataset(ds, cache, cfg, float(depth_bps))
        for sides_mode in cfg["strategy"]["sides_modes"]:
            key = f"bps_{int(depth_bps)}__{sides_mode}"
            cells[key] = run_cell(float(depth_bps), sides_mode, ev, ds, cfg, log_fn=log)

    passed_cells = [k for k, v in cells.items() if v["selected_test"]["gate_pass"]]
    code_hashes = {
        p.name: sha256_file(p)
        for p in sorted([cfg_path, HERE / "pipeline_worker.py"] + list((HERE / "lib").glob("*.py")))
    }

    summary = {
        "study_id": cfg["study_id"],
        "title": cfg["title"],
        "completed_at_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "elapsed_s": round(time.time() - t0, 1),
        "dataset_sha256": ds["sha256"],
        "dataset_generation": cfg["dataset"]["generation"],
        "active_symbols": ds["symbols"],
        "splits": ds["splits"],
        "sealed_holdout_from": cfg["dataset"]["sealed_holdout_from"],
        "code_hashes": code_hashes,
        "passed_cells": passed_cells,
        "overall_pass": len(passed_cells) > 0,
        "cells": cells,
    }
    res_path = out_root / "rsi_r4_results.json"
    res_path.write_text(json.dumps(summary, indent=2) + "\n")
    log(f"\nSaved {res_path} ({res_path.stat().st_size / 1e3:.1f} KB) | passed_cells={passed_cells} | elapsed={summary['elapsed_s']}s")
    log("@@STAGE_OK pipeline@@")
    log_fp.close()


if __name__ == "__main__":
    main()
