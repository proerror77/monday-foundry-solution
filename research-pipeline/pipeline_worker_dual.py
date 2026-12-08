"""Unified Dual-Strategy Worker: Direction A (1h-24h Trend/OI/Funding GBDT) + Clean Strategy B (Deep Wick GBDT) + Low-Correlation Combiner."""
import datetime
import hashlib
import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from lib.dataset import load_pinned_dataset
from lib.dirA_engine import train_and_eval_dirA
from lib.dirA_features import build_dirA_feature_tensor, load_dirA_dataset
from lib.dual_combiner import combine_dual_portfolio, run_clean_dirB_sleeve


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def main():
    t0 = time.time()
    cfg_path = Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / "configs/rsi_r5_dirA_dual_180d.json"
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
    log(f"Starting Unified Dual-Strategy RSI Pipeline: {cfg['study_id']}")

    # 1. Direction A (183d 1h OHLCV + OI + Funding + Premium)
    log("\n=== [Stage 1/3] Direction A: 1h-24h Trend / OI / Funding / Premium GBDT ===")
    dA = load_dirA_dataset(cfg, data_dir, log_fn=log)
    feat_A = build_dirA_feature_tensor(dA, log_fn=log)
    res_A = train_and_eval_dirA(dA, feat_A, cfg, log_fn=log)
    sel_A = res_A["selected_dirA"]
    sel_A_cs = res_A["selected_dirA_csls"]
    log(
        f">>> SELECTED DirA overall: `{sel_A['id']}` | TEST(11bp): ret={sel_A['test_taker']['total_return_pct']:+.2f}% "
        f"Sh={sel_A['test_taker']['ann_sharpe']:+.2f} DD={sel_A['test_taker']['max_dd_pct']:.2f}% p={sel_A['test_taker']['p_le_0']:.4f}"
    )
    log(
        f">>> SELECTED DirA CS-LS:   `{sel_A_cs['id']}` | TEST(11bp): ret={sel_A_cs['test_taker']['total_return_pct']:+.2f}% "
        f"Sh={sel_A_cs['test_taker']['ann_sharpe']:+.2f} DD={sel_A_cs['test_taker']['max_dd_pct']:.2f}% p={sel_A_cs['test_taker']['p_le_0']:.4f}"
    )

    # 2. Clean Strategy B (LD-RSI-R4-01 compliant: NO tight SL, NO 240-combo grid search, max_concurrent=4)
    log("\n=== [Stage 2/3] Clean Strategy B: Deep Wick-Catching GBDT-Top50 (No Tight SL, Cap 4) ===")
    ds_1m = load_pinned_dataset(cfg, data_dir, log_fn=log)
    res_B = run_clean_dirB_sleeve(ds_1m, cfg, log_fn=log)
    sel_B_key = res_B["selected_dirB_key"]
    sel_B = res_B["sleeves"][sel_B_key]
    log(
        f">>> SELECTED DirB (val-picked): `{sel_B_key}` | TEST: ret={sel_B['test_daily_stats']['total_return_pct']:+.2f}% "
        f"Sh={sel_B['test_daily_stats']['ann_sharpe']:+.2f} DD={sel_B['test_daily_stats']['max_dd_pct']:.2f}% "
        f"p={sel_B['test_daily_stats']['p_le_0']:.4f}"
    )

    # 3. Dual-Strategy Low-Correlation Combiner on EXACT Same 45-Day Test Calendar
    log("\n=== [Stage 3/3] Dual-Strategy (A + B) Correlation & Combined Portfolio Evaluation ===")
    combos = {}
    pairs = [
        ("bestA_taker__plus__bestB", sel_A["val_day_rets"], sel_A["test_day_rets"],
         sel_B["val_day_rets"], sel_B["test_day_rets"]),
        ("bestA_csls_taker__plus__bestB", sel_A_cs["val_day_rets"], sel_A_cs["test_day_rets"],
         sel_B["val_day_rets"], sel_B["test_day_rets"]),
        ("bestA_mixed7.5bp__plus__bestB", sel_A["val_day_rets"], sel_A["test_day_rets_mixed"],
         sel_B["val_day_rets"], sel_B["test_day_rets"]),
        ("bestA_taker__plus__B_bps200_both", sel_A["val_day_rets"], sel_A["test_day_rets"],
         res_B["sleeves"]["bps_200__both"]["val_day_rets"], res_B["sleeves"]["bps_200__both"]["test_day_rets"]),
    ]
    for cname, av, at, bv, bt in pairs:
        cb = combine_dual_portfolio(cname, av, at, bv, bt)
        combos[cname] = cb
        rp = cb["portfolios_test"]["dual_risk_parity_1x"]
        eq50 = cb["portfolios_test"]["dual_50_50_1x"]
        st2 = cb["portfolios_test"]["dual_stacked_2x"]
        log(
            f"  [{cname}] corr(val={cb['corr_val']['pearson']:+.3f}, test={cb['corr_test']['pearson']:+.3f}) "
            f"| RP-1x(wA={cb['risk_parity_weights_from_val']['w_A']:.2f}): ret={rp['total_return_pct']:+.2f}% Sh={rp['ann_sharpe']:+.2f} DD={rp['max_dd_pct']:.2f}% p={rp['p_le_0']:.4f} "
            f"| 50/50: ret={eq50['total_return_pct']:+.2f}% Sh={eq50['ann_sharpe']:+.2f} DD={eq50['max_dd_pct']:.2f}% "
            f"| Stacked-2x: ret={st2['total_return_pct']:+.2f}% Sh={st2['ann_sharpe']:+.2f} DD={st2['max_dd_pct']:.2f}%"
        )

    # Pre-registered gate checks
    primary_combo = combos["bestA_taker__plus__bestB"]
    rp_p = primary_combo["portfolios_test"]["dual_risk_parity_1x"]
    dirA_pass = (
        sel_A["test_taker"]["total_return_pct"] > 0.0
        and sel_A["test_taker"]["ann_sharpe"] >= 1.0
        and sel_A["test_taker"]["p_le_0"] < 0.05
        and sel_A["test_taker"]["max_dd_pct"] <= 15.0
    )
    dirB_pass = (
        sel_B["test_daily_stats"]["total_return_pct"] > 0.0
        and sel_B["test_daily_stats"]["ann_sharpe"] >= 1.0
        and sel_B["test_daily_stats"]["p_le_0"] < 0.05
        and sel_B["test_daily_stats"]["max_dd_pct"] <= 15.0
    )
    dual_pass = (
        rp_p["total_return_pct"] > 0.0
        and rp_p["ann_sharpe"] >= 1.5
        and rp_p["p_le_0"] < 0.05
        and rp_p["max_dd_pct"] <= 10.0
        and abs(primary_combo["corr_test"]["pearson"]) < 0.35
    )

    code_hashes = {
        p.name: sha256_file(p)
        for p in sorted([cfg_path, HERE / "pipeline_worker_dual.py"] + list((HERE / "lib").glob("*.py")))
    }

    # Strip numpy arrays before JSON dump
    def strip_arr(d):
        return {k: v for k, v in d.items() if "day_rets" not in k}

    summary = {
        "study_id": cfg["study_id"],
        "title": cfg["title"],
        "completed_at_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "elapsed_s": round(time.time() - t0, 1),
        "dataset_1m_sha256": ds_1m["sha256"],
        "dataset_dirA_sha256": dA["sha256"],
        "sealed_holdout_from": cfg["dataset"]["sealed_holdout_from"],
        "code_hashes": code_hashes,
        "gates": {
            "dirA_pass": dirA_pass,
            "dirB_pass": dirB_pass,
            "dual_pass": dual_pass,
        },
        "dirA": {
            "best_zerofit_key": res_A["best_zerofit_key"],
            "zerofit": res_A["zerofit"],
            "selected_dirA": strip_arr(sel_A),
            "selected_dirA_csls": strip_arr(sel_A_cs),
            "all_candidates": res_A["all_candidates_summary"],
            "horizons": res_A["horizons"],
        },
        "dirB": {
            "selected_dirB_key": sel_B_key,
            "sleeves": {k: strip_arr(v) for k, v in res_B["sleeves"].items()},
        },
        "dual_combinations": combos,
    }
    res_path = out_root / "rsi_r5_dual_results.json"
    res_path.write_text(json.dumps(summary, indent=2) + "\n")
    log(f"\nSaved {res_path} ({res_path.stat().st_size / 1e3:.1f} KB) | gates={summary['gates']} | elapsed={summary['elapsed_s']}s")
    log("@@STAGE_OK pipeline@@")
    log_fp.close()


if __name__ == "__main__":
    main()
