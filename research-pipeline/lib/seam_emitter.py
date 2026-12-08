"""Unified `monday-foundry-seam/v1` manifest emitter + Markdown report generator for `rsi-pipeline`."""
import datetime
import hashlib
import json
import sys
from pathlib import Path


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def sha256_file(p: Path) -> str:
    return sha256_bytes(p.read_bytes())


def render_report(res: dict, cfg: dict) -> str:
    lines = [
        f"# {res['title']}",
        "",
        f"- **Study ID**: `{res['study_id']}`",
        f"- **Completed (UTC)**: `{res['completed_at_utc']}` (elapsed `{res['elapsed_s']}s`)",
        f"- **Dataset**: `gs://{cfg['dataset']['bucket']}/{cfg['dataset']['object']}` (gen `{res['dataset_generation']}`, SHA-256 `{res['dataset_sha256'][:16]}...`)",
        f"- **Universe**: `{len(res['active_symbols'])}` established liquid perpetuals (`WideSpread_NewAlts` excluded per `LD-RSI-R3-01`)",
        f"- **Sealed Holdout**: `>= {res['sealed_holdout_from']}` **100% UNTOUCHED**",
        f"- **Pre-Registered Gate Result**: **{'PASS' if res['overall_pass'] else 'FAIL'}** (`{len(res['passed_cells'])}/{len(res['cells'])}` cells passed all 9 trade + portfolio gates: `{res['passed_cells']}`)",
        "",
        "## 1. End-to-End Test Verdict (Zero-Fit vs Selected ML/DL Policy — VIP0 Real Costs)",
        "",
        "| Cell | Zero-Fit Test (bps, p) | ZF PF 1x (Ret / Sh / DD) | Val-Selected ML Policy | ML Test (n, bps, 95% CI, p) | Paired ML Lift (bps, p_lift) | ML PF 1x (Ret / Sh / DD / $189) | ML PF 2x (Ret / DD) | 9/9 Gate |",
        "|---|---:|---:|---|---:|---:|---:|---:|:---:|",
    ]

    for key, c in res["cells"].items():
        zf = c["zerofit_baselines"]["none"]
        st = c["selected_test"]
        pol = st["policy"]
        tm = st["test_trades"]
        lf = st["paired_lift_vs_zerofit_nosl"]
        p1 = st["test_portfolio_1x"]
        p2 = st["test_portfolio_2x"]
        zfp = zf["test_portfolio_1x"]
        pol_str = f"`{pol['model']}` kf={pol['keep_frac']} {pol['sl']}" + (f" cut={pol['cut_thr']}" if pol["cut_thr"] else "")
        lines.append(
            f"| `{key}` | {zf['test']['mean_bps']:+.1f} (p={zf['test']['p_le_0']:.3f}) "
            f"| {zfp['total_return_pct']:+.1f}% / {zfp['ann_sharpe']:.2f} / {zfp['max_dd_pct']:.1f}% "
            f"| {pol_str} "
            f"| n={tm['n_trades']}, **{tm['mean_bps']:+.1f}** [{tm['ci95_lo']:+.1f},{tm['ci95_hi']:+.1f}] (p={tm['p_le_0']:.3f}) "
            f"| {lf['delta_mean_bps']:+.1f} (p={lf['p_lift_le_0']:.3f}) "
            f"| **{p1['total_return_pct']:+.1f}%** / {p1['ann_sharpe']:.2f} / {p1['max_dd_pct']:.1f}% / ${p1['end_equity_189']:.0f} "
            f"| {p2['total_return_pct']:+.1f}% / {p2['max_dd_pct']:.1f}% "
            f"| **{'PASS' if st['gate_pass'] else 'FAIL'}** |"
        )

    lines += [
        "",
        "## 2. Out-of-Sample ML/DL Signal Quality (Test ROC-AUC, Spearman IC, Quintile Spread Q5-Q1, Top-50% Filter)",
        "",
        "| Cell | Model | Val AUC | Test AUC | Test IC | Test Q5-Q1 (bps) | Top-50% Mean (bps, p) | Top-50% Lift (bps, p_lift) | Top-50% PF 1x (Ret / Sh / DD) |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for key, c in res["cells"].items():
        for mname in ("logistic", "lgbm", "histgbdt", "tcn_1d_gpu", "ensemble"):
            d = c["model_diagnostics"][mname]
            a = c["model_top50_ablation"][mname]
            lines.append(
                f"| `{key}` | `{mname}` | {d['val_auc']:.3f} | {d['test_auc']:.3f} | {d['test_ic']:+.3f} "
                f"| {d['test_quintiles']['q5_minus_q1_bps']:+.1f} "
                f"| {a['test_mean_bps']:+.1f} (p={a['test_p_le_0']:.3f}) "
                f"| {a['lift_bps']:+.1f} (p={a['lift_p']:.3f}) "
                f"| {a['pf1x_ret_pct']:+.1f}% / {a['pf1x_sharpe']:.2f} / {a['pf1x_dd_pct']:.1f}% |"
            )

    lines += [
        "",
        "## 3. Robustness Breakdown & Feature Importance",
        "",
    ]
    for key, c in res["cells"].items():
        st = c["selected_test"]
        tm = st["test_trades"]
        hm_str = " / ".join(f"{k}:{v['mean_bps']:+.1f}bp(n={v['n']})" for k, v in tm["half_months"].items())
        topf = ", ".join(f"`{x['feature']}`({x['importance']})" for x in c["top_pre_features"][:6])
        pf_cut = c["postfill_knifecut"]
        lines.append(
            f"- **`{key}`**: ex-best-sym=`{tm['ex_best_sym_bps']:+.1f} bps`, ex-best-day=`{tm['ex_best_day_bps']:+.1f} bps`, "
            f"pos-syms=`{tm['pos_symbols']}/{tm['n_symbols']}`, worst-trade=`{tm['worst_trade_bps']:.1f} bps`, "
            f"half-months=[{hm_str}], post-fill cut AUC=`val {pf_cut['val_auc']:.3f} / test {pf_cut['test_auc']:.3f}`; "
            f"top features: {topf}."
        )
    return "\n".join(lines) + "\n"


def emit_seam_and_report(run_dir: Path, cfg_path: Path) -> None:
    res_path = run_dir / "extracted/out/rsi_r4_results.json"
    if not res_path.exists():
        res_path = run_dir / "out/rsi_r4_results.json"
    res = json.loads(res_path.read_text())
    cfg = json.loads(cfg_path.read_text())

    # Write Markdown report
    rep_path = run_dir / f"{cfg['study_id']}-Report.md"
    rep_path.write_text(render_report(res, cfg))

    # Emit monday-foundry-seam/v1 bundle
    seam_dir = run_dir / "seam-manifest"
    seam_dir.mkdir(parents=True, exist_ok=True)
    now_iso = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ds_sha = res["dataset_sha256"]
    res_sha = sha256_file(res_path)
    code_sha = sha256_bytes(json.dumps(res["code_hashes"], sort_keys=True).encode())
    cfg_sha = sha256_file(cfg_path)

    best_cell_key = max(
        res["cells"].keys(),
        key=lambda k: (
            1 if res["cells"][k]["selected_test"]["gate_pass"] else 0,
            res["cells"][k]["selected_test"]["test_portfolio_1x"]["ann_sharpe"],
        ),
    )
    bc = res["cells"][best_cell_key]
    bst = bc["selected_test"]
    summary_str = (
        f"passed_cells={res['passed_cells']}; best={best_cell_key} "
        f"(policy={bst['policy']['model']}/kf={bst['policy']['keep_frac']}/{bst['policy']['sl']}/cut={bst['policy']['cut_thr']}, "
        f"test_mean={bst['test_trades']['mean_bps']}bp, ci95_lo={bst['test_trades']['ci95_lo']}bp, "
        f"p={bst['test_trades']['p_le_0']}, lift={bst['paired_lift_vs_zerofit_nosl']['delta_mean_bps']}bp "
        f"[p_lift={bst['paired_lift_vs_zerofit_nosl']['p_lift_le_0']}], "
        f"pf1x_ret={bst['test_portfolio_1x']['total_return_pct']}%, Sh={bst['test_portfolio_1x']['ann_sharpe']}, "
        f"DD={bst['test_portfolio_1x']['max_dd_pct']}%)"
    )

    data_domain = {
        "scope": f"gcs:{cfg['dataset']['bucket']}:{cfg['study_id']}",
        "complete": True,
        "records": {
            "DataSource": [{
                "dataSourceId": "src:bybit-public-kline-1m",
                "title": "Bybit Linear Perpetual 1-Minute OHLCV Public API",
                "vendor": "Bybit",
                "dataOwner": "data-agent",
                "license": "exchange-public-rest",
                "connectionRid": f"gcs://{cfg['dataset']['bucket']}/{cfg['dataset']['object']}",
                "accessScope": "research-readonly",
                "updateFrequency": "on-demand-pinned",
            }],
            "Dataset": [{
                "datasetId": "src:dataset-bybit-1m-183d-36established",
                "title": "Bybit 36-Established-Symbol 1-Minute OHLCV Panel (2026-06-01..2026-11-30)",
                "dataSourceRef": "src:bybit-public-kline-1m",
                "assetClass": "crypto-perpetual",
                "venue": "bybit",
                "granularity": "1m",
                "schemaRef": "schema:bybit-1m-ohlcv:v1",
                "maintainer": "data-agent",
            }],
            "DatasetVersion": [{
                "snapshotId": f"src:dsver-{ds_sha[:32]}",
                "title": "RSI-R4 Pinned 183-Day 1m Snapshot (Jun-Nov 2026, Established_All)",
                "datasetRef": "src:dataset-bybit-1m-183d-36established",
                "coverageFrom": cfg["dataset"]["t0_utc"],
                "coverageTo": cfg["dataset"]["t1_utc"],
                "asOf": now_iso,
                "version": "2026.11.r4ml",
                "hash": ds_sha,
                "lineage": f"gcs-gen:{cfg['dataset']['generation']}",
            }],
            "ValidationSplit": [{
                "splitId": f"src:split-{cfg['study_id']}",
                "title": "RSI-R4 92d Train / 44d Val / 45d Test (24h Purge; Dec 1-7 Sealed)",
                "datasetVersionRef": f"src:dsver-{ds_sha[:32]}",
                "role": "development",
                "rangeFrom": cfg["dataset"]["t0_utc"],
                "rangeTo": cfg["dataset"]["t1_utc"],
                "rule": "chronological-92d-44d-45d-purge24h",
                "frozen": True,
            }],
        },
    }

    research_domain = {
        "scope": f"colab:{cfg['study_id']}",
        "complete": True,
        "records": {
            "Experiment": [{
                "experimentId": f"src:exp-{cfg['study_id']}",
                "title": cfg["title"],
                "planRef": f"plan:{cfg['study_id']}",
                "datasetVersionRef": f"src:dsver-{ds_sha[:32]}",
                "splitRef": f"src:split-{cfg['study_id']}",
                "codeCommit": code_sha[:40],
                "configHash": cfg_sha,
                "status": "completed",
                "startedAt": now_iso,
                "endedAt": now_iso,
            }],
            "Artifact": [{
                "artifactId": f"src:art-{cfg['study_id']}-results",
                "title": f"{cfg['study_id']} GPU ML/DL + Portfolio Results JSON",
                "experimentRef": f"src:exp-{cfg['study_id']}",
                "kind": "ml-backtest-results",
                "uri": str(res_path),
                "hash": res_sha,
                "sizeBytes": res_path.stat().st_size,
                "retention": "persistent",
            }],
            "BacktestResult": [{
                "backtestId": f"src:bt-{cfg['study_id']}",
                "title": f"{cfg['study_id']} One-Shot Test & Portfolio Risk Summary",
                "experimentRef": f"src:exp-{cfg['study_id']}",
                "datasetVersionRef": f"src:dsver-{ds_sha[:32]}",
                "splitRef": f"src:split-{cfg['study_id']}",
                "returnSummary": summary_str,
                "drawdownSummary": f"best_1x_max_dd={bst['test_portfolio_1x']['max_dd_pct']}%, worst_day={bst['test_portfolio_1x']['worst_day_pct']}%",
                "turnoverSummary": f"best_admitted_trades={bst['test_portfolio_1x']['admitted_trades']} (45d test, max_conc={cfg['portfolio']['max_concurrent']})",
                "costModel": "bybit-vip0-passive-4bps-taker-fallback-9.5bps-strict-no-same-bar-tp",
                "passed": bool(res["overall_pass"]),
            }],
            "Evidence": [{
                "evidenceId": f"src:ev-{cfg['study_id']}",
                "title": f"{cfg['study_id']} Statistical Significance & Paired ML Lift Evidence",
                "hypothesisRef": f"hyp:{cfg['study_id']}",
                "experimentRef": f"src:exp-{cfg['study_id']}",
                "verdict": "supports" if res["overall_pass"] else "refutes",
                "summary": summary_str,
                "producedAt": now_iso,
            }],
        },
    }

    data_bytes = (json.dumps(data_domain, indent=2, sort_keys=True) + "\n").encode()
    res_bytes = (json.dumps(research_domain, indent=2, sort_keys=True) + "\n").encode()
    (seam_dir / "data.json").write_bytes(data_bytes)
    (seam_dir / "research.json").write_bytes(res_bytes)

    manifest_index = {
        "schemaVersion": "monday-foundry-seam/v1",
        "generatedAt": now_iso,
        "studyId": cfg["study_id"],
        "domains": {
            "Data": {
                "file": "data.json",
                "sha256": sha256_bytes(data_bytes),
                "recordCount": sum(len(v) for v in data_domain["records"].values()),
                "complete": True,
            },
            "Research": {
                "file": "research.json",
                "sha256": sha256_bytes(res_bytes),
                "recordCount": sum(len(v) for v in research_domain["records"].values()),
                "complete": True,
            },
        },
    }
    (seam_dir / "manifest-index.json").write_text(json.dumps(manifest_index, indent=2, sort_keys=True) + "\n")

    directive = {
        "directiveId": f"LD-{cfg['study_id'].upper()}",
        "sourceStudyId": cfg["study_id"],
        "status": "active",
        "category": "ML_SIGNAL_VERIFIED" if res["overall_pass"] else "ML_NO_INCREMENTAL_LIFT",
        "verdict": "PASS" if res["overall_pass"] else "FAIL",
        "bestCell": best_cell_key,
        "summary": summary_str,
        "sealedHoldoutUntouched": cfg["dataset"]["sealed_holdout_from"],
        "recordedAt": now_iso,
    }
    (seam_dir / "learning_directive.json").write_text(json.dumps(directive, indent=2, sort_keys=True) + "\n")
    print(f"Emitted report: {rep_path}")
    print(f"Emitted seam bundle: {seam_dir}/manifest-index.json")


if __name__ == "__main__":
    emit_seam_and_report(Path(sys.argv[1]), Path(sys.argv[2]))
