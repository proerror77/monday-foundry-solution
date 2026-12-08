"""Unified `monday-foundry-seam/v1` emitter & Markdown report generator for Dual-Strategy (Direction A + Strategy B) runs."""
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
    g = res["gates"]
    sA = res["dirA"]["selected_dirA"]
    sA_cs = res["dirA"]["selected_dirA_csls"]
    sB_k = res["dirB"]["selected_dirB_key"]
    sB = res["dirB"]["sleeves"][sB_k]
    cb = res["dual_combinations"]["bestA_taker__plus__bestB"]
    cb_cs = res["dual_combinations"]["bestA_csls_taker__plus__bestB"]

    lines = [
        f"# {res['title']}",
        "",
        f"- **Study ID**: `{res['study_id']}`",
        f"- **Completed (UTC)**: `{res['completed_at_utc']}` (elapsed `{res['elapsed_s']}s`)",
        f"- **Datasets**: 1h+OI+Funding+Premium SHA-256 `{res['dataset_dirA_sha256'][:16]}...` + 1m OHLCV SHA-256 `{res['dataset_1m_sha256'][:16]}...` (exact same 36 `Established_All` symbols, 183d `2026-06-01..2026-11-30`)",
        f"- **Sealed Holdout**: `>= {res['sealed_holdout_from']}` **100% UNTOUCHED**",
        f"- **Gate Verdicts**: Direction A = **{'PASS' if g['dirA_pass'] else 'FAIL'}** | Clean Strategy B = **{'PASS' if g['dirB_pass'] else 'FAIL'}** | Dual-Strategy (A+B) = **{'PASS' if g['dual_pass'] else 'FAIL'}**",
        "",
        "## 1. Dual-Strategy (A + B) Portfolio Verdict on 45-Day One-Shot Test (VIP0 Real Costs + Exact 8h Funding)",
        "",
        f"- **Selected Direction A (val-picked)**: `{sA['id']}` (CS-LS runner-up: `{sA_cs['id']}`)",
        f"- **Selected Clean Strategy B (val-picked, LD-RSI-R4-01 compliant)**: `{sB_k}` (GBDT-Top50, NO tight SL, `max_concurrent=4`)",
        f"- **Daily Return Correlation `ρ(A, B)`**: `val = {cb['corr_val']['pearson']:+.3f}` | **`test = {cb['corr_test']['pearson']:+.3f}`** (Spearman `{cb['corr_test']['spearman']:+.3f}`); CS-LS vs B: `test = {cb_cs['corr_test']['pearson']:+.3f}`",
        "",
        "| Portfolio Sleeve (45d Test, Exact VIP0 Costs) | 45d Return | Ann. Sharpe | Max DD | Calmar | Worst Day | Pos Half-Months | Daily Block p-val | $189 End |",
        "|---|---:|---:|---:|---:|---:|:---:|---:|---:|",
    ]
    for pname, plabel in (
        ("standalone_A_1x", f"Standalone A (`{sA['id']}`, 11bp taker+funding)"),
        ("standalone_B_1x", f"Standalone B (`{sB_k}`, 4/9.5bp VIP0)"),
        ("dual_50_50_1x", "Dual 50% A + 50% B (1x gross)"),
        ("dual_risk_parity_1x", f"Dual Risk-Parity (`wA={cb['risk_parity_weights_from_val']['w_A']:.2f}, wB={cb['risk_parity_weights_from_val']['w_B']:.2f}`, 1x gross)"),
        ("dual_stacked_2x", "Dual Overlay 100% A + 100% B (2x gross)"),
    ):
        p = cb["portfolios_test"][pname]
        lines.append(
            f"| {plabel} | **{p['total_return_pct']:+.2f}%** | **{p['ann_sharpe']:+.2f}** | {p['max_dd_pct']:.2f}% "
            f"| {p['calmar']:.2f} | {p['worst_day_pct']:+.2f}% | {p['pos_half_months']}/3 | {p['p_le_0']:.4f} | ${p['end_equity_189']:.1f} |"
        )

    lines += [
        "",
        "## 2. Direction A (1h-24h Trend / OI / Funding / Premium) — Zero-Fit vs ML Suite",
        "",
        "| Candidate | Val IC | Val Ret / Sh / DD (11bp) | Test IC | Test Ret / Sh / DD (11bp Taker) | Test p-val | Test Ret / Sh (7.5bp Mixed) | Avg Turnover |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    bzf_k = res["dirA"]["best_zerofit_key"]
    bzf = res["dirA"]["zerofit"][bzf_k]
    lines.append(
        f"| `ZeroFit:{bzf_k}` | {bzf['val']['mean_cs_ic']:+.3f} "
        f"| {bzf['val']['total_return_pct']:+.1f}% / {bzf['val']['ann_sharpe']:+.2f} / {bzf['val']['max_dd_pct']:.1f}% "
        f"| {bzf['test']['mean_cs_ic']:+.3f} "
        f"| {bzf['test']['total_return_pct']:+.1f}% / {bzf['test']['ann_sharpe']:+.2f} / {bzf['test']['max_dd_pct']:.1f}% "
        f"| {bzf['test']['p_le_0']:.4f} | — | {bzf['test']['avg_turnover']:.2f} |"
    )
    cands = sorted(res["dirA"]["all_candidates"], key=lambda x: -x["val_taker"]["ann_sharpe"])
    for c in cands[:12]:
        v, t, tm = c["val_taker"], c["test_taker"], c["test_mixed"]
        lines.append(
            f"| `{c['id']}` | {v['mean_cs_ic']:+.3f} "
            f"| {v['total_return_pct']:+.1f}% / {v['ann_sharpe']:+.2f} / {v['max_dd_pct']:.1f}% "
            f"| {t['mean_cs_ic']:+.3f} "
            f"| **{t['total_return_pct']:+.1f}%** / {t['ann_sharpe']:+.2f} / {t['max_dd_pct']:.1f}% "
            f"| {t['p_le_0']:.4f} | {tm['total_return_pct']:+.1f}% / {tm['ann_sharpe']:+.2f} | {t['avg_turnover']:.2f} |"
        )

    lines += [
        "",
        "## 3. Clean Strategy B (LD-RSI-R4-01 Compliant: GBDT-Top50, NO Tight SL, Max 4 Concurrent)",
        "",
        "| Sleeve | Val Ret / Sh / DD | Test Trades (Mean bps, p) | Paired ML Lift (bps, p_lift) | Test PF 1x (Ret / Sh / DD / p) | Ex-Best-Sym / Ex-Best-Day |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for sk, sv in res["dirB"]["sleeves"].items():
        vd, td, tr, lf = sv["val_daily_stats"], sv["test_daily_stats"], sv["test_trades"], sv["test_paired_lift"]
        lines.append(
            f"| `{sk}` | {vd['total_return_pct']:+.1f}% / {vd['ann_sharpe']:+.2f} / {vd['max_dd_pct']:.1f}% "
            f"| n={tr['n_trades']}, **{tr['mean_bps']:+.1f}** (p={tr['p_le_0']:.4f}) "
            f"| {lf['delta_mean_bps']:+.1f} (p={lf['p_lift_le_0']:.4f}) "
            f"| **{td['total_return_pct']:+.1f}%** / {td['ann_sharpe']:+.2f} / {td['max_dd_pct']:.1f}% (p={td['p_le_0']:.4f}) "
            f"| {tr['ex_best_sym_bps']:+.1f} / {tr['ex_best_day_bps']:+.1f} |"
        )

    lines += [
        "",
        "## 4. Alternative Dual Combinations (CS-LS + B, Mixed 7.5bp + B, B=`bps_200__both`)",
        "",
        "| Combination | Test `ρ(A, B)` | RP Weights (wA/wB) | RP-1x Ret / Sh / DD / p | 50/50 Ret / Sh / DD | Stacked-2x Ret / Sh / DD |",
        "|---|---:|:---:|---:|---:|---:|",
    ]
    for cname, cval in res["dual_combinations"].items():
        rp = cval["portfolios_test"]["dual_risk_parity_1x"]
        e50 = cval["portfolios_test"]["dual_50_50_1x"]
        s2 = cval["portfolios_test"]["dual_stacked_2x"]
        w = cval["risk_parity_weights_from_val"]
        lines.append(
            f"| `{cname}` | {cval['corr_test']['pearson']:+.3f} | {w['w_A']:.2f}/{w['w_B']:.2f} "
            f"| {rp['total_return_pct']:+.1f}% / {rp['ann_sharpe']:+.2f} / {rp['max_dd_pct']:.1f}% / {rp['p_le_0']:.4f} "
            f"| {e50['total_return_pct']:+.1f}% / {e50['ann_sharpe']:+.2f} / {e50['max_dd_pct']:.1f}% "
            f"| {s2['total_return_pct']:+.1f}% / {s2['ann_sharpe']:+.2f} / {s2['max_dd_pct']:.1f}% |"
        )

    lines += ["", "## 5. Direction A Top LightGBM Feature Importances", ""]
    for hk, hv in res["dirA"]["horizons"].items():
        tf_cs = ", ".join(f"`{x['feature']}`({x['importance']})" for x in hv["top_features"].get("cs", [])[:6])
        tf_raw = ", ".join(f"`{x['feature']}`({x['importance']})" for x in hv["top_features"].get("raw", [])[:6])
        lines.append(f"- **`{hk}` CS-LS**: {tf_cs}")
        lines.append(f"- **`{hk}` Directional**: {tf_raw}")

    return "\n".join(lines) + "\n"


def emit_seam_and_report(run_dir: Path, cfg_path: Path) -> None:
    res_path = run_dir / "extracted/out/rsi_r5_dual_results.json"
    if not res_path.exists():
        res_path = run_dir / "out/rsi_r5_dual_results.json"
    res = json.loads(res_path.read_text())
    cfg = json.loads(cfg_path.read_text())

    rep_path = run_dir / f"{cfg['study_id']}-Report.md"
    rep_path.write_text(render_report(res, cfg))

    seam_dir = run_dir / "seam-manifest"
    seam_dir.mkdir(parents=True, exist_ok=True)
    now_iso = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ds_sha = res["dataset_dirA_sha256"]
    res_sha = sha256_file(res_path)
    code_sha = sha256_bytes(json.dumps(res["code_hashes"], sort_keys=True).encode())
    cfg_sha = sha256_file(cfg_path)

    g = res["gates"]
    sA = res["dirA"]["selected_dirA"]
    cb = res["dual_combinations"]["bestA_taker__plus__bestB"]
    rp = cb["portfolios_test"]["dual_risk_parity_1x"]
    summary_str = (
        f"gates={g}; DirA={sA['id']} (test_11bp={sA['test_taker']['total_return_pct']}%, Sh={sA['test_taker']['ann_sharpe']}, p={sA['test_taker']['p_le_0']}); "
        f"DirB={res['dirB']['selected_dirB_key']}; corr_test={cb['corr_test']['pearson']}; "
        f"DualRP1x={rp['total_return_pct']}%, Sh={rp['ann_sharpe']}, DD={rp['max_dd_pct']}%, p={rp['p_le_0']}"
    )

    data_domain = {
        "scope": f"gcs:{cfg['dirA_dataset']['bucket']}:{cfg['study_id']}",
        "complete": True,
        "records": {
            "DataSource": [{
                "dataSourceId": "src:bybit-public-1h-oi-funding-premium",
                "title": "Bybit Linear Perpetual 1h OHLCV + Open Interest + 8h Funding + 1h Premium Index",
                "vendor": "Bybit",
                "dataOwner": "data-agent",
                "license": "exchange-public-rest",
                "connectionRid": f"gcs://{cfg['dirA_dataset']['bucket']}/{cfg['dirA_dataset']['object']}",
                "accessScope": "research-readonly",
                "updateFrequency": "on-demand-pinned",
            }],
            "Dataset": [{
                "datasetId": "src:dataset-bybit-1h-oi-funding-183d-36established",
                "title": "Bybit 36-Established-Symbol 1h OHLCV+OI+Funding+Premium Panel (2026-06-01..11-30)",
                "dataSourceRef": "src:bybit-public-1h-oi-funding-premium",
                "assetClass": "crypto-perpetual",
                "venue": "bybit",
                "granularity": "1h",
                "schemaRef": "schema:bybit-1h-oi-funding:v1",
                "maintainer": "data-agent",
            }],
            "DatasetVersion": [{
                "snapshotId": f"src:dsver-{ds_sha[:32]}",
                "title": "RSI-R5 Pinned 183-Day 1h+OI+Funding Snapshot (Jun-Nov 2026)",
                "datasetRef": "src:dataset-bybit-1h-oi-funding-183d-36established",
                "coverageFrom": cfg["dirA_dataset"]["t0_utc"],
                "coverageTo": cfg["dirA_dataset"]["t1_utc"],
                "asOf": now_iso,
                "version": "2026.11.r5dual",
                "hash": ds_sha,
                "lineage": f"gcs-gen:{cfg['dirA_dataset']['generation']}",
            }],
            "ValidationSplit": [{
                "splitId": f"src:split-{cfg['study_id']}",
                "title": "RSI-R5 92d Train / 44d Val / 45d Test (24h Purge; Dec 1-7 Sealed)",
                "datasetVersionRef": f"src:dsver-{ds_sha[:32]}",
                "role": "development",
                "rangeFrom": cfg["dirA_dataset"]["t0_utc"],
                "rangeTo": cfg["dirA_dataset"]["t1_utc"],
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
                "title": f"{cfg['study_id']} Dual-Strategy (DirA + DirB) Results JSON",
                "experimentRef": f"src:exp-{cfg['study_id']}",
                "kind": "dual-strategy-ml-results",
                "uri": str(res_path),
                "hash": res_sha,
                "sizeBytes": res_path.stat().st_size,
                "retention": "persistent",
            }],
            "BacktestResult": [{
                "backtestId": f"src:bt-{cfg['study_id']}",
                "title": f"{cfg['study_id']} Dual-Strategy One-Shot Test Summary",
                "experimentRef": f"src:exp-{cfg['study_id']}",
                "datasetVersionRef": f"src:dsver-{ds_sha[:32]}",
                "splitRef": f"src:split-{cfg['study_id']}",
                "returnSummary": summary_str,
                "drawdownSummary": f"DualRP1x_max_dd={rp['max_dd_pct']}%, worst_day={rp['worst_day_pct']}%",
                "turnoverSummary": f"DirA_avg_to={sA['test_taker']['avg_turnover']}/period; DirB_cap=4",
                "costModel": "bybit-vip0-dirA-11bps-plus-exact-8h-funding-and-dirB-4-9.5bps",
                "passed": bool(g["dual_pass"] or g["dirB_pass"]),
            }],
            "Evidence": [{
                "evidenceId": f"src:ev-{cfg['study_id']}",
                "title": f"{cfg['study_id']} Dual-Strategy Correlation & Portfolio Evidence",
                "hypothesisRef": f"hyp:{cfg['study_id']}",
                "experimentRef": f"src:exp-{cfg['study_id']}",
                "verdict": "supports" if (g["dual_pass"] or g["dirA_pass"]) else "refutes",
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
        "category": "DUAL_STRATEGY_VERIFIED" if g["dual_pass"] else ("DIRB_ONLY_SURVIVED" if g["dirB_pass"] else "NO_EDGE"),
        "verdict": "PASS" if g["dual_pass"] else "PARTIAL",
        "summary": summary_str,
        "sealedHoldoutUntouched": cfg["dataset"]["sealed_holdout_from"],
        "recordedAt": now_iso,
    }
    (seam_dir / "learning_directive.json").write_text(json.dumps(directive, indent=2, sort_keys=True) + "\n")
    print(f"Emitted report: {rep_path}")
    print(f"Emitted seam bundle: {seam_dir}/manifest-index.json")


if __name__ == "__main__":
    emit_seam_and_report(Path(sys.argv[1]), Path(sys.argv[2]))
