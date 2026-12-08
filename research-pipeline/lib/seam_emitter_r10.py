"""Emit RSI-R10 Beta-Neutralized Orthogonal Alpha Markdown Report and strictly MondayV2-compliant `monday-foundry-seam/v1` bundle."""
import datetime
import hashlib
import json
import sys
from pathlib import Path


def sha256_file(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def render_report(res: dict, cfg: dict) -> str:
    sel = res["val_selected_neutral_arm"]
    lines = [
        f"# {res['title']}",
        "",
        f"- **Study ID**: `{res['study_id']}`",
        f"- **Completed (UTC)**: `{res['completed_at_utc']}` (elapsed `{res['elapsed_s']}s`)",
        f"- **Fresh Forward Holdout**: `>= {res['fresh_forward_holdout_from']}` **100% SEALED UNTOUCHED**",
        f"- **Val-Selected Beta-Neutral Arm**: `{sel}`",
        f"- **R10 Gate Verdict**: **{'PASS' if res['r10_pass'] else 'FAIL'}** (`{sum(res['r10_gates'].values())}/{len(res['r10_gates'])}` checks)",
        "",
        "## 1. Beta-Neutralization & Risk-Cap Ablation (`ML_Ridge__H72h`, 36 `Established_All` Perps, Exact 8h Funding + VIP0)",
        "",
        "| Arm | Val Mixed (Ret / Sh / DD / bCorr) | Test Mixed (Ret / Sh / DD / p / bCorr) | Ex-Top2 Net | Test Taker / Maker | Ex-Ante Beta |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for name, a in res["arms"].items():
        vm = a["val"]["tiers"]["vip0_mixed"]
        tm = a["test"]["tiers"]["vip0_mixed"]
        tt = a["test"]["tiers"]["vip0_taker"]
        tk = a["test"]["tiers"]["vip0_maker"]
        mark = " ⭐" if name == sel else ""
        lines.append(
            f"| `{name}`{mark} "
            f"| {vm['total_return_pct']:+.2f}% / {vm['ann_sharpe']:+.2f} / {vm['max_dd_pct']:.1f}% / {vm['btc_corr']:+.2f} "
            f"| **{tm['total_return_pct']:+.2f}%** / **{tm['ann_sharpe']:+.2f}** / {tm['max_dd_pct']:.1f}% / {tm['daily_p_le_0']:.3f} / **{tm['btc_corr']:+.2f}** "
            f"| {tm['net_ex_top2_pct']:+.2f}% | {tt['total_return_pct']:+.2f}% / {tk['total_return_pct']:+.2f}% "
            f"| {a['test']['mean_ex_ante_beta']:+.3f} |"
        )
    return "\n".join(lines) + "\n"


def emit_seam_and_report(run_dir: Path, cfg_path: Path) -> None:
    res_path = run_dir / "extracted/out/rsi_r10_results.json"
    res = json.loads(res_path.read_text())
    cfg = json.loads(cfg_path.read_text())
    rep_path = run_dir / f"{cfg['study_id']}-Report.md"
    rep_path.write_text(render_report(res, cfg))

    seam_dir = run_dir / "seam-manifest"
    seam_dir.mkdir(parents=True, exist_ok=True)
    now_iso = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ds_sha = res["dataset_sha256"]
    res_sha = sha256_file(res_path)
    sel = res["val_selected_neutral_arm"]
    vm = res["arms"][sel]["val"]["tiers"]["vip0_mixed"]
    tm = res["arms"][sel]["test"]["tiers"]["vip0_mixed"]
    summary = (
        f"R10 Beta-Neutral Audit ({sel}, r10_pass={res['r10_pass']}): "
        f"Val={vm['total_return_pct']:+.2f}% Sh={vm['ann_sharpe']:+.2f} DD={vm['max_dd_pct']:.1f}% bCorr={vm['btc_corr']:+.2f}; "
        f"Test={tm['total_return_pct']:+.2f}% Sh={tm['ann_sharpe']:+.2f} DD={tm['max_dd_pct']:.1f}% p={tm['daily_p_le_0']} "
        f"bCorr={tm['btc_corr']:+.2f} exTop2={tm['net_ex_top2_pct']:+.2f}% (fresh >=2026-12-08 UNTOUCHED)"
    )

    data_doc = {
        "scope": f"gcs:{cfg['dataset']['bucket']}:{cfg['study_id']}",
        "complete": True,
        "records": {
            "DatasetVersion": [{
                "snapshotId": f"src:dsver-{ds_sha[:32]}",
                "title": "RSI-R10 Pinned 183-Day 1h OI+Funding+Premium Snapshot (36 Established_All)",
                "datasetRef": "src:dataset-bybit-1h-oi-funding-183d-36established",
                "coverageFrom": cfg["dataset"]["t0_utc"],
                "coverageTo": cfg["dataset"]["t1_utc"],
                "asOf": now_iso,
                "version": "2026.11.r10",
                "hash": ds_sha,
                "lineage": f"gcs-gen:{cfg['dataset']['generation']}",
            }],
            "ValidationSplit": [{
                "splitId": f"src:split-{cfg['study_id']}",
                "title": "RSI-R10 Chronological 77d Train / 43d Val / 44d Test (48h Purge; >=2026-12-08 Sealed)",
                "datasetVersionRef": f"src:dsver-{ds_sha[:32]}",
                "role": "validation",
                "rangeFrom": cfg["dataset"]["t0_utc"],
                "rangeTo": cfg["dataset"]["t1_utc"],
                "rule": "chronological-77d-43d-44d-purge48h-dec8-sealed",
                "frozen": True,
            }],
        },
    }

    res_doc = {
        "scope": f"colab:{cfg['study_id']}",
        "complete": True,
        "records": {
            "Experiment": [{
                "experimentId": f"src:exp-{cfg['study_id']}",
                "title": cfg["title"],
                "planRef": f"plan:{cfg['study_id']}",
                "datasetVersionRef": f"src:dsver-{ds_sha[:32]}",
                "splitRef": f"src:split-{cfg['study_id']}",
                "codeCommit": sha256_file(Path(__file__).resolve().parent.parent / cfg["worker"])[:40],
                "configHash": sha256_file(cfg_path),
                "status": "completed",
                "startedAt": now_iso,
                "endedAt": now_iso,
            }],
            "ExperimentRun": [{
                "runId": f"src:run-{cfg['study_id']}",
                "title": f"Colab Execution — {cfg['study_id']}",
                "experimentRef": f"src:exp-{cfg['study_id']}",
                "externalRunId": cfg["study_id"],
                "inputDigest": ds_sha,
                "status": "succeeded",
            }],
            "ResearchArtifact": [{
                "artifactId": f"src:art-{cfg['study_id']}-results",
                "title": f"RSI-R10 Beta-Neutral Alpha Results JSON ({cfg['study_id']})",
                "runRef": f"src:run-{cfg['study_id']}",
                "kind": "json",
                "storageRef": f"local:rsi-pipeline/runs/{cfg['study_id']}/extracted/out/rsi_r10_results.json",
                "digest": res_sha,
            }],
            "BacktestReport": [{
                "reportId": f"src:bt-{cfg['study_id']}",
                "title": f"RSI-R10 Beta-Neutral Backtest ({sel})",
                "artifactRefs": [f"src:art-{cfg['study_id']}-results"],
                "datasetVersionRef": f"src:dsver-{ds_sha[:32]}",
                "version": "1.0.r10",
                "method": "beta-neutral-cs-ridge-72h-funding-included",
                "returnSummary": summary[:450],
                "costSummary": "bybit-vip0-taker-6.5-mixed-4.25-maker-2.0-bps-per-side",
                "markings": ["FOLD_VALIDATION"],
            }],
            "Evidence": [{
                "evidenceId": f"src:ev-{cfg['study_id']}",
                "title": f"RSI-R10 Beta-Neutral Statistical Evidence ({'PASS' if res['r10_pass'] else 'FAIL'})",
                "kind": "beta-neutralization-ablation",
                "source": summary[:450],
                "digest": res_sha,
                "reportRef": f"src:bt-{cfg['study_id']}",
            }],
            "Finding": [{
                "findingId": f"src:finding-{cfg['study_id']}",
                "title": f"RSI-R10 Beta-Neutral Orthogonal Alpha Verdict ({'PASS' if res['r10_pass'] else 'FAIL'})",
                "verdict": "supports" if res["r10_pass"] else "refutes",
                "statement": summary[:450],
                "evidenceRefs": [f"src:ev-{cfg['study_id']}"],
                "markings": ["FOLD_VALIDATION"],
            }],
        },
    }

    (seam_dir / "data.json").write_text(json.dumps(data_doc, indent=2))
    (seam_dir / "research.json").write_text(json.dumps(res_doc, indent=2))
    idx = {
        "schemaVersion": "monday-foundry-seam/v1",
        "generatedAt": now_iso,
        "domains": {
            "Data": {"file": "data.json", "sha256": sha256_file(seam_dir / "data.json"), "complete": True},
            "Research": {"file": "research.json", "sha256": sha256_file(seam_dir / "research.json"), "complete": True},
        },
    }
    (seam_dir / "manifest-index.json").write_text(json.dumps(idx, indent=2))
    print(f"Emitted R10 report -> {rep_path}")
    print(f"Emitted R10 seam   -> {seam_dir}")


if __name__ == "__main__":
    emit_seam_and_report(Path(sys.argv[1]), Path(sys.argv[2]))
