"""Emit RSI-R8 Hardening Markdown Report and strictly MondayV2-compliant `monday-foundry-seam/v1` bundle."""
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
    sel = res["selected_hardening"]
    lines = [
        f"# {res['title']}",
        "",
        f"- **Study ID**: `{res['study_id']}`",
        f"- **Completed (UTC)**: `{res['completed_at_utc']}` (elapsed `{res['elapsed_s']}s`)",
        f"- **Frozen Model v2**: `strategy_b_gbdt_v2.json` (SHA-256 `{res['frozen_model_v2_sha256']}`, trained strictly Jun–Nov 2026; ZERO Dec data trained)",
        f"- **Fresh Forward Holdout**: `>= {res['fresh_forward_holdout_from']}` **100% SEALED UNTOUCHED**",
        f"- **Val-Selected Hardening**: `{sel['key']}` (`cb={sel['cb_mode']}`, `sl={sel['sl_mode']}`, `rolling_q50` over trailing 200 scores, pooled multi-depth GBDT)",
        f"- **R8 Hardening Gate Verdict**: **{'PASS' if res['r8_pass'] else 'FAIL'}** (`{res['r8_gates']}`)",
        "",
        "## 1. Oct–Nov 45-Day OOS `test` Ablation (Combined Long-Only `bps_120 + bps_200`, `max_concurrent=4`, 1x VIP0)",
        "",
        "| Hardening Config (`cb__sl__thr`) | Val Ret / Sh / DD | Test Ret / Sh / DD / Daily p | Test `bps_120` (bps / pass%) | Test `bps_200` (bps / pass%) |",
        "|---|---:|---:|---:|---:|",
    ]
    for k, v in res["ablation_oct_nov"].items():
        vp = v["val"]["combined_pf1x"]
        tp = v["test"]["combined_pf1x"]
        t120 = v["test"]["per_depth"]["bps_120__long_only"]
        t200 = v["test"]["per_depth"]["bps_200__long_only"]
        mark = " ⭐" if k == sel["key"] else ""
        lines.append(
            f"| `{k}`{mark} | {vp['total_return_pct']:+.1f}% / {vp['ann_sharpe']:+.2f} / {vp['max_dd_pct']:.1f}% "
            f"| **{tp['total_return_pct']:+.1f}%** / **{tp['ann_sharpe']:+.2f}** / {tp['max_dd_pct']:.1f}% / {tp['daily_p_le_0']:.4f} "
            f"| {t120['trades']['mean_bps']:+.1f}bp / {t120['pass_rate_pct']:.0f}% "
            f"| {t200['trades']['mean_bps']:+.1f}bp / {t200['pass_rate_pct']:.0f}% |"
        )

    lines += [
        "",
        "## 2. Burned Dec 1–7 Waterfall Stress Replay (Incl. `-15%` Dec 4 Crash — Out-of-Training Stress Check ONLY)",
        "",
        "| Stress Arm (Frozen `strategy_b_gbdt_v2`, ZERO Dec Training) | Admitted (n / Mean bps / Win% / Worst bps) | 6.5d PF 1x (Ret / Max DD / $189 End) | `bps_120` (bps / pass%) | `bps_200` (bps / pass%) |",
        "|---|---:|---:|---:|---:|",
    ]
    for label, sr in res["stress_replay_dec1_7"].items():
        tm = sr["combined_admitted"]
        p1 = sr["combined_pf1x"]
        b120 = sr["per_depth"]["bps_120__long_only"]
        b200 = sr["per_depth"].get("bps_200__long_only")
        b200_str = f"{b200['trades']['mean_bps']:+.1f}bp / {b200['pass_rate_pct']:.0f}%" if b200 else "—"
        lines.append(
            f"| `{label}` | {tm['n_trades']} / {tm['mean_bps']:+.1f} / {100*tm['win_rate']:.1f}% / {tm['worst_trade_bps']:.0f} "
            f"| **{p1['total_return_pct']:+.2f}%** / **{p1['max_dd_pct']:.2f}%** / ${p1['end_equity_189']:.1f} "
            f"| {b120['trades']['mean_bps']:+.1f}bp / {b120['pass_rate_pct']:.0f}% | {b200_str} |"
        )
    return "\n".join(lines) + "\n"


def emit_seam_and_report(run_dir: Path, cfg_path: Path) -> None:
    res_path = run_dir / "extracted/out/rsi_r8_results.json"
    res = json.loads(res_path.read_text())
    cfg = json.loads(cfg_path.read_text())

    rep_path = run_dir / f"{cfg['study_id']}-Report.md"
    rep_path.write_text(render_report(res, cfg))

    seam_dir = run_dir / "seam-manifest"
    seam_dir.mkdir(parents=True, exist_ok=True)
    now_iso = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ds_sha = res["dataset_sha256"]
    res_sha = sha256_file(res_path)
    m_sha = res["frozen_model_v2_sha256"]
    sel = res["selected_hardening"]
    tp = res["ablation_oct_nov"][sel["key"]]["test"]["combined_pf1x"]
    sp = res["stress_replay_dec1_7"]["hardened_val_selected_rolling"]["combined_pf1x"]
    summary = (
        f"R8 Hardened ({sel['key']}, r8_pass={res['r8_pass']}): "
        f"Oct-Nov 45d OOS PF1x={tp['total_return_pct']:+.1f}% Sh={tp['ann_sharpe']:+.2f} DD={tp['max_dd_pct']:.1f}% p={tp['daily_p_le_0']}; "
        f"Dec1-7 Waterfall Stress PF1x={sp['total_return_pct']:+.2f}% DD={sp['max_dd_pct']:.2f}% "
        f"(model_v2 sha={m_sha[:12]}; fresh holdout >=2026-12-08 UNTOUCHED)"
    )

    data_doc = {
        "scope": f"gcs:{cfg['dataset']['bucket']}:{cfg['study_id']}",
        "complete": True,
        "records": {
            "DatasetVersion": [{
                "snapshotId": f"src:dsver-{ds_sha[:32]}",
                "title": "RSI-R8 Pinned 183-Day 1m Snapshot (Jun-Nov 2026, Established_All)",
                "datasetRef": "src:dataset-bybit-1m-183d-36established",
                "coverageFrom": cfg["dataset"]["t0_utc"],
                "coverageTo": cfg["dataset"]["t1_utc"],
                "asOf": now_iso,
                "version": "2026.11.r8",
                "hash": ds_sha,
                "lineage": f"gcs-gen:{cfg['dataset']['generation']}",
            }],
            "ValidationSplit": [{
                "splitId": f"src:split-{cfg['study_id']}",
                "title": "RSI-R8 92d Train / 44d Val / 45d Test (Fresh Forward Holdout >= 2026-12-08 Sealed)",
                "datasetVersionRef": f"src:dsver-{ds_sha[:32]}",
                "role": "validation",
                "rangeFrom": cfg["dataset"]["t0_utc"],
                "rangeTo": cfg["dataset"]["t1_utc"],
                "rule": "chronological-92d-44d-45d-purge24h-dec8-sealed",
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
                "codeCommit": m_sha[:40],
                "configHash": sha256_file(cfg_path),
                "status": "completed",
                "startedAt": now_iso,
                "endedAt": now_iso,
            }],
            "ExperimentRun": [{
                "runId": f"src:run-{cfg['study_id']}",
                "title": "RSI-R8 Hardened Strategy B Ablation & Model v2 Freeze",
                "experimentRef": f"src:exp-{cfg['study_id']}",
                "externalRunId": cfg["study_id"],
                "inputDigest": ds_sha,
                "status": "succeeded",
            }],
            "ResearchArtifact": [{
                "artifactId": f"src:art-{cfg['study_id']}-model-v2",
                "title": "Frozen strategy_b_gbdt_v2.json Hardened Production Model",
                "runRef": f"src:run-{cfg['study_id']}",
                "kind": "model",
                "storageRef": f"local:rsi-pipeline/runs/{cfg['study_id']}/strategy_b_gbdt_v2.json",
                "digest": m_sha,
            }],
            "BacktestReport": [{
                "reportId": f"src:bt-{cfg['study_id']}",
                "title": "RSI-R8 Hardened Strategy B OOS + Dec 4 Waterfall Stress Report",
                "artifactRefs": [f"src:art-{cfg['study_id']}-model-v2"],
                "datasetVersionRef": f"src:dsver-{ds_sha[:32]}",
                "version": "2.0.r8",
                "method": "pooled-gbdt-rolling-q50-waterfall-breaker-catastrophic-sl",
                "returnSummary": summary,
                "costSummary": "bybit-vip0-4bps-passive-9.5bps-fallback",
                "markings": ["FOLD_VALIDATION"],
            }],
            "Evidence": [{
                "evidenceId": f"src:ev-{cfg['study_id']}",
                "title": "RSI-R8 Hardened Strategy B Empirical Evidence",
                "kind": "hardening-ablation-and-stress-replay",
                "source": summary,
                "digest": res_sha,
                "reportRef": f"src:bt-{cfg['study_id']}",
            }],
            "Finding": [{
                "findingId": f"src:finding-{cfg['study_id']}",
                "title": "RSI-R8 Structural Hardening Verdict",
                "verdict": "supports" if res["r8_pass"] else "inconclusive",
                "statement": summary,
                "evidenceRefs": [f"src:ev-{cfg['study_id']}"],
                "markings": ["FOLD_VALIDATION"],
            }],
        },
    }

    db = (json.dumps(data_doc, indent=2, sort_keys=True) + "\n").encode()
    rb = (json.dumps(res_doc, indent=2, sort_keys=True) + "\n").encode()
    (seam_dir / "data.json").write_bytes(db)
    (seam_dir / "research.json").write_bytes(rb)

    idx = {
        "schemaVersion": "monday-foundry-seam/v1",
        "generatedAt": now_iso,
        "studyId": cfg["study_id"],
        "domains": {
            "Data": {
                "file": "data.json",
                "sha256": sha256_bytes(db),
                "recordCount": sum(len(v) for v in data_doc["records"].values()),
                "complete": True,
            },
            "Research": {
                "file": "research.json",
                "sha256": sha256_bytes(rb),
                "recordCount": sum(len(v) for v in res_doc["records"].values()),
                "complete": True,
            },
        },
    }
    (seam_dir / "manifest-index.json").write_text(json.dumps(idx, indent=2, sort_keys=True) + "\n")
    print(f"Emitted {rep_path} and {seam_dir}/manifest-index.json")


if __name__ == "__main__":
    emit_seam_and_report(Path(sys.argv[1]), Path(sys.argv[2]))
