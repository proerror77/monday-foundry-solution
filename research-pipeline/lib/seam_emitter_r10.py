"""Export one admitted R10 diagnostic run to the MondayV2 Research source."""
import datetime
import hashlib
import json
import re
import sys
from pathlib import Path
from uuid import UUID


def sha256_file(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def render_report(res: dict) -> str:
    sel = res["val_selected_neutral_arm"]
    lines = [
        f"# {res['title']}",
        "",
        f"- **Study ID**: `{res['study_id']}`",
        f"- **Completed (UTC)**: `{res['completed_at_utc']}` (elapsed `{res['elapsed_s']}s`)",
        f"- **Declared forward boundary**: `{res['fresh_forward_holdout_from']}`.",
        "- Both scored partitions are historical diagnostics. This report makes no holdout claim.",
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


def read_admission(attempt: Path, cfg: dict) -> tuple[dict, str]:
    inputs = attempt / "inputs"
    worker = cfg.get("worker", "pipeline_worker.py")
    if not re.fullmatch(r"pipeline_worker[A-Za-z0-9_]*\.py", worker):
        raise ValueError("Invalid research worker path")
    paths = [inputs / "config.json", inputs / worker, *sorted((inputs / "lib").glob("*.py"))]
    files = [[path.relative_to(inputs).as_posix(), sha256_file(path)] for path in paths]
    code_digest = hashlib.sha256(json.dumps(files, separators=(",", ":")).encode()).hexdigest()
    receipt = json.loads((attempt / "foundry_gate_receipt.json").read_bytes())
    slug = cfg["study_id"]
    version = cfg["governance"].get("plan_version", 1)
    expected = {
        "mode": "lease-authorized",
        "studyId": f"study:{slug}",
        "planVersionId": f"plan:{slug}:v{version}",
        "codeDigest": code_digest,
        "zeroFitEvidenceId": cfg["governance"]["zero_fit_evidence_id"],
        "addressedDirectives": cfg.get("universe", {}).get("directive_refs", []),
    }
    if any(receipt.get(key) != value for key, value in expected.items()):
        raise ValueError("Admission receipt does not match staged research inputs")
    prefix = f"lease:{slug}:"
    lease = receipt["leaseId"]
    if not lease.startswith(prefix):
        raise ValueError("Admission receipt lease belongs to a different study")
    run_key = str(UUID(lease[len(prefix):]))
    if lease != prefix + run_key:
        raise ValueError("Compute lease identity is not canonical")
    return receipt, run_key


def trial_summary(result: dict, cfg: dict) -> str:
    arms = result["arms"]
    models = result["ridge_coefs"]
    tiers = set(cfg["r10"]["costs_one_way_bps"])
    if not models or not tiers or result["val_selected_neutral_arm"] not in arms:
        raise ValueError("Result is missing the fitted models, cost tiers or selected arm")
    evaluations = 0
    for arm in arms.values():
        if set(arm) != {"val", "test"} or any(set(split["tiers"]) != tiers for split in arm.values()):
            raise ValueError("Result is missing a scored partition or cost tier")
        evaluations += sum(len(split["tiers"]) for split in arm.values())
    return (
        f"{len(models)} fitted model variants, {len(arms)} strategy arms, "
        f"{evaluations} scored arm/partition/cost cells. Historical diagnostics."
    )


def emit_seam_and_report(attempt: Path) -> None:
    cfg_path = attempt / "inputs/config.json"
    cfg = json.loads(cfg_path.read_bytes())
    receipt, run_key = read_admission(attempt, cfg)
    res_path = attempt / "extracted/out/rsi_r10_results.json"
    result_bytes = res_path.read_bytes()
    res = json.loads(result_bytes)
    ds_sha = cfg["dataset"]["sha256"]
    if res["study_id"] != cfg["study_id"] or res["dataset_sha256"] != ds_sha:
        raise ValueError("R10 result does not match the approved study and dataset")
    volume = trial_summary(res, cfg)
    res_sha = hashlib.sha256(result_bytes).hexdigest()
    plan_id = receipt["planVersionId"]
    study_id = receipt["studyId"]
    dataset_version_id = cfg["governance"]["dataset_version_id"]
    experiment_id = f"src:exp-{plan_id.removeprefix('plan:')}"
    run_id = f"src:run-{run_key}"
    artifact_id = f"src:art-{run_key}"
    report_id = f"src:bt-{run_key}"
    evidence_id = f"src:ev-{run_key}"
    title = cfg["title"]
    selection = res["val_selected_neutral_arm"]
    summary = f"R10 selected {selection} on development validation. Diagnostic gates {'passed' if res['r10_pass'] else 'failed'}."
    # The path is relative to the pipeline root used by the runner and synchronizer.
    storage_ref = f"local:rsi-pipeline/runs/{cfg['study_id']}/{attempt.name}/extracted/out/rsi_r10_results.json"

    records = {
        "Experiment": [{
            "experimentId": experiment_id, "title": title, "planVersionRef": plan_id,
            "datasetVersionRefs": [dataset_version_id], "codeDigest": receipt["codeDigest"],
            "configDigest": sha256_file(cfg_path), "externalExperimentId": plan_id,
        }],
        "ExperimentRun": [{
            "runId": run_id, "title": title, "experimentRef": experiment_id,
            "externalRunId": receipt["leaseId"], "inputDigest": receipt["codeDigest"],
            "status": "succeeded", "receiptRef": f"rcpt:rel:{receipt['leaseId']}",
        }],
        "ResearchArtifact": [{
            "artifactId": artifact_id, "title": "R10 diagnostic results", "runRef": run_id,
            "kind": "backtest_report", "storageRef": storage_ref, "digest": res_sha,
        }],
        "BacktestReport": [{
            "reportId": report_id, "title": title, "artifactRefs": [artifact_id],
            "datasetVersionRef": dataset_version_id, "version": "1.0.r10",
            "method": "beta-neutral-cs-ridge-72h-funding-included",
            "returnSummary": summary, "volumeSummary": volume,
            "costSummary": json.dumps(cfg["r10"]["costs_one_way_bps"], sort_keys=True),
            "limitations": "Historical validation windows. No sealed holdout was claimed by this report.",
            "markings": ["FOLD_VALIDATION"],
        }],
        "Evidence": [{
            "evidenceId": evidence_id, "title": "R10 diagnostic trial evidence", "studyRef": study_id,
            "kind": "beta-neutralization-ablation", "source": storage_ref, "digest": res_sha,
            "reportRef": report_id,
        }],
    }
    seam_dir = attempt / "seam-manifest"
    seam_dir.mkdir()
    doc = {"scope": f"rsi:{run_key}", "complete": True, "records": records}
    path = seam_dir / "research.json"
    path.write_text(json.dumps(doc, indent=2) + "\n")
    index = {
        "schemaVersion": "monday-foundry-seam/v1",
        "generatedAt": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "domains": {"Research": {
            "file": path.name, "sha256": sha256_file(path),
            "recordCount": sum(map(len, records.values())), "complete": True,
        }},
    }
    (attempt / "report.md").write_text(render_report(res))
    (seam_dir / "manifest-index.json").write_text(json.dumps(index, indent=2) + "\n")
    print(f"Emitted R10 report and seam -> {attempt}")


if __name__ == "__main__":
    emit_seam_and_report(Path(sys.argv[1]))
