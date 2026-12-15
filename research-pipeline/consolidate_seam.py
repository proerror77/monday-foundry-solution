"""Consolidate R1..R10 `monday-foundry-seam/v1` manifests into one deduplicated, strictly MondayV2-valid manifest directory."""
import argparse
import datetime
import hashlib
import json
import os
import re
import subprocess
from pathlib import Path


def resolve_seam_dirs(base_dir: Path) -> list[tuple[str, Path]]:
    """Resolve seam-manifest directories relative to base_dir (and optional sibling legacy layout)."""
    parent_dir = base_dir.parent
    legacy_dirs = [
        ("r1", "rsi-r1-maker-toxicity/seam-manifest"),
        ("r2", "rsi-r2-deep-wick/seam-manifest"),
        ("r3", "rsi-r3-wick-180d/seam-manifest"),
    ]
    run_dirs = [
        ("r4", "runs/rsi-r4-ml-wick-180d-20261207/seam-manifest"),
        ("r5", "runs/rsi-r5-dirA-dual-180d-20261207/seam-manifest"),
        ("r6", "runs/rsi-r6-l2-execution-audit-20261207/seam-manifest"),
        ("r7", "runs/rsi-r7-sealed-holdout-1207-20261207/seam-manifest"),
        ("r8", "runs/rsi-r8-hardened-wick-20261208/seam-manifest"),
        ("r9", "runs/rsi-r9-orthogonal-alpha-180d-20261208/seam-manifest"),
        ("r10", "runs/rsi-r10-beta-neutral-ortho-20261208/seam-manifest"),
    ]
    resolved = []
    for tag, rel in legacy_dirs:
        in_base = base_dir / rel
        resolved.append((tag, in_base if in_base.exists() else parent_dir / rel))
    for tag, rel in run_dirs:
        resolved.append((tag, base_dir / rel))
    # Preserve explicitly selected historical runs on installations with a longer local history.
    catalog = base_dir / "legacy-runs.json"
    if catalog.exists():
        seen = {tag for tag, _ in resolved}
        for tag, folder in json.loads(catalog.read_bytes()).items():
            if tag in seen or not re.fullmatch(r"r[1-9][0-9]*", tag):
                raise ValueError("Invalid or repeated historical run tag")
            if not re.fullmatch(r"rsi-" + tag + r"-[A-Za-z0-9._-]+", folder):
                raise ValueError("Invalid historical run directory")
            directory = base_dir / "runs" / folder / "seam-manifest"
            if not directory.is_dir() or directory.resolve() != directory:
                raise ValueError("Missing or redirected historical run directory")
            resolved.append((tag, directory))
    return resolved

PK_MAP = {
    "DataSource": "dataSourceId",
    "Dataset": "datasetId",
    "DatasetVersion": "snapshotId",
    "DataQualityReport": "reportId",
    "ValidationSplit": "splitId",
    "Experiment": "experimentId",
    "ExperimentRun": "runId",
    "ResearchArtifact": "artifactId",
    "BacktestReport": "reportId",
    "Evidence": "evidenceId",
    "Finding": "findingId",
}


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def _safe_ref(s: str) -> str:
    s = (s or "").lstrip("/")
    return s[:198] if s else "local:artifact"


def normalize_data_record(kind: str, rec: dict) -> dict:
    r = dict(rec)
    if kind == "ValidationSplit":
        role = r.get("role", "validation")
        if role not in ("train", "validation", "holdout"):
            role = "validation"
        r["role"] = role
        r["frozen"] = bool(r.get("frozen", True))
    return r


def normalize_research_records(tag: str, records: dict) -> dict:
    """Convert any legacy R4/R5 Artifact/BacktestResult entries and normalize all fields to exact MondayV2 schema."""
    out = {}

    def put(kind, rec):
        out.setdefault(kind, []).append(rec)

    for exp in records.get("Experiment", []):
        put("Experiment", dict(exp))

    for run in records.get("ExperimentRun", []):
        put("ExperimentRun", dict(run))

    # Normalize ResearchArtifact + legacy Artifact
    for art in list(records.get("ResearchArtifact", [])) + list(records.get("Artifact", [])):
        a = dict(art)
        k = a.get("kind", "other")
        if k not in ("model", "factor", "feature", "code", "training_log", "backtest_report", "other"):
            k = "backtest_report" if "backtest" in str(k) or "result" in str(k) else "other"
        digest = a.get("digest") or a.get("hash") or ("0" * 64)
        norm = {
            "artifactId": a["artifactId"],
            "title": a["title"],
            "kind": k,
            "digest": digest,
        }
        if a.get("runRef"):
            norm["runRef"] = _safe_ref(a["runRef"])
        if a.get("storageRef") or a.get("uri"):
            norm["storageRef"] = _safe_ref(a.get("storageRef") or a.get("uri"))
        put("ResearchArtifact", norm)

    # Normalize BacktestReport + legacy BacktestResult
    for bt in records.get("BacktestReport", []):
        b = dict(bt)
        b.setdefault("markings", ["FOLD_VALIDATION"])
        put("BacktestReport", b)
    for bt in records.get("BacktestResult", []):
        b = dict(bt)
        put("BacktestReport", {
            "reportId": b.get("reportId") or b["backtestId"],
            "title": b["title"],
            "datasetVersionRef": b.get("datasetVersionRef"),
            "version": f"1.0.{tag}",
            "method": "chronological-purged-walkforward-oos",
            "returnSummary": b.get("returnSummary", ""),
            "costSummary": b.get("costModel", "bybit-vip0"),
            "riskSummary": b.get("drawdownSummary", ""),
            "volumeSummary": b.get("turnoverSummary", ""),
            "markings": ["FOLD_VALIDATION"],
        })

    # Normalize Evidence
    for ev in records.get("Evidence", []):
        e = dict(ev)
        norm = {
            "evidenceId": e["evidenceId"],
            "title": e["title"],
            "kind": e.get("kind") or "backtest-statistical-evidence",
            "source": e.get("source") or e.get("summary") or f"colab:{tag}",
        }
        if e.get("digest") and len(e["digest"]) == 64:
            norm["digest"] = e["digest"]
        if e.get("reportRef"):
            norm["reportRef"] = e["reportRef"]
        put("Evidence", norm)

    # Normalize Finding (and synthesize Finding for R4/R5 if absent)
    findings = list(records.get("Finding", []))
    if not findings and records.get("Evidence"):
        ev0 = records["Evidence"][0]
        findings.append({
            "findingId": f"src:finding-{tag}",
            "title": f"RSI {tag.upper()} Empirical Verdict",
            "verdict": ev0.get("verdict", "inconclusive") if ev0.get("verdict") in ("supports", "refutes", "inconclusive") else "inconclusive",
            "statement": ev0.get("summary") or ev0.get("title"),
            "evidenceRefs": [ev0["evidenceId"]],
            "markings": ["FOLD_VALIDATION"],
        })
    for f in findings:
        fd = dict(f)
        fd.setdefault("markings", ["FOLD_VALIDATION"])
        put("Finding", fd)

    return out


def registered_records(attempt: Path, proof: dict) -> dict:
    """Project the verified receipt into existing Experiment, ExperimentRun and ResearchArtifact rows."""
    if proof["schema"] != "monday.research.readback.v1":
        raise ValueError("Unknown research receipt")
    native = proof["provider"] == "foundry"
    if native:
        config = (attempt / "admission.json").read_bytes()
        plan = json.loads(config)
        dataset = plan["datasetVersionId"]
        code_digest = proof["codeDigest"]
        if (proof["invocationId"] != json.loads((attempt / "receipt.json").read_bytes())["invocationId"]
                or plan["snapshotDigest"] != proof["datasetSnapshotDigest"]
                or any(proof[k] != plan[k] for k in ("studyId", "planVersionId", "leaseId", "attemptId"))
                or proof["operation"] != plan["op"] or len(proof["models"]) != 1):
            raise ValueError("Native receipt does not match admission")
    else:
        config = (attempt / "inputs/config.json").read_bytes()
        cfg = json.loads(config)
        dataset = cfg["governance"]["dataset_version_id"]
        outputs = cfg["governance"].get("outputs", {"models": [], "report": proof["report"]})
        gate = json.loads((attempt / "foundry_gate_receipt.json").read_bytes())
        code_digest = gate["codeDigest"]
        if (proof["provider"] != "colab" or proof["invocationId"] is not None
                or proof["datasetSnapshotDigest"] != cfg["dataset"]["sha256"] or proof["report"] != outputs["report"]
                or any(proof[k] != gate[k] for k in ("studyId", "planVersionId", "leaseId"))
                or proof["attemptId"] != gate["leaseId"] or len(outputs["models"]) != len(proof["models"])):
            raise ValueError("Colab receipt does not match admission")
    key = sha256_bytes(proof["attemptId"].encode())
    run_id = "src:run-" + key
    title = proof["studyId"]
    plan_id = proof["planVersionId"]
    experiment_id = "src:exp-" + key
    run = {"runId": run_id, "title": title, "experimentRef": experiment_id,
           "externalRunId": proof["invocationId"] or proof["leaseId"], "inputDigest": proof["inputDigest"] if native else code_digest, "status": "succeeded"}
    artifacts = []

    def append(path, kind, digest, ref):
        if not path.is_relative_to(attempt) or path.resolve() != path or sha256_bytes(path.read_bytes()) != digest:
            raise ValueError(f"Research artifact digest mismatch at {path}")
        artifacts.append({"artifactId": f"src:art-{key}-{len(artifacts)}", "title": title, "runRef": run_id,
                          "kind": kind, "storageRef": ref, "digest": digest})

    if not native:
        run["receiptRef"] = "rcpt:rel:" + proof["leaseId"]
        root = attempt / "extracted/out"
        append(root / outputs["report"], "backtest_report", proof["reportDigest"],
               f"local:rsi-pipeline/runs/{attempt.parent.name}/{attempt.name}/extracted/out/{outputs['report']}")
    for i, model in enumerate(proof["models"]):
        if not model["artifactId"] or not model["trainingRunId"]:
            raise ValueError("Missing registry identity")
        if native:
            path = attempt / (model["artifactDigest"] if proof["operation"] == "train" else "model.json")
        else:
            spec = outputs["models"][i]
            if any(model[k] != spec[k] for k in ("family", "modelName", "modelVersion")):
                raise ValueError("Model differs from approved output")
            path = root / spec["path"]
        if proof["operation"] == "train":
            append(path, "model", model["artifactDigest"], "foundry:model-artifact:" + model["artifactId"])
        else:
            append(attempt / "receipt.json", "other", sha256_bytes((attempt / "receipt.json").read_bytes()),
                   "foundry:compute-invocation:" + proof["invocationId"])
    return {"Experiment": [{"experimentId": experiment_id, "title": title, "planVersionRef": plan_id,
                            "datasetVersionRefs": [dataset], "codeDigest": code_digest,
                            "configDigest": sha256_bytes(config), "externalExperimentId": plan_id}],
            "ExperimentRun": [run], "ResearchArtifact": artifacts}


def append_admitted_research(base_dir: Path, stores: dict, data: dict, directives: list, included: list) -> None:
    for attempt in sorted(base_dir.glob("runs/*/admission.*")):
        index_path = attempt / "seam-manifest/manifest-index.json"
        proof_path = attempt / "registry-readback.json"
        proof = None
        if proof_path.exists():
            # Re-read the original registry records. An edited local receipt cannot mint an identity.
            proof = json.loads(subprocess.check_output([
                "node", str(Path(__file__).with_name("research.mjs")), "verify", str(attempt)
            ], timeout=180))
            verified = registered_records(attempt, proof)
            if proof["provider"] == "foundry":
                merge_records(stores, verified)
                included.append(str(proof_path))
                continue
        elif not index_path.exists():
            continue
        elif (json.loads((attempt / "foundry_gate_receipt.json").read_bytes()).get("requiresOutputReadback")
              or "outputs" in json.loads((attempt / "inputs/config.json").read_bytes())["governance"]):
            raise ValueError(f"Missing Registry readback at {attempt}")
        index = json.loads(index_path.read_bytes())
        domain = index["domains"]["Research"]
        if (index["schemaVersion"] != "monday-foundry-seam/v1"
                or domain["file"] != "research.json" or domain["complete"] is not True):
            raise ValueError(f"Invalid research admission manifest at {index_path}")
        research_path = index_path.with_name("research.json")
        content = research_path.read_bytes()
        if sha256_bytes(content) != domain["sha256"]:
            raise ValueError(f"Research manifest digest mismatch at {research_path}")
        manifest = json.loads(content)
        records = manifest["records"]
        count = sum(map(len, records.values()))
        if manifest["complete"] is not True or domain.get("recordCount", count if proof else None) != count:
            raise ValueError(f"Research manifest record count mismatch at {research_path}")

        if proof:
            for name, digest in proof["sourceFiles"].items():
                content = index_path.with_name(name).read_bytes()
                if sha256_bytes(content) != digest:
                    raise ValueError("Admitted source changed after readback")
                doc = json.loads(content)
                if name == "learning_directive.json":
                    directives.append(doc)
                elif name == "data.json":
                    for kind, rows in doc["records"].items():
                        for row in rows:
                            normalized = normalize_data_record(kind, row)
                            data.setdefault(kind, {}).setdefault(normalized[PK_MAP[kind]], normalized)
            if proof["manifestDigest"] != domain["sha256"]:
                raise ValueError("Research source changed after registry readback")
            if proof["report"] != "rsi_r10_results.json" or proof["models"]:
                # Keep emitted report, evidence and findings. Give each attempt its own identities.
                rows = normalize_research_records("registered", records) if "BacktestResult" in records else records
                ids = {}
                for kind in ("BacktestReport", "Evidence", "Finding"):
                    for row in rows.get(kind, []):
                        original = row[PK_MAP[kind]]
                        ids[original] = "src:" + kind.lower() + "-" + sha256_bytes((proof["leaseId"] + original).encode())
                for kind in ("BacktestReport", "Evidence", "Finding"):
                    for row in rows.get(kind, []):
                        row[PK_MAP[kind]] = ids[row[PK_MAP[kind]]]
                        if kind == "BacktestReport":
                            row["artifactRefs"] = [a["artifactId"] for a in verified["ResearchArtifact"]]
                            row["datasetVersionRef"] = verified["Experiment"][0]["datasetVersionRefs"][0]
                        if kind == "Evidence":
                            row["studyRef"] = proof["studyId"]
                            if row.get("reportRef"):
                                row["reportRef"] = ids[row["reportRef"]]
                        if kind == "Finding":
                            row["evidenceRefs"] = [ids[key] for key in row["evidenceRefs"]]
                        verified.setdefault(kind, []).append(row)
                merge_records(stores, verified)
                included.append(str(proof_path))
                continue

        result_path = attempt / "extracted/out/rsi_r10_results.json"
        artifact = records["ResearchArtifact"]
        if len(artifact) != 1 or artifact[0]["digest"] != sha256_bytes(result_path.read_bytes()):
            raise ValueError(f"Research result digest mismatch at {result_path}")

        # Preserve governed fields as emitted. Historical normalizers apply only to legacy exports.
        merge_records(stores, records)
        included.append(str(index_path.parent))


def merge_records(stores, records):
    for kind, rows in records.items():
        store = stores.setdefault(kind, {})
        for row in rows:
            key = row[PK_MAP[kind]]
            if key in store and store[key] != row:
                raise ValueError(f"Conflicting immutable research record {kind}/{key}")
            store[key] = row


def main():
    default_base = Path(os.environ.get("RSI_RESEARCH_ROOT", Path(__file__).resolve().parent))
    parser = argparse.ArgumentParser(
        description="Consolidate RSI monday-foundry-seam/v1 manifests into a single SHA-256-indexed directory."
    )
    parser.add_argument(
        "out_dir",
        nargs="?",
        default=None,
        help="Output directory for consolidated manifests (default: <base-dir>/consolidated-seam).",
    )
    parser.add_argument(
        "--base-dir",
        default=str(default_base),
        help="Research pipeline root containing legacy and admitted run manifests (env: RSI_RESEARCH_ROOT).",
    )
    args = parser.parse_args()
    base_dir = Path(args.base_dir).expanduser().resolve()
    out_dir = Path(args.out_dir).expanduser().resolve() if args.out_dir else base_dir / "consolidated-seam"
    out_dir.mkdir(parents=True, exist_ok=True)
    now_iso = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    data_by_type = {}
    res_by_type = {}
    directives = []
    included = []

    for tag, sd in resolve_seam_dirs(base_dir):
        if not sd.exists():
            continue
        included.append(str(sd))
        dfp = sd / "data.json"
        if dfp.exists():
            doc = json.loads(dfp.read_text())
            for kind, items in (doc.get("records") or {}).items():
                pk = PK_MAP.get(kind)
                store = data_by_type.setdefault(kind, {})
                for rec in items:
                    nrec = normalize_data_record(kind, rec)
                    key = nrec.get(pk) if pk else json.dumps(nrec, sort_keys=True)
                    if key not in store:
                        store[key] = nrec
        rfp = sd / "research.json"
        if rfp.exists():
            doc = json.loads(rfp.read_text())
            norm_res = normalize_research_records(tag, doc.get("records") or {})
            for kind, items in norm_res.items():
                pk = PK_MAP.get(kind)
                store = res_by_type.setdefault(kind, {})
                for rec in items:
                    key = rec.get(pk) if pk else json.dumps(rec, sort_keys=True)
                    if key not in store:
                        store[key] = rec
        ld_fp = sd / "learning_directive.json"
        if ld_fp.exists():
            directives.append(json.loads(ld_fp.read_text()))

    append_admitted_research(base_dir, res_by_type, data_by_type, directives, included)

    data_records = {k: list(v.values()) for k, v in sorted(data_by_type.items())}
    res_records = {k: list(v.values()) for k, v in sorted(res_by_type.items())}

    # An attempt contributes a slice. It cannot attest a complete inventory of standing Data objects.
    data_doc = {"scope": "q1:rsi-consolidated:r1-r6", "complete": False, "records": data_records}
    res_doc = {"scope": "q1:rsi-consolidated:r1-r6", "complete": True, "records": res_records}

    data_bytes = (json.dumps(data_doc, indent=2, sort_keys=True) + "\n").encode()
    res_bytes = (json.dumps(res_doc, indent=2, sort_keys=True) + "\n").encode()
    (out_dir / "data.json").write_bytes(data_bytes)
    (out_dir / "research.json").write_bytes(res_bytes)

    manifest_index = {
        "schemaVersion": "monday-foundry-seam/v1",
        "generatedAt": now_iso,
        "includedRuns": included,
        "domains": {
            "Data": {
                "file": "data.json",
                "sha256": sha256_bytes(data_bytes),
                "recordCount": sum(len(v) for v in data_records.values()),
                "complete": data_doc["complete"],
            },
            "Research": {
                "file": "research.json",
                "sha256": sha256_bytes(res_bytes),
                "recordCount": sum(len(v) for v in res_records.values()),
                "complete": True,
            },
        },
    }
    (out_dir / "manifest-index.json").write_text(json.dumps(manifest_index, indent=2, sort_keys=True) + "\n")
    (out_dir / "learning_directives.json").write_text(json.dumps(directives, indent=2, sort_keys=True) + "\n")
    print(f"Consolidated {len(included)} runs -> {out_dir}")
    print(f"  Data ({manifest_index['domains']['Data']['recordCount']}): { {k: len(v) for k, v in data_records.items()} }")
    print(f"  Research ({manifest_index['domains']['Research']['recordCount']}): { {k: len(v) for k, v in res_records.items()} }")


if __name__ == "__main__":
    main()
