"""Canonical R28 Factor Assets & Cryptographically Verified Execution Lineage Manifest.

Zero PyTorch/LightGBM dependency (stdlib + numpy only) so unit tests and offline
auditors can verify R28's 26 raw factors -> 52 derived features, horizon mapping,
materialized matrix files, executed vs exported model arms, complete multi-file
per-arm artifact lists, and cryptographic git-to-disk code provenance without GPU
or sealed holdout access.

Key invariants:
  - ZERO self-attesting commit SHAs: neither caller-supplied `code_commit_sha` /
    `declared_code_commit_sha` nor environment variables (`MONDAY_CODE_COMMIT_SHA`,
    `GITHUB_SHA`, etc.) may self-attest `codeProvenanceStatus == "verified"`.
  - `codeProvenanceStatus == "verified"` requires live cryptographic git-to-disk
    proof: `git rev-parse --show-toplevel`, file strictly inside repo root,
    tracked POSIX relative path match, `git rev-parse --verify <commit>^{commit}`,
    `HEAD` match, `sha256(git cat-file -p <commit>:<relpath>) == codeDigest`,
    and clean tracked source file & git worktree.
  - Strictly distinguishes `executed` (trained/evaluated in memory) from
    `artifactsExported` (serialized verified files on disk) via `executedArms` vs
    `exportedArtifactArms` and explicit `exportScope`.
  - Downstream `verify_r28_execution_manifest(...)` independently re-verifies
    code provenance against disk + git, never blindly trusting a manifest's
    `codeProvenanceStatus` claim and never upgrading an `"unverified"` manifest.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
import subprocess
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import unquote, urlparse

import numpy as np

HERE = Path(__file__).resolve().parent
RESEARCH_PIPELINE_DIR = HERE.parent
REPO_ROOT = RESEARCH_PIPELINE_DIR.parent
DEFAULT_INVENTORY_PATH = HERE / "r28-factor-inventory.json"
DEFAULT_WORKER_PATH = RESEARCH_PIPELINE_DIR / "pipeline_worker_r28_xs_dl_foundry.py"

SHA256_RE = re.compile(r"^[a-f0-9]{64}$")
COMMIT_SHA40_RE = re.compile(r"^[a-f0-9]{40}$")
FABRICATED_FRAGMENT_RE = re.compile(r"#(?:tab_52|cs_z_26|ts_z_26)\b", re.IGNORECASE)

VALID_EXPORTED_SCOPES = frozenset({"exported_arm", "exported_winner_only"})

FORBIDDEN_RAW_KEYS = frozenset({
    "weights",
    "modelWeights",
    "model_weights",
    "stateDict",
    "state_dict",
    "tensor",
    "tensors",
    "rawMatrix",
    "raw_matrix",
    "featureMatrix",
    "feature_matrix",
    "matrixValues",
    "matrix_values",
    "rawData",
    "raw_data",
    "modelBytes",
    "model_bytes",
    "boosterString",
    "booster_string",
})

# Exact per-arm consumed matrix keys from audited R28 code (`pipeline_worker_r28_xs_dl_foundry.py`)
ARM_CONSUMED_MATRIX_KEYS: Dict[str, Tuple[str, ...]] = {
    "arm0_zerofit_xs_ridge": ("tab_52",),
    "arm0b_purged_cv_xs_ridge": ("tab_52",),
    "arm1_lgbm_xs_3seed": ("tab_52",),
    "arm2_temporal_tcn_3seed": ("cs_z_26",),
    "arm3_xs_asset_transformer_3seed": ("cs_z_26", "tab_52"),
    "arm4_hetero_xs_dl_lgbm_ensemble": ("cs_z_26", "tab_52"),
}


def _normalize_json_value(value: Any) -> Any:
    """Recursively normalize integral floats (e.g. -4.0 -> -4) to match JS JSON.stringify bit-for-bit."""
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, float):
        if math.isfinite(value) and value.is_integer():
            return int(value)
        return value
    if isinstance(value, dict):
        return {k: _normalize_json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_normalize_json_value(v) for v in value]
    return value


def canonical_json(value: Any) -> str:
    return json.dumps(_normalize_json_value(value), sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def sha256_hex_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_hex_json(value: Any) -> str:
    return sha256_hex_bytes(canonical_json(value).encode("utf-8"))


def sha256_file_hex(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fp:
        for chunk in iter(lambda: fp.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def compute_ndarray_digest(arr: np.ndarray, *, dtype: str = "float32") -> Dict[str, Any]:
    """Compute deterministic SHA-256 digest of a numpy tensor without serializing raw values."""
    contiguous = np.ascontiguousarray(arr, dtype=np.dtype(dtype))
    header = canonical_json({"shape": list(contiguous.shape), "dtype": str(contiguous.dtype)}).encode("utf-8")
    h = hashlib.sha256()
    h.update(header)
    h.update(b"\0")
    h.update(contiguous.tobytes(order="C"))
    return {
        "sha256": h.hexdigest(),
        "shape": list(contiguous.shape),
        "dtype": str(contiguous.dtype),
        "byteLength": int(contiguous.nbytes),
    }


def load_r28_factor_inventory(inventory_path: Path = DEFAULT_INVENTORY_PATH) -> Dict[str, Any]:
    return json.loads(inventory_path.read_text(encoding="utf-8"))


def assert_reference_digest_only(obj: Any, path: str = "$") -> None:
    """Fail closed if any inline numeric matrix, model weight, or oversized array appears in a manifest."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in FORBIDDEN_RAW_KEYS:
                raise ValueError(f"Forbidden raw payload key '{k}' at {path}.{k}")
            assert_reference_digest_only(v, f"{path}.{k}")
    elif isinstance(obj, list):
        num_count = sum(1 for x in obj if isinstance(x, (int, float)) and not isinstance(x, bool))
        if num_count > 32:
            raise ValueError(f"Inline numeric vector ({num_count} numbers) forbidden at {path}")
        matrix_rows = sum(
            1
            for x in obj
            if isinstance(x, list)
            and sum(1 for n in x if isinstance(n, (int, float)) and not isinstance(n, bool)) >= 2
        )
        if matrix_rows >= 2:
            raise ValueError(f"Inline numeric matrix forbidden at {path}")
        for idx, item in enumerate(obj):
            assert_reference_digest_only(item, f"{path}[{idx}]")
    elif isinstance(obj, str):
        if len(obj) > 8192:
            raise ValueError(f"Oversized string ({len(obj)} chars) forbidden at {path}")


def _resolve_local_uri_to_path(uri: str, base_dir: Optional[Path] = None) -> Optional[Path]:
    """Resolve a `file://` URI or local filesystem path. Returns None for remote/unresolvable schemes."""
    if not isinstance(uri, str) or not uri.strip():
        return None
    trimmed = uri.strip()
    if FABRICATED_FRAGMENT_RE.search(trimmed):
        return None
    parsed = urlparse(trimmed)
    if parsed.scheme == "file":
        if parsed.fragment:
            return None
        return Path(unquote(parsed.path))
    if parsed.scheme == "":
        if "#" in trimmed:
            return None
        p = Path(trimmed)
        if p.is_absolute():
            return p
        return (base_dir / p).resolve() if base_dir is not None else p.resolve()
    return None


def _run_git(args: Sequence[str], cwd: Path, *, binary: bool = False) -> Tuple[int, Any]:
    try:
        proc = subprocess.run(
            ["git", *args],
            cwd=str(cwd),
            capture_output=True,
            text=not binary,
            check=False,
            timeout=5,
        )
        return proc.returncode, proc.stdout
    except Exception:
        return -1, (b"" if binary else "")


def _verify_file_against_git(
    resolved_file: Path,
    *,
    disk_sha256: str,
    target_commit_sha: Optional[str] = None,
    declared_commit_sha: Optional[str] = None,
    expected_tracked_rel_path: Optional[str] = None,
    expected_repo_root: Optional[Path] = None,
) -> Dict[str, Any]:
    """Cryptographically prove `resolved_file` matches the tracked git blob at `HEAD` in a clean repo."""
    reasons: List[str] = []
    git_toplevel: Optional[Path] = None
    tracked_rel_path: Optional[str] = None
    git_head_sha: Optional[str] = None
    git_dirty: Optional[bool] = None
    source_dirty: Optional[bool] = None
    commit_blob_sha256: Optional[str] = None

    rc_top, out_top = _run_git(["rev-parse", "--show-toplevel"], resolved_file.parent)
    if rc_top != 0 or not out_top.strip():
        reasons.append("git_unavailable_or_not_a_repo")
        return {
            "ok": False,
            "reasons": reasons,
            "gitToplevel": None,
            "trackedRepoRelativePath": None,
            "gitHeadSha": None,
            "gitDirty": None,
            "sourceDirty": None,
            "verifiedCommitBlobSha256": None,
        }

    git_toplevel = Path(out_top.strip()).resolve()
    if expected_repo_root is not None and git_toplevel != Path(expected_repo_root).resolve():
        reasons.append("repo_root_mismatch")

    try:
        tracked_rel_path = resolved_file.relative_to(git_toplevel).as_posix()
    except ValueError:
        reasons.append("path_outside_git_repo")

    if expected_tracked_rel_path is not None and tracked_rel_path is not None:
        exp_norm = str(expected_tracked_rel_path).replace("\\", "/").lstrip("./")
        if tracked_rel_path != exp_norm:
            reasons.append(f"tracked_path_mismatch:expected={exp_norm}:actual={tracked_rel_path}")

    rc_head, out_head = _run_git(["rev-parse", "HEAD"], git_toplevel)
    head_cand = out_head.strip().lower() if rc_head == 0 else ""
    if COMMIT_SHA40_RE.match(head_cand):
        git_head_sha = head_cand
    else:
        reasons.append("git_head_unavailable")

    # Validate any declared or claimed commit SHA against real git commits AND live HEAD
    for label, cand in (
        ("declared", declared_commit_sha),
        ("claimed", target_commit_sha),
    ):
        if cand is None:
            continue
        c_norm = str(cand).strip().lower()
        if not COMMIT_SHA40_RE.match(c_norm):
            reasons.append(f"{label}_commit_invalid_format")
            continue
        rc_ver, out_ver = _run_git(["rev-parse", "--verify", f"{c_norm}^{{commit}}"], git_toplevel)
        if rc_ver != 0 or out_ver.strip().lower() != c_norm:
            reasons.append(f"{label}_commit_not_found")
            continue
        if git_head_sha is not None and c_norm != git_head_sha:
            reasons.append(f"{label}_commit_mismatch_head")

    # Check source file cleanliness & whole-worktree cleanliness
    if tracked_rel_path is not None:
        rc_sf, out_sf = _run_git(["status", "--porcelain", "--", tracked_rel_path], git_toplevel)
        if rc_sf == 0:
            source_dirty = bool(out_sf.strip())
            if source_dirty:
                reasons.append("dirty_source_file")
        else:
            reasons.append("git_source_status_unverifiable")

    rc_st, out_st = _run_git(["status", "--porcelain"], git_toplevel)
    if rc_st == 0:
        git_dirty = bool(out_st.strip())
        if git_dirty:
            reasons.append("dirty_git_worktree")
    else:
        reasons.append("git_status_unverifiable")

    # Cryptographic blob check: read exact binary bytes from git object store at commit
    blob_commit = target_commit_sha.strip().lower() if (target_commit_sha and COMMIT_SHA40_RE.match(target_commit_sha.strip().lower())) else git_head_sha
    if blob_commit and tracked_rel_path is not None:
        rc_cat, raw_blob = _run_git(["cat-file", "-p", f"{blob_commit}:{tracked_rel_path}"], git_toplevel, binary=True)
        if rc_cat != 0:
            reasons.append("file_not_tracked_at_commit")
        else:
            commit_blob_sha256 = sha256_hex_bytes(raw_blob)
            if commit_blob_sha256 != disk_sha256.lower():
                reasons.append("commit_blob_digest_mismatch")

    reasons = sorted(set(reasons))
    return {
        "ok": len(reasons) == 0 and bool(git_head_sha) and commit_blob_sha256 == disk_sha256.lower(),
        "reasons": reasons,
        "gitToplevel": str(git_toplevel),
        "trackedRepoRelativePath": tracked_rel_path,
        "gitHeadSha": git_head_sha,
        "gitDirty": git_dirty,
        "sourceDirty": source_dirty,
        "verifiedCommitBlobSha256": commit_blob_sha256,
    }


def resolve_code_provenance(
    worker_path: Path = DEFAULT_WORKER_PATH,
    *,
    code_commit_sha: Optional[str] = None,
    declared_code_commit_sha: Optional[str] = None,
    expected_tracked_rel_path: Optional[str] = None,
    repo_root: Optional[Path] = None,
    code_repo: str = "proerror77/monday-foundry-solution",
    declared_code_path: Optional[str] = None,
) -> Dict[str, Any]:
    """Cryptographically resolve live code SHA-256 and git HEAD commit.

    NEVER trusts `code_commit_sha` / `declared_code_commit_sha` or env vars to self-attest
    `codeProvenanceStatus == "verified"`. Records any caller-supplied commit separately under
    `declaredCodeCommitSha`, and sets `codeProvenanceStatus = "verified"` + `codeCommitSha = HEAD`
    ONLY when git proves the exact file bytes on disk match the tracked blob at `HEAD` in a clean
    worktree at the expected repository-relative path.
    """
    resolved_worker = Path(worker_path).resolve()
    unverified_reasons: List[str] = []

    raw_decl = declared_code_commit_sha if declared_code_commit_sha is not None else code_commit_sha
    declared_sha: Optional[str] = str(raw_decl).strip().lower() if (raw_decl is not None and str(raw_decl).strip()) else None

    if resolved_worker.is_file():
        code_digest: Optional[str] = sha256_file_hex(resolved_worker)
    else:
        code_digest = None
        unverified_reasons.append(f"worker_file_missing:{resolved_worker}")

    exp_rel = expected_tracked_rel_path or declared_code_path
    git_check: Dict[str, Any] = {
        "ok": False,
        "reasons": [],
        "trackedRepoRelativePath": None,
        "gitHeadSha": None,
        "gitDirty": None,
        "sourceDirty": None,
        "verifiedCommitBlobSha256": None,
    }
    if code_digest is not None:
        git_check = _verify_file_against_git(
            resolved_worker,
            disk_sha256=code_digest,
            declared_commit_sha=declared_sha,
            expected_tracked_rel_path=exp_rel,
            expected_repo_root=repo_root,
        )
        unverified_reasons.extend(git_check["reasons"])

    unverified_reasons = sorted(set(unverified_reasons))
    verified = bool(code_digest) and git_check["ok"] and len(unverified_reasons) == 0
    effective_commit_sha: Optional[str] = git_check["gitHeadSha"] if verified else None

    rel_code_path = declared_code_path or git_check["trackedRepoRelativePath"]
    if not rel_code_path:
        try:
            rel_code_path = resolved_worker.relative_to(REPO_ROOT).as_posix()
        except ValueError:
            rel_code_path = str(resolved_worker)

    return {
        "codeRepo": code_repo,
        "codePath": rel_code_path,
        "resolvedCodePath": str(resolved_worker),
        "trackedRepoRelativePath": git_check["trackedRepoRelativePath"],
        "codeDigest": code_digest,
        "verifiedCommitBlobSha256": git_check["verifiedCommitBlobSha256"],
        "codeCommitSha": effective_commit_sha,
        "declaredCodeCommitSha": declared_sha,
        "gitHeadSha": git_check["gitHeadSha"],
        "gitDirty": git_check["gitDirty"],
        "sourceDirty": git_check["sourceDirty"],
        "codeProvenanceStatus": "verified" if verified else "unverified",
        "unverifiedReasons": unverified_reasons,
    }


def _infer_artifact_role(filename: str) -> str:
    lower = filename.lower()
    if "frozen_xs_allocator_policy" in lower or "policy_bundle" in lower:
        return "policy_artifact"
    if "pred" in lower or "forecast" in lower:
        return "predictions"
    if "meta" in lower or "manifest" in lower or "eval" in lower or "metrics" in lower:
        return "metadata"
    if lower.endswith((".pt", ".pth", ".ckpt", ".npz", ".json", ".txt", ".bin", ".pkl")):
        return "model_weights"
    return "artifact"


def compute_artifact_bundle_digest(artifacts: Sequence[Mapping[str, Any]]) -> str:
    """Deterministic SHA-256 digest over a sorted list of reference-only artifact descriptors."""
    canonical_items = sorted(
        [
            {
                "uri": str(a["uri"]),
                "filename": str(a.get("filename") or Path(str(a["uri"])).name),
                "role": str(a.get("role") or _infer_artifact_role(str(a.get("filename") or a["uri"]))),
                "sha256": str(a["sha256"]).lower(),
                "byteSize": int(a["byteSize"]),
            }
            for a in artifacts
        ],
        key=lambda item: (item["filename"], item["uri"], item["role"]),
    )
    return sha256_hex_json(canonical_items)


def materialize_r28_feature_matrices(
    matrices_dir: Path,
    feats: Mapping[str, np.ndarray],
    *,
    inventory_path: Path = DEFAULT_INVENTORY_PATH,
) -> Dict[str, Dict[str, Any]]:
    """Materialize actual transformed R28 feature matrices (`cs_z_26`, `ts_z_26`, `tab_52`) to disk.

    Returns reference-digest-only descriptors (URI, path, file SHA-256, tensor digest,
    byteSize, shape, exact featureNames, verified=True) — NEVER embedding raw arrays.
    """
    inv = load_r28_factor_inventory(inventory_path)
    cs_names = [f"cs_{rf['canonicalSlug']}" for rf in inv["rawFactors"]]
    ts_names = [f"ts_{rf['canonicalSlug']}" for rf in inv["rawFactors"]]
    tab_names = cs_names + ts_names
    feature_names_by_key = {
        "cs_z_26": cs_names,
        "ts_z_26": ts_names,
        "tab_52": tab_names,
    }

    matrices_dir.mkdir(parents=True, exist_ok=True)
    out: Dict[str, Dict[str, Any]] = {}
    for matrix_key in ("cs_z_26", "ts_z_26", "tab_52"):
        if matrix_key not in feats or feats[matrix_key] is None:
            continue
        arr = np.ascontiguousarray(feats[matrix_key], dtype=np.float32)
        expected_names = feature_names_by_key[matrix_key]
        if arr.ndim < 1 or arr.shape[-1] != len(expected_names):
            raise ValueError(
                f"Matrix '{matrix_key}' last dim {arr.shape[-1] if arr.ndim else None} != expected {len(expected_names)}"
            )
        out_file = (matrices_dir / f"r28_matrix_{matrix_key}.npz").resolve()
        np.savez_compressed(
            out_file,
            values=arr,
            feature_names=np.array(expected_names, dtype="<U64"),
        )
        file_sha = sha256_file_hex(out_file)
        file_size = int(out_file.stat().st_size)
        tensor_meta = compute_ndarray_digest(arr, dtype="float32")
        out[matrix_key] = {
            "matrixKey": matrix_key,
            "uri": out_file.as_uri(),
            "path": str(out_file),
            "sha256": file_sha,
            "tensorSha256": tensor_meta["sha256"],
            "byteSize": file_size,
            "shape": list(arr.shape),
            "dtype": str(arr.dtype),
            "featureCount": len(expected_names),
            "featureNames": list(expected_names),
            "verified": True,
            "verificationError": None,
        }
    return out


def build_artifact_descriptor(
    file_path: Path,
    *,
    role: Optional[str] = None,
    uri: Optional[str] = None,
) -> Dict[str, Any]:
    """Build a verified reference-digest-only descriptor for a materialized file on disk."""
    resolved = Path(file_path).resolve()
    if not resolved.is_file():
        return {
            "uri": uri or resolved.as_uri(),
            "filename": resolved.name,
            "role": role or _infer_artifact_role(resolved.name),
            "sha256": None,
            "byteSize": 0,
            "verified": False,
            "verificationError": f"missing_file:{resolved}",
        }
    return {
        "uri": uri or resolved.as_uri(),
        "filename": resolved.name,
        "role": role or _infer_artifact_role(resolved.name),
        "sha256": sha256_file_hex(resolved),
        "byteSize": int(resolved.stat().st_size),
        "verified": True,
        "verificationError": None,
    }


def build_r28_factor_lineage_manifest(
    *,
    study_id: str,
    dataset_snapshot_digest: str,
    materialized_matrices: Optional[Mapping[str, Mapping[str, Any]]] = None,
    executed_arm_artifacts: Optional[Mapping[str, Sequence[Mapping[str, Any]]]] = None,
    executed_arm_names: Optional[Sequence[str]] = None,
    winning_arm: Optional[str] = None,
    winner_only_export: bool = False,
    code_commit_sha: Optional[str] = None,
    declared_code_commit_sha: Optional[str] = None,
    expected_tracked_rel_path: Optional[str] = None,
    worker_path: Path = DEFAULT_WORKER_PATH,
    inventory_path: Path = DEFAULT_INVENTORY_PATH,
    repo_root: Optional[Path] = None,
) -> Dict[str, Any]:
    """Emit a canonical, reference-digest-only R28 factor & verified execution-evidence manifest.

    Strictly separates:
      - `declaredSpec` (static 26-factor / 52-feature / 6-arm R28 architecture)
      - `executionEvidence.executedArms` (all arms that actually trained/evaluated in memory)
      - `executionEvidence.exportedArtifactArms` (ONLY arms with serialized verified files on disk)
    """
    if not SHA256_RE.match(dataset_snapshot_digest):
        raise ValueError(f"Invalid dataset_snapshot_digest: {dataset_snapshot_digest!r}")

    inv = load_r28_factor_inventory(inventory_path)
    default_decl_path = inv["source"]["workerPath"] if Path(worker_path).resolve() == DEFAULT_WORKER_PATH.resolve() else None
    code_prov = resolve_code_provenance(
        worker_path=worker_path,
        code_commit_sha=code_commit_sha,
        declared_code_commit_sha=declared_code_commit_sha,
        expected_tracked_rel_path=expected_tracked_rel_path or default_decl_path,
        repo_root=repo_root,
        code_repo=inv["source"]["repo"],
        declared_code_path=expected_tracked_rel_path or default_decl_path,
    )

    transform_config = {
        "featureVersion": inv["source"]["featureVersion"],
        "transforms": [
            {
                "transformId": t["transformId"],
                "kind": t["kind"],
                "featurePrefix": t["featurePrefix"],
                "clipRange": t["clipRange"],
                **({"lookbackHours": t["lookbackHours"], "stdFloor": t["stdFloor"]} if "lookbackHours" in t else {}),
            }
            for t in inv["transforms"]
        ],
    }
    horizon_mapping = {
        "barInterval": inv["horizonAndSplitMapping"]["barInterval"],
        "lookbackHours": inv["horizonAndSplitMapping"]["rawFeatureLookbackHours"],
        "sequenceLookbackHours": inv["horizonAndSplitMapping"]["sequenceLookbackHours"],
        "targetHorizons": inv["horizonAndSplitMapping"]["targetForwardHorizons"],
        "purgeGapHours": inv["horizonAndSplitMapping"]["purgeGapHours"],
        "rebalanceCadenceCandidatesHours": inv["horizonAndSplitMapping"]["rebalanceCadenceCandidatesHours"],
    }
    params_digest = sha256_hex_json({
        "transformConfig": transform_config,
        "horizonMapping": horizon_mapping,
    })

    cs_feature_names: List[str] = [f"cs_{rf['canonicalSlug']}" for rf in inv["rawFactors"]]
    ts_feature_names: List[str] = [f"ts_{rf['canonicalSlug']}" for rf in inv["rawFactors"]]
    derived_feature_names: List[str] = cs_feature_names + ts_feature_names

    factors_out: List[Dict[str, Any]] = []
    for rf in inv["rawFactors"]:
        def_spec = {
            "inputs": rf["inputs"],
            "formula": rf["formula"],
            "lookbackHours": rf["lookbackHours"],
            "variable": rf["variable"],
            "unit": "bps" if rf.get("clipBps") is not None else "dimensionless",
        }
        canonical_def_digest = sha256_hex_json({
            "family": "r28_xs_perp",
            "factorCategory": rf["category"],
            "definitionSpec": def_spec,
        })
        factors_out.append({
            "index": rf["index"],
            "factorId": f"gov:factor:r28_xs_perp:{rf['canonicalSlug']}",
            "canonicalSlug": rf["canonicalSlug"],
            "family": "r28_xs_perp",
            "paradigm": "trend_alpha",
            "factorCategory": rf["category"],
            "expressionKindCapable": rf["expressionKindCapable"],
            "definitionSpec": def_spec,
            "canonicalDefinitionDigest": canonical_def_digest,
            "derivedFeatures": rf["derivedFeatures"],
        })

    declared_arms: List[Dict[str, Any]] = []
    for mf in inv["modelFamilies"]:
        arm_name = mf["armName"]
        mat_keys = list(ARM_CONSUMED_MATRIX_KEYS.get(arm_name, tuple(mf["consumedMatrices"])))
        consumed_features = list(cs_feature_names) if mat_keys == ["cs_z_26"] else list(derived_feature_names)
        declared_arms.append({
            "armName": arm_name,
            "modelFamily": mf["modelFamily"],
            "consumedMatrixKeys": mat_keys,
            "consumedTransformIds": mf["consumedTransformIds"],
            "consumedFeatureCount": len(consumed_features),
            "consumedFeatureNames": consumed_features,
            "usesSequence48h": mf["usesSequence48h"],
        })

    unverified_reasons: List[str] = []
    missing_artifacts: List[str] = []

    mat_out: Dict[str, Dict[str, Any]] = {}
    for mkey, mval in sorted((materialized_matrices or {}).items()):
        uri = str(mval.get("uri") or "").strip()
        sha = str(mval.get("sha256") or "").strip().lower()
        byte_size = int(mval.get("byteSize") or 0)
        if FABRICATED_FRAGMENT_RE.search(uri):
            raise ValueError(f"Fabricated fragment matrix URI forbidden for '{mkey}': {uri!r}")
        if not uri:
            missing_artifacts.append(f"matrix:{mkey}:missing_uri")
            continue
        if not SHA256_RE.match(sha):
            raise ValueError(f"Invalid matrix sha256 for '{mkey}': {sha!r}")
        expected_names = cs_feature_names if mkey == "cs_z_26" else (ts_feature_names if mkey == "ts_z_26" else derived_feature_names)
        entry = {
            "matrixKey": mkey,
            "uri": uri,
            **({"path": str(mval["path"])} if mval.get("path") else {}),
            "sha256": sha,
            **({"tensorSha256": str(mval["tensorSha256"]).lower()} if mval.get("tensorSha256") else {}),
            "byteSize": byte_size,
            **({"shape": list(mval["shape"])} if mval.get("shape") is not None else {}),
            **({"dtype": str(mval["dtype"])} if mval.get("dtype") else {}),
            "featureCount": len(mval.get("featureNames") or expected_names),
            "featureNames": list(mval.get("featureNames") or expected_names),
            "verified": bool(mval.get("verified", False)),
            "verificationError": mval.get("verificationError"),
        }
        if not entry["verified"]:
            unverified_reasons.append(f"matrix_unverified:{mkey}")
        mat_out[mkey] = entry

    if not mat_out:
        missing_artifacts.append("materialized_matrices_empty")
        unverified_reasons.append("no_materialized_feature_matrices")

    executed_set = set(executed_arm_names or ()) | set((executed_arm_artifacts or {}).keys())
    unknown_arms = sorted(executed_set - {a["armName"] for a in declared_arms})
    if unknown_arms:
        raise ValueError(f"Unknown executed R28 arm name(s): {unknown_arms}")

    arm_status_all: List[Dict[str, Any]] = []
    executed_arms_out: List[Dict[str, Any]] = []
    exported_arms_out: List[Dict[str, Any]] = []
    in_memory_only_names: List[str] = []

    for decl in declared_arms:
        arm_name = decl["armName"]
        is_executed = arm_name in executed_set
        mat_keys = decl["consumedMatrixKeys"]
        consumed_features = decl["consumedFeatureNames"]
        if not is_executed:
            arm_status_all.append({
                "armName": arm_name,
                "modelFamily": decl["modelFamily"],
                "executed": False,
                "artifactsExported": False,
                "exportScope": "not_executed",
                "eligibleForModelArtifactConsumption": False,
                "consumedMatrixKeys": mat_keys,
                "consumedMatrixRefs": [],
                "consumedFeatureCount": len(consumed_features),
                "consumedFeatureNames": consumed_features,
                "usesSequence48h": decl["usesSequence48h"],
                "artifacts": [],
                "artifactCount": 0,
                "artifactBundleDigest": None,
            })
            continue

        consumed_matrix_refs: List[Dict[str, Any]] = []
        for mk in mat_keys:
            if mk in mat_out:
                consumed_matrix_refs.append({
                    "matrixKey": mk,
                    "uri": mat_out[mk]["uri"],
                    "sha256": mat_out[mk]["sha256"],
                    "byteSize": mat_out[mk]["byteSize"],
                    "verified": mat_out[mk]["verified"],
                })
            else:
                missing_artifacts.append(f"arm:{arm_name}:missing_matrix:{mk}")
                unverified_reasons.append(f"arm_missing_materialized_matrix:{arm_name}:{mk}")

        has_artifact_entry = arm_name in (executed_arm_artifacts or {})
        raw_art_list = list((executed_arm_artifacts or {}).get(arm_name) or [])

        if not has_artifact_entry:
            # Arm ran in memory (trained/evaluated), but intentionally did NOT export serialized model files on disk
            arm_rec = {
                "armName": arm_name,
                "modelFamily": decl["modelFamily"],
                "executed": True,
                "artifactsExported": False,
                "exportScope": "executed_in_memory_only",
                "eligibleForModelArtifactConsumption": False,
                "consumedMatrixKeys": mat_keys,
                "consumedMatrixRefs": consumed_matrix_refs,
                "consumedFeatureCount": len(consumed_features),
                "consumedFeatureNames": consumed_features,
                "usesSequence48h": decl["usesSequence48h"],
                "artifacts": [],
                "artifactCount": 0,
                "artifactBundleDigest": None,
            }
            arm_status_all.append(arm_rec)
            executed_arms_out.append(arm_rec)
            in_memory_only_names.append(arm_name)
            continue

        norm_artifacts: List[Dict[str, Any]] = []
        for art in raw_art_list:
            auri = str(art.get("uri") or "").strip()
            asha = art.get("sha256")
            if asha is not None and not SHA256_RE.match(str(asha).strip().lower()):
                raise ValueError(f"Invalid artifact sha256 for {arm_name}: {asha!r}")
            fname = str(art.get("filename") or (Path(auri).name if auri else "")).strip()
            role = str(art.get("role") or _infer_artifact_role(fname or auri))
            bsize = int(art.get("byteSize") or 0)
            averified = bool(art.get("verified", False))
            if not auri or asha is None or not averified:
                unverified_reasons.append(f"arm_artifact_unverified:{arm_name}:{fname or auri or 'unknown'}")
                if not auri or asha is None:
                    missing_artifacts.append(f"arm:{arm_name}:artifact:{fname or 'unknown'}")
            norm_artifacts.append({
                "uri": auri,
                "filename": fname,
                "role": role,
                "sha256": str(asha).strip().lower() if asha is not None else None,
                "byteSize": bsize,
                "verified": averified,
                "verificationError": art.get("verificationError"),
            })
        norm_artifacts.sort(key=lambda item: (item["filename"], item["uri"], item["role"]))

        if not norm_artifacts:
            missing_artifacts.append(f"arm:{arm_name}:no_artifacts")
            unverified_reasons.append(f"exported_arm_missing_artifacts:{arm_name}")
            bundle_digest: Optional[str] = None
        elif all(a["uri"] and a["sha256"] for a in norm_artifacts):
            bundle_digest = compute_artifact_bundle_digest(norm_artifacts)
        else:
            bundle_digest = None

        export_scope = (
            "exported_winner_only"
            if (winner_only_export or (winning_arm is not None and winning_arm == arm_name))
            else "exported_arm"
        )
        all_arts_verified = bool(norm_artifacts) and all(a["verified"] for a in norm_artifacts) and bool(bundle_digest)
        arm_rec = {
            "armName": arm_name,
            "modelFamily": decl["modelFamily"],
            "executed": True,
            "artifactsExported": True,
            "exportScope": export_scope,
            "eligibleForModelArtifactConsumption": all_arts_verified,
            "consumedMatrixKeys": mat_keys,
            "consumedMatrixRefs": consumed_matrix_refs,
            "consumedFeatureCount": len(consumed_features),
            "consumedFeatureNames": consumed_features,
            "usesSequence48h": decl["usesSequence48h"],
            "artifacts": norm_artifacts,
            "artifactCount": len(norm_artifacts),
            "artifactBundleDigest": bundle_digest,
        }
        arm_status_all.append(arm_rec)
        executed_arms_out.append(arm_rec)
        exported_arms_out.append(arm_rec)

    if not executed_arms_out:
        unverified_reasons.append("no_executed_model_arms")

    if code_prov["codeProvenanceStatus"] != "verified":
        unverified_reasons.extend(f"code_provenance:{r}" for r in code_prov["unverifiedReasons"])

    verification_status = "verified" if (not unverified_reasons and not missing_artifacts) else "unverified"

    manifest: Dict[str, Any] = {
        "schema": "monday.r28_factor_lineage_manifest.v2",
        "studyId": study_id,
        "datasetFamily": inv["datasetContract"]["datasetFamily"],
        "datasetSnapshotDigest": dataset_snapshot_digest,
        "sealedHoldoutFromUtc": inv["datasetContract"]["sealedHoldoutFromUtc"],
        "codeProvenance": code_prov,
        "paramsDigest": params_digest,
        "declaredSpec": {
            "counts": {
                "rawFactorCount": len(factors_out),
                "derivedFeatureCount": len(derived_feature_names),
                "declaredArmCount": len(declared_arms),
            },
            "transformConfig": transform_config,
            "horizonMapping": horizon_mapping,
            "csZ26FeatureNames": cs_feature_names,
            "tsZ26FeatureNames": ts_feature_names,
            "derivedFeatureNames": derived_feature_names,
            "factors": factors_out,
            "declaredModelArms": declared_arms,
        },
        "executionEvidence": {
            "verificationStatus": verification_status,
            "unverifiedReasons": sorted(set(unverified_reasons)),
            "missingArtifacts": sorted(set(missing_artifacts)),
            "winningArm": winning_arm,
            "materializedMatrices": mat_out,
            "executedArmCount": len(executed_arms_out),
            "executedArms": executed_arms_out,
            "exportedArtifactArmCount": len(exported_arms_out),
            "exportedArtifactArms": exported_arms_out,
            "inMemoryOnlyArmNames": sorted(in_memory_only_names),
            "arms": arm_status_all,
        },
    }
    assert_reference_digest_only(manifest)
    manifest["manifestDigest"] = sha256_hex_json(manifest)
    return manifest


def verify_r28_execution_manifest(
    manifest: Mapping[str, Any],
    *,
    base_dir: Optional[Path] = None,
    require_verified_code_commit: bool = False,
    expected_tracked_rel_path: Optional[str] = None,
) -> Dict[str, Any]:
    """Strictly verify an R28 execution manifest against actual files on disk AND live git.

    Independently re-verifies cryptographic git-to-disk code provenance whenever the manifest
    claims `codeProvenanceStatus == "verified"` OR `require_verified_code_commit=True`, and
    enforces strict separation between `executedArms` (including in-memory-only arms) and
    `exportedArtifactArms` (serialized verified files on disk).
    """
    errors: List[str] = []
    checked_matrices: List[str] = []
    checked_executed_arms: List[str] = []
    checked_exported_arms: List[str] = []

    try:
        assert_reference_digest_only(manifest)
    except ValueError as exc:
        return {
            "ok": False,
            "verificationStatus": "failed",
            "errors": [f"reference_digest_only_violation:{exc}"],
            "checkedMatrices": [],
            "checkedExecutedArms": [],
            "checkedExportedArtifactArms": [],
            "checkedArms": [],
        }

    if manifest.get("schema") != "monday.r28_factor_lineage_manifest.v2":
        errors.append(f"unsupported_schema:{manifest.get('schema')}")

    # 1. Verify manifestDigest integrity
    recorded_manifest_digest = manifest.get("manifestDigest")
    if isinstance(recorded_manifest_digest, str) and SHA256_RE.match(recorded_manifest_digest):
        without_digest = {k: v for k, v in manifest.items() if k != "manifestDigest"}
        expected_md = sha256_hex_json(without_digest)
        if expected_md != recorded_manifest_digest:
            errors.append(f"manifest_digest_mismatch:expected={expected_md}:got={recorded_manifest_digest}")
    else:
        errors.append("missing_or_invalid_manifest_digest")

    # 2. Independently verify code provenance against disk AND live git (NEVER trust claimed status!)
    code_prov = manifest.get("codeProvenance") or {}
    code_digest = code_prov.get("codeDigest")
    resolved_code_str = code_prov.get("resolvedCodePath") or code_prov.get("codePath") or ""
    code_file = _resolve_local_uri_to_path(str(resolved_code_str), base_dir=base_dir or REPO_ROOT)
    if code_file is None or not code_file.is_file():
        rel_cp = code_prov.get("codePath") or ""
        alt = (REPO_ROOT / str(rel_cp)).resolve() if rel_cp else None
        code_file = alt if (alt is not None and alt.is_file()) else None

    live_code_sha: Optional[str] = None
    if code_file is None or not code_file.is_file():
        errors.append(f"code_path_unresolvable:{resolved_code_str}")
    elif not isinstance(code_digest, str) or not SHA256_RE.match(code_digest):
        errors.append("code_digest_missing_or_invalid")
    else:
        live_code_sha = sha256_file_hex(code_file)
        if live_code_sha != code_digest.lower():
            errors.append(f"code_digest_mismatch:expected={code_digest}:actual={live_code_sha}")

    claimed_status = code_prov.get("codeProvenanceStatus")
    claimed_commit = code_prov.get("codeCommitSha")
    if claimed_status not in ("verified", "unverified"):
        errors.append("invalid_code_provenance_status")
    if claimed_status == "unverified" and claimed_commit is not None:
        errors.append("unverified_status_with_non_null_code_commit_sha")

    claimed_verified = (claimed_status == "verified") or (claimed_commit is not None)
    git_commit_cryptographically_verified = False

    if claimed_verified or require_verified_code_commit:
        if not isinstance(claimed_commit, str) or not COMMIT_SHA40_RE.match(claimed_commit.strip().lower()):
            errors.append("code_provenance_claim_invalid:missing_or_invalid_code_commit_sha")
        elif code_file is not None and code_file.is_file() and live_code_sha is not None:
            exp_rel = expected_tracked_rel_path or code_prov.get("trackedRepoRelativePath")
            if exp_rel is None:
                raw_cp = str(code_prov.get("codePath") or "")
                if raw_cp and not Path(raw_cp).is_absolute() and not raw_cp.startswith("file://"):
                    exp_rel = raw_cp
            gcheck = _verify_file_against_git(
                code_file.resolve(),
                disk_sha256=live_code_sha,
                target_commit_sha=claimed_commit.strip().lower(),
                declared_commit_sha=code_prov.get("declaredCodeCommitSha"),
                expected_tracked_rel_path=exp_rel,
            )
            rec_blob = code_prov.get("verifiedCommitBlobSha256")
            if rec_blob is not None and gcheck["verifiedCommitBlobSha256"] != str(rec_blob).strip().lower():
                gcheck["reasons"].append("recorded_verified_blob_sha_mismatch")
                gcheck["ok"] = False
            if gcheck["ok"]:
                git_commit_cryptographically_verified = True
            else:
                prefix = "code_provenance_claim_invalid" if claimed_verified else "code_commit_unverified"
                for r in sorted(set(gcheck["reasons"])):
                    errors.append(f"{prefix}:{r}")

    # 3. Verify materialized matrices on disk
    ev = manifest.get("executionEvidence") or {}
    matrices = ev.get("materializedMatrices") or {}
    if not isinstance(matrices, dict) or len(matrices) == 0:
        errors.append("no_materialized_matrices")
    verified_matrix_map: Dict[str, Dict[str, Any]] = {}
    for mkey, mval in (matrices.items() if isinstance(matrices, dict) else []):
        uri = str(mval.get("uri") or "").strip()
        rec_sha = str(mval.get("sha256") or "").strip().lower()
        rec_size = mval.get("byteSize")
        if FABRICATED_FRAGMENT_RE.search(uri):
            errors.append(f"matrix_fabricated_fragment_uri:{mkey}:{uri}")
            continue
        mpath = _resolve_local_uri_to_path(uri, base_dir=base_dir)
        if mpath is None or not mpath.is_file():
            errors.append(f"matrix_uri_unresolvable:{mkey}:{uri}")
            continue
        if not SHA256_RE.match(rec_sha):
            errors.append(f"matrix_invalid_sha256:{mkey}:{rec_sha}")
            continue
        actual_sha = sha256_file_hex(mpath)
        actual_size = int(mpath.stat().st_size)
        if actual_size <= 0:
            errors.append(f"matrix_empty_file:{mkey}:{mpath}")
            continue
        if actual_sha != rec_sha:
            errors.append(f"matrix_digest_mismatch:{mkey}:expected={rec_sha}:actual={actual_sha}")
            continue
        if rec_size is not None and int(rec_size) != actual_size:
            errors.append(f"matrix_bytesize_mismatch:{mkey}:expected={rec_size}:actual={actual_size}")
            continue
        verified_matrix_map[mkey] = mval
        checked_matrices.append(mkey)

    # 4. Verify executedArms & exportedArtifactArms separation + complete per-arm artifact lists
    executed_arms = ev.get("executedArms")
    if not isinstance(executed_arms, list) or len(executed_arms) == 0:
        errors.append("no_executed_arms_in_execution_evidence")
        executed_arms = []

    if "exportedArtifactArms" not in ev:
        exported_arms = [a for a in executed_arms if a.get("artifactsExported", True)]
    else:
        raw_exp = ev.get("exportedArtifactArms")
        if not isinstance(raw_exp, list):
            errors.append("invalid_exportedArtifactArms_type")
            exported_arms = []
        else:
            exported_arms = raw_exp

    def _check_arm_matrix_bindings(arm: Mapping[str, Any], arm_name: str) -> None:
        expected_mat_keys = list(ARM_CONSUMED_MATRIX_KEYS.get(arm_name, ()))
        actual_mat_keys = list(arm.get("consumedMatrixKeys") or [])
        if expected_mat_keys and actual_mat_keys != expected_mat_keys:
            errors.append(f"arm_matrix_key_mismatch:{arm_name}:expected={expected_mat_keys}:got={actual_mat_keys}")

        if arm_name == "arm2_temporal_tcn_3seed":
            if actual_mat_keys != ["cs_z_26"]:
                errors.append(f"tcn_arm_must_bind_cs_z_26_only:{actual_mat_keys}")
            cfeats = list(arm.get("consumedFeatureNames") or [])
            if len(cfeats) != 26 or not all(str(f).startswith("cs_") for f in cfeats):
                errors.append(f"tcn_arm_must_consume_26_cs_features:count={len(cfeats)}")
            crefs = list(arm.get("consumedMatrixRefs") or [])
            if any(r.get("matrixKey") == "tab_52" for r in crefs):
                errors.append("tcn_arm_forbidden_tab_52_binding")

        crefs = list(arm.get("consumedMatrixRefs") or [])
        ref_by_key = {r.get("matrixKey"): r for r in crefs if isinstance(r, dict)}
        for mk in actual_mat_keys:
            if mk not in verified_matrix_map:
                errors.append(f"arm_missing_verified_matrix:{arm_name}:{mk}")
            elif mk not in ref_by_key:
                errors.append(f"arm_missing_consumed_matrix_ref:{arm_name}:{mk}")
            else:
                if ref_by_key[mk].get("sha256") != verified_matrix_map[mk].get("sha256"):
                    errors.append(f"arm_matrix_ref_sha_mismatch:{arm_name}:{mk}")
                if ref_by_key[mk].get("uri") != verified_matrix_map[mk].get("uri"):
                    errors.append(f"arm_matrix_ref_uri_mismatch:{arm_name}:{mk}")

    def _verify_exported_arm_artifacts(arm: Mapping[str, Any], arm_name: str) -> bool:
        arts = arm.get("artifacts")
        if not isinstance(arts, list) or len(arts) == 0:
            errors.append(f"arm_missing_artifacts:{arm_name}")
            return False
        arm_ok = True
        for art in arts:
            auri = str(art.get("uri") or "").strip()
            asha = str(art.get("sha256") or "").strip().lower()
            asize = art.get("byteSize")
            apath = _resolve_local_uri_to_path(auri, base_dir=base_dir)
            if apath is None or not apath.is_file():
                errors.append(f"artifact_uri_unresolvable:{arm_name}:{auri}")
                arm_ok = False
                continue
            if not SHA256_RE.match(asha):
                errors.append(f"artifact_invalid_sha256:{arm_name}:{auri}")
                arm_ok = False
                continue
            live_sha = sha256_file_hex(apath)
            live_size = int(apath.stat().st_size)
            if live_sha != asha:
                errors.append(f"artifact_digest_mismatch:{arm_name}:{apath.name}:expected={asha}:actual={live_sha}")
                arm_ok = False
                continue
            if asize is not None and int(asize) != live_size:
                errors.append(f"artifact_bytesize_mismatch:{arm_name}:{apath.name}:expected={asize}:actual={live_size}")
                arm_ok = False
                continue
        if arm_ok:
            expected_bundle = compute_artifact_bundle_digest(arts)
            if arm.get("artifactBundleDigest") != expected_bundle:
                errors.append(
                    f"artifact_bundle_digest_mismatch:{arm_name}:expected={expected_bundle}:got={arm.get('artifactBundleDigest')}"
                )
                return False
        return arm_ok

    executed_by_name: Dict[str, Mapping[str, Any]] = {}
    exported_names_set = set()

    for arm in executed_arms:
        arm_name = str(arm.get("armName") or "<unknown>")
        if arm_name in executed_by_name:
            errors.append(f"duplicate_arm_name:executedArms:{arm_name}")
            continue
        if arm.get("executed") is not True:
            errors.append(f"unexecuted_arm_in_executed_list:{arm_name}")
            continue
        executed_by_name[arm_name] = arm
        _check_arm_matrix_bindings(arm, arm_name)
        is_exported = arm.get("artifactsExported") is True
        scope = arm.get("exportScope")
        if is_exported:
            if scope not in VALID_EXPORTED_SCOPES:
                errors.append(f"exported_arm_invalid_scope:{arm_name}:{scope}")
            if arm.get("eligibleForModelArtifactConsumption") is not True:
                errors.append(f"exported_arm_marked_ineligible:{arm_name}")
            if _verify_exported_arm_artifacts(arm, arm_name):
                checked_executed_arms.append(arm_name)
        else:
            if scope != "executed_in_memory_only":
                errors.append(f"in_memory_arm_invalid_scope:{arm_name}:{scope}")
            if arm.get("artifacts") or arm.get("artifactBundleDigest"):
                errors.append(f"in_memory_arm_has_artifacts:{arm_name}")
            if arm.get("eligibleForModelArtifactConsumption") is True:
                errors.append(f"in_memory_arm_marked_eligible_for_model_artifact:{arm_name}")
            checked_executed_arms.append(arm_name)

    for arm in exported_arms:
        arm_name = str(arm.get("armName") or "<unknown>")
        if arm_name in exported_names_set:
            errors.append(f"duplicate_arm_name:exportedArtifactArms:{arm_name}")
            continue
        if arm.get("executed") is not True:
            errors.append(f"unexecuted_arm_in_exported_list:{arm_name}")
            continue
        if arm.get("artifactsExported") is not True:
            errors.append(f"in_memory_arm_in_exported_list:{arm_name}")
            continue
        _check_arm_matrix_bindings(arm, arm_name)
        if arm.get("exportScope") not in VALID_EXPORTED_SCOPES:
            errors.append(f"exported_arm_invalid_scope:{arm_name}:{arm.get('exportScope')}")
        if arm.get("eligibleForModelArtifactConsumption") is not True:
            errors.append(f"exported_arm_marked_ineligible:{arm_name}")
        exec_arm = executed_by_name.get(arm_name)
        if exec_arm is None:
            errors.append(f"exported_arm_missing_from_executedArms:{arm_name}")
        else:
            if (
                exec_arm.get("artifactsExported") is not True
                or exec_arm.get("exportScope") != arm.get("exportScope")
                or exec_arm.get("artifactBundleDigest") != arm.get("artifactBundleDigest")
                or list(exec_arm.get("consumedMatrixKeys") or []) != list(arm.get("consumedMatrixKeys") or [])
                or list(exec_arm.get("consumedFeatureNames") or []) != list(arm.get("consumedFeatureNames") or [])
            ):
                errors.append(f"exported_arm_contradicts_executed_arm:{arm_name}")
        exported_names_set.add(arm_name)
        if _verify_exported_arm_artifacts(arm, arm_name):
            checked_exported_arms.append(arm_name)

    # Every executed arm marked `artifactsExported: True` MUST appear in `exportedArtifactArms` (independent of `ev.arms`)
    for aname, exec_arm in executed_by_name.items():
        if exec_arm.get("artifactsExported") is True and aname not in exported_names_set:
            errors.append(f"inconsistent_exported_arm_missing_from_exportedArtifactArms:{aname}")

    # Cross-check full `arms` table against `executedArms` and `exportedArtifactArms`
    all_arms = ev.get("arms") or []
    seen_all_arms = set()
    for a in all_arms:
        aname = a.get("armName")
        if aname in seen_all_arms:
            errors.append(f"duplicate_arm_name:arms:{aname}")
            continue
        seen_all_arms.add(aname)
        if a.get("executed") is True and aname not in executed_by_name:
            errors.append(f"inconsistent_executed_arm_missing_from_executedArms:{aname}")
        if a.get("artifactsExported") is True and aname not in exported_names_set:
            errors.append(f"inconsistent_exported_arm_missing_from_exportedArtifactArms:{aname}")
        if a.get("executed") is False:
            if a.get("artifactsExported") is True or a.get("artifacts") or a.get("artifactBundleDigest"):
                errors.append(f"unexecuted_arm_has_artifacts:{aname}")
            if a.get("eligibleForModelArtifactConsumption") is True:
                errors.append(f"unexecuted_arm_marked_eligible_for_model_artifact:{aname}")
        if a.get("executed") is True and a.get("artifactsExported") is False:
            if a.get("artifacts") or a.get("artifactBundleDigest"):
                errors.append(f"in_memory_arm_has_artifacts:{aname}")
            if a.get("eligibleForModelArtifactConsumption") is True:
                errors.append(f"in_memory_arm_marked_eligible_for_model_artifact:{aname}")

    ok = len(errors) == 0
    verification_status = (
        "failed"
        if not ok
        else ("verified" if git_commit_cryptographically_verified else "verified_files_unverified_commit")
    )
    checked_exported_sorted = sorted(set(checked_exported_arms))
    return {
        "ok": ok,
        "verificationStatus": verification_status,
        "errors": sorted(set(errors)),
        "checkedMatrices": sorted(set(checked_matrices)),
        "checkedExecutedArms": sorted(set(checked_executed_arms)),
        "checkedExportedArtifactArms": checked_exported_sorted,
        "checkedArms": checked_exported_sorted,
    }


def assert_verified_r28_execution_manifest(
    manifest: Mapping[str, Any],
    *,
    base_dir: Optional[Path] = None,
    require_verified_code_commit: bool = False,
    expected_tracked_rel_path: Optional[str] = None,
) -> Dict[str, Any]:
    verdict = verify_r28_execution_manifest(
        manifest,
        base_dir=base_dir,
        require_verified_code_commit=require_verified_code_commit,
        expected_tracked_rel_path=expected_tracked_rel_path,
    )
    if not verdict["ok"]:
        raise ValueError(
            "R28 execution manifest verification failed: " + "; ".join(verdict["errors"])
        )
    return verdict


def emit_r28_factor_lineage_manifest_from_materialized(
    out_dir: Path,
    *,
    study_id: str,
    dataset_snapshot_digest: str,
    feats: Optional[Mapping[str, np.ndarray]] = None,
    materialized_matrices: Optional[Mapping[str, Mapping[str, Any]]] = None,
    executed_arm_files: Optional[Mapping[str, Sequence[Tuple[Path, str]]]] = None,
    executed_arm_artifacts: Optional[Mapping[str, Sequence[Mapping[str, Any]]]] = None,
    executed_arm_names: Optional[Sequence[str]] = None,
    winning_arm: Optional[str] = None,
    winner_only_export: bool = False,
    code_commit_sha: Optional[str] = None,
    declared_code_commit_sha: Optional[str] = None,
    expected_tracked_rel_path: Optional[str] = None,
    worker_path: Path = DEFAULT_WORKER_PATH,
    inventory_path: Path = DEFAULT_INVENTORY_PATH,
    repo_root: Optional[Path] = None,
) -> Tuple[Path, Dict[str, Any]]:
    """Materialize transformed R28 matrices (when `feats` provided) and write verified JSON manifest."""
    out_dir = Path(out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    mats: Dict[str, Dict[str, Any]] = {}
    if materialized_matrices is not None:
        mats.update({k: dict(v) for k, v in materialized_matrices.items()})
    elif feats is not None:
        mats.update(
            materialize_r28_feature_matrices(
                out_dir / "matrices",
                feats,
                inventory_path=inventory_path,
            )
        )

    arm_arts: Dict[str, List[Dict[str, Any]]] = {}
    if executed_arm_artifacts is not None:
        for arm_nm, lst in executed_arm_artifacts.items():
            arm_arts[arm_nm] = [dict(x) for x in lst]
    if executed_arm_files is not None:
        for arm_nm, pairs in executed_arm_files.items():
            arm_arts.setdefault(arm_nm, [])
            for fpath, role in pairs:
                arm_arts[arm_nm].append(build_artifact_descriptor(Path(fpath), role=role))

    manifest = build_r28_factor_lineage_manifest(
        study_id=study_id,
        dataset_snapshot_digest=dataset_snapshot_digest,
        materialized_matrices=mats,
        executed_arm_artifacts=arm_arts,
        executed_arm_names=executed_arm_names,
        winning_arm=winning_arm,
        winner_only_export=winner_only_export,
        code_commit_sha=code_commit_sha,
        declared_code_commit_sha=declared_code_commit_sha,
        expected_tracked_rel_path=expected_tracked_rel_path,
        worker_path=worker_path,
        inventory_path=inventory_path,
        repo_root=repo_root,
    )
    out_path = out_dir / "r28_factor_lineage_manifest.json"
    out_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return out_path, manifest
