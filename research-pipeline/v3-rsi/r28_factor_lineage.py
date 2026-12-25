"""Canonical R28 Factor Assets & Reference-Digest-Only Lineage Manifest Emitter.

Zero PyTorch/LightGBM dependency (stdlib + numpy only) so unit tests and offline
auditors can verify R28's 26 raw factors -> 52 derived features, horizon mapping,
and reference-digest-only provenance without GPU or sealed holdout access.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

HERE = Path(__file__).resolve().parent
RESEARCH_PIPELINE_DIR = HERE.parent
DEFAULT_INVENTORY_PATH = HERE / "r28-factor-inventory.json"
DEFAULT_WORKER_PATH = RESEARCH_PIPELINE_DIR / "pipeline_worker_r28_xs_dl_foundry.py"

SHA256_RE = re.compile(r"^[a-f0-9]{64}$")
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
        if len(obj) > 64 and all(isinstance(x, (int, float)) for x in obj):
            raise ValueError(f"Inline numeric vector of length {len(obj)} forbidden at {path}")
        if obj and all(isinstance(x, list) and x and all(isinstance(n, (int, float)) for n in x) for x in obj):
            raise ValueError(f"Inline numeric matrix forbidden at {path}")
        for idx, item in enumerate(obj):
            assert_reference_digest_only(item, f"{path}[{idx}]")
    elif isinstance(obj, str):
        if len(obj) > 8192:
            raise ValueError(f"Oversized string ({len(obj)} chars) forbidden at {path}")


def build_r28_factor_lineage_manifest(
    *,
    study_id: str,
    dataset_snapshot_digest: str,
    feature_matrix_ref: str,
    feature_matrix_digest: str,
    cs_z_26_digest: Optional[str] = None,
    code_commit_sha: str = "848598a996ccd7b863bbca06b51c13620575d12f",
    worker_path: Path = DEFAULT_WORKER_PATH,
    inventory_path: Path = DEFAULT_INVENTORY_PATH,
    model_artifact_refs: Optional[Mapping[str, Mapping[str, Any]]] = None,
    matrix_shape: Optional[Sequence[int]] = None,
) -> Dict[str, Any]:
    """Emit a canonical, reference-digest-only R28 factor & cross-model lineage manifest."""
    if not SHA256_RE.match(dataset_snapshot_digest):
        raise ValueError(f"Invalid dataset_snapshot_digest: {dataset_snapshot_digest!r}")
    if not SHA256_RE.match(feature_matrix_digest):
        raise ValueError(f"Invalid feature_matrix_digest: {feature_matrix_digest!r}")
    if cs_z_26_digest is not None and not SHA256_RE.match(cs_z_26_digest):
        raise ValueError(f"Invalid cs_z_26_digest: {cs_z_26_digest!r}")

    inv = load_r28_factor_inventory(inventory_path)
    worker_sha = sha256_file_hex(worker_path) if worker_path.exists() else inv["source"]["workerSha256PreP2"]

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

    derived_feature_names: List[str] = [
        f"cs_{rf['canonicalSlug']}" for rf in inv["rawFactors"]
    ] + [
        f"ts_{rf['canonicalSlug']}" for rf in inv["rawFactors"]
    ]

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

    consumers_out: List[Dict[str, Any]] = []
    for mf in inv["modelFamilies"]:
        arm_name = mf["armName"]
        art_info = (model_artifact_refs or {}).get(arm_name) or {}
        if art_info.get("artifactDigest") and not SHA256_RE.match(str(art_info["artifactDigest"])):
            raise ValueError(f"Invalid artifactDigest for {arm_name}: {art_info['artifactDigest']!r}")
        consumed_features = (
            [f"cs_{rf['canonicalSlug']}" for rf in inv["rawFactors"]]
            if mf["consumedFeatureCount"] == 26
            else list(derived_feature_names)
        )
        consumers_out.append({
            "armName": arm_name,
            "modelFamily": mf["modelFamily"],
            "consumedMatrices": mf["consumedMatrices"],
            "consumedTransformIds": mf["consumedTransformIds"],
            "consumedFeatureCount": len(consumed_features),
            "usesSequence48h": mf["usesSequence48h"],
            **({"artifactUri": str(art_info["artifactUri"])} if art_info.get("artifactUri") else {}),
            **({"artifactDigest": str(art_info["artifactDigest"])} if art_info.get("artifactDigest") else {}),
        })

    manifest: Dict[str, Any] = {
        "schema": "monday.r28_factor_lineage_manifest.v1",
        "studyId": study_id,
        "datasetFamily": inv["datasetContract"]["datasetFamily"],
        "datasetSnapshotDigest": dataset_snapshot_digest,
        "sealedHoldoutFromUtc": inv["datasetContract"]["sealedHoldoutFromUtc"],
        "codeProvenance": {
            "codeRepo": inv["source"]["repo"],
            "codeCommitSha": code_commit_sha,
            "codePath": inv["source"]["workerPath"],
            "codeDigest": worker_sha,
        },
        "paramsDigest": params_digest,
        "featureMatrixReference": {
            "featureMatrixRef": feature_matrix_ref,
            "featureMatrixDigest": feature_matrix_digest,
            **({"csZ26Digest": cs_z_26_digest} if cs_z_26_digest else {}),
            **({"shape": list(matrix_shape)} if matrix_shape is not None else {}),
        },
        "counts": {
            "rawFactorCount": len(factors_out),
            "derivedFeatureCount": len(derived_feature_names),
            "modelArmCount": len(consumers_out),
        },
        "transformConfig": transform_config,
        "horizonMapping": horizon_mapping,
        "derivedFeatureNames": derived_feature_names,
        "factors": factors_out,
        "modelConsumptions": consumers_out,
    }
    assert_reference_digest_only(manifest)
    manifest["manifestDigest"] = sha256_hex_json(manifest)
    return manifest


def emit_r28_factor_lineage_manifest_from_feats(
    out_dir: Path,
    *,
    study_id: str,
    dataset_snapshot_digest: str,
    feats: Mapping[str, np.ndarray],
    feature_matrix_ref: str,
    code_commit_sha: str = "848598a996ccd7b863bbca06b51c13620575d12f",
    model_artifact_refs: Optional[Mapping[str, Mapping[str, Any]]] = None,
) -> Tuple[Path, Dict[str, Any]]:
    """Compute reference-only SHA-256 digests over in-memory R28 feature arrays and write JSON manifest."""
    tab_meta = compute_ndarray_digest(feats["tab_52"], dtype="float32")
    cs_meta = compute_ndarray_digest(feats["cs_z_26"], dtype="float32") if "cs_z_26" in feats else None
    manifest = build_r28_factor_lineage_manifest(
        study_id=study_id,
        dataset_snapshot_digest=dataset_snapshot_digest,
        feature_matrix_ref=feature_matrix_ref,
        feature_matrix_digest=tab_meta["sha256"],
        cs_z_26_digest=cs_meta["sha256"] if cs_meta else None,
        code_commit_sha=code_commit_sha,
        model_artifact_refs=model_artifact_refs,
        matrix_shape=tab_meta["shape"],
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "r28_factor_lineage_manifest.json"
    out_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return out_path, manifest
