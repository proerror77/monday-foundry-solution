"""Unit tests for R28 Factor Assets Inventory & Reference-Digest-Only Lineage Manifest."""
from __future__ import annotations

import ast
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.dont_write_bytecode = True

import numpy as np

HERE = Path(__file__).resolve().parent
RESEARCH_PIPELINE_DIR = HERE.parent
for p in (str(HERE), str(RESEARCH_PIPELINE_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from lib.weak_signal_optimizer import R28_CANONICAL_FEATURE_NAMES_52
from r28_factor_lineage import (
    DEFAULT_INVENTORY_PATH,
    DEFAULT_WORKER_PATH,
    assert_reference_digest_only,
    build_r28_factor_lineage_manifest,
    compute_ndarray_digest,
    emit_r28_factor_lineage_manifest_from_feats,
    load_r28_factor_inventory,
)


class TestR28FactorLineage(unittest.TestCase):
    def test_inventory_matches_canonical_52_features_1_to_1(self) -> None:
        inv = load_r28_factor_inventory(DEFAULT_INVENTORY_PATH)
        self.assertEqual(inv["counts"]["rawFactorCount"], 26)
        self.assertEqual(inv["counts"]["derivedFeatureCount"], 52)
        self.assertEqual(len(inv["rawFactors"]), 26)
        self.assertEqual(len(inv["transforms"]), 2)
        self.assertEqual(inv["horizonAndSplitMapping"]["targetForwardHorizonsHours"], [4, 12, 24])
        self.assertEqual(inv["horizonAndSplitMapping"]["purgeGapHours"], 24)

        derived_52 = tuple(
            [f"cs_{rf['canonicalSlug']}" for rf in inv["rawFactors"]]
            + [f"ts_{rf['canonicalSlug']}" for rf in inv["rawFactors"]]
        )
        self.assertEqual(derived_52, R28_CANONICAL_FEATURE_NAMES_52)

    def test_worker_source_compiles_and_xstfm_val_callsite_fixed(self) -> None:
        src = DEFAULT_WORKER_PATH.read_text(encoding="utf-8")
        tree = ast.parse(src, filename=str(DEFAULT_WORKER_PATH))
        # Verify every call to predict_xstfm_slice passes 6 arguments (model, cs_z_26, tab_52, lo, hi, device)
        calls = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "predict_xstfm_slice"
        ]
        self.assertGreaterEqual(len(calls), 2)
        for c in calls:
            self.assertEqual(len(c.args), 6, f"predict_xstfm_slice at line {c.lineno} must pass 6 args")

    def test_manifest_emission_is_deterministic_and_reference_digest_only(self) -> None:
        rng = np.random.default_rng(7)
        cs_z_26 = rng.standard_normal((4, 32, 26)).astype(np.float32)
        ts_z_26 = rng.standard_normal((4, 32, 26)).astype(np.float32)
        tab_52 = np.concatenate([cs_z_26, ts_z_26], axis=-1)
        ds_sha = "955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03"
        art_sha = "a" * 64

        with tempfile.TemporaryDirectory() as tmp:
            p1, m1 = emit_r28_factor_lineage_manifest_from_feats(
                Path(tmp) / "run1",
                study_id="foundry-r28-test",
                dataset_snapshot_digest=ds_sha,
                feats={"cs_z_26": cs_z_26, "tab_52": tab_52},
                feature_matrix_ref="gs://monday-oi-research-2026/rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz#tab_52",
                model_artifact_refs={
                    "arm1_lgbm_xs_3seed": {
                        "artifactUri": "foundry://artifacts/r28/test/lgbm.json",
                        "artifactDigest": art_sha,
                    }
                },
            )
            p2, m2 = emit_r28_factor_lineage_manifest_from_feats(
                Path(tmp) / "run2",
                study_id="foundry-r28-test",
                dataset_snapshot_digest=ds_sha,
                feats={"cs_z_26": cs_z_26, "tab_52": tab_52},
                feature_matrix_ref="gs://monday-oi-research-2026/rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz#tab_52",
                model_artifact_refs={
                    "arm1_lgbm_xs_3seed": {
                        "artifactUri": "foundry://artifacts/r28/test/lgbm.json",
                        "artifactDigest": art_sha,
                    }
                },
            )
            self.assertTrue(p1.exists() and p2.exists())
            self.assertEqual(m1["manifestDigest"], m2["manifestDigest"])
            self.assertEqual(m1["counts"], {"rawFactorCount": 26, "derivedFeatureCount": 52, "modelArmCount": 6})
            self.assertEqual(tuple(m1["derivedFeatureNames"]), R28_CANONICAL_FEATURE_NAMES_52)
            self.assertEqual(m1["featureMatrixReference"]["featureMatrixDigest"], compute_ndarray_digest(tab_52)["sha256"])
            # TCN consumes 26 features while LGBM & Transformer consume 52
            by_arm = {c["armName"]: c for c in m1["modelConsumptions"]}
            self.assertEqual(by_arm["arm2_temporal_tcn_3seed"]["consumedFeatureCount"], 26)
            self.assertEqual(by_arm["arm1_lgbm_xs_3seed"]["consumedFeatureCount"], 52)
            self.assertEqual(by_arm["arm1_lgbm_xs_3seed"]["artifactDigest"], art_sha)
            self.assertEqual(by_arm["arm3_xs_asset_transformer_3seed"]["consumedFeatureCount"], 52)
            self.assertTrue(by_arm["arm3_xs_asset_transformer_3seed"]["usesSequence48h"])

            # Serialized JSON must pass reference-digest-only check
            raw_loaded = json.loads(p1.read_text(encoding="utf-8"))
            assert_reference_digest_only(raw_loaded)

    def test_reference_digest_only_rejects_raw_matrices_and_weights(self) -> None:
        with self.assertRaises(ValueError):
            assert_reference_digest_only({"weights": [0.1, 0.2]})
        with self.assertRaises(ValueError):
            assert_reference_digest_only({"data": [[1.0, 2.0], [3.0, 4.0]]})
        with self.assertRaises(ValueError):
            assert_reference_digest_only({"vec": [float(i) for i in range(100)]})
        with self.assertRaises(ValueError):
            build_r28_factor_lineage_manifest(
                study_id="bad-digest",
                dataset_snapshot_digest="not-a-sha",
                feature_matrix_ref="gs://b/x#tab_52",
                feature_matrix_digest="b" * 64,
            )

    def test_cross_language_python_js_digest_parity(self) -> None:
        """P2-1: Python canonical_json integral-float normalization matches JS sha256HexBoundary bit-for-bit."""
        ds_sha = "955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03"
        mat_sha = "b" * 64
        py_manifest = build_r28_factor_lineage_manifest(
            study_id="parity-check",
            dataset_snapshot_digest=ds_sha,
            feature_matrix_ref="gs://b/x#tab_52",
            feature_matrix_digest=mat_sha,
        )
        js_code = (
            "import { canonicalJsonBoundary, sha256HexBoundary } from './solution-v3/handlers/protected-window-boundary.mjs';"
            "import { computeCanonicalFactorDefinitionDigest } from './solution-v3/handlers/factor-assets-validator.mjs';"
            "const m = JSON.parse(process.argv[1]);"
            "const paramsDigest = sha256HexBoundary(canonicalJsonBoundary({ transformConfig: m.transformConfig, horizonMapping: m.horizonMapping }));"
            "const defDigests = m.factors.map(f => computeCanonicalFactorDefinitionDigest({ family: f.family, factorCategory: f.factorCategory, definitionSpec: f.definitionSpec }));"
            "console.log(JSON.stringify({ paramsDigest, defDigests }));"
        )
        repo_root = RESEARCH_PIPELINE_DIR.parent
        proc = subprocess.run(
            ["node", "--input-type=module", "-e", js_code, json.dumps(py_manifest)],
            cwd=str(repo_root),
            check=True,
            capture_output=True,
            text=True,
        )
        js_out = json.loads(proc.stdout)
        self.assertEqual(py_manifest["paramsDigest"], js_out["paramsDigest"])
        self.assertEqual(
            [f["canonicalDefinitionDigest"] for f in py_manifest["factors"]],
            js_out["defDigests"],
        )


if __name__ == "__main__":
    unittest.main()
