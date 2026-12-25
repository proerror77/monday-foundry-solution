"""Unit tests for R28 Factor Assets Inventory & Verified Materialized-Artifact Lineage Manifest."""
from __future__ import annotations

import ast
import copy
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
REPO_ROOT = RESEARCH_PIPELINE_DIR.parent
for p in (str(HERE), str(RESEARCH_PIPELINE_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from lib.weak_signal_optimizer import R28_CANONICAL_FEATURE_NAMES_52
from r28_factor_lineage import (
    DEFAULT_INVENTORY_PATH,
    DEFAULT_WORKER_PATH,
    assert_reference_digest_only,
    assert_verified_r28_execution_manifest,
    build_artifact_descriptor,
    build_r28_factor_lineage_manifest,
    compute_artifact_bundle_digest,
    emit_r28_factor_lineage_manifest_from_materialized,
    load_r28_factor_inventory,
    materialize_r28_feature_matrices,
    resolve_code_provenance,
    sha256_file_hex,
    verify_r28_execution_manifest,
)

DS_SHA = "955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03"
STALE_SHA = "848598a996ccd7b863bbca06b51c13620575d12f"


def _make_synthetic_feats(seed: int = 7) -> dict[str, np.ndarray]:
    rng = np.random.default_rng(seed)
    cs_z_26 = rng.standard_normal((4, 32, 26)).astype(np.float32)
    ts_z_26 = rng.standard_normal((4, 32, 26)).astype(np.float32)
    tab_52 = np.concatenate([cs_z_26, ts_z_26], axis=-1)
    return {"cs_z_26": cs_z_26, "ts_z_26": ts_z_26, "tab_52": tab_52}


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

    def test_worker_source_compiles_no_stale_sha_no_fabricated_fragment_and_xstfm_fixed(self) -> None:
        src = DEFAULT_WORKER_PATH.read_text(encoding="utf-8")
        lineage_src = (HERE / "r28_factor_lineage.py").read_text(encoding="utf-8")
        adapter_src = (HERE / "r28-factor-adapter.mjs").read_text(encoding="utf-8")

        self.assertNotIn(STALE_SHA, src, "Worker must not hardcode stale commit SHA")
        self.assertNotIn(STALE_SHA, lineage_src, "r28_factor_lineage.py must not hardcode stale commit SHA")
        self.assertNotIn(STALE_SHA, adapter_src, "r28-factor-adapter.mjs must not hardcode stale commit SHA")
        self.assertNotIn("#tab_52", src, "Worker must not synthesize fabricated <raw.npz>#tab_52 URI")

        tree = ast.parse(src, filename=str(DEFAULT_WORKER_PATH))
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

    def test_code_provenance_marks_unverified_outside_git_repo_never_invents_sha(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_worker = Path(tmp) / "worker_copy.py"
            tmp_worker.write_text("# isolated worker copy\n", encoding="utf-8")
            prov = resolve_code_provenance(worker_path=tmp_worker, repo_root=Path(tmp))
            self.assertIsNone(prov["codeCommitSha"])
            self.assertEqual(prov["codeProvenanceStatus"], "unverified")
            self.assertEqual(prov["codeDigest"], sha256_file_hex(tmp_worker))
            self.assertIn("git_commit_unavailable_or_not_a_repo", prov["unverifiedReasons"])

    def test_case_a_missing_or_unresolvable_uri_and_fabricated_fragment_rejected(self) -> None:
        """Blocker 1(a): Missing / unresolvable artifact URI -> explicitly unverified / rejected (no #tab_52)."""
        feats = _make_synthetic_feats()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Fabricated #tab_52 fragment rejected immediately during manifest build
            with self.assertRaises(ValueError):
                build_r28_factor_lineage_manifest(
                    study_id="bad-fragment",
                    dataset_snapshot_digest=DS_SHA,
                    materialized_matrices={
                        "tab_52": {
                            "uri": "gs://monday-oi-research-2026/rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz#tab_52",
                            "sha256": "a" * 64,
                            "byteSize": 1024,
                            "verified": True,
                        }
                    },
                )

            # Unresolvable remote URI or missing local artifact file -> marked unverified & fails verifier
            mats = materialize_r28_feature_matrices(root / "matrices", feats)
            missing_file = root / "does_not_exist_seed0.npz"
            missing_desc = build_artifact_descriptor(missing_file, role="model_weights")
            self.assertFalse(missing_desc["verified"])
            self.assertIsNone(missing_desc["sha256"])

            m_missing = build_r28_factor_lineage_manifest(
                study_id="missing-uri-test",
                dataset_snapshot_digest=DS_SHA,
                materialized_matrices=mats,
                executed_arm_artifacts={"arm1_lgbm_xs_3seed": [missing_desc]},
                code_commit_sha="a" * 40,
            )
            self.assertEqual(m_missing["executionEvidence"]["verificationStatus"], "unverified")
            self.assertTrue(any("missing" in x or "artifact" in x for x in m_missing["executionEvidence"]["missingArtifacts"]))
            verdict_missing = verify_r28_execution_manifest(m_missing)
            self.assertFalse(verdict_missing["ok"])
            self.assertTrue(any("artifact_uri_unresolvable" in e for e in verdict_missing["errors"]))

            # Remote unresolvable URI (even with fake sha256) fails closed in verify_r28_execution_manifest
            m_remote = build_r28_factor_lineage_manifest(
                study_id="remote-unresolvable-test",
                dataset_snapshot_digest=DS_SHA,
                materialized_matrices=mats,
                executed_arm_artifacts={
                    "arm1_lgbm_xs_3seed": [
                        {
                            "uri": "foundry://artifacts/r28/nonexistent/lgbm.json",
                            "filename": "lgbm.json",
                            "role": "model_weights",
                            "sha256": "b" * 64,
                            "byteSize": 123,
                            "verified": True,
                        }
                    ]
                },
                code_commit_sha="a" * 40,
            )
            verdict_remote = verify_r28_execution_manifest(m_remote)
            self.assertFalse(verdict_remote["ok"])
            self.assertTrue(any("artifact_uri_unresolvable" in e for e in verdict_remote["errors"]))
            with self.assertRaises(ValueError):
                assert_verified_r28_execution_manifest(m_remote)

    def test_case_b_content_digest_mismatch_rejected(self) -> None:
        """Blocker 1(b): Tampered matrix or artifact bytes vs recorded SHA-256 -> rejected."""
        feats = _make_synthetic_feats()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            model_file = root / "arm0_ridge_weights.npz"
            model_file.write_bytes(b"original-ridge-weights-bytes-v1")
            out_path, manifest = emit_r28_factor_lineage_manifest_from_materialized(
                root / "out",
                study_id="tamper-test",
                dataset_snapshot_digest=DS_SHA,
                feats=feats,
                executed_arm_files={"arm0_zerofit_xs_ridge": [(model_file, "model_weights")]},
                code_commit_sha="a" * 40,
            )
            self.assertTrue(out_path.is_file())
            self.assertTrue(verify_r28_execution_manifest(manifest)["ok"])

            # Tamper model artifact bytes (same byte length to prove SHA-256 check, not just size!)
            model_file.write_bytes(b"TAMPERED-ridge-weights-bytes-v1")
            verdict_art = verify_r28_execution_manifest(manifest)
            self.assertFalse(verdict_art["ok"])
            self.assertTrue(any("artifact_digest_mismatch" in e for e in verdict_art["errors"]))

            # Restore model file, then tamper materialized tab_52 matrix bytes
            model_file.write_bytes(b"original-ridge-weights-bytes-v1")
            tab_path = Path(manifest["executionEvidence"]["materializedMatrices"]["tab_52"]["path"])
            orig_bytes = tab_path.read_bytes()
            tampered_bytes = bytearray(orig_bytes)
            tampered_bytes[-1] ^= 0xFF
            tab_path.write_bytes(bytes(tampered_bytes))
            verdict_mat = verify_r28_execution_manifest(manifest)
            self.assertFalse(verdict_mat["ok"])
            self.assertTrue(any("matrix_digest_mismatch:tab_52" in e for e in verdict_mat["errors"]))

    def test_case_c_multi_file_arm_all_4_files_captured_and_3rd_file_tamper_fails(self) -> None:
        """Blocker 1(c): 3-seed model writing 3 checkpoints + 1 predictions file -> ALL 4 captured, verified, hashed."""
        feats = _make_synthetic_feats()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            f_s42 = root / "lgbm_seed42.json"
            f_s137 = root / "lgbm_seed137.json"
            f_s2026 = root / "lgbm_seed2026.json"
            f_preds = root / "lgbm_inner_dev_predictions.npz"
            f_s42.write_text('{"seed":42,"trees":12}\n', encoding="utf-8")
            f_s137.write_text('{"seed":137,"trees":12}\n', encoding="utf-8")
            f_s2026.write_text('{"seed":2026,"trees":12}\n', encoding="utf-8")
            np.savez_compressed(f_preds, preds=np.zeros((4, 8, 3), dtype=np.float32))

            _, manifest = emit_r28_factor_lineage_manifest_from_materialized(
                root / "bundle",
                study_id="multi-file-3seed-test",
                dataset_snapshot_digest=DS_SHA,
                feats=feats,
                executed_arm_files={
                    "arm1_lgbm_xs_3seed": [
                        (f_s42, "model_weights"),
                        (f_s137, "model_weights"),
                        (f_s2026, "model_weights"),
                        (f_preds, "predictions"),
                    ]
                },
                code_commit_sha="b" * 40,
            )
            exec_arms = manifest["executionEvidence"]["executedArms"]
            self.assertEqual(len(exec_arms), 1)
            arm1 = exec_arms[0]
            self.assertEqual(arm1["artifactCount"], 4)
            self.assertEqual(len(arm1["artifacts"]), 4)
            self.assertEqual(
                {a["filename"] for a in arm1["artifacts"]},
                {"lgbm_seed42.json", "lgbm_seed137.json", "lgbm_seed2026.json", "lgbm_inner_dev_predictions.npz"},
            )
            self.assertEqual(
                arm1["artifactBundleDigest"],
                compute_artifact_bundle_digest(arm1["artifacts"]),
            )
            self.assertTrue(verify_r28_execution_manifest(manifest)["ok"])

            # Mutating the 3rd file (`lgbm_seed2026.json`) MUST fail verification!
            f_s2026.write_text('{"seed":2026,"trees":99}\n', encoding="utf-8")
            verdict = verify_r28_execution_manifest(manifest)
            self.assertFalse(verdict["ok"])
            self.assertTrue(
                any("artifact_digest_mismatch:arm1_lgbm_xs_3seed:lgbm_seed2026.json" in e for e in verdict["errors"]),
                f"Expected 3rd-file tamper error, got: {verdict['errors']}",
            )

    def test_case_d_and_e_unexecuted_arms_excluded_and_tcn_binds_cs_z_26_only(self) -> None:
        """Blocker 1(d)+(e): 2 of 6 arms executed -> 4 marked executed=False & excluded; arm2 TCN binds cs_z_26 ONLY."""
        feats = _make_synthetic_feats()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ridge_w = root / "r28_arm0_ridge.npz"
            ridge_p = root / "r28_arm0_preds.npz"
            tcn_s42 = root / "r28_arm2_tcn_s42.npz"
            tcn_s137 = root / "r28_arm2_tcn_s137.npz"
            tcn_s2026 = root / "r28_arm2_tcn_s2026.npz"
            tcn_preds = root / "r28_arm2_tcn_preds.npz"
            for fp, payload in [
                (ridge_w, b"ridge-w"),
                (ridge_p, b"ridge-p"),
                (tcn_s42, b"tcn-42"),
                (tcn_s137, b"tcn-137"),
                (tcn_s2026, b"tcn-2026"),
                (tcn_preds, b"tcn-preds"),
            ]:
                fp.write_bytes(payload)

            _, manifest = emit_r28_factor_lineage_manifest_from_materialized(
                root / "bundle",
                study_id="partial-2-of-6-arms-test",
                dataset_snapshot_digest=DS_SHA,
                feats=feats,
                executed_arm_files={
                    "arm0_zerofit_xs_ridge": [(ridge_w, "model_weights"), (ridge_p, "predictions")],
                    "arm2_temporal_tcn_3seed": [
                        (tcn_s42, "model_weights"),
                        (tcn_s137, "model_weights"),
                        (tcn_s2026, "model_weights"),
                        (tcn_preds, "predictions"),
                    ],
                },
                code_commit_sha="c" * 40,
            )

            # Declared spec still lists all 6 R28 arms cleanly, separated from executionEvidence
            self.assertEqual(manifest["declaredSpec"]["counts"]["declaredArmCount"], 6)
            self.assertEqual(manifest["executionEvidence"]["executedArmCount"], 2)
            self.assertEqual(
                {a["armName"] for a in manifest["executionEvidence"]["executedArms"]},
                {"arm0_zerofit_xs_ridge", "arm2_temporal_tcn_3seed"},
            )
            # 4 unexecuted arms marked executed=False with empty artifacts and NOT in executedArms
            unexec = [a for a in manifest["executionEvidence"]["arms"] if not a["executed"]]
            self.assertEqual(len(unexec), 4)
            for u in unexec:
                self.assertFalse(u["executed"])
                self.assertEqual(u["artifacts"], [])
                self.assertIsNone(u["artifactBundleDigest"])
                self.assertEqual(u["consumedMatrixRefs"], [])

            # arm2_temporal_tcn_3seed binds ONLY materialized cs_z_26 URI/SHA-256 + 26 cs_* features, NEVER tab_52!
            tcn = next(a for a in manifest["executionEvidence"]["executedArms"] if a["armName"] == "arm2_temporal_tcn_3seed")
            self.assertEqual(tcn["consumedMatrixKeys"], ["cs_z_26"])
            self.assertEqual([r["matrixKey"] for r in tcn["consumedMatrixRefs"]], ["cs_z_26"])
            self.assertEqual(tcn["consumedMatrixRefs"][0]["uri"], manifest["executionEvidence"]["materializedMatrices"]["cs_z_26"]["uri"])
            self.assertEqual(tcn["consumedMatrixRefs"][0]["sha256"], manifest["executionEvidence"]["materializedMatrices"]["cs_z_26"]["sha256"])
            self.assertEqual(tcn["consumedFeatureCount"], 26)
            self.assertTrue(all(f.startswith("cs_") for f in tcn["consumedFeatureNames"]))
            self.assertFalse(any(r["matrixKey"] == "tab_52" for r in tcn["consumedMatrixRefs"]))

            # arm0_zerofit_xs_ridge binds ONLY materialized tab_52 URI/SHA-256 + 52 features
            ridge = next(a for a in manifest["executionEvidence"]["executedArms"] if a["armName"] == "arm0_zerofit_xs_ridge")
            self.assertEqual(ridge["consumedMatrixKeys"], ["tab_52"])
            self.assertEqual([r["matrixKey"] for r in ridge["consumedMatrixRefs"]], ["tab_52"])
            self.assertEqual(ridge["consumedFeatureCount"], 52)

            # Both Python and JS verifiers pass on this valid materialized manifest!
            py_verdict = verify_r28_execution_manifest(manifest, require_verified_code_commit=True)
            self.assertTrue(py_verdict["ok"], py_verdict["errors"])

            # Cross-check JS mirror verifier (`verifyR28ExecutionManifest`) on exact same manifest!
            js_code = (
                "import { verifyR28ExecutionManifest } from './research-pipeline/v3-rsi/r28-factor-adapter.mjs';"
                "const m = JSON.parse(process.argv[1]);"
                "console.log(JSON.stringify(verifyR28ExecutionManifest(m, { requireVerifiedCodeCommit: true })));"
            )
            proc = subprocess.run(
                ["node", "--input-type=module", "-e", js_code, json.dumps(manifest)],
                cwd=str(REPO_ROOT),
                check=True,
                capture_output=True,
                text=True,
            )
            js_verdict = json.loads(proc.stdout)
            self.assertTrue(js_verdict["ok"], js_verdict["errors"])
            self.assertEqual(js_verdict["checkedArms"], ["arm0_zerofit_xs_ridge", "arm2_temporal_tcn_3seed"])

            # Negative check: forging tab_52 into arm2_temporal_tcn_3seed fails BOTH Python and JS verifiers!
            bad_tcn = copy.deepcopy(manifest)
            bad_tcn_arm = next(a for a in bad_tcn["executionEvidence"]["executedArms"] if a["armName"] == "arm2_temporal_tcn_3seed")
            bad_tcn_arm["consumedMatrixKeys"] = ["tab_52"]
            self.assertFalse(verify_r28_execution_manifest(bad_tcn)["ok"])

    def test_reference_digest_only_rejects_raw_matrices_and_weights(self) -> None:
        with self.assertRaises(ValueError):
            assert_reference_digest_only({"weights": [0.1, 0.2]})
        with self.assertRaises(ValueError):
            assert_reference_digest_only({"data": [[1.0, 2.0], [3.0, 4.0]]})
        with self.assertRaises(ValueError):
            assert_reference_digest_only({"data": [[1.0, 2.0], [3.0, 4.0, None]]})
        with self.assertRaises(ValueError):
            assert_reference_digest_only({"vec": [float(i) for i in range(40)] + [None]})
        with self.assertRaises(ValueError):
            build_r28_factor_lineage_manifest(
                study_id="bad-digest",
                dataset_snapshot_digest="not-a-sha",
            )

    def test_cross_language_python_js_digest_parity(self) -> None:
        """P2-1: Python canonical_json integral-float normalization matches JS sha256HexBoundary bit-for-bit."""
        py_manifest = build_r28_factor_lineage_manifest(
            study_id="parity-check",
            dataset_snapshot_digest=DS_SHA,
            code_commit_sha="d" * 40,
        )
        js_code = (
            "import { canonicalJsonBoundary, sha256HexBoundary } from './solution-v3/handlers/protected-window-boundary.mjs';"
            "import { computeCanonicalFactorDefinitionDigest } from './solution-v3/handlers/factor-assets-validator.mjs';"
            "const m = JSON.parse(process.argv[1]);"
            "const paramsDigest = sha256HexBoundary(canonicalJsonBoundary({ transformConfig: m.declaredSpec.transformConfig, horizonMapping: m.declaredSpec.horizonMapping }));"
            "const defDigests = m.declaredSpec.factors.map(f => computeCanonicalFactorDefinitionDigest({ family: f.family, factorCategory: f.factorCategory, definitionSpec: f.definitionSpec }));"
            "console.log(JSON.stringify({ paramsDigest, defDigests }));"
        )
        proc = subprocess.run(
            ["node", "--input-type=module", "-e", js_code, json.dumps(py_manifest)],
            cwd=str(REPO_ROOT),
            check=True,
            capture_output=True,
            text=True,
        )
        js_out = json.loads(proc.stdout)
        self.assertEqual(py_manifest["paramsDigest"], js_out["paramsDigest"])
        self.assertEqual(
            [f["canonicalDefinitionDigest"] for f in py_manifest["declaredSpec"]["factors"]],
            js_out["defDigests"],
        )

    def test_round3_bidirectional_parity_mixed_case_arms_smuggle_dir_uri_and_unverified_commit(self) -> None:
        """Round-3 P1-R3-1 + P2-R3-1 + P2-R3-2: Python<->JS verifier parity across all 5 adversarial cases."""
        feats = _make_synthetic_feats(seed=99)
        js_verify_script = (
            "import { verifyR28ExecutionManifest } from './research-pipeline/v3-rsi/r28-factor-adapter.mjs';"
            "const m = JSON.parse(process.argv[1]);"
            "const reqCommit = process.argv[2] === 'true';"
            "console.log(JSON.stringify(verifyR28ExecutionManifest(m, { requireVerifiedCodeCommit: reqCommit })));"
        )

        def run_js_verify(manifest_obj: dict, req_commit: bool = False) -> dict:
            proc = subprocess.run(
                ["node", "--input-type=module", "-e", js_verify_script, json.dumps(manifest_obj), "true" if req_commit else "false"],
                cwd=str(REPO_ROOT),
                check=True,
                capture_output=True,
                text=True,
            )
            return json.loads(proc.stdout)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 1. Mixed-case filenames (`Model_LGBM.json` < `eval_metrics.json` in ASCII codepoint order, opposite of localeCompare!)
            f_upper = root / "Model_LGBM.json"
            f_lower = root / "eval_metrics.json"
            f_upper.write_text('{"model":"lgbm"}\n', encoding="utf-8")
            f_lower.write_text('{"ic":0.04}\n', encoding="utf-8")

            _, manifest = emit_r28_factor_lineage_manifest_from_materialized(
                root / "bundle",
                study_id="r3-mixed-case-parity",
                dataset_snapshot_digest=DS_SHA,
                feats=feats,
                executed_arm_files={
                    "arm1_lgbm_xs_3seed": [
                        (f_upper, "model_weights"),
                        (f_lower, "metadata"),
                    ]
                },
                code_commit_sha="e" * 40,
            )
            py_v = verify_r28_execution_manifest(manifest, require_verified_code_commit=True)
            js_v = run_js_verify(manifest, req_commit=True)
            self.assertTrue(py_v["ok"], py_v["errors"])
            self.assertTrue(js_v["ok"], js_v["errors"])
            self.assertEqual(py_v["verificationStatus"], "verified")
            self.assertEqual(js_v["verificationStatus"], "verified")

            # 2. Smuggled `executed: False` arm carrying `artifacts` / `artifactBundleDigest` -> rejected by BOTH Python & JS!
            smuggled = copy.deepcopy(manifest)
            for arm in smuggled["executionEvidence"]["arms"]:
                if arm["armName"] == "arm0_zerofit_xs_ridge":
                    arm["artifacts"] = [{"uri": f_upper.as_uri(), "filename": f_upper.name, "role": "model_weights", "sha256": sha256_file_hex(f_upper), "byteSize": f_upper.stat().st_size, "verified": True}]
                    arm["artifactBundleDigest"] = "f" * 64
            py_smug = verify_r28_execution_manifest(smuggled)
            js_smug = run_js_verify(smuggled)
            self.assertFalse(py_smug["ok"])
            self.assertFalse(js_smug["ok"])
            self.assertTrue(any("unexecuted_arm_has_artifacts:arm0_zerofit_xs_ridge" in e for e in py_smug["errors"]))
            self.assertTrue(any("unexecuted_arm_has_artifacts:arm0_zerofit_xs_ridge" in e for e in js_smug["errors"]))

            # 3. Inconsistent `executed: True` arm in `arms` missing from `executedArms` -> rejected by BOTH Python & JS!
            inconsistent = copy.deepcopy(manifest)
            for arm in inconsistent["executionEvidence"]["arms"]:
                if arm["armName"] == "arm0_zerofit_xs_ridge":
                    arm["executed"] = True
            py_inc = verify_r28_execution_manifest(inconsistent)
            js_inc = run_js_verify(inconsistent)
            self.assertFalse(py_inc["ok"])
            self.assertFalse(js_inc["ok"])
            self.assertTrue(any("inconsistent_executed_arm_missing_from_executedArms:arm0_zerofit_xs_ridge" in e for e in py_inc["errors"]))
            self.assertTrue(any("inconsistent_executed_arm_missing_from_executedArms:arm0_zerofit_xs_ridge" in e for e in js_inc["errors"]))

            # 4. Directory `file://` URI -> rejected cleanly as unresolvable in BOTH Python & JS (ZERO EISDIR throws!)
            dir_uri = root.resolve().as_uri()
            dir_manifest = copy.deepcopy(manifest)
            dir_manifest["codeProvenance"]["resolvedCodePath"] = dir_uri
            dir_manifest["codeProvenance"]["codePath"] = dir_uri
            dir_manifest["executionEvidence"]["materializedMatrices"]["tab_52"]["uri"] = dir_uri
            dir_manifest["executionEvidence"]["executedArms"][0]["artifacts"][0]["uri"] = dir_uri
            py_dir = verify_r28_execution_manifest(dir_manifest)
            js_dir = run_js_verify(dir_manifest)
            self.assertFalse(py_dir["ok"])
            self.assertFalse(js_dir["ok"])
            self.assertTrue(any("matrix_uri_unresolvable:tab_52" in e for e in js_dir["errors"]))
            self.assertTrue(any("artifact_uri_unresolvable:arm1_lgbm_xs_3seed" in e for e in js_dir["errors"]))
            self.assertTrue(any("code_path_unresolvable" in e for e in js_dir["errors"]))

            # 5. Unverified commit (`repo_root` outside git repo, no pinned commit) -> `verified_files_unverified_commit` when require=False, `failed` when require=True!
            tmp_worker = root / "isolated_worker.py"
            tmp_worker.write_text("# isolated worker outside git\n", encoding="utf-8")
            _, unv_manifest = emit_r28_factor_lineage_manifest_from_materialized(
                root / "bundle_unv",
                study_id="r3-unverified-commit",
                dataset_snapshot_digest=DS_SHA,
                feats=feats,
                executed_arm_files={"arm1_lgbm_xs_3seed": [(f_upper, "model_weights"), (f_lower, "metadata")]},
                worker_path=tmp_worker,
                repo_root=root,
            )
            self.assertIsNone(unv_manifest["codeProvenance"]["codeCommitSha"])
            py_unv_opt = verify_r28_execution_manifest(unv_manifest, require_verified_code_commit=False)
            js_unv_opt = run_js_verify(unv_manifest, req_commit=False)
            self.assertTrue(py_unv_opt["ok"], py_unv_opt["errors"])
            self.assertTrue(js_unv_opt["ok"], js_unv_opt["errors"])
            self.assertEqual(py_unv_opt["verificationStatus"], "verified_files_unverified_commit")
            self.assertEqual(js_unv_opt["verificationStatus"], "verified_files_unverified_commit")

            py_unv_req = verify_r28_execution_manifest(unv_manifest, require_verified_code_commit=True)
            js_unv_req = run_js_verify(unv_manifest, req_commit=True)
            self.assertFalse(py_unv_req["ok"])
            self.assertFalse(js_unv_req["ok"])
            self.assertEqual(py_unv_req["verificationStatus"], "failed")
            self.assertEqual(js_unv_req["verificationStatus"], "failed")


if __name__ == "__main__":
    unittest.main()
