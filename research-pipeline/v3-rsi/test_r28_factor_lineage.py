"""Unit tests for R28 Factor Assets Inventory, Cryptographic Code Provenance, and Executed-vs-Exported Arm Verification."""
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
    sha256_hex_json,
    verify_r28_execution_manifest,
)

DS_SHA = "955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03"
STALE_SHA = "848598a996ccd7b863bbca06b51c13620575d12f"

JS_VERIFY_SCRIPT = (
    "import { verifyR28ExecutionManifest } from './research-pipeline/v3-rsi/r28-factor-adapter.mjs';"
    "const m = JSON.parse(process.argv[1]);"
    "const reqCommit = process.argv[2] === 'true';"
    "console.log(JSON.stringify(verifyR28ExecutionManifest(m, { requireVerifiedCodeCommit: reqCommit })));"
)


def _run_js_verify(manifest_obj: dict, req_commit: bool = False) -> dict:
    proc = subprocess.run(
        [
            "node",
            "--input-type=module",
            "-e",
            JS_VERIFY_SCRIPT,
            json.dumps(manifest_obj),
            "true" if req_commit else "false",
        ],
        cwd=str(REPO_ROOT),
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(proc.stdout)


def _resign_manifest(manifest_obj: dict) -> dict:
    m = copy.deepcopy(manifest_obj)
    m.pop("manifestDigest", None)
    m["manifestDigest"] = sha256_hex_json(m)
    return m


def _make_synthetic_feats(seed: int = 7) -> dict[str, np.ndarray]:
    rng = np.random.default_rng(seed)
    cs_z_26 = rng.standard_normal((4, 32, 26)).astype(np.float32)
    ts_z_26 = rng.standard_normal((4, 32, 26)).astype(np.float32)
    tab_52 = np.concatenate([cs_z_26, ts_z_26], axis=-1)
    return {"cs_z_26": cs_z_26, "ts_z_26": ts_z_26, "tab_52": tab_52}


def _init_temp_git_repo(repo_dir: Path, rel_worker: str = "research-pipeline/pipeline_worker_r28_xs_dl_foundry.py") -> Tuple[Path, str, str]:
    """Create an isolated temp git repo with 2 clean commits (v1 and v2) on `rel_worker`.

    Returns `(worker_file_path, v1_commit_sha, v2_head_sha)`.
    """
    repo_dir.mkdir(parents=True, exist_ok=True)

    def git(*args: str) -> str:
        proc = subprocess.run(
            ["git", *args],
            cwd=str(repo_dir),
            check=True,
            capture_output=True,
            text=True,
        )
        return proc.stdout.strip()

    git("init", "-q")
    git("config", "user.email", "test@monday.local")
    git("config", "user.name", "Monday Test")
    worker = repo_dir / rel_worker
    worker.parent.mkdir(parents=True, exist_ok=True)
    worker.write_text("# r28 worker v1\nVERSION = 1\n", encoding="utf-8")
    git("add", rel_worker)
    git("commit", "-q", "-m", "v1")
    v1_sha = git("rev-parse", "HEAD")

    worker.write_text("# r28 worker v2\nVERSION = 2\n", encoding="utf-8")
    git("add", rel_worker)
    git("commit", "-q", "-m", "v2")
    v2_sha = git("rev-parse", "HEAD")
    return worker, v1_sha, v2_sha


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

    def test_workstream_a1_cryptographic_code_provenance_all_5_cases_python_and_js_parity(self) -> None:
        """Workstream A1 + A3 (cases 1..5): wrong SHA, dirty file, no git, path mismatch, and genuine clean repo positive."""
        feats = _make_synthetic_feats(seed=101)
        rel_worker = "research-pipeline/pipeline_worker_r28_xs_dl_foundry.py"

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo_dir = root / "clean_repo"
            worker_path, v1_sha, v2_head_sha = _init_temp_git_repo(repo_dir, rel_worker)

            # Put outputs OUTSIDE repo_dir so repo_dir stays 100% git-clean!
            out_base = root / "outputs"
            out_base.mkdir()
            art_f = out_base / "arm1_model.json"
            art_f.write_text('{"seed":42}\n', encoding="utf-8")

            # --- Case 5 (Genuine Positive `真实正例`): Clean committed tracked file at HEAD ---
            _, pos_manifest = emit_r28_factor_lineage_manifest_from_materialized(
                out_base / "pos_bundle",
                study_id="a1-genuine-positive",
                dataset_snapshot_digest=DS_SHA,
                feats=feats,
                executed_arm_files={"arm1_lgbm_xs_3seed": [(art_f, "model_weights")]},
                declared_code_commit_sha=v2_head_sha,
                expected_tracked_rel_path=rel_worker,
                worker_path=worker_path,
                repo_root=repo_dir,
            )
            cp = pos_manifest["codeProvenance"]
            self.assertEqual(cp["codeProvenanceStatus"], "verified")
            self.assertEqual(cp["codeCommitSha"], v2_head_sha)
            self.assertEqual(cp["verifiedCommitBlobSha256"], cp["codeDigest"])
            self.assertEqual(cp["trackedRepoRelativePath"], rel_worker)
            self.assertEqual(cp["unverifiedReasons"], [])

            py_pos = verify_r28_execution_manifest(pos_manifest, require_verified_code_commit=True)
            js_pos = _run_js_verify(pos_manifest, req_commit=True)
            self.assertTrue(py_pos["ok"], py_pos["errors"])
            self.assertTrue(js_pos["ok"], js_pos["errors"])
            self.assertEqual(py_pos["verificationStatus"], "verified")
            self.assertEqual(js_pos["verificationStatus"], "verified")

            # --- Case 1a: Valid-format 40-hex NONEXISTENT commit SHA cannot self-attest ---
            fake_sha = "a" * 40
            _, m_fake = emit_r28_factor_lineage_manifest_from_materialized(
                out_base / "fake_sha_bundle",
                study_id="a1-fake-sha",
                dataset_snapshot_digest=DS_SHA,
                feats=feats,
                executed_arm_files={"arm1_lgbm_xs_3seed": [(art_f, "model_weights")]},
                declared_code_commit_sha=fake_sha,
                expected_tracked_rel_path=rel_worker,
                worker_path=worker_path,
                repo_root=repo_dir,
            )
            self.assertEqual(m_fake["codeProvenance"]["codeProvenanceStatus"], "unverified")
            self.assertIsNone(m_fake["codeProvenance"]["codeCommitSha"])
            self.assertEqual(m_fake["codeProvenance"]["declaredCodeCommitSha"], fake_sha)
            self.assertIn("declared_commit_not_found", m_fake["codeProvenance"]["unverifiedReasons"])
            # Forging `verified` with fake_sha MUST be rejected by BOTH Python & JS!
            forged_fake = copy.deepcopy(m_fake)
            forged_fake["codeProvenance"]["codeProvenanceStatus"] = "verified"
            forged_fake["codeProvenance"]["codeCommitSha"] = fake_sha
            forged_fake = _resign_manifest(forged_fake)
            self.assertFalse(verify_r28_execution_manifest(forged_fake)["ok"])
            self.assertFalse(_run_js_verify(forged_fake)["ok"])

            # --- Case 1b: Valid-format real EARLIER commit (v1_sha) whose blob differs from disk ---
            _, m_old = emit_r28_factor_lineage_manifest_from_materialized(
                out_base / "old_sha_bundle",
                study_id="a1-old-sha",
                dataset_snapshot_digest=DS_SHA,
                feats=feats,
                executed_arm_files={"arm1_lgbm_xs_3seed": [(art_f, "model_weights")]},
                declared_code_commit_sha=v1_sha,
                expected_tracked_rel_path=rel_worker,
                worker_path=worker_path,
                repo_root=repo_dir,
            )
            self.assertEqual(m_old["codeProvenance"]["codeProvenanceStatus"], "unverified")
            self.assertIsNone(m_old["codeProvenance"]["codeCommitSha"])
            self.assertIn("declared_commit_mismatch_head", m_old["codeProvenance"]["unverifiedReasons"])
            forged_old = copy.deepcopy(m_old)
            forged_old["codeProvenance"]["codeProvenanceStatus"] = "verified"
            forged_old["codeProvenance"]["codeCommitSha"] = v1_sha
            forged_old = _resign_manifest(forged_old)
            py_fold = verify_r28_execution_manifest(forged_old)
            js_fold = _run_js_verify(forged_old)
            self.assertFalse(py_fold["ok"])
            self.assertFalse(js_fold["ok"])
            self.assertTrue(any("commit_blob_digest_mismatch" in e for e in py_fold["errors"]))
            self.assertTrue(any("commit_blob_digest_mismatch" in e for e in js_fold["errors"]))

            # --- Case 4: Path mismatch (wrong expectedTrackedRelPath AND untracked copied file) ---
            _, m_path_bad = emit_r28_factor_lineage_manifest_from_materialized(
                out_base / "path_mismatch_bundle",
                study_id="a1-path-mismatch",
                dataset_snapshot_digest=DS_SHA,
                feats=feats,
                executed_arm_files={"arm1_lgbm_xs_3seed": [(art_f, "model_weights")]},
                expected_tracked_rel_path="research-pipeline/WRONG_WORKER_PATH.py",
                worker_path=worker_path,
                repo_root=repo_dir,
            )
            self.assertEqual(m_path_bad["codeProvenance"]["codeProvenanceStatus"], "unverified")
            self.assertIsNone(m_path_bad["codeProvenance"]["codeCommitSha"])
            self.assertTrue(any("tracked_path_mismatch" in r for r in m_path_bad["codeProvenance"]["unverifiedReasons"]))
            forged_path = copy.deepcopy(pos_manifest)
            forged_path["codeProvenance"]["trackedRepoRelativePath"] = "research-pipeline/WRONG_WORKER_PATH.py"
            forged_path = _resign_manifest(forged_path)
            self.assertFalse(verify_r28_execution_manifest(forged_path)["ok"])
            self.assertFalse(_run_js_verify(forged_path)["ok"])

            # --- Case 2: Dirty source file (modified on disk, even with explicit HEAD SHA!) ---
            worker_path.write_text("# r28 worker v2 DIRTY MOD\nVERSION = 999\n", encoding="utf-8")
            _, m_dirty = emit_r28_factor_lineage_manifest_from_materialized(
                out_base / "dirty_bundle",
                study_id="a1-dirty-source",
                dataset_snapshot_digest=DS_SHA,
                feats=feats,
                executed_arm_files={"arm1_lgbm_xs_3seed": [(art_f, "model_weights")]},
                declared_code_commit_sha=v2_head_sha,
                expected_tracked_rel_path=rel_worker,
                worker_path=worker_path,
                repo_root=repo_dir,
            )
            self.assertEqual(m_dirty["codeProvenance"]["codeProvenanceStatus"], "unverified")
            self.assertIsNone(m_dirty["codeProvenance"]["codeCommitSha"])
            self.assertIn("dirty_source_file", m_dirty["codeProvenance"]["unverifiedReasons"])
            self.assertIn("commit_blob_digest_mismatch", m_dirty["codeProvenance"]["unverifiedReasons"])
            # Forging `verified` on dirty source file MUST fail in BOTH Python & JS!
            forged_dirty = copy.deepcopy(m_dirty)
            forged_dirty["codeProvenance"]["codeProvenanceStatus"] = "verified"
            forged_dirty["codeProvenance"]["codeCommitSha"] = v2_head_sha
            forged_dirty = _resign_manifest(forged_dirty)
            py_fdirty = verify_r28_execution_manifest(forged_dirty)
            js_fdirty = _run_js_verify(forged_dirty)
            self.assertFalse(py_fdirty["ok"])
            self.assertFalse(js_fdirty["ok"])
            self.assertTrue(any("dirty_source_file" in e for e in py_fdirty["errors"]))
            self.assertTrue(any("dirty_source_file" in e for e in js_fdirty["errors"]))

            # --- Case 3: No git repo (outside git, even with explicit 40-hex commit SHA!) ---
            nogit_dir = root / "no_git_dir"
            nogit_dir.mkdir()
            nogit_worker = nogit_dir / "worker_nogit.py"
            nogit_worker.write_text("# no git repo\n", encoding="utf-8")
            _, m_nogit = emit_r28_factor_lineage_manifest_from_materialized(
                out_base / "nogit_bundle",
                study_id="a1-no-git",
                dataset_snapshot_digest=DS_SHA,
                feats=feats,
                executed_arm_files={"arm1_lgbm_xs_3seed": [(art_f, "model_weights")]},
                declared_code_commit_sha=v2_head_sha,
                worker_path=nogit_worker,
                repo_root=nogit_dir,
            )
            self.assertEqual(m_nogit["codeProvenance"]["codeProvenanceStatus"], "unverified")
            self.assertIsNone(m_nogit["codeProvenance"]["codeCommitSha"])
            self.assertIn("git_unavailable_or_not_a_repo", m_nogit["codeProvenance"]["unverifiedReasons"])
            # Honestly unverified -> verified_files_unverified_commit when require=False, failed when require=True
            py_ng_opt = verify_r28_execution_manifest(m_nogit, require_verified_code_commit=False)
            js_ng_opt = _run_js_verify(m_nogit, req_commit=False)
            self.assertTrue(py_ng_opt["ok"], py_ng_opt["errors"])
            self.assertTrue(js_ng_opt["ok"], js_ng_opt["errors"])
            self.assertEqual(py_ng_opt["verificationStatus"], "verified_files_unverified_commit")
            self.assertEqual(js_ng_opt["verificationStatus"], "verified_files_unverified_commit")
            self.assertFalse(verify_r28_execution_manifest(m_nogit, require_verified_code_commit=True)["ok"])
            self.assertFalse(_run_js_verify(m_nogit, req_commit=True)["ok"])
            # Forging `verified` outside git MUST be rejected in BOTH Python & JS!
            forged_nogit = copy.deepcopy(m_nogit)
            forged_nogit["codeProvenance"]["codeProvenanceStatus"] = "verified"
            forged_nogit["codeProvenance"]["codeCommitSha"] = v2_head_sha
            forged_nogit = _resign_manifest(forged_nogit)
            self.assertFalse(verify_r28_execution_manifest(forged_nogit)["ok"])
            self.assertFalse(_run_js_verify(forged_nogit)["ok"])

    def test_workstream_a2_executed_in_memory_vs_exported_winner_only_arm_distinction(self) -> None:
        """Workstream A2 + A3 (case 6): 6 arms executed in memory, ONLY 1 winning arm exports 4 verified files."""
        feats = _make_synthetic_feats(seed=202)
        rel_worker = "research-pipeline/pipeline_worker_r28_xs_dl_foundry.py"
        all_6_arms = [
            "arm0_zerofit_xs_ridge",
            "arm0b_purged_cv_xs_ridge",
            "arm1_lgbm_xs_3seed",
            "arm2_temporal_tcn_3seed",
            "arm3_xs_asset_transformer_3seed",
            "arm4_hetero_xs_dl_lgbm_ensemble",
        ]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            worker_path, _, head_sha = _init_temp_git_repo(root / "repo", rel_worker)
            out_base = root / "out"
            out_base.mkdir()
            f_s42 = out_base / "lgbm_seed42.json"
            f_s137 = out_base / "lgbm_seed137.json"
            f_s2026 = out_base / "lgbm_seed2026.json"
            f_pol = out_base / "frozen_xs_allocator_policy_v1.json"
            for fp, txt in [
                (f_s42, '{"seed":42}\n'),
                (f_s137, '{"seed":137}\n'),
                (f_s2026, '{"seed":2026}\n'),
                (f_pol, '{"policy":"v1"}\n'),
            ]:
                fp.write_text(txt, encoding="utf-8")

            _, manifest = emit_r28_factor_lineage_manifest_from_materialized(
                out_base / "bundle",
                study_id="a2-6-exec-1-winner-exported",
                dataset_snapshot_digest=DS_SHA,
                feats=feats,
                executed_arm_names=all_6_arms,
                executed_arm_files={
                    "arm1_lgbm_xs_3seed": [
                        (f_s42, "model_weights"),
                        (f_s137, "model_weights"),
                        (f_s2026, "model_weights"),
                        (f_pol, "policy_artifact"),
                    ]
                },
                winning_arm="arm1_lgbm_xs_3seed",
                winner_only_export=True,
                declared_code_commit_sha=head_sha,
                expected_tracked_rel_path=rel_worker,
                worker_path=worker_path,
                repo_root=root / "repo",
            )
            ev = manifest["executionEvidence"]
            self.assertEqual(ev["executedArmCount"], 6)
            self.assertEqual(ev["exportedArtifactArmCount"], 1)
            self.assertEqual([a["armName"] for a in ev["exportedArtifactArms"]], ["arm1_lgbm_xs_3seed"])
            self.assertEqual(len(ev["inMemoryOnlyArmNames"]), 5)
            winner = ev["exportedArtifactArms"][0]
            self.assertEqual(winner["exportScope"], "exported_winner_only")
            self.assertTrue(winner["artifactsExported"])
            self.assertTrue(winner["eligibleForModelArtifactConsumption"])
            self.assertEqual(winner["artifactCount"], 4)

            for inmem in ev["executedArms"]:
                if inmem["armName"] != "arm1_lgbm_xs_3seed":
                    self.assertTrue(inmem["executed"])
                    self.assertFalse(inmem["artifactsExported"])
                    self.assertEqual(inmem["exportScope"], "executed_in_memory_only")
                    self.assertFalse(inmem["eligibleForModelArtifactConsumption"])
                    self.assertEqual(inmem["artifacts"], [])
                    self.assertIsNone(inmem["artifactBundleDigest"])

            py_v = verify_r28_execution_manifest(manifest, require_verified_code_commit=True)
            js_v = _run_js_verify(manifest, req_commit=True)
            self.assertTrue(py_v["ok"], py_v["errors"])
            self.assertTrue(js_v["ok"], js_v["errors"])
            self.assertEqual(py_v["verificationStatus"], "verified")
            self.assertEqual(js_v["verificationStatus"], "verified")
            self.assertEqual(len(py_v["checkedExecutedArms"]), 6)
            self.assertEqual(len(js_v["checkedExecutedArms"]), 6)
            self.assertEqual(py_v["checkedExportedArtifactArms"], ["arm1_lgbm_xs_3seed"])
            self.assertEqual(js_v["checkedExportedArtifactArms"], ["arm1_lgbm_xs_3seed"])

            # Smuggling `eligibleForModelArtifactConsumption=True` onto an in-memory-only arm fails BOTH verifiers!
            bad_inmem = copy.deepcopy(manifest)
            for a in bad_inmem["executionEvidence"]["executedArms"]:
                if a["armName"] == "arm2_temporal_tcn_3seed":
                    a["eligibleForModelArtifactConsumption"] = True
            bad_inmem = _resign_manifest(bad_inmem)
            self.assertFalse(verify_r28_execution_manifest(bad_inmem)["ok"])
            self.assertFalse(_run_js_verify(bad_inmem)["ok"])

            # Pushing an in-memory-only arm into `exportedArtifactArms` fails BOTH verifiers!
            bad_exp = copy.deepcopy(manifest)
            tcn_rec = next(a for a in bad_exp["executionEvidence"]["executedArms"] if a["armName"] == "arm2_temporal_tcn_3seed")
            bad_exp["executionEvidence"]["exportedArtifactArms"].append(tcn_rec)
            bad_exp = _resign_manifest(bad_exp)
            self.assertFalse(verify_r28_execution_manifest(bad_exp)["ok"])
            self.assertFalse(_run_js_verify(bad_exp)["ok"])

    def test_case_a_missing_or_unresolvable_uri_and_fabricated_fragment_rejected(self) -> None:
        """Blocker 1(a): Missing / unresolvable artifact URI -> explicitly unverified / rejected (no #tab_52)."""
        feats = _make_synthetic_feats()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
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
            )
            self.assertEqual(m_missing["executionEvidence"]["verificationStatus"], "unverified")
            self.assertTrue(any("missing" in x or "artifact" in x for x in m_missing["executionEvidence"]["missingArtifacts"]))
            verdict_missing = verify_r28_execution_manifest(m_missing)
            self.assertFalse(verdict_missing["ok"])
            self.assertTrue(any("artifact_uri_unresolvable" in e for e in verdict_missing["errors"]))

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
            )
            self.assertTrue(out_path.is_file())
            self.assertTrue(verify_r28_execution_manifest(manifest)["ok"])

            model_file.write_bytes(b"TAMPERED-ridge-weights-bytes-v1")
            verdict_art = verify_r28_execution_manifest(manifest)
            self.assertFalse(verdict_art["ok"])
            self.assertTrue(any("artifact_digest_mismatch" in e for e in verdict_art["errors"]))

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
            )
            exec_arms = manifest["executionEvidence"]["exportedArtifactArms"]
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
        rel_worker = "research-pipeline/pipeline_worker_r28_xs_dl_foundry.py"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            worker_path, _, head_sha = _init_temp_git_repo(root / "repo", rel_worker)
            art_dir = root / "arts"
            art_dir.mkdir()
            ridge_w = art_dir / "r28_arm0_ridge.npz"
            ridge_p = art_dir / "r28_arm0_preds.npz"
            tcn_s42 = art_dir / "r28_arm2_tcn_s42.npz"
            tcn_s137 = art_dir / "r28_arm2_tcn_s137.npz"
            tcn_s2026 = art_dir / "r28_arm2_tcn_s2026.npz"
            tcn_preds = art_dir / "r28_arm2_tcn_preds.npz"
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
                declared_code_commit_sha=head_sha,
                expected_tracked_rel_path=rel_worker,
                worker_path=worker_path,
                repo_root=root / "repo",
            )

            self.assertEqual(manifest["declaredSpec"]["counts"]["declaredArmCount"], 6)
            self.assertEqual(manifest["executionEvidence"]["executedArmCount"], 2)
            self.assertEqual(manifest["executionEvidence"]["exportedArtifactArmCount"], 2)
            self.assertEqual(
                {a["armName"] for a in manifest["executionEvidence"]["executedArms"]},
                {"arm0_zerofit_xs_ridge", "arm2_temporal_tcn_3seed"},
            )
            unexec = [a for a in manifest["executionEvidence"]["arms"] if not a["executed"]]
            self.assertEqual(len(unexec), 4)
            for u in unexec:
                self.assertFalse(u["executed"])
                self.assertFalse(u["artifactsExported"])
                self.assertEqual(u["exportScope"], "not_executed")
                self.assertEqual(u["artifacts"], [])
                self.assertIsNone(u["artifactBundleDigest"])
                self.assertEqual(u["consumedMatrixRefs"], [])

            tcn = next(a for a in manifest["executionEvidence"]["executedArms"] if a["armName"] == "arm2_temporal_tcn_3seed")
            self.assertEqual(tcn["consumedMatrixKeys"], ["cs_z_26"])
            self.assertEqual([r["matrixKey"] for r in tcn["consumedMatrixRefs"]], ["cs_z_26"])
            self.assertEqual(tcn["consumedMatrixRefs"][0]["uri"], manifest["executionEvidence"]["materializedMatrices"]["cs_z_26"]["uri"])
            self.assertEqual(tcn["consumedMatrixRefs"][0]["sha256"], manifest["executionEvidence"]["materializedMatrices"]["cs_z_26"]["sha256"])
            self.assertEqual(tcn["consumedFeatureCount"], 26)
            self.assertTrue(all(f.startswith("cs_") for f in tcn["consumedFeatureNames"]))
            self.assertFalse(any(r["matrixKey"] == "tab_52" for r in tcn["consumedMatrixRefs"]))

            ridge = next(a for a in manifest["executionEvidence"]["executedArms"] if a["armName"] == "arm0_zerofit_xs_ridge")
            self.assertEqual(ridge["consumedMatrixKeys"], ["tab_52"])
            self.assertEqual([r["matrixKey"] for r in ridge["consumedMatrixRefs"]], ["tab_52"])
            self.assertEqual(ridge["consumedFeatureCount"], 52)

            py_verdict = verify_r28_execution_manifest(manifest, require_verified_code_commit=True)
            self.assertTrue(py_verdict["ok"], py_verdict["errors"])
            self.assertEqual(py_verdict["verificationStatus"], "verified")

            js_verdict = _run_js_verify(manifest, req_commit=True)
            self.assertTrue(js_verdict["ok"], js_verdict["errors"])
            self.assertEqual(js_verdict["verificationStatus"], "verified")
            self.assertEqual(js_verdict["checkedExportedArtifactArms"], ["arm0_zerofit_xs_ridge", "arm2_temporal_tcn_3seed"])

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
        """Round-3 P1-R3-1 + P2-R3-1 + P2-R3-2: mixed-case filenames, arms smuggling, dir URI, and unverified commit."""
        feats = _make_synthetic_feats(seed=99)
        rel_worker = "research-pipeline/pipeline_worker_r28_xs_dl_foundry.py"

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            worker_path, _, head_sha = _init_temp_git_repo(root / "repo", rel_worker)
            art_dir = root / "arts"
            art_dir.mkdir()
            f_upper = art_dir / "Model_LGBM.json"
            f_lower = art_dir / "eval_metrics.json"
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
                declared_code_commit_sha=head_sha,
                expected_tracked_rel_path=rel_worker,
                worker_path=worker_path,
                repo_root=root / "repo",
            )
            py_v = verify_r28_execution_manifest(manifest, require_verified_code_commit=True)
            js_v = _run_js_verify(manifest, req_commit=True)
            self.assertTrue(py_v["ok"], py_v["errors"])
            self.assertTrue(js_v["ok"], js_v["errors"])
            self.assertEqual(py_v["verificationStatus"], "verified")
            self.assertEqual(js_v["verificationStatus"], "verified")

            smuggled = copy.deepcopy(manifest)
            for arm in smuggled["executionEvidence"]["arms"]:
                if arm["armName"] == "arm0_zerofit_xs_ridge":
                    arm["artifacts"] = [{"uri": f_upper.as_uri(), "filename": f_upper.name, "role": "model_weights", "sha256": sha256_file_hex(f_upper), "byteSize": f_upper.stat().st_size, "verified": True}]
                    arm["artifactBundleDigest"] = "f" * 64
            py_smug = verify_r28_execution_manifest(smuggled)
            js_smug = _run_js_verify(smuggled)
            self.assertFalse(py_smug["ok"])
            self.assertFalse(js_smug["ok"])
            self.assertTrue(any("unexecuted_arm_has_artifacts:arm0_zerofit_xs_ridge" in e for e in py_smug["errors"]))
            self.assertTrue(any("unexecuted_arm_has_artifacts:arm0_zerofit_xs_ridge" in e for e in js_smug["errors"]))

            inconsistent = copy.deepcopy(manifest)
            for arm in inconsistent["executionEvidence"]["arms"]:
                if arm["armName"] == "arm0_zerofit_xs_ridge":
                    arm["executed"] = True
            py_inc = verify_r28_execution_manifest(inconsistent)
            js_inc = _run_js_verify(inconsistent)
            self.assertFalse(py_inc["ok"])
            self.assertFalse(js_inc["ok"])
            self.assertTrue(any("inconsistent_executed_arm_missing_from_executedArms:arm0_zerofit_xs_ridge" in e for e in py_inc["errors"]))
            self.assertTrue(any("inconsistent_executed_arm_missing_from_executedArms:arm0_zerofit_xs_ridge" in e for e in js_inc["errors"]))

            dir_uri = root.resolve().as_uri()
            dir_manifest = copy.deepcopy(manifest)
            dir_manifest["codeProvenance"]["resolvedCodePath"] = dir_uri
            dir_manifest["codeProvenance"]["codePath"] = dir_uri
            dir_manifest["executionEvidence"]["materializedMatrices"]["tab_52"]["uri"] = dir_uri
            dir_manifest["executionEvidence"]["executedArms"][0]["artifacts"][0]["uri"] = dir_uri
            py_dir = verify_r28_execution_manifest(dir_manifest)
            js_dir = _run_js_verify(dir_manifest)
            self.assertFalse(py_dir["ok"])
            self.assertFalse(js_dir["ok"])
            self.assertTrue(any("matrix_uri_unresolvable:tab_52" in e for e in js_dir["errors"]))
            self.assertTrue(any("artifact_uri_unresolvable:arm1_lgbm_xs_3seed" in e for e in js_dir["errors"]))
            self.assertTrue(any("code_path_unresolvable" in e for e in js_dir["errors"]))

    def test_round5_split_brain_null_exported_tcn_eligibility_duplicates_and_bogus_status_parity(self) -> None:
        """Round-5 P1-R5-1 + P1-R5-2 + P2-R5-1: all 6 adversarial verifier regressions in BOTH Python & JS."""
        feats = _make_synthetic_feats(seed=303)
        rel_worker = "research-pipeline/pipeline_worker_r28_xs_dl_foundry.py"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            worker_path, _, head_sha = _init_temp_git_repo(root / "repo", rel_worker)
            art_dir = root / "arts"
            art_dir.mkdir()
            f_lgbm = art_dir / "lgbm.json"
            f_tcn = art_dir / "tcn.npz"
            f_lgbm.write_text('{"seed":42}\n', encoding="utf-8")
            f_tcn.write_bytes(b"tcn-weights-v1")

            _, manifest = emit_r28_factor_lineage_manifest_from_materialized(
                root / "bundle",
                study_id="r5-parity-regressions",
                dataset_snapshot_digest=DS_SHA,
                feats=feats,
                executed_arm_names=["arm1_lgbm_xs_3seed", "arm2_temporal_tcn_3seed"],
                executed_arm_files={
                    "arm1_lgbm_xs_3seed": [(f_lgbm, "model_weights")],
                    "arm2_temporal_tcn_3seed": [(f_tcn, "model_weights")],
                },
                declared_code_commit_sha=head_sha,
                expected_tracked_rel_path=rel_worker,
                worker_path=worker_path,
                repo_root=root / "repo",
            )
            self.assertTrue(verify_r28_execution_manifest(manifest, require_verified_code_commit=True)["ok"])
            self.assertTrue(_run_js_verify(manifest, req_commit=True)["ok"])

            # 1. Explicit `"exportedArtifactArms": null` -> rejected identically (`invalid_exportedArtifactArms_type`)
            m_null = copy.deepcopy(manifest)
            m_null["executionEvidence"]["exportedArtifactArms"] = None
            m_null = _resign_manifest(m_null)
            py1, js1 = verify_r28_execution_manifest(m_null), _run_js_verify(m_null)
            self.assertFalse(py1["ok"])
            self.assertFalse(js1["ok"])
            self.assertIn("invalid_exportedArtifactArms_type", py1["errors"])
            self.assertIn("invalid_exportedArtifactArms_type", js1["errors"])

            # 2. Split-brain `executed_in_memory_only` in executedArms vs `exported_winner_only` in exportedArtifactArms
            m_split = json.loads(json.dumps(manifest))
            for a in m_split["executionEvidence"]["executedArms"]:
                if a["armName"] == "arm1_lgbm_xs_3seed":
                    a["artifactsExported"] = False
                    a["exportScope"] = "executed_in_memory_only"
                    a["eligibleForModelArtifactConsumption"] = False
                    a["artifacts"] = []
                    a["artifactBundleDigest"] = None
            for a in m_split["executionEvidence"]["exportedArtifactArms"]:
                if a["armName"] == "arm1_lgbm_xs_3seed":
                    a["exportScope"] = "exported_winner_only"
            m_split = _resign_manifest(m_split)
            py2, js2 = verify_r28_execution_manifest(m_split), _run_js_verify(m_split)
            self.assertFalse(py2["ok"])
            self.assertFalse(js2["ok"])
            self.assertIn("exported_arm_contradicts_executed_arm:arm1_lgbm_xs_3seed", py2["errors"])
            self.assertIn("exported_arm_contradicts_executed_arm:arm1_lgbm_xs_3seed", js2["errors"])

            # 3. Empty `ev.arms = []` + `exportedArtifactArms = []` while `executedArms` has `artifactsExported: true`
            m_empty_exp = json.loads(json.dumps(manifest))
            m_empty_exp["executionEvidence"]["arms"] = []
            m_empty_exp["executionEvidence"]["exportedArtifactArms"] = []
            m_empty_exp = _resign_manifest(m_empty_exp)
            py3, js3 = verify_r28_execution_manifest(m_empty_exp), _run_js_verify(m_empty_exp)
            self.assertFalse(py3["ok"])
            self.assertFalse(js3["ok"])
            self.assertIn("inconsistent_exported_arm_missing_from_exportedArtifactArms:arm1_lgbm_xs_3seed", py3["errors"])
            self.assertIn("inconsistent_exported_arm_missing_from_exportedArtifactArms:arm1_lgbm_xs_3seed", js3["errors"])

            # 4. `arm2_temporal_tcn_3seed` smuggling forbidden `tab_52` in `exportedArtifactArms`
            m_tcn_smug = json.loads(json.dumps(manifest))
            for a in m_tcn_smug["executionEvidence"]["exportedArtifactArms"]:
                if a["armName"] == "arm2_temporal_tcn_3seed":
                    a["consumedMatrixKeys"] = ["tab_52"]
            m_tcn_smug = _resign_manifest(m_tcn_smug)
            py4, js4 = verify_r28_execution_manifest(m_tcn_smug), _run_js_verify(m_tcn_smug)
            self.assertFalse(py4["ok"])
            self.assertFalse(js4["ok"])
            self.assertTrue(any("tcn_arm_must_bind_cs_z_26_only" in e for e in py4["errors"]))
            self.assertTrue(any("tcn_arm_must_bind_cs_z_26_only" in e for e in js4["errors"]))
            self.assertIn("exported_arm_contradicts_executed_arm:arm2_temporal_tcn_3seed", py4["errors"])
            self.assertIn("exported_arm_contradicts_executed_arm:arm2_temporal_tcn_3seed", js4["errors"])

            # 5. Exported arm with `eligibleForModelArtifactConsumption: False` + duplicate armName check
            m_inelig = json.loads(json.dumps(manifest))
            m_inelig["executionEvidence"]["executedArms"][0]["eligibleForModelArtifactConsumption"] = False
            m_inelig["executionEvidence"]["exportedArtifactArms"][0]["eligibleForModelArtifactConsumption"] = False
            m_inelig["executionEvidence"]["exportedArtifactArms"].append(copy.deepcopy(m_inelig["executionEvidence"]["exportedArtifactArms"][0]))
            m_inelig = _resign_manifest(m_inelig)
            py5, js5 = verify_r28_execution_manifest(m_inelig), _run_js_verify(m_inelig)
            self.assertFalse(py5["ok"])
            self.assertFalse(js5["ok"])
            self.assertIn("exported_arm_marked_ineligible:arm1_lgbm_xs_3seed", py5["errors"])
            self.assertIn("exported_arm_marked_ineligible:arm1_lgbm_xs_3seed", js5["errors"])
            self.assertIn("duplicate_arm_name:exportedArtifactArms:arm1_lgbm_xs_3seed", py5["errors"])
            self.assertIn("duplicate_arm_name:exportedArtifactArms:arm1_lgbm_xs_3seed", js5["errors"])

            # 6. Bogus `codeProvenanceStatus: "bogus_status"` -> rejected identically (`invalid_code_provenance_status`)
            m_bogus = copy.deepcopy(manifest)
            m_bogus["codeProvenance"]["codeProvenanceStatus"] = "bogus_status"
            m_bogus["codeProvenance"]["codeCommitSha"] = None
            m_bogus = _resign_manifest(m_bogus)
            py6, js6 = verify_r28_execution_manifest(m_bogus), _run_js_verify(m_bogus)
            self.assertFalse(py6["ok"])
            self.assertFalse(js6["ok"])
            self.assertIn("invalid_code_provenance_status", py6["errors"])
            self.assertIn("invalid_code_provenance_status", js6["errors"])

    def test_colab_bundle_unpacked_offline_non_repo_e2e(self) -> None:
        """PR #151 Thread 1 (P1): Real colab_gpu_aip_adapter bundle unpacked outside git runs R28 lineage export cleanly."""
        import tarfile

        import colab_gpu_aip_adapter

        with tempfile.TemporaryDirectory(prefix="r28_colab_bundle_pkg_") as pkg_tmp, \
                tempfile.TemporaryDirectory(prefix="r28_colab_unpacked_nonrepo_") as unpack_tmp, \
                tempfile.TemporaryDirectory(prefix="r28_colab_export_out_") as out_tmp:
            bundle_tar = Path(pkg_tmp) / "rsi_pipe_bundle.tar.gz"
            spec = colab_gpu_aip_adapter.build_worker_bundle_tar(
                RESEARCH_PIPELINE_DIR,
                bundle_tar,
                role="train",
                worker_mode="monday_xs_dl_4h_v1",
            )
            self.assertEqual(spec["worker_script"], "pipeline_worker_r28_xs_dl_foundry.py")
            with tarfile.open(bundle_tar, "r:gz") as tf:
                members = set(tf.getnames())
                self.assertIn("pipeline_worker_r28_xs_dl_foundry.py", members)
                self.assertIn("v3-rsi/r28_factor_lineage.py", members)
                self.assertIn("v3-rsi/r28-factor-inventory.json", members)
                self.assertIn("lib/weak_signal_optimizer.py", members)
                tf.extractall(unpack_tmp)

            unpacked_dir = Path(unpack_tmp).resolve()
            self.assertFalse((unpacked_dir / ".git").exists())

            # Run clean isolated Python subprocess (`-I`) whose sys.path contains ONLY the unpacked bundle dir (NOT repo!)
            runner = r"""
import json, sys
from pathlib import Path
import numpy as np

unpacked_dir = Path(sys.argv[1]).resolve()
out_dir = Path(sys.argv[2]).resolve()
ds_sha = sys.argv[3]
sys.path.insert(0, str(unpacked_dir))

import pipeline_worker_r28_xs_dl_foundry as worker
sys.path.insert(0, str(unpacked_dir / "v3-rsi"))
from r28_factor_lineage import verify_r28_execution_manifest

rng = np.random.default_rng(11)
cs_z_26 = rng.standard_normal((4, 16, 26)).astype(np.float32)
ts_z_26 = rng.standard_normal((4, 16, 26)).astype(np.float32)
tab_52 = np.concatenate([cs_z_26, ts_z_26], axis=-1)
feats = {"cs_z_26": cs_z_26, "ts_z_26": ts_z_26, "tab_52": tab_52}

cand_evals = {
    "arm0_zerofit_xs_ridge": {
        "model_family": "ridge_fixed_l2",
        "val_net_metrics_6bp": {"sharpe": 1.85, "ret_pct": 6.2, "max_dd_pct": 3.1, "turnover": 0.12},
        "oos_net_metrics_6bp": {"sharpe": 0.42, "ret_pct": 2.1, "max_dd_pct": 4.0, "turnover": 0.11},
    },
    "arm2_temporal_tcn_3seed": {
        "model_family": "temporal_tcn_3seed",
        "val_net_metrics_6bp": {"sharpe": 0.15, "ret_pct": -0.5, "max_dd_pct": 8.0, "turnover": 0.25},
        "oos_net_metrics_6bp": {"sharpe": -0.1, "ret_pct": -1.2, "max_dd_pct": 9.0, "turnover": 0.24},
    },
}
raw_models = {
    "arm0_zerofit_xs_ridge": {
        "weights": rng.standard_normal((52, 3)).astype(np.float32),
        "lambdas": [10.0, 10.0, 10.0],
    }
}
res = worker.export_r28_policy_artifacts(
    out_dir / "shadow_bundle_r28",
    study_id="gov:study:colab-unpacked-offline-test",
    verified_ds=ds_sha,
    seeds=[42, 43, 44],
    candidate_evaluations=cand_evals,
    raw_model_state_by_arm=raw_models,
    feats=feats,
)
man = res["factor_lineage_manifest"]
ver = verify_r28_execution_manifest(man, require_verified_code_commit=False)
print(json.dumps({
    "workerFile": str(Path(worker.__file__).resolve()),
    "rawFactorCount": len(man["declaredSpec"]["factors"]),
    "derivedFeatureCount": len(man["declaredSpec"]["derivedFeatureNames"]),
    "codeProvenanceStatus": man["codeProvenance"]["codeProvenanceStatus"],
    "codeCommitSha": man["codeProvenance"]["codeCommitSha"],
    "executedArms": [a["armName"] for a in man["executionEvidence"]["executedArms"]],
    "exportedArtifactArms": [a["armName"] for a in man["executionEvidence"]["exportedArtifactArms"]],
    "verifyOk": ver["ok"],
    "verificationStatus": ver["verificationStatus"],
    "verifyErrors": ver["errors"],
    "manifest": man,
}))
"""
            proc = subprocess.run(
                [sys.executable, "-I", "-B", "-c", runner, str(unpacked_dir), out_tmp, DS_SHA],
                cwd=str(unpacked_dir),
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, f"Isolated unpacked subprocess failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}")
            payload = json.loads(proc.stdout)
            self.assertTrue(payload["workerFile"].startswith(str(unpacked_dir)))
            self.assertEqual(payload["rawFactorCount"], 26)
            self.assertEqual(payload["derivedFeatureCount"], 52)
            self.assertEqual(payload["codeProvenanceStatus"], "unverified")
            self.assertIsNone(payload["codeCommitSha"])
            self.assertEqual(payload["executedArms"], ["arm0_zerofit_xs_ridge", "arm2_temporal_tcn_3seed"])
            self.assertEqual(payload["exportedArtifactArms"], ["arm0_zerofit_xs_ridge"])
            self.assertTrue(payload["verifyOk"], payload["verifyErrors"])
            self.assertEqual(payload["verificationStatus"], "verified_files_unverified_commit")
            # Cross-verify the unpacked bundle's emitted manifest in JS as well!
            js_ver = _run_js_verify(payload["manifest"], req_commit=False)
            self.assertTrue(js_ver["ok"], js_ver["errors"])
            self.assertEqual(js_ver["verificationStatus"], "verified_files_unverified_commit")

    def test_inventory_source_lines_match_live_worker_exact(self) -> None:
        """PR #151 Final Polish: Every sourceLines reference in r28-factor-inventory.json matches live worker lines exactly."""
        inv = load_r28_factor_inventory()
        worker_lines = DEFAULT_WORKER_PATH.read_text(encoding="utf-8").splitlines()

        def _slice_lines(spec: str) -> str:
            part = spec.split(":", 1)[-1]
            if "-" in part:
                lo_s, hi_s = part.split("-", 1)
                lo, hi = int(lo_s), int(hi_s)
            else:
                lo = hi = int(part)
            self.assertGreaterEqual(lo, 1)
            self.assertLessEqual(hi, len(worker_lines))
            return "\n".join(worker_lines[lo - 1:hi])

        # Transforms
        cs_block = _slice_lines(inv["transforms"][0]["sourceLines"])
        self.assertIn("def cross_sectional_robust_z", cs_block)
        self.assertIn("1.4826 * mad", cs_block)
        ts_block = _slice_lines(inv["transforms"][1]["sourceLines"])
        self.assertIn("ts_z_26", ts_block)
        self.assertIn("168", ts_block)

        # All 26 raw factors
        for rf in inv["rawFactors"]:
            block = _slice_lines(rf["sourceLines"])
            self.assertIn(f"{rf['variable']} =", block, f"Mismatch on {rf['canonicalSlug']} at lines {rf['sourceLines']}")

        # All 6 model arms
        for mf in inv["modelFamilies"]:
            block = _slice_lines(mf["sourceLines"])
            if mf["armName"] == "arm4_hetero_xs_dl_lgbm_ensemble":
                self.assertIn("pr_va_4 = 0.25 * pr_va_2 + 0.25 * pr_va_3 + 0.50 * pr_va_1", block)
            else:
                self.assertIn(mf["armName"], block, f"Mismatch on {mf['armName']} at lines {mf['sourceLines']}")

        # Discrepancy line anchors
        self.assertIn("def predict_xstfm_slice(", worker_lines[730 - 1])
        self.assertIn("predict_xstfm_slice(mdl_xs, feats[\"cs_z_26\"], feats[\"tab_52\"]", worker_lines[1144 - 1])
        self.assertIn("arm_names = (", worker_lines[1038 - 1])
        self.assertIn("}", worker_lines[1053 - 1])


if __name__ == "__main__":
    unittest.main()
