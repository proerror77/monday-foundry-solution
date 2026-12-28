#!/usr/bin/env python3
"""Unit tests for MondayV3 P4 Gate-1 Pure-Code & Synthetic Researcher Self-Improvement Runner."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import subprocess
import threading
import unittest

import p4_researcher_loop as p4


SYNTH_SOURCE_DIGEST = "1" * 64
PRIOR_SOURCE_DIGEST = "a" * 64
MONOLITHIC_DIGEST = "955cf24264f478d5e4306cc44b4870b5c0c98830d6f0009b42718f54f85a6f33"


V0_POLICY = {
    "policySchema": "monday.v3.researcher_policy.v1",
    "strategyMode": "v0_naive_baseline",
    "pruneKnownFailurePatterns": False,
    "preEvalExpressionDedup": False,
    "prioritizeOrthogonalHypotheses": False,
}

V1_BAD_POLICY = {
    "policySchema": "monday.v3.researcher_policy.v1",
    "strategyMode": "v1_regressed_candidate",
    "pruneKnownFailurePatterns": False,
    "preEvalExpressionDedup": False,
    "prioritizeOrthogonalHypotheses": False,
    "regressionSabotageBadPolicy": True,
}

V1_GOOD_POLICY = {
    "policySchema": "monday.v3.researcher_policy.v1",
    "strategyMode": "v1_ontology_guided",
    "pruneKnownFailurePatterns": True,
    "preEvalExpressionDedup": True,
    "prioritizeOrthogonalHypotheses": True,
}


class TestP4ResearcherLoop(unittest.TestCase):
    def test_frozen_protocol_digest_and_gate1_redlines(self) -> None:
        protocol, digest = p4.load_frozen_protocol()
        self.assertEqual(protocol["schema"], "monday.v3.p4_equal_budget_protocol.v1")
        self.assertFalse(protocol["realDataExecutionAuthorized"])
        self.assertTrue(p4.is_sha256_hex(digest))
        self.assertTrue(p4.verify_frozen_protocol_digest(protocol, digest))
        self.assertFalse(p4.verify_frozen_protocol_digest(protocol, "0" * 64))

    def test_cost_accounting_pre_all_costs_identity(self) -> None:
        ok, err = p4.verify_cost_accounting_identity(
            {
                "grossAccountingBasis": "pre_all_costs",
                "grossReturnBps": 14.5,
                "feeBps": 6.0,
                "slippageBps": 2.0,
                "totalCostBps": 8.0,
                "netReturnBps": 6.5,
                "residualBps": 0,
            },
            expected_net_bps=6.5,
        )
        self.assertTrue(ok, err)

        ok_bad, err_bad = p4.verify_cost_accounting_identity(
            {
                "grossAccountingBasis": "pre_all_costs",
                "grossReturnBps": 14.5,
                "feeBps": 6.0,
                "slippageBps": 2.0,
                "totalCostBps": 8.0,
                "netReturnBps": 7.5,
                "residualBps": -1.0,
            },
            expected_net_bps=7.5,
        )
        self.assertFalse(ok_bad)
        self.assertEqual(err_bad, "pre_all_costs_identity_residual_nonzero")

    def test_overlap_feedback_lineage_future_knowledge_and_missing_evidence_gates(self) -> None:
        # 1. Missing provenance/lineage -> fail closed
        res_missing = p4.audit_overlap_and_causality(
            candidate_feedback_lineage={"datasetFamily": "synth-p4", "studyRefs": [], "factoryRunRefs": [], "evaluationReportRefs": [], "directiveRefs": [], "consumedIntervals": []},
            eval_coverage_from="2026-07-01T00:00:00.000Z",
            eval_coverage_to="2026-07-15T00:00:00.000Z",
            eval_label_horizon_hours=24.0,
            eval_purge_hours=24.0,
            dataset_source_digest=SYNTH_SOURCE_DIGEST,
            decided_at="2026-07-20T00:00:00.000Z",
        )
        self.assertFalse(res_missing["ok"])
        self.assertEqual(res_missing["reason"], "missing_independence_evidence")

        # 2. Overlapping eval window (e.g., 1704..2159 inside consumed 1464..2159 on same source digest)
        res_overlap = p4.audit_overlap_and_causality(
            candidate_feedback_lineage={
                "datasetFamily": "synth-p4",
                "studyRefs": ["gov:study:prior-1"],
                "factoryRunRefs": [],
                "evaluationReportRefs": [],
                "directiveRefs": [],
                "consumedIntervals": [
                    {
                        "datasetSourceDigest": PRIOR_SOURCE_DIGEST,
                        "rangeFrom": "2026-08-01T00:00:00.000Z",
                        "rangeTo": "2026-08-30T00:00:00.000Z",
                        "labelHorizonHours": 24,
                        "purgeHours": 24,
                        "knownAt": "2026-08-05T00:00:00.000Z",
                    }
                ],
                "latestFeedbackKnownAt": "2026-08-05T00:00:00.000Z",
            },
            eval_coverage_from="2026-08-11T00:00:00.000Z",
            eval_coverage_to="2026-08-30T00:00:00.000Z",
            eval_label_horizon_hours=24.0,
            eval_purge_hours=24.0,
            dataset_source_digest=PRIOR_SOURCE_DIGEST,
            decided_at="2026-09-02T00:00:00.000Z",
        )
        self.assertFalse(res_overlap["ok"])
        self.assertEqual(res_overlap["reason"], "eval_window_overlaps_prior_or_feedback_lineage")

        # 3. Future knowledge leak: directive known AFTER eval_coverage_from
        res_future = p4.audit_overlap_and_causality(
            candidate_feedback_lineage={
                "datasetFamily": "synth-p4",
                "studyRefs": ["gov:study:prior-1"],
                "factoryRunRefs": [],
                "evaluationReportRefs": [],
                "directiveRefs": ["gov:dir:future-leak"],
                "consumedIntervals": [
                    {
                        "datasetSourceDigest": PRIOR_SOURCE_DIGEST,
                        "rangeFrom": "2026-06-01T00:00:00.000Z",
                        "rangeTo": "2026-06-15T00:00:00.000Z",
                        "labelHorizonHours": 24,
                        "purgeHours": 24,
                        "knownAt": "2026-06-20T00:00:00.000Z",
                    }
                ],
                "latestFeedbackKnownAt": "2026-06-20T00:00:00.000Z",
            },
            eval_coverage_from="2026-07-01T00:00:00.000Z",
            eval_coverage_to="2026-07-15T00:00:00.000Z",
            eval_label_horizon_hours=24.0,
            eval_purge_hours=24.0,
            dataset_source_digest=SYNTH_SOURCE_DIGEST,
            decided_at="2026-07-25T00:00:00.000Z",
            referenced_items_known_at=[("gov:dir:future-leak", "2026-07-10T00:00:00.000Z")],
        )
        self.assertFalse(res_future["ok"])
        self.assertEqual(res_future["reason"], "future_knowledge_leak_in_candidate_lineage")

        # 4. Forbidden monolithic digest rejected
        res_mono = p4.audit_overlap_and_causality(
            candidate_feedback_lineage={
                "datasetFamily": "synth-p4",
                "isBaselineZeroPriorFeedback": True,
                "studyRefs": [],
                "factoryRunRefs": [],
                "evaluationReportRefs": [],
                "directiveRefs": [],
                "consumedIntervals": [],
            },
            eval_coverage_from="2026-07-01T00:00:00.000Z",
            eval_coverage_to="2026-07-15T00:00:00.000Z",
            eval_label_horizon_hours=24.0,
            eval_purge_hours=24.0,
            dataset_source_digest=MONOLITHIC_DIGEST,
            decided_at="2026-07-25T00:00:00.000Z",
            forbidden_monolithic_digests=[MONOLITHIC_DIGEST],
        )
        self.assertFalse(res_mono["ok"])
        self.assertEqual(res_mono["reason"], "missing_independence_evidence")

        # 5. Clean non-overlapping causally-forward unseen evaluation passes!
        res_clean = p4.audit_overlap_and_causality(
            candidate_feedback_lineage={
                "datasetFamily": "synth-p4",
                "studyRefs": ["gov:study:prior-1"],
                "factoryRunRefs": [],
                "evaluationReportRefs": [],
                "directiveRefs": ["gov:dir:prior-1"],
                "consumedIntervals": [
                    {
                        "datasetSourceDigest": PRIOR_SOURCE_DIGEST,
                        "rangeFrom": "2026-06-01T00:00:00.000Z",
                        "rangeTo": "2026-06-15T00:00:00.000Z",
                        "labelHorizonHours": 24,
                        "purgeHours": 24,
                        "knownAt": "2026-06-20T00:00:00.000Z",
                    }
                ],
                "latestFeedbackKnownAt": "2026-06-20T00:00:00.000Z",
            },
            eval_coverage_from="2026-07-01T00:00:00.000Z",
            eval_coverage_to="2026-07-15T00:00:00.000Z",
            eval_label_horizon_hours=24.0,
            eval_purge_hours=24.0,
            dataset_source_digest=SYNTH_SOURCE_DIGEST,
            decided_at="2026-07-25T00:00:00.000Z",
            referenced_items_known_at=[("gov:dir:prior-1", "2026-06-20T00:00:00.000Z")],
        )
        self.assertTrue(res_clean["ok"], res_clean)

    def test_deterministic_v0_vs_v1_bad_vs_v1_good_and_equal_budget(self) -> None:
        protocol, _ = p4.load_frozen_protocol()
        seeds = protocol["equalBudgetCaps"]["seeds"]

        def run_all(policy: dict, ver: str) -> list:
            out = []
            cum = 0
            for seed in seeds:
                t = p4.execute_synthetic_seed_round(
                    policy_spec=policy,
                    protocol=protocol,
                    benchmark_id="p4-synth-bench-1",
                    seed=seed,
                    prior_cumulative_trials=cum,
                    researcher_version_ref=ver,
                    study_ref="gov:study:p4-synth",
                    dataset_family="synth-p4-family",
                    dataset_source_digest=SYNTH_SOURCE_DIGEST,
                    dataset_source_uri="artifact://synthetic/p4-unseen-v1.parquet",
                    eval_split_ref="gov:split:p4-unseen",
                    eval_label_range_from="2026-07-01T00:00:00.000Z",
                    eval_label_range_to="2026-07-15T00:00:00.000Z",
                    eval_label_horizon_hours=24.0,
                    eval_purge_hours=24.0,
                    trajectory_id=f"gov:traj:{ver}:{seed}",
                    started_at="2026-07-16T00:00:00.000Z",
                    completed_at="2026-07-16T00:05:00.000Z",
                    known_at="2026-07-16T00:06:00.000Z",
                )
                cum = t["cumulativeTrialsDenominator"]
                out.append(t)
            return out

        t_v0 = run_all(V0_POLICY, "gov:researcher:r28:v0")
        t_v1_bad = run_all(V1_BAD_POLICY, "gov:researcher:r28:v1-bad")
        t_v1_good = run_all(V1_GOOD_POLICY, "gov:researcher:r28:v1-good")

        ok_eq, err_eq = p4.verify_equal_budget_parity(t_v0, t_v1_good, protocol)
        self.assertTrue(ok_eq, err_eq)

        # Unequal budget detection
        tampered = [dict(t_v1_good[0], trialsPlanned=99), *t_v1_good[1:]]
        ok_unequal, err_unequal = p4.verify_equal_budget_parity(t_v0, tampered, protocol)
        self.assertFalse(ok_unequal)
        self.assertIn("protocol_binding_violation", err_unequal or "")

        # Both arms passing the SAME forged protocol digest -> rejected!
        forged_digest = "f" * 64
        forged_v0 = [dict(t, frozenProtocolDigest=forged_digest) for t in t_v0]
        forged_v1 = [dict(t, frozenProtocolDigest=forged_digest) for t in t_v1_good]
        ok_forged, err_forged = p4.verify_equal_budget_parity(forged_v0, forged_v1, protocol)
        self.assertFalse(ok_forged)
        self.assertIn("unregistered_or_mismatched_protocol_digest", err_forged or "")

        # Both arms missing the same seed (2/3 seeds) -> rejected!
        ok_miss, err_miss = p4.verify_equal_budget_parity(t_v0[:2], t_v1_good[:2], protocol)
        self.assertFalse(ok_miss)
        self.assertEqual(err_miss, "incomplete_or_unregistered_seed_set")

        # Both arms changing the same budget cap -> rejected!
        for field_name, bad_val in (
            ("maxCandidates", 10),
            ("trialsPlanned", 6),
            ("cpuSecondsCap", 20.0),
            ("wallClockSecondsCap", 40.0),
        ):
            bad_v0 = [dict(t, **{field_name: bad_val}) for t in t_v0]
            bad_v1 = [dict(t, **{field_name: bad_val}) for t in t_v1_good]
            ok_cap, err_cap = p4.verify_equal_budget_parity(bad_v0, bad_v1, protocol)
            self.assertFalse(ok_cap, f"Expected both arms altering {field_name} to fail")
            self.assertIn("protocol_binding_violation", err_cap or "")

        # Partial completion falsely reporting stopReason='completed_queue' -> rejected!
        partial_forged = dict(
            t_v1_good[0],
            trialsExecuted=3,
            validCount=2,
            falsifiedCount=1,
            preEvalEliminatedCount=2,
            candidatesEvaluated=5,
            stopReason="completed_queue",
        )
        ok_part, err_part = p4.validate_trajectory_stop_reason_and_budget(partial_forged, protocol)
        self.assertFalse(ok_part)
        self.assertEqual(err_part, "partial_completion_forged_completed_queue")

        # Unsubstantiated budget_exhausted & wall_timeout -> rejected!
        ok_be, err_be = p4.validate_trajectory_stop_reason_and_budget(
            dict(t_v1_good[0], trialsExecuted=3, validCount=2, falsifiedCount=1, preEvalEliminatedCount=2, candidatesEvaluated=5, cpuSecondsUsed=5.0, stopReason="budget_exhausted"),
            protocol,
        )
        self.assertFalse(ok_be)
        self.assertEqual(err_be, "unsubstantiated_budget_exhausted")

        ok_wt, err_wt = p4.validate_trajectory_stop_reason_and_budget(
            dict(t_v1_good[0], trialsExecuted=3, validCount=2, falsifiedCount=1, preEvalEliminatedCount=2, candidatesEvaluated=5, wallClockSecondsUsed=10.0, stopReason="wall_timeout"),
            protocol,
        )
        self.assertFalse(ok_wt)
        self.assertEqual(err_wt, "unsubstantiated_wall_timeout")

        eff_v0 = p4.recompute_efficiency_metrics(t_v0, protocol)
        eff_v1_bad = p4.recompute_efficiency_metrics(t_v1_bad, protocol)
        eff_v1_good = p4.recompute_efficiency_metrics(t_v1_good, protocol)

        ok_bad, bad_reasons = p4.evaluate_adoption_thresholds(eff_v0, eff_v1_bad, protocol)
        self.assertFalse(ok_bad)
        self.assertTrue(len(bad_reasons) >= 1)

        ok_good, good_reasons = p4.evaluate_adoption_thresholds(eff_v0, eff_v1_good, protocol)
        self.assertTrue(ok_good, good_reasons)
        self.assertGreaterEqual(eff_v1_good["meanNetReturnBps"] - eff_v0["meanNetReturnBps"], 5.0)
        self.assertLessEqual(eff_v1_good["repeatedFailureRate"], 0.10)
        self.assertLessEqual(eff_v1_good["repeatedFailureRate"], 0.5 * eff_v0["repeatedFailureRate"])

    def test_restored_unrelaxed_threshold_exact_boundaries(self) -> None:
        protocol, _ = p4.load_frozen_protocol()
        th = protocol["independentEvaluatorThresholds"]
        self.assertEqual(th["minAbsoluteNetReturnBps"], 0)
        self.assertTrue(th["minAbsoluteNetReturnBpsStrictPositive"])
        self.assertEqual(th["minNetLiftBps"], 5)
        self.assertEqual(th["maxRepeatedFailureRateAbs"], 0.1)
        self.assertEqual(th["maxRepeatedFailureRateRatioVsBaseline"], 0.5)
        self.assertEqual(th["maxWallClockRatio"], 1.1)
        self.assertNotIn("minValidYieldLiftFallback", th)

        def mk_eff(net: float, rep: float, wall: float, ortho: float = 2.0, yield_v: float = 0.5, seeds: int = 3, trials: int = 18, inc: int = 0) -> dict:
            return {
                "seedCount": seeds,
                "totalTrialsExecuted": trials,
                "incompleteOrFailedSeedCount": inc,
                "validYieldPerTrial": yield_v,
                "meanNetReturnBps": net,
                "meanOrthogonalizedIncrementalNetBps": ortho,
                "repeatedFailureRate": rep,
                "totalWallClockSeconds": wall,
            }

        # 1. candNet > 0 strict positivity (0.0 FAIL, 0.01 PASS with base=-5.0)
        ok, _ = p4.evaluate_adoption_thresholds(mk_eff(-5.0, 0.20, 30.0), mk_eff(0.0, 0.10, 30.0), protocol)
        self.assertFalse(ok, "candNet == 0.0 must FAIL")
        ok, errs = p4.evaluate_adoption_thresholds(mk_eff(-5.0, 0.20, 30.0), mk_eff(0.01, 0.10, 30.0), protocol)
        self.assertTrue(ok, f"candNet == 0.01 must PASS: {errs}")

        # 2. netLift >= 5.0 bps (4.99 FAIL, 5.00 PASS)
        ok, _ = p4.evaluate_adoption_thresholds(mk_eff(1.0, 0.20, 30.0), mk_eff(5.99, 0.10, 30.0), protocol)
        self.assertFalse(ok, "netLift == 4.99 must FAIL")
        ok, errs = p4.evaluate_adoption_thresholds(mk_eff(1.0, 0.20, 30.0), mk_eff(6.00, 0.10, 30.0), protocol)
        self.assertTrue(ok, f"netLift == 5.00 must PASS: {errs}")

        # 3. Repeated failure rate halved AND <= 0.10 (no fallback shortcut even with huge yield lift!)
        for base_r, cand_r, expect_ok in (
            (0.20, 0.10, True),
            (0.20, 0.1001, False),
            (0.30, 0.15, False),   # halved, but > 0.10
            (0.30, 0.10, True),
            (0.16, 0.09, False),   # <= 0.10, but > 0.5 * 0.16 = 0.08
            (0.16, 0.08, True),
            (0.0, 0.0, True),
            (0.0, 0.0001, False),
        ):
            ok, errs = p4.evaluate_adoption_thresholds(
                mk_eff(1.0, base_r, 30.0, yield_v=0.2),
                mk_eff(7.0, cand_r, 30.0, yield_v=0.95),
                protocol,
            )
            self.assertEqual(ok, expect_ok, f"repFail boundary base={base_r}, cand={cand_r}: errs={errs}")

        # 4. Wall-clock ratio <= 1.10 (1.1001 FAIL, 1.10 PASS)
        ok, _ = p4.evaluate_adoption_thresholds(mk_eff(1.0, 0.20, 30.0), mk_eff(7.0, 0.10, 33.003), protocol)
        self.assertFalse(ok, "wallClockRatio == 1.1001 must FAIL")
        ok, errs = p4.evaluate_adoption_thresholds(mk_eff(1.0, 0.20, 30.0), mk_eff(7.0, 0.10, 33.0), protocol)
        self.assertTrue(ok, f"wallClockRatio == 1.10 must PASS: {errs}")

        # 5. Incomplete / failed seed count > 0 or seedCount != 3 -> FAIL
        ok, _ = p4.evaluate_adoption_thresholds(mk_eff(1.0, 0.20, 30.0), mk_eff(7.0, 0.10, 30.0, inc=1), protocol)
        self.assertFalse(ok, "incompleteOrFailedSeedCount == 1 must FAIL")
        ok, _ = p4.evaluate_adoption_thresholds(mk_eff(1.0, 0.20, 30.0, seeds=2), mk_eff(7.0, 0.10, 30.0, seeds=2), protocol)
        self.assertFalse(ok, "seedCount == 2 must FAIL")

    def test_next_round_live_query_consumer_resolves_active_version_without_hardcoded_flag(self) -> None:
        recorded_actions = []
        active_state = {
            "versionId": "gov:researcher:r28:v1-good",
            "policySpecJson": p4.canonical_json(V1_GOOD_POLICY),
            "configDigest": p4.compute_config_digest(V1_GOOD_POLICY),
        }

        class MockFoundryHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                if self.path == "/ontology/functions":
                    fn = body["function"]
                    if fn == "ResolveActiveResearcherVersion":
                        resp = {"value": active_state}
                    elif fn == "QueryResearcherImprovementStatus":
                        resp = {
                            "value": {
                                "nextRoundPolicyDigest": active_state["configDigest"],
                                "activeVersion": {"versionId": active_state["versionId"]},
                            }
                        }
                    else:
                        self.send_response(404)
                        self.end_headers()
                        return
                elif self.path == "/ontology/actions":
                    recorded_actions.append(body)
                    resp = {"ref": {"type": "ResearchTrajectory", "id": body["input"]["trajectoryId"]}}
                else:
                    self.send_response(404)
                    self.end_headers()
                    return
                encoded = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

        server = HTTPServer(("127.0.0.1", 0), MockFoundryHandler)
        port = server.server_port
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            result = p4.run_live_next_round(
                foundry_url=f"http://127.0.0.1:{port}",
                token="test-token",
                organization="monday",
                ontology="MondayV3",
                family="r28_factor_researcher",
                as_of="2026-07-20T00:00:00.000Z",
                study_ref="gov:study:p4-synth",
                dataset_family="synth-p4-family",
                benchmark_id="p4-synth-bench-1",
                dataset_source_digest=SYNTH_SOURCE_DIGEST,
                dataset_source_uri="artifact://synthetic/p4-unseen-v1.parquet",
                eval_split_ref="gov:split:p4-unseen",
                eval_label_range_from="2026-07-01T00:00:00.000Z",
                eval_label_range_to="2026-07-15T00:00:00.000Z",
                eval_label_horizon_hours=24.0,
                eval_purge_hours=24.0,
                seed="p4-synth-seed-101",
                prior_cumulative_trials=16,
                trajectory_id="gov:traj:live-next-round-1",
                started_at="2026-07-16T00:00:00.000Z",
                completed_at="2026-07-16T00:05:00.000Z",
                known_at="2026-07-16T00:06:00.000Z",
            )
            self.assertEqual(result["resolvedVersionId"], "gov:researcher:r28:v1-good")
            self.assertEqual(result["policyStrategyMode"], "v1_ontology_guided")
            self.assertEqual(len(recorded_actions), 1)
            self.assertEqual(recorded_actions[0]["action"], "RecordResearchTrajectory")
            self.assertEqual(recorded_actions[0]["organization"], "monday")
            self.assertEqual(recorded_actions[0]["ontology"], "MondayV3")
            self.assertEqual(recorded_actions[0]["input"]["researcherVersionRef"], "gov:researcher:r28:v1-good")
            self.assertGreater(recorded_actions[0]["input"]["netReturnBps"], 0.0)
        finally:
            server.shutdown()
            server.server_close()

    def test_p2_2_tight_budget_pre_eval_overhead_never_exceeds_caps_and_version_mismatch_fails(self) -> None:
        protocol, _ = p4.load_frozen_protocol()
        tight_protocol = json.loads(json.dumps(protocol))
        tight_protocol["equalBudgetCaps"]["cpuSecondsCapPerSeed"] = 0.25
        tight_protocol["equalBudgetCaps"]["wallClockSecondsCapPerSeed"] = 0.35
        traj = p4.execute_synthetic_seed_round(
            policy_spec=V1_GOOD_POLICY,
            protocol=tight_protocol,
            benchmark_id="p4-synth-tight",
            seed="p4-synth-seed-101",
            prior_cumulative_trials=0,
            researcher_version_ref="gov:researcher:r28:v1-good",
            study_ref="gov:study:p4-synth",
            dataset_family="synth-p4-family",
            dataset_source_digest=SYNTH_SOURCE_DIGEST,
            dataset_source_uri="artifact://synthetic/p4-unseen-v1.parquet",
            eval_split_ref="gov:split:p4-unseen",
            eval_label_range_from="2026-07-01T00:00:00.000Z",
            eval_label_range_to="2026-07-15T00:00:00.000Z",
            eval_label_horizon_hours=24.0,
            eval_purge_hours=24.0,
            trajectory_id="gov:traj:tight-cap",
            started_at="2026-07-16T00:00:00.000Z",
            completed_at="2026-07-16T00:05:00.000Z",
            known_at="2026-07-16T00:06:00.000Z",
        )
        self.assertLessEqual(traj["cpuSecondsUsed"], 0.25)
        self.assertLessEqual(traj["wallClockSecondsUsed"], 0.35)
        self.assertIn(traj["stopReason"], ("budget_exhausted", "wall_timeout"))

        # Status activeVersion.versionId mismatch against ResolveActiveResearcherVersion must fail closed!
        mismatch_digest = p4.compute_config_digest(V1_GOOD_POLICY)

        class MismatchHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                fn = body["function"]
                if fn == "ResolveActiveResearcherVersion":
                    resp = {"value": {"versionId": "gov:researcher:r28:v1-a", "policySpecJson": p4.canonical_json(V1_GOOD_POLICY), "configDigest": mismatch_digest}}
                else:
                    resp = {"value": {"nextRoundPolicyDigest": mismatch_digest, "activeVersion": {"versionId": "gov:researcher:r28:v1-b"}}}
                encoded = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

        srv = HTTPServer(("127.0.0.1", 0), MismatchHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            with self.assertRaisesRegex(ValueError, "status_and_resolver_version_id_mismatch"):
                p4.run_live_next_round(
                    foundry_url=f"http://127.0.0.1:{srv.server_port}",
                    token="tok",
                    organization="monday",
                    ontology="MondayV3",
                    family="r28_factor_researcher",
                    as_of="2026-07-20T00:00:00.000Z",
                    study_ref="gov:study:p4-synth",
                    dataset_family="synth-p4-family",
                    benchmark_id="p4-synth-bench-1",
                    dataset_source_digest=SYNTH_SOURCE_DIGEST,
                    dataset_source_uri="artifact://synthetic/p4-unseen-v1.parquet",
                    eval_split_ref="gov:split:p4-unseen",
                    eval_label_range_from="2026-07-01T00:00:00.000Z",
                    eval_label_range_to="2026-07-15T00:00:00.000Z",
                    eval_label_horizon_hours=24.0,
                    eval_purge_hours=24.0,
                    seed="p4-synth-seed-101",
                    prior_cumulative_trials=0,
                    trajectory_id="gov:traj:mismatch-id",
                    started_at="2026-07-16T00:00:00.000Z",
                    completed_at="2026-07-16T00:05:00.000Z",
                    known_at="2026-07-16T00:06:00.000Z",
                )
        finally:
            srv.shutdown()
            srv.server_close()

    def test_codex_thread4_canonical_json_ecma262_float_parity_with_node(self) -> None:
        repo_root = Path(__file__).resolve().parents[2]
        edge_policy = {
            "policySchema": "monday.v3.researcher_policy.v1",
            "strategyMode": "v1_ontology_guided",
            "pruneKnownFailurePatterns": True,
            "preEvalExpressionDedup": True,
            "prioritizeOrthogonalHypotheses": True,
            "zero": 0.0,
            "negZero": -0.0,
            "oneFloat": 1.0,
            "negOne": -1.0,
            "small1e4": 1e-4,
            "small1e5": 1e-5,
            "minThreshold": 1e-6,
            "belowThresholdEdge": 9.999999e-7,
            "epsilon": 1e-7,
            "negEpsilon": -1e-7,
            "tiny1e8": 1e-8,
            "tiny1e9": 1e-9,
            "tiny1e10": 1e-10,
            "subnormalMin": 5e-324,
            "large1e15": 1e15,
            "large1e16": 1e16,
            "scaleCap": 1e20,
            "largeBound": 1e21,
            "largeBoundFrac": 1.5e21,
            "negLargeBound": -1e21,
            "intLargeBound": 10**21,
            "nested": [1e-7, 1e-6, 1e20, 1e21, -0.0, {"k": 9.999999e-7}],
        }
        py_canonical = p4.canonical_json(edge_policy)
        py_digest = p4.compute_config_digest(edge_policy)

        # Verify exact ECMA-262 formatting without zero-padded exponents
        self.assertIn('"epsilon":1e-7', py_canonical)
        self.assertIn('"belowThresholdEdge":9.999999e-7', py_canonical)
        self.assertIn('"minThreshold":0.000001', py_canonical)
        self.assertIn('"scaleCap":100000000000000000000', py_canonical)
        self.assertIn('"largeBound":1e+21', py_canonical)
        self.assertIn('"largeBoundFrac":1.5e+21', py_canonical)
        self.assertIn('"intLargeBound":1e+21', py_canonical)
        self.assertIn('"negZero":0', py_canonical)
        self.assertIn('"subnormalMin":5e-324', py_canonical)

        # Cross-verify byte-for-byte string & SHA-256 parity against REAL Node canonicalJsonBoundary!
        node_script = (
            'import("./solution-v3/handlers/index.mjs").then((h) => {'
            ' const raw = process.argv[1];'
            ' const parsed = JSON.parse(raw);'
            ' const canonical = h.canonicalJsonBoundary(parsed);'
            ' const digest = h.computeResearcherConfigDigest(canonical);'
            ' process.stdout.write(JSON.stringify({ canonical, digest }));'
            '});'
        )
        node_res = json.loads(
            subprocess.check_output(
                ["node", "-e", node_script, py_canonical],
                cwd=str(repo_root),
                text=True,
            )
        )
        self.assertEqual(py_canonical, node_res["canonical"])
        self.assertEqual(py_digest, node_res["digest"])

        # Non-finite floats must fail closed
        for bad in (float("nan"), float("inf"), float("-inf")):
            with self.assertRaises(ValueError):
                p4.canonical_json({"bad": bad})

        # Mock HTTP run_live_next_round consuming Node-hashed float-heavy policySpecJson -> zero config_digest_mismatch!
        recorded = []

        class FloatPolicyHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                if self.path == "/ontology/functions":
                    fn = body["function"]
                    if fn == "ResolveActiveResearcherVersion":
                        resp = {
                            "value": {
                                "versionId": "gov:researcher:float-edge:v1",
                                "policySpecJson": node_res["canonical"],
                                "configDigest": node_res["digest"],
                            }
                        }
                    else:
                        resp = {
                            "value": {
                                "nextRoundPolicyDigest": node_res["digest"],
                                "activeVersion": {"versionId": "gov:researcher:float-edge:v1"},
                                "trajectories": [{"cumulativeTrialsDenominator": 24}],
                                "efficiencies": [],
                            }
                        }
                else:
                    recorded.append(body)
                    resp = {"ref": {"type": "ResearchTrajectory", "id": body["input"]["trajectoryId"]}}
                encoded = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

        srv = HTTPServer(("127.0.0.1", 0), FloatPolicyHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            res = p4.run_live_next_round(
                foundry_url=f"http://127.0.0.1:{srv.server_port}",
                token="tok",
                organization="monday",
                ontology="MondayV3",
                family="float_edge_family",
                as_of="2026-07-20T00:00:00.000Z",
                study_ref="gov:study:p4-synth",
                dataset_family="synth-p4-family",
                benchmark_id="p4-synth-bench-1",
                dataset_source_digest=SYNTH_SOURCE_DIGEST,
                dataset_source_uri="artifact://synthetic/p4-unseen-v1.parquet",
                eval_split_ref="gov:split:p4-unseen",
                eval_label_range_from="2026-07-01T00:00:00.000Z",
                eval_label_range_to="2026-07-15T00:00:00.000Z",
                eval_label_horizon_hours=24.0,
                eval_purge_hours=24.0,
                seed="p4-synth-seed-101",
                prior_cumulative_trials=0,
                trajectory_id="gov:traj:float-edge-1",
                started_at="2026-07-16T00:00:00.000Z",
                completed_at="2026-07-16T00:05:00.000Z",
                known_at="2026-07-16T00:06:00.000Z",
            )
            self.assertEqual(res["resolvedConfigDigest"], node_res["digest"])
            self.assertEqual(len(recorded), 1)
            # Thread 2 carry-forward check: prior_cumulative_trials=0 carried forward observed 24 -> 24 + executed!
            self.assertEqual(
                res["trajectory"]["cumulativeTrialsDenominator"],
                24 + res["trajectory"]["trialsExecuted"],
            )
        finally:
            srv.shutdown()
            srv.server_close()

    def test_codex_thread2_cross_seed_cumulative_trials_accounting(self) -> None:
        protocol, _ = p4.load_frozen_protocol()
        cohort_zero = p4.execute_synthetic_cohort(
            policy_spec=V0_POLICY,
            protocol=protocol,
            benchmark_id="p4-synth-bench-1",
            prior_cumulative_trials=0,
            researcher_version_ref="gov:researcher:t2:v0",
            study_ref="gov:study:p4-synth",
            dataset_family="synth-p4-family",
            dataset_source_digest=SYNTH_SOURCE_DIGEST,
            dataset_source_uri="artifact://synthetic/p4-unseen-v1.parquet",
            eval_split_ref="gov:split:p4-unseen",
            eval_label_range_from="2026-07-01T00:00:00.000Z",
            eval_label_range_to="2026-07-15T00:00:00.000Z",
            eval_label_horizon_hours=24.0,
            eval_purge_hours=24.0,
            trajectory_id_prefix="gov:traj:t2-z",
            started_at="2026-07-16T00:00:00.000Z",
            completed_at="2026-07-16T00:05:00.000Z",
            known_at="2026-07-16T00:06:00.000Z",
        )
        self.assertEqual([t["cumulativeTrialsDenominator"] for t in cohort_zero], [8, 16, 24])
        eff_zero = p4.recompute_efficiency_metrics(cohort_zero, protocol)
        self.assertEqual(eff_zero["totalTrialsExecuted"], 24)
        self.assertEqual(eff_zero["cumulativeTrialsDenominator"], 24)

        cohort_nonzero = p4.execute_synthetic_cohort(
            policy_spec=V0_POLICY,
            protocol=protocol,
            benchmark_id="p4-synth-bench-1",
            prior_cumulative_trials=16,
            researcher_version_ref="gov:researcher:t2:v0",
            study_ref="gov:study:p4-synth",
            dataset_family="synth-p4-family",
            dataset_source_digest=SYNTH_SOURCE_DIGEST,
            dataset_source_uri="artifact://synthetic/p4-unseen-v1.parquet",
            eval_split_ref="gov:split:p4-unseen",
            eval_label_range_from="2026-07-01T00:00:00.000Z",
            eval_label_range_to="2026-07-15T00:00:00.000Z",
            eval_label_horizon_hours=24.0,
            eval_purge_hours=24.0,
            trajectory_id_prefix="gov:traj:t2-nz",
            started_at="2026-07-16T00:00:00.000Z",
            completed_at="2026-07-16T00:05:00.000Z",
            known_at="2026-07-16T00:06:00.000Z",
        )
        self.assertEqual([t["cumulativeTrialsDenominator"] for t in cohort_nonzero], [24, 32, 40])
        eff_nz = p4.recompute_efficiency_metrics(cohort_nonzero, protocol)
        self.assertEqual(eff_nz["totalTrialsExecuted"], 24)
        self.assertEqual(eff_nz["cumulativeTrialsDenominator"], 40)

        # Reject reset (8, 8, 8), regression (8, 16, 12), partial overlap (8, 14, 22), and chronological backwards!
        for bad_cums in ([8, 8, 8], [8, 16, 12], [8, 14, 22]):
            bad_cohort = [dict(t, cumulativeTrialsDenominator=c) for t, c in zip(cohort_zero, bad_cums)]
            with self.assertRaisesRegex(ValueError, "cumulative_trials_overlap_or_reset"):
                p4.recompute_efficiency_metrics(bad_cohort, protocol)

        chrono_bad = [
            dict(cohort_zero[0], cumulativeTrialsDenominator=24, startedAt="2026-07-16T01:00:00.000Z", completedAt="2026-07-16T01:05:00.000Z", knownAt="2026-07-16T01:06:00.000Z"),
            dict(cohort_zero[1], cumulativeTrialsDenominator=16, startedAt="2026-07-16T01:06:00.000Z", completedAt="2026-07-16T01:10:00.000Z", knownAt="2026-07-16T01:11:00.000Z"),
            dict(cohort_zero[2], cumulativeTrialsDenominator=8, startedAt="2026-07-16T01:11:00.000Z", completedAt="2026-07-16T01:15:00.000Z", knownAt="2026-07-16T01:16:00.000Z"),
        ]
        with self.assertRaisesRegex(ValueError, "cumulative_trials_chronological_regression"):
            p4.recompute_efficiency_metrics(chrono_bad, protocol)


if __name__ == "__main__":
    unittest.main()
