#!/usr/bin/env python3
"""Unit tests for quarantine.py and versioned funding-outerloop-holdout-eval.py."""
import importlib.util
import json
import os
import unittest

from quarantine import (
    assert_no_contaminated_log_payload,
    assert_no_contaminated_split_window,
    filter_eligible_directives,
    strip_sealed_leakage_from_log,
)


def _load_holdout_eval():
    path = os.path.join(os.path.dirname(__file__), "funding-outerloop-holdout-eval.py")
    spec = importlib.util.spec_from_file_location("funding_outerloop_holdout_eval", path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


class TestQuarantineAndFixedHoldoutEval(unittest.TestCase):
    def test_quarantines_historical_leaked_directives_and_logs(self):
        directives = [
            {
                "directiveId": "gov:dir:vip0-maker-discipline",
                "status": "active",
                "title": "VIP0 maker discipline",
                "scope": "crypto_perps",
                "summary": "Avoid VIP0 taker fee-dominated high-turnover legs; prefer maker or >=4h horizons.",
                "falsifiedClaim": "1m taker clears 11bps fee",
                "markings": [],
                "dataClassification": {"sensitivity": "INTERNAL", "compartments": []},
            },
            {
                "directiveId": "gov:dir:funding-outerloop-20261223t063011z",
                "status": "active",
                "title": "R1 unmarked leaked directive",
                "scope": "cross_arb_carry",
                "summary": "Unmarked historical directive with sealed deltaVsControlBps=-12.3",
                "falsifiedClaim": "H5 beats control",
                "markings": [],
                "dataClassification": {"sensitivity": "INTERNAL", "compartments": []},
            },
            {
                "directiveId": "gov:dir:funding-outerloop-20261225t014602z",
                "status": "active",
                "title": "R4 unmarked leaked directive",
                "scope": "cross_arb_carry",
                "summary": "独立盲测区间较无引导对照组差值=-5.2bps",
                "falsifiedClaim": "H2 beats control",
                "markings": [],
                "dataClassification": {"sensitivity": "INTERNAL", "compartments": []},
            },
            {
                "directiveId": "gov:dir:r3-contaminated-ref",
                "status": "active",
                "title": "Directive citing R3 contaminated study",
                "scope": "cross_arb_carry",
                "summary": "Derived from gov:study:funding-carry-outerloop-20261224t014550z",
                "falsifiedClaim": "Clean",
                "markings": [],
                "dataClassification": {"sensitivity": "INTERNAL", "compartments": []},
            },
            {
                "directiveId": "gov:dir:sealed-only",
                "status": "active",
                "title": "Sealed directive",
                "scope": "crypto_perps",
                "summary": "Sealed only",
                "falsifiedClaim": "Sealed",
                "markings": ["SEALED_HOLDOUT"],
                "dataClassification": {"sensitivity": "RESTRICTED", "compartments": ["SEALED_HOLDOUT"]},
            },
        ]
        eligible, quarantined = filter_eligible_directives(directives)
        self.assertEqual([d["directiveId"] for d in eligible], ["gov:dir:vip0-maker-discipline"])
        self.assertEqual(len(quarantined), 4)

        with self.assertRaises(ValueError):
            assert_no_contaminated_log_payload({"independentHoldoutSummary": {"winnerMeanNetBps": 12.3}})
        with self.assertRaises(ValueError):
            assert_no_contaminated_log_payload("cycle log deltaVsControlBps=+15.0")
        assert_no_contaminated_log_payload({"studyId": "gov:study:clean", "innerDevNetBps": 4.2})

    def test_strip_sealed_leakage_recursively_strips_nested_keys_and_cycles(self):
        nested = {
            "studyId": "gov:study:clean",
            "independentHoldoutSummary": {"winner": "H5"},
            "nested": {
                "deltaVsControlBps": -4.5,
                "arms": [
                    {"name": "H5", "sealedHoldoutDetail": {"pnl": 10}, "innerDevBps": 38.1},
                    {"name": "Arm0", "holdoutWinnerMetrics": {"sharpe": 2.1}, "innerDevBps": 12.0},
                ],
                "metaTuple": ({"deltaVsControlBps": 9.9, "ok": True},),
            },
        }
        nested["selfRef"] = nested
        cleaned = strip_sealed_leakage_from_log(nested)
        self.assertNotIn("independentHoldoutSummary", cleaned)
        self.assertNotIn("deltaVsControlBps", cleaned["nested"])
        self.assertNotIn("sealedHoldoutDetail", cleaned["nested"]["arms"][0])
        self.assertNotIn("holdoutWinnerMetrics", cleaned["nested"]["arms"][1])
        self.assertEqual(cleaned["nested"]["arms"][0]["innerDevBps"], 38.1)
        self.assertEqual(cleaned["nested"]["metaTuple"][0], {"ok": True})
        self.assertIs(cleaned["selfRef"], cleaned)
        # Original input must not be mutated
        self.assertIn("deltaVsControlBps", nested["nested"])

    def test_contaminated_and_holdout_split_windows_rejected(self):
        # R3 inner_dev overlaps R1 sealed_holdout -> MUST raise
        with self.assertRaises(ValueError):
            assert_no_contaminated_split_window("2026-12-20T21:43:56.103Z", "2026-12-22T07:43:56.103Z")
        # r31-oos-30d-nov overlaps oi-vol:holdout -> MUST raise
        with self.assertRaises(ValueError):
            assert_no_contaminated_split_window("2026-11-01T00:00:00.000Z", "2026-11-30T22:55:00.000Z")
        # r31-val-30d-oct (FOLD_VALIDATION) -> MUST raise
        with self.assertRaises(ValueError):
            assert_no_contaminated_split_window("2026-10-01T00:00:00.000Z", "2026-10-31T00:00:00.000Z")
        # Clean pre-Sep-30 unsealed window -> MUST pass!
        assert_no_contaminated_split_window("2026-06-01T00:00:00.000Z", "2026-09-29T23:00:00.000Z", purge_gap_seconds=259200)

    def test_authoritative_monday_report_consumer_rejects_raw_shards_and_verifies_valid_report(self):
        mod = _load_holdout_eval()

        # 1. Raw holdout shard evaluator functions MUST NOT exist in this repository (AGENTS.md Authority)
        self.assertFalse(hasattr(mod, "load_holdout_buckets"))
        self.assertFalse(hasattr(mod, "evaluate_arm"))

        # 2. Raw lakeDir / shard evaluation payloads MUST fail closed
        with self.assertRaises(ValueError):
            mod.consume_authoritative_monday_report({
                "lakeDir": "/tmp/fake-holdout-lake",
                "holdoutStart": "2026-12-22T00:00:00Z",
                "holdoutEnd": "2026-12-23T00:00:00Z",
            })
        self.assertEqual(mod.main(["--lake-dir", "/tmp/fake-holdout-lake"]), 2)

        # 3. Valid authoritative proerror77/monday report passes digest & pre_all_costs verification and strips leakage keys
        valid_report = {
            "producer": "proerror77/monday",
            "reportId": "src:eval:monday-authoritative-r1-h5",
            "title": "Authoritative Monday Funding R1 H5 Inner-Dev Report",
            "studyRef": "gov:study:funding-carry-outerloop-20261223t063011z",
            "splitRef": "src:split:funding-outerloop-20261223t063011z:inner-dev",
            "protocolVersion": "monday.eval.v3.6",
            "evaluatorRole": "independent-evaluator",
            "conclusion": "meets_objectives",
            "metrics": {
                "tradeCount": 15,
                "winRate": 0.6,
                "grossAccountingBasis": "pre_all_costs",
                "grossReturnBps": 48.1104,
                "realizedSlippageBps": 2.0,
                "netReturnBps": 38.1104,
                "meanNetBps": 38.1104,
                "maxDrawdownPct": 0.3464,
                "independentHoldoutSummary": {"mustBeStripped": True},
            },
            "costBreakdown": {
                "venueFeeBps": 8.0,
                "slippageBps": 2.0,
                "totalCostBps": 10.0,
                "coverage": "complete",
            },
            "dataClassification": {"sensitivity": "INTERNAL", "compartments": []},
            "markings": [],
        }
        valid_report["evidenceDigest"] = mod.compute_authoritative_report_digest(valid_report)
        proj = mod.consume_authoritative_monday_report(valid_report)
        self.assertEqual(proj["producer"], "proerror77/monday")
        self.assertEqual(proj["metrics"]["grossAccountingBasis"], "pre_all_costs")
        self.assertEqual(proj["evidenceDigest"], valid_report["evidenceDigest"])
        self.assertNotIn("independentHoldoutSummary", proj["metrics"])

        # 4. Non-Monday producer MUST fail closed
        bad_producer = dict(valid_report, producer="local-script")
        bad_producer["evidenceDigest"] = mod.compute_authoritative_report_digest(bad_producer)
        with self.assertRaises(ValueError):
            mod.consume_authoritative_monday_report(bad_producer)

        # 5. Missing or tampered evidenceDigest MUST fail closed
        tampered = dict(valid_report, evidenceDigest="0" * 64)
        with self.assertRaises(ValueError):
            mod.consume_authoritative_monday_report(tampered)
        missing_digest = {k: v for k, v in valid_report.items() if k != "evidenceDigest"}
        with self.assertRaises(ValueError):
            mod.consume_authoritative_monday_report(missing_digest)

        # 6. Broken pre_all_costs identity MUST fail closed
        bad_cost = json.loads(json.dumps(valid_report))
        bad_cost["metrics"]["grossReturnBps"] = 46.1104  # post_slippage double-deducted gross!
        bad_cost["evidenceDigest"] = mod.compute_authoritative_report_digest(bad_cost)
        with self.assertRaises(ValueError):
            mod.consume_authoritative_monday_report(bad_cost)

        # 7. Authoritative report WITH valid armSummaries MUST pass via tol_bps=eps_bps
        with_arms = json.loads(json.dumps(valid_report))
        with_arms["armSummaries"] = {
            "Arm0_Unguided_Taker_8h": {
                "tradeCount": 119,
                "grossAccountingBasis": "pre_all_costs",
                "grossReturnBps": 49.6024,
                "realizedSlippageBps": 10.5779,
                "meanFeeBps": 21.4790,
                "meanFinancingBps": 0.0,
                "totalCostBps": 32.0569,
                "netReturnBps": 17.5455,
            },
            "H5_PyTorch_GatedMLP_CUDA_Maker_2h": {
                "tradeCount": 15,
                "grossAccountingBasis": "pre_all_costs",
                "grossReturnBps": 48.1104,
                "realizedSlippageBps": 2.0,
                "meanFeeBps": 8.0,
                "meanFinancingBps": 0.0,
                "totalCostBps": 10.0,
                "netReturnBps": 38.1104,
            },
        }
        with_arms["evidenceDigest"] = mod.compute_authoritative_report_digest(with_arms)
        verified_arms = mod.verify_authoritative_monday_report(with_arms)
        self.assertTrue(verified_arms["ok"])
        consumed_arms = mod.consume_authoritative_monday_report(with_arms)
        self.assertEqual(consumed_arms["evidenceDigest"], with_arms["evidenceDigest"])

        # 8. Corrupted armSummaries entry violating preCostGross - slip - fee == net MUST fail closed with ValueError
        bad_arms = json.loads(json.dumps(with_arms))
        bad_arms["armSummaries"]["H5_PyTorch_GatedMLP_CUDA_Maker_2h"]["grossReturnBps"] = 46.1104
        bad_arms["evidenceDigest"] = mod.compute_authoritative_report_digest(bad_arms)
        with self.assertRaises(ValueError):
            mod.verify_authoritative_monday_report(bad_arms)
        with self.assertRaises(ValueError):
            mod.consume_authoritative_monday_report(bad_arms)


if __name__ == "__main__":
    unittest.main()
