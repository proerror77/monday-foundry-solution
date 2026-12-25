#!/usr/bin/env python3
"""Unit tests for quarantine.py and versioned funding-outerloop-holdout-eval.py."""
import importlib.util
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

    def test_fixed_holdout_eval_emits_pre_all_costs_summary(self):
        mod = _load_holdout_eval()
        # Synthetic 2-venue 10h bucket sequence -> verify Arm0 taker & H2 maker emit exact pre_all_costs summary
        bucket_by_u = {}
        t0 = 1766000000  # arbitrary epoch
        for step in range(0, 120):  # 10 hours in 5-min buckets
            b = t0 + step * 300
            nxt_s = b + 1800 if step % 12 < 6 else b + 5400
            nxt_l = b + 21600
            bucket_by_u[b] = {
                "TESTUSDT": {
                    # long leg: low funding, 5 bps half-spread
                    "binance": (99.95, 100.05, 100.0, 100.0, 100.0, 0.2, 1.6, 8.0, 5_000_000.0, nxt_l, float(b)),
                    # short leg: high funding, 6 bps half-spread
                    "bybit": (99.94, 100.06, 100.0, 100.0, 100.0, 4.0, 32.0, 8.0, 5_000_000.0, nxt_s, float(b)),
                }
            }
        sorted_buckets = sorted(bucket_by_u.keys())
        bucket_index = {b: i for i, b in enumerate(sorted_buckets)}
        cands = mod.extract_candidates(bucket_by_u, sorted_buckets, bucket_index, t0, t0 + 110 * 300)
        self.assertGreater(len(cands), 0)

        dummy_model = {
            "scalerMean": [0.0] * 12,
            "scalerStd": [1.0] * 12,
            "ridge": {"weights": [0.0] * 12, "bias": 0.0},
            "mlpEnsemble": [],
            "armConfigs": {"Arm0_Unguided_Taker_8h": {"topKPerCohort": 3}, "H2_PreSettle_PostOnly_Maker_2h": {"topKPerCohort": 3}},
        }
        arm0 = mod.evaluate_arm(cands, "Arm0_Unguided_Taker_8h", dummy_model)
        self.assertEqual(arm0["grossAccountingBasis"], "pre_all_costs")
        self.assertGreater(arm0["tradeCount"], 0)
        # Realized OB spread crossing is ~22 bps (NOT hardcoded 4.0!)
        self.assertGreater(arm0["realizedSlippageBps"], 20.0)
        self.assertAlmostEqual(
            arm0["grossReturnBps"] - arm0["totalCostBps"],
            arm0["netReturnBps"],
            places=3,
        )
        h2 = mod.evaluate_arm(cands, "H2_PreSettle_PostOnly_Maker_2h", dummy_model)
        self.assertEqual(h2["grossAccountingBasis"], "pre_all_costs")
        self.assertGreater(h2["tradeCount"], 0)
        self.assertAlmostEqual(h2["realizedSlippageBps"], 2.0, places=4)
        self.assertAlmostEqual(h2["grossReturnBps"] - h2["totalCostBps"], h2["netReturnBps"], places=3)


if __name__ == "__main__":
    unittest.main()
