#!/usr/bin/env python3
"""Unit tests for single-source-of-truth funding_cost_accounting.py.

Verifies:
  1. Single-trade taker, maker, and hybrid pre-all-costs identity & anti-double-deduction.
  2. Exact reproduction of R1/R2/R4 maker algebraic identities (2.0 bps slip + 8.0 bps fee = 10.0 bps total).
  3. Rejection of corrupted / double-deducted summaries by verify_summary_accounting_identity.
"""
import json
import os
import unittest

from funding_cost_accounting import (
    compute_leg_trade_accounting,
    compute_single_asset_trade_accounting,
    summarize_trades_accounting,
    verify_summary_accounting_identity,
)


class TestFundingCostAccounting(unittest.TestCase):
    def test_taker_trade_identity_and_no_double_deduction(self):
        # Long leg: mid 100.0 -> 100.2, ask_0=100.05, bid_end=100.15 (half-spread 5 bps each side => ~10 bps)
        # Short leg: mid 200.0 -> 200.0, bid_0=199.90, ask_end=200.10 (half-spread 5 bps each side => ~10 bps)
        res = compute_leg_trade_accounting(
            mode="taker",
            acc_disc_bps=45.0,
            mid_l_0=100.0,
            mid_l_end=100.2,
            mid_s_0=200.0,
            mid_s_end=200.0,
            ask_l_0=100.05,
            bid_l_end=100.15,
            bid_s_0=199.90,
            ask_s_end=200.10,
            venue_fee_rt_bps=21.0,
            sum_half_sp_bps=10.0,
        )
        # Simulated taker leg execution PnL: ((100.15 - 100.05)/100.05 + (199.90 - 200.10)/199.90) * 10000
        expected_taker_px = ((100.15 - 100.05) / 100.05 + (199.90 - 200.10) / 199.90) * 10000.0
        expected_net = 45.0 + expected_taker_px - 21.0
        self.assertAlmostEqual(res["net_return_bps"], expected_net, places=6)
        self.assertAlmostEqual(
            res["pre_cost_gross_bps"] - res["realized_slippage_bps"] - res["venue_fee_bps"],
            res["net_return_bps"],
            places=6,
        )
        self.assertAlmostEqual(
            res["realized_slippage_bps"] + res["venue_fee_bps"],
            res["total_cost_bps"],
            places=6,
        )
        # Confirm realized slippage is ~20 bps (actual OB spread crossing), NOT hardcoded 4.0 bps!
        self.assertGreater(res["realized_slippage_bps"], 19.5)
        self.assertLess(res["realized_slippage_bps"], 20.5)
        # Confirm net was NOT double-deducted (would be ~20 bps lower if spread subtracted twice)
        self.assertGreater(res["net_return_bps"], 20.0)

    def test_maker_trade_identity_matches_r1_r2_r4_algebra(self):
        # Reproduce exact R4 H2 Maker identity: pre_cost_gross=16.947, slip=2.0, fee=8.0 -> net=6.947
        res = compute_leg_trade_accounting(
            mode="maker",
            acc_disc_bps=16.947,
            mid_l_0=100.0,
            mid_l_end=100.0,
            mid_s_0=100.0,
            mid_s_end=100.0,
            venue_fee_rt_bps=8.0,
        )
        self.assertAlmostEqual(res["pre_cost_gross_bps"], 16.947, places=6)
        self.assertAlmostEqual(res["realized_slippage_bps"], 2.0, places=6)
        self.assertAlmostEqual(res["venue_fee_bps"], 8.0, places=6)
        self.assertAlmostEqual(res["total_cost_bps"], 10.0, places=6)
        self.assertAlmostEqual(res["net_return_bps"], 6.947, places=6)
        # Stress 2x algebra: net_1x - net_2x == fee_rt + 4.0 == 12.0
        self.assertAlmostEqual(res["net_return_bps"] - res["net_2x_bps"], 12.0, places=6)

        # Reproduce R1 H5 (38.1104) & R2 H5 (45.2257) maker identities
        for pre_gross, expected_net in [(48.1104, 38.1104), (55.2257, 45.2257)]:
            r = compute_leg_trade_accounting(
                mode="maker",
                acc_disc_bps=pre_gross,
                mid_l_0=50.0,
                mid_l_end=50.0,
                mid_s_0=50.0,
                mid_s_end=50.0,
                venue_fee_rt_bps=8.0,
            )
            self.assertAlmostEqual(r["net_return_bps"], expected_net, places=6)
            self.assertAlmostEqual(r["pre_cost_gross_bps"] - r["total_cost_bps"], expected_net, places=6)

    def test_hybrid_trade_identity_long_taker_short_maker(self):
        # Long leg spread = 2 bps half-spread => ~4 bps round-trip crossing + 1.0 bp short maker slip = ~5.0 bps
        res = compute_leg_trade_accounting(
            mode="hybrid",
            acc_disc_bps=92.4871,
            mid_l_0=100.0,
            mid_l_end=100.0,
            mid_s_0=100.0,
            mid_s_end=100.0,
            ask_l_0=100.02,
            bid_l_end=99.98,
            venue_fee_rt_bps=15.1333,
            sp_l_bps=2.0,
        )
        expected_long_spread = ((100.0 - 100.0) / 100.0 - (99.98 - 100.02) / 100.02) * 10000.0
        self.assertAlmostEqual(res["realized_slippage_bps"], expected_long_spread + 1.0, places=6)
        self.assertGreater(res["realized_slippage_bps"], 4.9)
        self.assertAlmostEqual(
            res["pre_cost_gross_bps"] - res["total_cost_bps"],
            res["net_return_bps"],
            places=6,
        )
        # Stress 2x algebra: net_1x - net_2x == fee_rt + sp_l + 2.0
        self.assertAlmostEqual(res["net_return_bps"] - res["net_2x_bps"], 15.1333 + 2.0 + 2.0, places=6)

    def test_summary_and_corrupted_double_deduction_rejected(self):
        t1 = compute_single_asset_trade_accounting(gross_return_bps=30.0, realized_slippage_bps=3.0, venue_fee_bps=4.0)
        t2 = compute_single_asset_trade_accounting(gross_return_bps=10.0, realized_slippage_bps=5.0, venue_fee_bps=4.0)
        t1["symbol"] = "BTCUSDT"
        t2["symbol"] = "ETHUSDT"
        summary = summarize_trades_accounting([t1, t2])
        self.assertEqual(summary["grossAccountingBasis"], "pre_all_costs")
        self.assertAlmostEqual(summary["grossReturnBps"], 20.0, places=4)
        self.assertAlmostEqual(summary["realizedSlippageBps"], 4.0, places=4)
        self.assertAlmostEqual(summary["meanFeeBps"], 4.0, places=4)
        self.assertAlmostEqual(summary["totalCostBps"], 8.0, places=4)
        self.assertAlmostEqual(summary["netReturnBps"], 12.0, places=4)
        self.assertAlmostEqual(summary["maxSingleSymbolShare"], 0.5, places=4)

        # Corrupted double-deducted summary (net subtracted slippage twice!) MUST fail closed
        bad = dict(summary)
        bad["netReturnBps"] = 8.0  # 20 - 8 != 8
        with self.assertRaises(AssertionError):
            verify_summary_accounting_identity(bad)

        # Corrupted legacy v3.5 style mismatch (gross = net + fee, totalCost = fee + slip) MUST fail closed
        legacy_bug = dict(summary)
        legacy_bug["grossReturnBps"] = 16.0  # post-slippage gross mislabelled as pre_all_costs
        with self.assertRaises(AssertionError):
            verify_summary_accounting_identity(legacy_bug)

    def test_restatement_map_tier_separation_in_python(self):
        map_path = os.path.join(os.path.dirname(__file__), "funding-v35-restatement-map.json")
        with open(map_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        self.assertEqual(len(data["reports"]), 8)
        tier_a = [r for r in data["reports"] if r["evidenceTier"] == "bit_for_bit_unsealed_trade_replay"]
        tier_b = [r for r in data["reports"] if r["evidenceTier"] == "unsealed_train_parity_plus_model_algebra_no_sealed_read"]
        self.assertEqual(len(tier_a), 4)
        self.assertEqual(len(tier_b), 4)
        for r in tier_a:
            self.assertIn(r["round"], ("R1", "R2"))
            self.assertLessEqual(r["errorBoundBps"], 1.14e-13)
            self.assertFalse(r["isApproximateSpreadBound"])
        for r in tier_b:
            self.assertIn(r["round"], ("R3", "R4"))
            self.assertEqual(r["provenanceGap"], "per_trade_fill_log_unpersisted_and_inner_dev_overlaps_sealed_holdout")
            if r["round"] == "R4" and r["legMode"] == "maker":
                self.assertTrue(r["exactMakerSlippageIdentity"])
                self.assertFalse(r["isApproximateSpreadBound"])
                self.assertAlmostEqual(r["errorBoundBps"], 1e-4)
            else:
                self.assertTrue(r["isApproximateSpreadBound"])
                self.assertIsNone(r["errorBoundBps"])


if __name__ == "__main__":
    unittest.main()
