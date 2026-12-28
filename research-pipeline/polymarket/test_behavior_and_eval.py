#!/usr/bin/env python3
"""Comprehensive unit tests for Polymarket wallet reverse-engineering, maker fill
calibration, and clean-room prediction evaluation metrics.

IMPORTANT: All inline datasets in this file are SYNTHETIC TEST FIXTURES FOR UNIT
TESTING ONLY. Production CLI and file loader paths are explicitly tested to fail
closed when real data files are missing or empty.
"""
from __future__ import annotations

import json
import math
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

POLYMARKET_DIR = Path(__file__).resolve().parent
if str(POLYMARKET_DIR) not in sys.path:
    sys.path.insert(0, str(POLYMARKET_DIR))

import maker_fill_calibrator as mfc
import prediction_eval_metrics as pem
import wallet_reverse_engineer as wre

SHA256_RE = re.compile(r"^[a-f0-9]{64}$")
ENTITY_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$")
SIGNED_DECIMAL_RE = re.compile(r"^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$")
UTC_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


# ===========================================================================
# 1. Prediction Evaluation Metrics Tests (prediction_eval_metrics.py)
# ===========================================================================

class TestPredictionEvalMetrics(unittest.TestCase):
    def test_polymarket_v2_fee_formula_and_symmetry(self) -> None:
        # Exact f * p * (1 - p)
        self.assertAlmostEqual(pem.polymarket_v2_fee_per_share(0.5, 0.0625), 0.015625, places=12)
        self.assertAlmostEqual(pem.polymarket_v2_fee_per_share(0.2, 0.10), 0.016, places=12)
        self.assertAlmostEqual(pem.polymarket_v2_fee_per_share(0.8, 0.10), 0.016, places=12)
        self.assertAlmostEqual(pem.polymarket_v2_fee_per_share(0.0, 0.25), 0.0, places=12)
        self.assertAlmostEqual(pem.polymarket_v2_fee_per_share(1.0, 0.25), 0.0, places=12)
        self.assertAlmostEqual(pem.polymarket_v2_fee_per_share(0.5, 0.0), 0.0, places=12)

        with self.assertRaises(ValueError):
            pem.polymarket_v2_fee_per_share(-0.01, 0.05)
        with self.assertRaises(ValueError):
            pem.polymarket_v2_fee_per_share(0.5, -0.01)

    def test_brier_and_log_loss_advantage_exact_math(self) -> None:
        # SYNTHETIC TEST FIXTURE — FOR UNIT TESTING ONLY
        preds = [
            {"model_prob": 0.90, "market_prob": 0.70, "outcome": 1},
            {"model_prob": 0.10, "market_prob": 0.30, "outcome": 0},
            {"model_prob": 0.80, "market_prob": 0.60, "outcome": 1},
            {"model_prob": 0.20, "market_prob": 0.40, "outcome": 0},
        ]
        brier = pem.compute_brier_metrics(preds)
        # Expected model brier = (0.01 + 0.01 + 0.04 + 0.04) / 4 = 0.025
        # Expected market brier = (0.09 + 0.09 + 0.16 + 0.16) / 4 = 0.125
        # Cumulative Brier Advantage = market - model = +0.100
        self.assertAlmostEqual(brier["brier_score"], 0.025, places=12)
        self.assertAlmostEqual(brier["market_brier_score"], 0.125, places=12)
        self.assertAlmostEqual(brier["cumulative_brier_advantage"], 0.100, places=12)
        self.assertAlmostEqual(brier["brier_skill_score"], 0.80, places=12)
        self.assertAlmostEqual(brier["brier_advantage_sum"], 0.40, places=12)

        ll = pem.compute_log_loss_metrics(preds)
        exp_model_ll = -(math.log(0.9) + math.log(0.9) + math.log(0.8) + math.log(0.8)) / 4.0
        exp_mkt_ll = -(math.log(0.7) + math.log(0.7) + math.log(0.6) + math.log(0.6)) / 4.0
        self.assertAlmostEqual(ll["log_loss"], exp_model_ll, places=10)
        self.assertAlmostEqual(ll["market_log_loss"], exp_mkt_ll, places=10)
        self.assertAlmostEqual(ll["log_loss_advantage"], exp_mkt_ll - exp_model_ll, places=10)
        self.assertGreater(ll["log_loss_advantage"], 0.0)

        # Worse-than-market model must produce negative advantage
        worse = [{"model_prob": 0.50, "market_prob": 0.90, "outcome": 1}]
        worse_b = pem.compute_brier_metrics(worse)
        self.assertLess(worse_b["cumulative_brier_advantage"], 0.0)
        self.assertAlmostEqual(worse_b["cumulative_brier_advantage"], 0.01 - 0.25, places=12)

    def test_ece_overall_and_by_time_to_expiry(self) -> None:
        # SYNTHETIC TEST FIXTURE — FOR UNIT TESTING ONLY
        # Perfectly calibrated short horizon (<=1d), miscalibrated long horizon (>365d)
        preds = [
            # Short horizon: p=0.80 with 4/5 outcomes=1 -> exact calibration gap 0
            {"model_prob": 0.80, "market_prob": 0.65, "outcome": 1, "horizon_days": 0.5},
            {"model_prob": 0.80, "market_prob": 0.65, "outcome": 1, "horizon_days": 0.5},
            {"model_prob": 0.80, "market_prob": 0.65, "outcome": 1, "horizon_days": 0.5},
            {"model_prob": 0.80, "market_prob": 0.65, "outcome": 1, "horizon_days": 0.5},
            {"model_prob": 0.80, "market_prob": 0.65, "outcome": 0, "horizon_days": 0.5},
            # Long horizon (>365d): p=0.90 with 1/2 outcomes=1 -> gap |0.90 - 0.50| = 0.40
            {"model_prob": 0.90, "market_prob": 0.55, "outcome": 1, "horizon_days": 683.0},
            {"model_prob": 0.90, "market_prob": 0.55, "outcome": 0, "horizon_days": 683.0},
        ]
        ece = pem.compute_ece(preds, num_bins=10)
        self.assertIn("<=1d", ece["by_time_to_expiry"])
        self.assertIn(">365d", ece["by_time_to_expiry"])
        self.assertAlmostEqual(ece["by_time_to_expiry"]["<=1d"]["ece"], 0.0, places=12)
        self.assertAlmostEqual(ece["by_time_to_expiry"][">365d"]["ece"], 0.40, places=12)
        # Overall weighted ECE = (5/7)*0.0 + (2/7)*0.40 = 0.8 / 7
        self.assertAlmostEqual(ece["ece"], 0.8 / 7.0, places=12)

    def test_annualized_excess_return_v2_fee_and_683d_lockup_hurdle(self) -> None:
        # SYNTHETIC TEST FIXTURE — FOR UNIT TESTING ONLY
        # Case A: 683-day longshot/favorite contract earning +6% total return (buy 0.94 -> 1.00)
        # locks capital for 1.87 years -> annualized net ~341 bps < 4.5% T-bill hurdle -> negative excess!
        long_trade = [
            {
                "side": "BUY_YES",
                "entry_price": 0.94,
                "outcome": 1.0,
                "shares": 100.0,
                "horizon_days": 683.0,
                "is_maker": True,
            }
        ]
        res_long = pem.compute_annualized_excess_return(long_trade, risk_free_rate=0.045, compounding="compound")
        self.assertAlmostEqual(res_long["total_fee_usd"], 0.0, places=12)
        self.assertAlmostEqual(res_long["total_net_pnl_usd"], 6.0, places=12)
        self.assertFalse(res_long["beats_rf_hurdle"])
        self.assertLess(res_long["annualized_excess_return_bps"], 0.0)
        self.assertAlmostEqual(
            res_long["annualized_net_return_bps"] - res_long["effective_rf_hurdle_bps"],
            res_long["annualized_excess_return_bps"],
            places=8,
        )

        # Case B: Taker trade incurring Polymarket V2 fee f * p * (1 - p) on 365-day horizon
        taker_trade = [
            {
                "side": "BUY_YES",
                "entry_price": 0.50,
                "outcome": 1.0,
                "shares": 100.0,
                "horizon_days": 365.0,
                "is_maker": False,
                "fee_coeff": 0.10,  # fee/share = 0.10 * 0.5 * 0.5 = 0.025 -> $2.50 total fee
            }
        ]
        res_taker = pem.compute_annualized_excess_return(taker_trade, risk_free_rate=0.05, compounding="compound")
        self.assertAlmostEqual(res_taker["total_gross_pnl_usd"], 50.0, places=12)
        self.assertAlmostEqual(res_taker["total_fee_usd"], 2.50, places=12)
        self.assertAlmostEqual(res_taker["total_net_pnl_usd"], 47.50, places=12)
        # Capital = 50.0, T = 1.0 yr -> ann_net = 47.5 / 50 = 9500 bps, rf = 500 bps -> excess = 9000 bps
        self.assertAlmostEqual(res_taker["effective_rf_hurdle_bps"], 500.0, places=8)
        self.assertAlmostEqual(res_taker["annualized_excess_return_bps"], 9000.0, places=8)
        self.assertTrue(res_taker["beats_rf_hurdle"])

    def test_neg_risk_simplex_drift_and_projection(self) -> None:
        # SYNTHETIC TEST FIXTURE — FOR UNIT TESTING ONLY
        # Independently calibrated 10-way longshots break simplex sum != 1.0
        events = [
            {
                "event_id": "evt_coherent",
                "model_probs": [0.50, 0.30, 0.20],
                "market_probs": [0.52, 0.31, 0.21],
            },
            {
                "event_id": "evt_flb_incoherent",
                "model_probs": [0.06] * 10,  # sum = 0.60, drift = -0.40!
                "market_probs": [0.105] * 10,  # sum = 1.05, overround +0.05
            },
        ]
        res = pem.compute_neg_risk_simplex_drift(events, tolerance=0.02)
        self.assertEqual(res["event_count"], 2)
        self.assertEqual(res["incoherent_event_count"], 1)
        self.assertFalse(res["coherence_gate_passed"])
        self.assertAlmostEqual(res["max_abs_model_drift"], 0.40, places=10)
        self.assertAlmostEqual(res["mean_abs_model_drift"], 0.20, places=10)

        # Projecting onto simplex restores exact sum == 1.0
        projected = pem.project_to_probability_simplex([0.06] * 10)
        self.assertAlmostEqual(sum(projected), 1.0, places=12)
        self.assertTrue(all(p >= 0.0 for p in projected))

    def test_maker_queue_sensitivity_asymmetric_degradation(self) -> None:
        # SYNTHETIC TEST FIXTURE — FOR UNIT TESTING ONLY
        # 6 winning fills (+10 USD each) and 4 toxic losing fills (-10 USD each) -> baseline +20 USD
        trades = [
            {"side": "BUY_YES", "entry_price": 0.50, "exit_price": 0.60, "shares": 100.0, "horizon_days": 1.0, "is_maker": True}
            for _ in range(6)
        ] + [
            {"side": "BUY_YES", "entry_price": 0.50, "exit_price": 0.40, "shares": 100.0, "horizon_days": 1.0, "is_maker": True}
            for _ in range(4)
        ]
        # Asymmetric adverse retention alpha = 0.5:
        # E[pnl(h)] = h * 60 + (h + 0.5*(1-h)) * (-40) = h * 40 - 20 -> breakeven at h* = 0.50!
        sens = pem.compute_maker_queue_sensitivity(
            trades,
            haircuts=(1.0, 0.75, 0.50, 0.25, 0.10),
            adverse_retention_factor=0.5,
            risk_free_rate=0.0,
        )
        self.assertAlmostEqual(sens["baseline_net_pnl_usd"], 20.0, places=10)
        self.assertAlmostEqual(sens["breakeven_fill_haircut"], 0.50, places=10)
        by_h = {s["fill_haircut"]: s for s in sens["scenarios"]}
        self.assertAlmostEqual(by_h[0.50]["expected_net_pnl_usd"], 0.0, places=10)
        self.assertLess(by_h[0.25]["expected_net_pnl_usd"], 0.0)
        self.assertGreater(by_h[1.0]["expected_sharpe"], by_h[0.75]["expected_sharpe"])

    def test_monday_v3_evaluation_report_and_decision_observation_schema(self) -> None:
        # SYNTHETIC TEST FIXTURE — FOR UNIT TESTING ONLY
        preds = [
            {"model_prob": 0.85, "market_prob": 0.70, "outcome": 1, "horizon_days": 10.0},
            {"model_prob": 0.15, "market_prob": 0.30, "outcome": 0, "horizon_days": 10.0},
            {"model_prob": 0.75, "market_prob": 0.60, "outcome": 1, "horizon_days": 45.0},
            {"model_prob": 0.25, "market_prob": 0.40, "outcome": 0, "horizon_days": 45.0},
        ]
        trades = [
            {"side": "BUY_YES", "entry_price": 0.65, "outcome": 1.0, "shares": 100.0, "horizon_days": 10.0, "is_maker": True},
            {"side": "SELL_YES", "entry_price": 0.35, "outcome": 0.0, "shares": 100.0, "horizon_days": 10.0, "is_maker": True},
        ]
        events = [{"event_id": "evt_1", "model_probs": [0.60, 0.25, 0.15], "market_probs": [0.62, 0.25, 0.16]}]

        ev = pem.evaluate_prediction_strategy(
            predictions=preds,
            trades=trades,
            neg_risk_events=events,
            evaluated_at="2026-12-28T02:00:00Z",
        )
        self.assertFalse(ev["executable"])
        self.assertRegex(ev["evidenceDigest"], SHA256_RE)

        report = pem.build_evaluation_report_prediction_metrics(
            ev,
            study_id="gov:study:pm-flb-calibration-v1",
            split_id="gov:split:pm-inner-dev-v1",
        )
        self.assertFalse(report["executable"])
        self.assertEqual(report["conclusion"], "meets_objectives")
        self.assertRegex(report["reportId"], ENTITY_KEY_RE)
        self.assertRegex(report["evidenceDigest"], SHA256_RE)
        self.assertRegex(report["knownAt"], UTC_TS_RE)
        self.assertRegex(report["metrics"]["netPnl"], SIGNED_DECIMAL_RE)
        # MondayV3 verifyEvaluationCostIdentityGuard / Query parity:
        # gross - totalCost == net AND sum(costBreakdown components) == totalCost (nonzero r_f stays in predictionMetrics!)
        cb = report["costBreakdown"]
        self.assertEqual(cb["coverage"], "complete")
        self.assertEqual(cb["financingBps"], 0.0)
        comp_sum = (
            cb["venueFeeBps"]
            + cb["networkFeeBps"]
            + cb["slippageBps"]
            + cb["financingBps"]
            + cb["rebalanceAmortizedBps"]
        )
        self.assertAlmostEqual(comp_sum, cb["totalCostBps"], places=8)
        self.assertAlmostEqual(
            report["metrics"]["grossReturnBps"] - cb["totalCostBps"],
            report["metrics"]["netReturnBps"],
            places=8,
        )
        self.assertAlmostEqual(report["metrics"]["realizedSlippageBps"], cb["slippageBps"], places=8)
        # Verify predictionMetrics strictly matches MondayV3 v3.12.0 PredictionMetricsSpec scalar schema
        expected_spec_keys = {
            "brierScore",
            "marketBrierScore",
            "cumulativeBrierAdvantage",
            "logLoss",
            "logLossAdvantage",
            "ece",
            "annualizedExcessReturnBps",
            "riskFreeRatePct",
            "negRiskSimplexDrift",
            "makerQueueSensitivityBps",
            "sampleCount",
        }
        self.assertEqual(set(report["predictionMetrics"].keys()), expected_spec_keys)
        for val in report["predictionMetrics"].values():
            self.assertIsInstance(val, (int, float))
        self.assertAlmostEqual(report["predictionMetrics"]["riskFreeRatePct"], 4.5, places=8)
        detail = json.loads(report["predictionMetricsJson"])
        self.assertIn("eceByTimeToExpiry", detail)
        self.assertIn("makerQueueScenarios", detail)
        self.assertLessEqual(len(report["predictionMetricsJson"]), 32768)

        # Hard §7.3 airgap: executable=True must raise
        with self.assertRaises(ValueError):
            pem.build_evaluation_report_prediction_metrics(ev, executable=True)

        obs = pem.build_decision_observation_payload(
            ev,
            decision_id="gov:decision:pm-eval-001",
            study_id="gov:study:pm-flb-calibration-v1",
            evaluation_report_id=report["reportId"],
        )
        self.assertEqual(obs["observationDomain"], "research_evaluation")
        self.assertFalse(obs["executable"])
        self.assertIn("cumulativeBrierAdvantage", obs["metrics"])
        self.assertIn("annualizedExcessReturnBps", obs["metrics"])

    def test_prediction_eval_cli_fails_closed_on_missing_input(self) -> None:
        with self.assertRaises(FileNotFoundError):
            pem.load_records_fail_closed("/nonexistent/path/to/real_predictions.parquet")

        proc = subprocess.run(
            [sys.executable, str(POLYMARKET_DIR / "prediction_eval_metrics.py"), "--predictions", "/nonexistent/missing.json"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(proc.returncode, 0)


# ===========================================================================
# 2. Maker Fill & Adverse-Selection Calibrator Tests (maker_fill_calibrator.py)
# ===========================================================================

class TestMakerFillCalibrator(unittest.TestCase):
    def _build_synthetic_quotes(self, *, toxic: bool) -> list[dict]:
        # SYNTHETIC TEST FIXTURE — FOR UNIT TESTING ONLY
        quotes = []
        for i in range(60):
            # Shallow queue fills frequently, deep queue fills rarely
            shallow = (i % 2 == 0)
            queue_depth = 200.0 if shallow else 8000.0
            tte_sec = 120.0 if (i % 3 == 0) else 2400.0
            price = 0.50 if (i % 4 != 0) else 0.20
            side = "BUY" if (i % 2 == 0) else "SELL"
            filled = shallow or (i % 5 == 0)
            lat_ms = (1500.0 + i * 25.0) if shallow else (14000.0 + i * 50.0)
            # Construct markouts: favorable if not toxic, adverse if toxic
            sign = 1.0 if side == "BUY" else -1.0
            drift_5s = (-0.008 if toxic else 0.004) * sign
            drift_15s = (-0.014 if toxic else 0.006) * sign
            drift_60s = (-0.025 if toxic else 0.010) * sign
            drift_300s = (-0.035 if toxic else 0.012) * sign
            settle = (0.0 if (side == "BUY") else 1.0) if (toxic and i % 4 != 0) else (1.0 if side == "BUY" else 0.0)
            quotes.append({
                "price": price,
                "side": side,
                "queue_depth_usd": queue_depth,
                "time_to_expiry_sec": tte_sec,
                "filled": filled,
                "fill_latency_ms": lat_ms if filled else None,
                "active_duration_ms": lat_ms if filled else 30000.0,
                "half_spread_bps": 40.0,
                "size_usd": 100.0,
                "mid_5s": min(max(price + drift_5s, 0.01), 0.99),
                "mid_15s": min(max(price + drift_15s, 0.01), 0.99),
                "mid_60s": min(max(price + drift_60s, 0.01), 0.99),
                "mid_300s": min(max(price + drift_300s, 0.01), 0.99),
                "settlement_price": settle,
                "timestamp": f"2026-12-20T00:{i:02d}:00Z",
            })
        return quotes

    def test_fill_prob_calibration_and_healthy_maker_gate_pass(self) -> None:
        quotes = self._build_synthetic_quotes(toxic=False)
        cal = mfc.calibrate_maker_fill_model(quotes, calibrated_at="2026-12-28T02:00:00Z")

        self.assertFalse(cal["executable"])
        self.assertRegex(cal["evidenceDigest"], SHA256_RE)
        self.assertTrue(cal["adverseSelectionGate"]["passed"])
        self.assertEqual(cal["adverseSelectionGate"]["verdict"], "pass")

        # Shallow queue should yield strictly higher predicted fill probability than deep queue
        p_shallow = mfc.predict_fill_probability(cal, price=0.50, queue_depth_usd=150.0, time_to_expiry_sec=300.0)
        p_deep = mfc.predict_fill_probability(cal, price=0.50, queue_depth_usd=10000.0, time_to_expiry_sec=300.0)
        self.assertGreater(p_shallow, p_deep)
        self.assertTrue(0.0 < p_deep < p_shallow < 1.0)

        lat_shallow = mfc.predict_expected_latency_ms(cal, price=0.50, queue_depth_usd=200.0, time_to_expiry_sec=120.0)
        lat_deep = mfc.predict_expected_latency_ms(cal, price=0.50, queue_depth_usd=8000.0, time_to_expiry_sec=2400.0)
        self.assertIsNotNone(lat_shallow)
        self.assertIsNotNone(lat_deep)
        self.assertLess(lat_shallow, lat_deep)

        # Verify all +5s/+15s/+60s/+300s and settlement markouts present & positive
        by_h = cal["adverseSelectionMarkouts"]["by_horizon"]
        for hk in ("5s", "15s", "60s", "300s"):
            self.assertIn(hk, by_h)
            self.assertGreater(by_h[hk]["volume_weighted_markout_bps"], 0.0)
        self.assertGreater(cal["adverseSelectionMarkouts"]["settlement"]["volume_weighted_markout_bps"], 0.0)

    def test_zero_fee_maker_adverse_selection_gate_rejects_toxic_flow(self) -> None:
        toxic_quotes = self._build_synthetic_quotes(toxic=True)
        cal = mfc.calibrate_maker_fill_model(toxic_quotes, calibrated_at="2026-12-28T02:00:00Z")

        gate = cal["adverseSelectionGate"]
        self.assertFalse(gate["passed"])
        self.assertEqual(gate["verdict"], "reject_adverse_selection")
        self.assertLess(gate["net_expected_maker_edge_bps"], 0.0)
        self.assertIn(gate["recommended_toxicity_guard_mode"], ("pull_quotes", "halt_mandate"))
        self.assertTrue(any("negative_maker_markout" in c for c in gate["failed_checks"]))

    def test_insufficient_samples_fails_closed_and_cold_backflow_schema(self) -> None:
        # SYNTHETIC TEST FIXTURE — FOR UNIT TESTING ONLY
        small = self._build_synthetic_quotes(toxic=False)[:5]
        cal = mfc.calibrate_maker_fill_model(small, min_filled_samples=20, calibrated_at="2026-12-28T02:00:00Z")
        self.assertFalse(cal["adverseSelectionGate"]["passed"])
        self.assertEqual(cal["adverseSelectionGate"]["verdict"], "reject_insufficient_samples")

        artifact = mfc.build_cold_backflow_artifact(
            cal,
            mandate_id="gov:mandate:pm-maker-paper-01",
            decision_id="gov:decision:pm-maker-01",
            environment="paper",
        )
        self.assertFalse(artifact["executable"])
        telem = artifact["executionTelemetry"]
        self.assertFalse(telem["executable"])
        self.assertRegex(telem["telemetryId"], ENTITY_KEY_RE)
        self.assertRegex(telem["evidenceDigest"], SHA256_RE)
        self.assertRegex(telem["markouts"]["markout16sBps"], SIGNED_DECIMAL_RE)
        self.assertEqual(artifact["decisionObservation"]["observationDomain"], "research_evaluation")

        with self.assertRaises(ValueError):
            mfc.build_cold_backflow_artifact(cal, mandate_id="gov:mandate:pm-1", executable=True)

    def test_sparse_markout_samples_rejected_even_when_filled_count_exceeds_minimum(self) -> None:
        # SYNTHETIC TEST FIXTURE — FOR UNIT TESTING ONLY
        # 100 filled quotes where only 1 has a favorable 60s post-fill reference -> MUST fail closed!
        sparse = [
            {
                "price": 0.50,
                "side": "BUY",
                "queue_depth_usd": 200.0,
                "time_to_expiry_sec": 300.0,
                "filled": True,
                "fill_latency_ms": 1000.0,
                "half_spread_bps": 40.0,
                "size_usd": 100.0,
                **({"mid_60s": 0.52} if i == 0 else {}),
                "timestamp": f"2026-12-20T01:{i % 60:02d}:{i // 60:02d}Z",
            }
            for i in range(100)
        ]
        cal = mfc.calibrate_maker_fill_model(sparse, min_filled_samples=20, calibrated_at="2026-12-28T02:00:00Z")
        gate = cal["adverseSelectionGate"]
        self.assertFalse(gate["passed"])
        self.assertEqual(gate["verdict"], "reject_insufficient_samples")
        self.assertEqual(gate["primary_markout_sample_count"], 1)
        self.assertTrue(any(c.startswith("insufficient_markout_samples_60s:1<20") for c in gate["failed_checks"]))

    def test_maker_calibrator_fails_closed_on_missing_file(self) -> None:
        with self.assertRaises(FileNotFoundError):
            mfc.load_quotes_fail_closed("/nonexistent/maker_quotes.parquet")

        proc = subprocess.run(
            [sys.executable, str(POLYMARKET_DIR / "maker_fill_calibrator.py"), "--quotes", "/nonexistent/quotes.json"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(proc.returncode, 0)


# ===========================================================================
# 3. Wallet Reverse-Engineering Tests (wallet_reverse_engineer.py)
# ===========================================================================

class TestWalletReverseEngineer(unittest.TestCase):
    def _build_synthetic_sii_fixtures(self) -> tuple[list[dict], list[dict]]:
        # SYNTHETIC TEST FIXTURE — FOR UNIT TESTING ONLY
        wallet = "0xab12cd34ef567890ab12cd34ef567890ab12cd34"
        base_ts = 1766000000  # Dec 2025 UTC epoch
        markets = [
            {
                "id": "mkt_btc_15m_1",
                "condition_id": "cond_1",
                "question": "BTC Up or Down 15m window #1",
                "slug": "btc-up-or-down-15m-1",
                "category": "crypto",
                "token1": "tok_up_1",
                "token2": "tok_dn_1",
                "created_at": base_ts - 600,
                "end_date": base_ts + 300,
                "resolved_at": base_ts + 305,
                "winning_outcome": "Yes",
            },
            {
                "id": "mkt_btc_15m_2",
                "condition_id": "cond_2",
                "question": "BTC Up or Down 15m window #2",
                "slug": "btc-up-or-down-15m-2",
                "category": "crypto",
                "token1": "tok_up_2",
                "token2": "tok_dn_2",
                "created_at": base_ts + 600,
                "end_date": base_ts + 1500,
                "resolved_at": base_ts + 1505,
                "winning_outcome": "No",
            },
            {
                "id": "mkt_eth_15m_3",
                "condition_id": "cond_3",
                "question": "ETH Up or Down 15m window #3",
                "slug": "eth-up-or-down-15m-3",
                "category": "crypto",
                "token1": "tok_up_3",
                "token2": "tok_dn_3",
                "created_at": base_ts + 1800,
                "end_date": base_ts + 2700,
                "resolved_at": base_ts + 2705,
                "winning_outcome": "Yes",
            },
            {
                "id": "mkt_pol_loss",
                "condition_id": "cond_4",
                "question": "Will candidate X win special election?",
                "slug": "candidate-x-special-election",
                "category": "politics",
                "token1": "tok_yes_4",
                "token2": "tok_no_4",
                "created_at": base_ts - 86400,
                "end_date": base_ts + 4000,
                "resolved_at": base_ts + 4010,
                "winning_outcome": "No",
            },
        ]

        fills = [
            # Market 1: Complete set arb: bid_up=0.47, bid_dn=0.49 -> sum=0.96, 100 shares -> locked +$4.00
            {"user": wallet, "market_id": "mkt_btc_15m_1", "token_id": "tok_up_1", "side": "BUY", "role": "maker", "price": 0.47, "shares": 100.0, "timestamp": base_ts + 10},
            {"user": wallet, "market_id": "mkt_btc_15m_1", "token_id": "tok_dn_1", "side": "BUY", "role": "maker", "price": 0.49, "shares": 100.0, "timestamp": base_ts + 22},
            # Market 2: Complete set arb: bid_up=0.45, bid_dn=0.51 -> sum=0.96, 150 shares -> locked +$6.00
            {"user": wallet, "market_id": "mkt_btc_15m_2", "token_id": "tok_up_2", "side": "BUY", "role": "maker", "price": 0.45, "shares": 150.0, "timestamp": base_ts + 920},
            {"user": wallet, "market_id": "mkt_btc_15m_2", "token_id": "tok_dn_2", "side": "BUY", "role": "maker", "price": 0.51, "shares": 150.0, "timestamp": base_ts + 935},
            # Market 3: Overpriced two-sided buy: bid_up=0.52, bid_dn=0.51 -> sum=1.03 (NOT complete set arb!)
            {"user": wallet, "market_id": "mkt_eth_15m_3", "token_id": "tok_up_3", "side": "BUY", "role": "taker", "price": 0.52, "shares": 50.0, "timestamp": base_ts + 2100},
            {"user": wallet, "market_id": "mkt_eth_15m_3", "token_id": "tok_dn_3", "side": "BUY", "role": "taker", "price": 0.51, "shares": 50.0, "timestamp": base_ts + 2110},
            # Market 4: Directional losing trade on politics (buy YES at 0.40, resolves NO -> -$20.00)
            {"user": wallet, "market_id": "mkt_pol_loss", "token_id": "tok_yes_4", "side": "BUY", "role": "taker", "price": 0.40, "shares": 50.0, "timestamp": base_ts + 3000},
            # Unrelated wallet noise row (must be filtered out)
            {"user": "0x9999999999999999999999999999999999999999", "market_id": "mkt_btc_15m_1", "token_id": "tok_up_1", "side": "BUY", "role": "taker", "price": 0.10, "shares": 9999.0, "timestamp": base_ts + 15},
        ]
        return fills, markets

    def test_complete_set_detector_and_duckdb_sql_builder(self) -> None:
        fills, markets = self._build_synthetic_sii_fixtures()
        wallet = "0xab12cd34ef567890ab12cd34ef567890ab12cd34"

        cs = wre.detect_complete_sets(fills, markets, wallet_address=wallet, fee_buffer=0.005, pair_window_sec=900)
        self.assertEqual(cs["detected_pair_count"], 2)
        self.assertEqual(cs["two_sided_buy_windows"], 3)
        self.assertAlmostEqual(cs["total_matched_shares"], 250.0, places=8)
        # Gross locked = 100*0.04 + 150*0.04 = 10.0; net locked after 0.005 buffer = 250*0.035 = 8.75
        self.assertAlmostEqual(cs["total_locked_gross_profit_usd"], 10.0, places=8)
        self.assertAlmostEqual(cs["total_locked_net_profit_usd"], 8.75, places=8)
        self.assertAlmostEqual(cs["mean_combined_cost"], 0.96, places=8)
        self.assertAlmostEqual(cs["mean_net_edge_bps"], 350.0, places=6)

        # Clean-room DuckDB SQL contains read_parquet and ZERO ClickHouse/Redpanda/Java syntax
        sql = wre.build_duckdb_complete_sets_sql("users.parquet", "markets.parquet", wallet_address=wallet, fee_buffer=0.01)
        self.assertIn("read_parquet('users.parquet')", sql)
        self.assertIn("read_parquet('markets.parquet')", sql)
        self.assertNotIn("MergeTree", sql)
        self.assertNotIn("clickhouse", sql.lower())

    def test_trader_behavioral_profile_and_exact_pnl_reconciliation(self) -> None:
        fills, markets = self._build_synthetic_sii_fixtures()
        wallet = "0xab12cd34ef567890ab12cd34ef567890ab12cd34"

        prof = wre.profile_trader_behavior(fills, markets, wallet_address=wallet, pair_window_sec=900)
        self.assertEqual(prof["trade_count"], 7)
        self.assertEqual(prof["distinct_markets"], 4)
        self.assertEqual(prof["archetype"], "complete_set_maker_arb")
        self.assertAlmostEqual(prof["maker_taker_profile"]["maker_trade_ratio"], 4.0 / 7.0, places=8)
        self.assertEqual(prof["category_concentration"]["top_category"], "crypto")
        self.assertTrue(prof["short_horizon_up_down_focus"]["is_short_horizon_specialist"])

        # Exact PnL reconciliation:
        # mkt_1 = +4.0, mkt_2 = +6.0, mkt_3 = 50*(1-0.52) + 50*(0-0.51) = -1.5, mkt_4 = -20.0
        # Total realized PnL = +4 + 6 - 1.5 - 20 = -11.5; peak = +10.0, trough = -11.5 -> max_dd = 21.5
        perf = prof["performance_and_tail_risk"]
        self.assertEqual(perf["resolved_market_count"], 4)
        self.assertEqual(perf["winning_market_count"], 2)
        self.assertEqual(perf["losing_market_count"], 2)
        self.assertAlmostEqual(perf["win_rate"], 0.50, places=8)
        self.assertAlmostEqual(perf["total_realized_pnl_usd"], -11.5, places=8)
        self.assertAlmostEqual(perf["max_drawdown_usd"], 21.5, places=8)
        self.assertAlmostEqual(perf["top1_pnl_share"], 0.60, places=8)
        self.assertIsNotNone(prof["holding_time_distribution"]["median_sec"])

    def test_numeric_zero_and_false_winning_outcomes_reconcile_as_dn_no(self) -> None:
        # SYNTHETIC TEST FIXTURE — FOR UNIT TESTING ONLY
        wallet = "0xab12cd34ef567890ab12cd34ef567890ab12cd34"
        fills = [
            {"user": wallet, "market_id": "m_zero", "outcome": 1, "side": "BUY", "role": "taker", "price": 0.60, "shares": 100.0, "timestamp": 1766000010},
        ]
        for raw_no in (0, False, "0", "No"):
            markets = [
                {
                    "id": "m_zero",
                    "question": "Numeric zero / boolean false resolution test",
                    "category": "politics",
                    "end_date": 1766000500,
                    "resolved_at": 1766000505,
                    "winning_outcome": raw_no,
                }
            ]
            prof = wre.profile_trader_behavior(fills, markets, wallet_address=wallet)
            perf = prof["performance_and_tail_risk"]
            self.assertEqual(perf["resolved_market_count"], 1, f"raw_no={raw_no!r}")
            self.assertAlmostEqual(perf["total_realized_pnl_usd"], -60.0, places=8, msg=f"raw_no={raw_no!r}")

        # Also verify raw_outcome=0 / False directly on fill leg normalization -> DN_NO
        self.assertEqual(wre._normalize_outcome_leg(0, None, None), "DN_NO")
        self.assertEqual(wre._normalize_outcome_leg(False, None, None), "DN_NO")
        self.assertEqual(wre._normalize_outcome_leg(0.0, None, None), "DN_NO")
        self.assertEqual(wre._normalize_outcome_leg(1, None, None), "UP_YES")
        self.assertEqual(wre._normalize_outcome_leg(True, None, None), "UP_YES")
        self.assertEqual(wre._normalize_outcome_leg(None, None, None), "UNKNOWN")

    def test_replication_similarity_identity_vs_divergence(self) -> None:
        fills, markets = self._build_synthetic_sii_fixtures()
        wallet = "0xab12cd34ef567890ab12cd34ef567890ab12cd34"
        target_only = [f for f in fills if f["user"] == wallet]

        # Self-replication must score 1.0 identically
        same = wre.compute_replication_similarity(target_only, fills, markets=markets, target_wallet=wallet)
        self.assertAlmostEqual(same["replication_score"], 1.0, places=10)
        self.assertAlmostEqual(same["axes"]["price_buckets"]["tvd"], 0.0, places=10)
        self.assertAlmostEqual(same["axes"]["timing_to_expiry"]["tvd"], 0.0, places=10)
        self.assertAlmostEqual(same["axes"]["side_balance"]["tvd"], 0.0, places=10)

        # Completely divergent strategy (SELL at extreme 0.95 price, long TTE) scores near 0
        divergent = [
            {"market_id": "mkt_pol_loss", "token_id": "tok_no_4", "side": "SELL", "price": 0.95, "shares": 100.0, "timestamp": 1766000010, "time_to_expiry_sec": 200000.0},
            {"market_id": "mkt_pol_loss", "token_id": "tok_no_4", "side": "SELL", "price": 0.96, "shares": 100.0, "timestamp": 1766000020, "time_to_expiry_sec": 250000.0},
        ]
        diff = wre.compute_replication_similarity(divergent, fills, markets=markets, target_wallet=wallet)
        self.assertLess(diff["replication_score"], 0.10)
        self.assertAlmostEqual(diff["axes"]["side_balance"]["similarity"], 0.0, places=10)

    def test_monday_v3_evidence_bundle_governance_invariants(self) -> None:
        fills, markets = self._build_synthetic_sii_fixtures()
        wallet = "0xab12cd34ef567890ab12cd34ef567890ab12cd34"

        cs = wre.detect_complete_sets(fills, markets, wallet_address=wallet)
        prof = wre.profile_trader_behavior(fills, markets, wallet_address=wallet)
        rep = wre.compute_replication_similarity(
            [f for f in fills if f["user"] == wallet],
            fills,
            markets=markets,
            target_wallet=wallet,
        )
        bundle = wre.build_monday_v3_evidence_bundle(
            trader_profile=prof,
            complete_sets=cs,
            replication=rep,
            known_at="2026-12-28T02:00:00Z",
        )

        # Airgap & anti-copy-trading invariants
        self.assertFalse(bundle["executable"])
        self.assertTrue(bundle["copyTradingProhibited"])
        self.assertFalse(bundle["studyHypothesis"]["executable"])
        self.assertFalse(bundle["factorCandidate"]["executable"])
        self.assertRegex(bundle["evidenceDigest"], SHA256_RE)
        self.assertRegex(bundle["studyHypothesis"]["studyId"], ENTITY_KEY_RE)
        self.assertRegex(bundle["factorCandidate"]["factorId"], ENTITY_KEY_RE)
        self.assertRegex(bundle["factorCandidate"]["canonicalDefinitionDigest"], SHA256_RE)
        self.assertRegex(bundle["learningDirectiveCandidate"]["directiveId"], ENTITY_KEY_RE)

        # Zero raw fill rows inside Ontology bundle
        serialized = json.dumps(bundle)
        self.assertNotIn("tok_up_1", serialized)
        self.assertNotIn("mkt_btc_15m_1", serialized)

        # Reject executable=True
        with self.assertRaises(ValueError):
            wre.build_monday_v3_evidence_bundle(trader_profile=prof, complete_sets=cs, executable=True)

        # Deterministic SHA-256 digest across repeated runs
        bundle_2 = wre.build_monday_v3_evidence_bundle(
            trader_profile=prof,
            complete_sets=cs,
            replication=rep,
            known_at="2026-12-28T02:00:00Z",
        )
        self.assertEqual(bundle["evidenceDigest"], bundle_2["evidenceDigest"])

    def test_trades_schema_maker_taker_inference_and_taker_v2_fee_complete_sets(self) -> None:
        # SYNTHETIC TEST FIXTURE — FOR UNIT TESTING ONLY
        wallet = "0x1111222233334444555566667777888899990000"
        other = "0xaaaa1111bbbb2222cccc3333dddd4444eeee5555"
        markets = [
            {
                "id": "mkt_1",
                "question": "ETH Up or Down 15m",
                "category": "crypto",
                "token1": "t_up",
                "token2": "t_dn",
                "end_date": 1766001000,
                "resolved_at": 1766001005,
                "winning_outcome": "Yes",
            }
        ]
        # SII trades.parquet style rows using maker/taker columns instead of user/role
        # bid_up=0.49, bid_dn=0.49 -> sum=0.98 (gross edge 200 bps), plus round-trip sell
        trades_rows = [
            {"maker": wallet, "taker": other, "market_id": "mkt_1", "token_id": "t_up", "side": "BUY", "price": 0.49, "shares": 100.0, "timestamp": 1766000100},
            {"maker": other, "taker": wallet, "market_id": "mkt_1", "token_id": "t_dn", "side": "BUY", "price": 0.49, "shares": 100.0, "timestamp": 1766000110},
            {"maker": wallet, "taker": other, "market_id": "mkt_1", "token_id": "t_up", "side": "SELL", "price": 0.55, "shares": 40.0, "timestamp": 1766000250},
        ]
        # Zero fee -> detected complete set
        cs_maker = wre.detect_complete_sets(trades_rows, markets, wallet_address=wallet, taker_fee_coeff=0.0)
        self.assertEqual(cs_maker["detected_pair_count"], 1)
        # Taker fee coeff=0.0625 -> v2 fee per leg = 0.0625*0.49*0.51 = 0.01561875 -> both legs 0.0312375 > 0.02 edge!
        cs_taker = wre.detect_complete_sets(trades_rows, markets, wallet_address=wallet, taker_fee_coeff=0.0625)
        self.assertEqual(cs_taker["detected_pair_count"], 0)

        prof = wre.profile_trader_behavior(trades_rows, markets, wallet_address=wallet)
        self.assertEqual(prof["maker_taker_profile"]["maker_trade_count"], 2)
        self.assertEqual(prof["maker_taker_profile"]["taker_trade_count"], 1)
        self.assertIn("onchain_maker_field", prof["maker_taker_profile"]["role_sources"])
        # FIFO partial roundtrip hold = 150s plus resolved lots
        self.assertEqual(prof["holding_time_distribution"]["sample_count"], 3)

    def test_parquet_and_empty_file_fail_closed_across_all_modules(self) -> None:
        # Empty JSON array must fail closed in all three loaders
        with tempfile.TemporaryDirectory() as tmp:
            empty_json = Path(tmp) / "empty.json"
            empty_json.write_text("[]", encoding="utf-8")
            with self.assertRaises(ValueError):
                pem.load_records_fail_closed(empty_json)
            with self.assertRaises(ValueError):
                mfc.load_quotes_fail_closed(empty_json)
            with self.assertRaises(ValueError):
                wre.load_sii_tables(fills_path=empty_json, markets_path=empty_json)

            # Optional Parquet round-trip if pyarrow is available in local Python
            try:
                import pyarrow as pa
                import pyarrow.parquet as pq
            except ImportError:
                return

            fills, markets = self._build_synthetic_sii_fixtures()
            wallet = "0xab12cd34ef567890ab12cd34ef567890ab12cd34"
            u_pq = Path(tmp) / "users.parquet"
            m_pq = Path(tmp) / "markets.parquet"
            pq.write_table(pa.Table.from_pylist(fills), u_pq)
            pq.write_table(pa.Table.from_pylist(markets), m_pq)

            loaded_fills, loaded_markets = wre.load_sii_tables(
                fills_path=u_pq,
                markets_path=m_pq,
                wallet_address=wallet,
            )
            self.assertEqual(len(loaded_fills), 7)
            self.assertEqual(len(loaded_markets), 4)

            # Also verify Parquet reading in prediction_eval_metrics and maker_fill_calibrator
            preds_pq = Path(tmp) / "preds.parquet"
            pq.write_table(
                pa.Table.from_pylist([{"model_prob": 0.8, "market_prob": 0.6, "outcome": 1, "horizon_days": 5.0}]),
                preds_pq,
            )
            loaded_preds = pem.load_records_fail_closed(preds_pq)
            self.assertEqual(len(loaded_preds), 1)

            quotes_pq = Path(tmp) / "quotes.parquet"
            pq.write_table(
                pa.Table.from_pylist([{"price": 0.5, "side": "BUY", "queue_depth_usd": 100.0, "time_to_expiry_sec": 300.0, "filled": True, "fill_latency_ms": 1200.0, "mid_60s": 0.52}]),
                quotes_pq,
            )
            loaded_quotes = mfc.load_quotes_fail_closed(quotes_pq)
            self.assertEqual(len(loaded_quotes), 1)

    def test_degenerate_all_filled_logistic_and_symmetric_queue_haircut(self) -> None:
        # SYNTHETIC TEST FIXTURE — FOR UNIT TESTING ONLY
        # Degenerate all-filled quote batch must stay finite and not diverge
        all_filled = [
            {"price": 0.50, "side": "BUY", "queue_depth_usd": 100.0 + i * 50.0, "time_to_expiry_sec": 300.0, "filled": True, "fill_latency_ms": 500.0, "mid_60s": 0.51}
            for i in range(25)
        ]
        cal = mfc.calibrate_maker_fill_model(all_filled, calibrated_at="2026-12-28T02:00:00Z")
        p_hat = mfc.predict_fill_probability(cal, price=0.50, queue_depth_usd=500.0, time_to_expiry_sec=300.0)
        self.assertTrue(math.isfinite(p_hat) and 0.90 < p_hat <= 1.0)

        # Symmetric queue haircut (adverse_retention_factor=0.0) scales PnL exactly linearly
        trades = [
            {"side": "BUY_YES", "entry_price": 0.50, "exit_price": 0.60, "shares": 100.0, "horizon_days": 2.0, "is_maker": True},
            {"side": "BUY_NO", "price_basis": "traded_token", "entry_price": 0.40, "exit_price": 0.45, "shares": 100.0, "horizon_days": 2.0, "is_maker": True},
        ]
        sym = pem.compute_maker_queue_sensitivity(trades, haircuts=(1.0, 0.50, 0.25), adverse_retention_factor=0.0, risk_free_rate=0.0)
        by_h = {s["fill_haircut"]: s for s in sym["scenarios"]}
        self.assertAlmostEqual(by_h[0.50]["expected_net_pnl_usd"], 0.50 * by_h[1.0]["expected_net_pnl_usd"], places=10)
        self.assertAlmostEqual(by_h[0.25]["expected_net_pnl_usd"], 0.25 * by_h[1.0]["expected_net_pnl_usd"], places=10)

    def test_wallet_reverse_engineer_fails_closed_and_reads_temp_json(self) -> None:
        with self.assertRaises(FileNotFoundError):
            wre.load_sii_tables(fills_path="/nonexistent/users.parquet", markets_path="/nonexistent/markets.parquet")

        proc = subprocess.run(
            [
                sys.executable,
                str(POLYMARKET_DIR / "wallet_reverse_engineer.py"),
                "--fills",
                "/nonexistent/users.parquet",
                "--markets",
                "/nonexistent/markets.parquet",
                "--wallet",
                "0xabc",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(proc.returncode, 0)

        # Round-trip CLI smoke test using temporary synthetic fixture files
        fills, markets = self._build_synthetic_sii_fixtures()
        wallet = "0xab12cd34ef567890ab12cd34ef567890ab12cd34"
        with tempfile.TemporaryDirectory() as tmp:
            fills_path = Path(tmp) / "users.json"
            markets_path = Path(tmp) / "markets.json"
            out_path = Path(tmp) / "bundle.json"
            fills_path.write_text(json.dumps(fills), encoding="utf-8")
            markets_path.write_text(json.dumps(markets), encoding="utf-8")

            rc = wre.main([
                "--fills", str(fills_path),
                "--markets", str(markets_path),
                "--wallet", wallet,
                "--output", str(out_path),
            ])
            self.assertEqual(rc, 0)
            parsed = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertFalse(parsed["evidenceBundle"]["executable"])
            self.assertEqual(parsed["completeSets"]["detected_pair_count"], 2)

    def test_clean_room_license_and_dependency_hygiene(self) -> None:
        """Verify ZERO LGPL NautilusTrader, Java, ClickHouse, or Redpanda imports."""
        forbidden_imports = (
            "nautilus_trader",
            "clickhouse_connect",
            "clickhouse_driver",
            "kafka",
            "confluent_kafka",
            "jpype",
            "py4j",
        )
        for fname in (
            "wallet_reverse_engineer.py",
            "maker_fill_calibrator.py",
            "prediction_eval_metrics.py",
        ):
            src = (POLYMARKET_DIR / fname).read_text(encoding="utf-8")
            for mod in forbidden_imports:
                self.assertNotIn(f"import {mod}", src, f"Forbidden import {mod} found in {fname}")
                self.assertNotIn(f"from {mod}", src, f"Forbidden import {mod} found in {fname}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
