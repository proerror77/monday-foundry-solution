#!/usr/bin/env python3
"""Unit tests for sii_calibration_study.py.

Synthetic test fixtures are generated ONLY inside ephemeral TemporaryDirectory test cases
to verify formulas, Parquet/CSV ingestion, MLE fitting, NegRisk simplex coherence,
MondayV3 artifact schema + SHA-256 determinism, and fail-closed missing-input / boundary checks.
"""
from __future__ import annotations

import csv
import datetime as dt
import json
import math
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sii_calibration_study as study  # noqa: E402

try:
    import pyarrow as pa  # type: ignore
    import pyarrow.parquet as pq  # type: ignore
except ImportError:
    pa = None
    pq = None


def _build_test_boundary_json(
    path: Path,
    *,
    dataset_family: str = study.SII_DATASET_FAMILY,
    expires_at: str = "2027-01-27T00:00:00.000Z",
    tamper_digest: bool = False,
) -> Path:
    windows = [
        {
            "windowId": "gov:boundary:win:pm-onchain-oos-val-2026-09-to-2026-10",
            "role": "validation",
            "rangeFrom": "2026-09-01T00:00:00.000Z",
            "rangeTo": "2026-11-01T00:00:00.000Z",
            "purgeGapSeconds": 86400,
        },
        {
            "windowId": "gov:boundary:win:pm-onchain-holdout-2026-11-to-2026-12",
            "role": "sealed_holdout",
            "rangeFrom": "2026-11-01T00:00:00.000Z",
            "rangeTo": "2026-12-31T23:59:59.000Z",
            "purgeGapSeconds": 86400,
        },
    ]
    gen_at = "2026-12-27T00:00:00.000Z"
    digest = study.sha256_text(study.canonical_json({
        "boundaryProjectionVersion": study.BOUNDARY_PROJECTION_VERSION,
        "datasetFamily": dataset_family,
        "boundaryAuthorityProducer": "independent-evaluator",
        "boundaryCompleteness": "complete",
        "boundaryGeneratedAt": gen_at,
        "boundaryExpiresAt": expires_at,
        "protectedWindowCount": len(windows),
        "protectedWindows": windows,
        "restrictedRefDigests": [],
    }))
    if tamper_digest:
        digest = "0" * 64
    payload = {
        "validationSplitProperties": {
            "splitId": f"gov:boundary:{dataset_family}",
            "role": "boundary_projection",
            "frozen": True,
            "datasetFamily": dataset_family,
            "boundaryProjectionVersion": study.BOUNDARY_PROJECTION_VERSION,
            "boundaryAuthorityProducer": "independent-evaluator",
            "boundaryCompleteness": "complete",
            "boundaryGeneratedAt": gen_at,
            "boundaryExpiresAt": expires_at,
            "protectedWindowCount": len(windows),
            "protectedWindowsJson": json.dumps(windows),
            "restrictedRefDigestsJson": "[]",
            "boundaryIntegrityDigest": digest,
            "dataClassification": {"sensitivity": "INTERNAL", "compartments": []},
            "markings": [],
        }
    }
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _write_fixture_tables(tmp_dir: Path, *, use_parquet: bool) -> tuple[Path, Path]:
    """Creates a small deterministic multi-category, multi-horizon + NegRisk test fixture in tmp_dir."""
    markets: list[dict[str, object]] = []
    quant: list[dict[str, object]] = []

    # 1. Short-dated favorites & longshots (5d to expiry, politics) following strong FLB
    #    10 markets at p=0.90 (all resolve YES -> pi(0.90)=0.944 > 0.90)
    #    10 markets at p=0.10 (all resolve NO  -> pi(0.10)=0.065 < 0.10)
    base_ts = dt.datetime(2026, 7, 10, 0, 0, 0, tzinfo=dt.timezone.utc)
    for i in range(10):
        mid = f"mkt_fav_short_{i}"
        markets.append({
            "id": mid,
            "event_id": f"ev_fav_short_{i}",
            "category": "politics",
            "neg_risk": False,
            "outcome1": "YES",
            "end_date": (base_ts + dt.timedelta(days=5)).isoformat().replace("+00:00", "Z"),
            "winning_outcome": "YES",
        })
        quant.append({
            "market_id": mid,
            "timestamp": base_ts.isoformat().replace("+00:00", "Z"),
            "price_token1": 0.90,
            "usd_amount": 100.0,
        })

    for i in range(10):
        mid = f"mkt_ls_short_{i}"
        markets.append({
            "id": mid,
            "event_id": f"ev_ls_short_{i}",
            "category": "sports",
            "neg_risk": False,
            "outcome1": "YES",
            "end_date": (base_ts + dt.timedelta(days=3)).isoformat().replace("+00:00", "Z"),
            "winning_outcome": "NO",
        })
        quant.append({
            "market_id": mid,
            "timestamp": base_ts.isoformat().replace("+00:00", "Z"),
            "price_token1": 0.10,
            "usd_amount": 100.0,
        })

    # 2. Long-dated 683d contracts (crypto): even when YES wins 9/10, 683d capital lock reduces annualized excess
    for i in range(10):
        mid = f"mkt_long683_{i}"
        markets.append({
            "id": mid,
            "event_id": f"ev_long683_{i}",
            "category": "crypto",
            "neg_risk": False,
            "outcome1": "YES",
            "end_date": (base_ts + dt.timedelta(days=683)).isoformat().replace("+00:00", "Z"),
            "winning_outcome": "YES" if i < 9 else "NO",
        })
        quant.append({
            "market_id": mid,
            "timestamp": base_ts.isoformat().replace("+00:00", "Z"),
            "price_token1": 0.90,
            "usd_amount": 100.0,
        })

    # 3. 5-outcome NegRisk event (each leg p = 0.20 => sum(p) = 1.00, sum(pi_PC) ~= 0.805 < 1.00!)
    for leg in range(5):
        mid = f"mkt_negrisk_leg_{leg}"
        markets.append({
            "id": mid,
            "event_id": "ev_negrisk_5way",
            "category": "politics",
            "neg_risk": True,
            "outcome1": "YES",
            "end_date": (base_ts + dt.timedelta(days=45)).isoformat().replace("+00:00", "Z"),
            "winning_outcome": "YES" if leg == 0 else "NO",
        })
        quant.append({
            "market_id": mid,
            "timestamp": (base_ts + dt.timedelta(hours=1)).isoformat().replace("+00:00", "Z"),
            "price_token1": 0.20,
            "usd_amount": 50.0,
        })

    # 4. Unresolved market + zero-rounded price row (must be skipped cleanly, never crash)
    markets.append({
        "id": "mkt_unresolved",
        "event_id": "ev_unresolved",
        "category": "politics",
        "neg_risk": False,
        "outcome1": "YES",
        "end_date": (base_ts + dt.timedelta(days=20)).isoformat().replace("+00:00", "Z"),
        "winning_outcome": "",
    })
    quant.append({
        "market_id": "mkt_unresolved",
        "timestamp": base_ts.isoformat().replace("+00:00", "Z"),
        "price_token1": 0.55,
        "usd_amount": 25.0,
    })
    quant.append({
        "market_id": "mkt_fav_short_0",
        "timestamp": base_ts.isoformat().replace("+00:00", "Z"),
        "price_token1": 0.0,
        "usd_amount": 10.0,
    })

    if use_parquet:
        assert pa is not None and pq is not None
        m_path = tmp_dir / "markets.parquet"
        q_path = tmp_dir / "quant.parquet"
        pq.write_table(pa.Table.from_pylist(markets), m_path)
        pq.write_table(pa.Table.from_pylist(quant), q_path)
        return m_path, q_path

    m_path = tmp_dir / "markets.csv"
    q_path = tmp_dir / "quant.csv"
    with m_path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(markets[0].keys()))
        w.writeheader()
        w.writerows(markets)
    with q_path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(quant[0].keys()))
        w.writeheader()
        w.writerows(quant)
    return m_path, q_path


class TestSiiCalibrationStudy(unittest.TestCase):
    def test_page_clemen_curve_math_and_invariants(self) -> None:
        # Neutral parameters (delta=1, gamma=1) -> exact identity pi(p) == p
        for p in (0.05, 0.25, 0.50, 0.75, 0.95):
            self.assertAlmostEqual(study.page_clemen_pi(p, delta=1.0, gamma=1.0), p, places=10)

        # Page & Clemen (2013) defaults (delta=0.94, gamma=0.80):
        # Longshots are overpriced (pi < p), favorites are underpriced (pi > p)
        pi_10 = study.page_clemen_pi(0.10, delta=0.94, gamma=0.80)
        pi_90 = study.page_clemen_pi(0.90, delta=0.94, gamma=0.80)
        expected_10 = 1.0 / ((0.94 * 0.90 / 0.10) ** (1.0 / 0.80) + 1.0)
        expected_90 = 1.0 / ((0.94 * 0.10 / 0.90) ** (1.0 / 0.80) + 1.0)
        self.assertAlmostEqual(pi_10, expected_10, places=12)
        self.assertAlmostEqual(pi_90, expected_90, places=12)
        self.assertLess(pi_10, 0.10)
        self.assertGreater(pi_90, 0.90)

        with self.assertRaises(ValueError):
            study.page_clemen_pi(0.5, delta=0.0, gamma=0.8)
        with self.assertRaises(ValueError):
            study.page_clemen_pi(0.5, delta=0.94, gamma=-0.5)

    def test_v2_fee_and_annualized_excess_return_683d_vs_7d(self) -> None:
        # V2 fee formula: f * p * (1 - p), symmetric and maximal at p = 0.5
        self.assertAlmostEqual(study.polymarket_v2_fee(0.5, 0.02), 0.005, places=12)
        self.assertAlmostEqual(study.polymarket_v2_fee(0.9, 0.02), 0.0018, places=12)
        self.assertAlmostEqual(
            study.polymarket_v2_fee(0.2, 0.02),
            study.polymarket_v2_fee(0.8, 0.02),
            places=12,
        )

        # Critical Duke FLB pitfall: 683d favorite (p=0.90, pi=pi(0.90)~=0.944) has positive raw
        # holding return (+4.68%) yet NEGATIVE annualized excess return over r_f=4.5%
        pi_90 = study.page_clemen_pi(0.90, delta=0.94, gamma=0.80)
        res_683d = study.expected_annualized_excess_return(
            0.90, pi_90, days_to_expiry=683.0, fee_rate=0.02, risk_free_rate=0.045
        )
        self.assertGreater(res_683d["expected_holding_return"], 0.0)
        self.assertLess(res_683d["annualized_excess_return"], 0.0)

        # Identical edge on a 7-day contract easily clears the 4.5% hurdle
        res_7d = study.expected_annualized_excess_return(
            0.90, pi_90, days_to_expiry=7.0, fee_rate=0.02, risk_free_rate=0.045
        )
        self.assertGreater(res_7d["annualized_excess_return"], 1.0)

    def test_mle_fit_recovers_page_clemen_parameters(self) -> None:
        # Deterministic frequency-matched grid generated from (delta=0.94, gamma=0.80)
        prices: list[float] = []
        outcomes: list[int] = []
        grid = [0.05, 0.10, 0.20, 0.35, 0.50, 0.65, 0.80, 0.90, 0.95]
        for p in grid:
            true_pi = study.page_clemen_pi(p, delta=0.94, gamma=0.80)
            wins = round(true_pi * 200)
            prices.extend([p] * 200)
            outcomes.extend([1] * wins + [0] * (200 - wins))

        fit = study.fit_page_clemen_mle(prices, outcomes)
        self.assertTrue(fit["converged"])
        self.assertAlmostEqual(fit["delta"], 0.94, delta=0.03)
        self.assertAlmostEqual(fit["gamma"], 0.80, delta=0.03)

    def test_negrisk_simplex_coherence_detects_univariate_collapse(self) -> None:
        # 5 mutually exclusive outcomes at p_k = 0.20 => sum(p_k) = 1.0, sum(pi_PC(0.20)) < 1.0
        obs = [
            study.TradeObservation(
                market_id=f"m_{k}",
                event_id="ev_5way",
                category="politics",
                neg_risk=True,
                timestamp_utc="2026-07-10T00:00:00.000Z",
                timestamp_s=1783641600.0,
                end_date_utc="2026-08-20T00:00:00.000Z",
                days_to_expiry=41.0,
                price=0.20,
                outcome=1 if k == 0 else 0,
                usd_amount=100.0,
            )
            for k in range(5)
        ]
        coh = study.evaluate_negrisk_simplex_coherence(obs, delta=0.94, gamma=0.80, coherence_tol=0.02)
        self.assertEqual(coh["checkedEventCount"], 1)
        self.assertEqual(coh["violationCount"], 1)
        self.assertTrue(coh["requiresSimplexRenormalization"])
        self.assertAlmostEqual(coh["meanMarketSum"], 1.0, places=9)
        self.assertLess(coh["meanPageClemenSum"], 0.85)
        self.assertGreater(coh["maxAbsPageClemenDrift"], 0.15)
        self.assertLess(coh["maxRenormalizedSimplexError"], 1e-9)

    def test_end_to_end_parquet_and_determinism(self) -> None:
        if pa is None or pq is None:
            self.skipTest("pyarrow not installed in current Python runtime")
        with tempfile.TemporaryDirectory(prefix="monday-pm-flb-test-") as tmp:
            tmp_dir = Path(tmp)
            m_path, q_path = _write_fixture_tables(tmp_dir, use_parquet=True)
            b_path = _build_test_boundary_json(tmp_dir / "boundary.json")

            art1 = study.run_calibration_study(
                markets_path=m_path,
                quant_path=q_path,
                boundary_path=b_path,
                known_at_utc="2026-12-28T00:00:00.000Z",
            )
            art2 = study.run_calibration_study(
                markets_path=m_path,
                quant_path=q_path,
                boundary_path=b_path,
                known_at_utc="2026-12-28T00:00:00.000Z",
            )

            # Bit-for-bit deterministic SHA-256 artifact digest
            self.assertEqual(art1["artifactSha256"], art2["artifactSha256"])
            self.assertRegex(art1["artifactSha256"], r"^[a-f0-9]{64}$")
            self.assertEqual(art1["executable"], False)
            self.assertEqual(art1["sourceId"], "gov:hist-src:sii-polymarket-data")
            self.assertEqual(art1["datasetFamily"], "monday.polymarket_onchain.v1")
            self.assertTrue(art1["boundaryVerification"]["verified"])

            # MondayV3 Study & EvaluationReport alignment (strict PredictionMetricsSpec conformance)
            self.assertEqual(art1["study"]["paradigm"], "prediction_parity")
            self.assertEqual(art1["study"]["hypothesisAxis"], "calibration")
            ev = art1["evaluationReport"]
            self.assertEqual(ev["markings"], [])
            self.assertEqual(ev["dataClassification"]["sensitivity"], "INTERNAL")
            self.assertRegex(ev["evidenceDigest"], r"^[a-f0-9]{64}$")

            pm = ev["predictionMetrics"]
            allowed_pm_keys = {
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
            self.assertTrue(set(pm.keys()).issubset(allowed_pm_keys), f"Unexpected PredictionMetricsSpec keys: {set(pm.keys()) - allowed_pm_keys}")
            self.assertIn("brierScore", pm)
            self.assertIn("sampleCount", pm)
            self.assertEqual(pm["sampleCount"], 35)
            self.assertGreaterEqual(pm["brierScore"], 0.0)
            self.assertLessEqual(pm["brierScore"], 1.0)
            self.assertGreaterEqual(pm["marketBrierScore"], 0.0)
            self.assertLessEqual(pm["marketBrierScore"], 1.0)
            self.assertAlmostEqual(
                pm["cumulativeBrierAdvantage"],
                pm["marketBrierScore"] - pm["brierScore"],
                places=7,
            )
            self.assertGreaterEqual(pm["logLoss"], 0.0)
            self.assertGreaterEqual(pm["ece"], 0.0)
            self.assertLessEqual(pm["ece"], 1.0)
            self.assertAlmostEqual(pm["riskFreeRatePct"], 4.5, places=6)
            self.assertGreaterEqual(pm["negRiskSimplexDrift"], 0.0)
            self.assertIsInstance(ev["predictionMetricsJson"], str)
            self.assertGreaterEqual(len(ev["predictionMetricsJson"]), 2)
            self.assertLessEqual(len(ev["predictionMetricsJson"]), 32768)
            pm_detail = json.loads(ev["predictionMetricsJson"])
            self.assertEqual(pm_detail["baselineDelta"], 0.94)
            self.assertEqual(pm_detail["baselineGamma"], 0.80)
            self.assertEqual(pm_detail["negRiskSimplexCoherence"]["violationCount"], 1)

            # meanNetBps must equal capital-weighted per-trade net return (NO 1/N double-division)
            self.assertAlmostEqual(ev["metrics"]["meanNetBps"], ev["metrics"]["netReturnBps"], places=6)

            # Filtered trade counts: 10 fav + 10 ls + 10 long683 + 5 negrisk = 35 eligible resolved trades
            self.assertEqual(art1["overall"]["tradeCount"], 35)
            self.assertEqual(art1["inputProvenance"]["skippedUnresolvedCount"], 1)
            self.assertEqual(art1["inputProvenance"]["skippedZeroOrOutOfRangePriceCount"], 1)

            # Buckets & categories stratified cleanly
            buckets = {b["bucket"]: b for b in art1["byTimeToExpiryBucket"]}
            self.assertIn("1d_to_7d", buckets)
            self.assertIn("30d_to_90d", buckets)
            self.assertIn("gt_180d", buckets)
            # 683d bucket underperforms r_f while 1d_to_7d strongly outperforms r_f
            self.assertGreater(buckets["1d_to_7d"]["annualizedExcessReturnBps"], 0.0)
            self.assertLess(buckets["gt_180d"]["annualizedExcessReturnBps"], 0.0)

            # NegRisk coherence violation captured
            self.assertEqual(art1["negRiskSimplexCoherence"]["checkedEventCount"], 1)
            self.assertEqual(art1["negRiskSimplexCoherence"]["violationCount"], 1)

            # Zero raw rows embedded in emitted artifact JSON
            for forbidden in ("rawRows", "rows", "trades", "parquetBase64"):
                self.assertNotIn(forbidden, art1)

    def test_fail_closed_on_missing_files_and_cli_exit_code(self) -> None:
        with tempfile.TemporaryDirectory(prefix="monday-pm-missing-") as tmp:
            tmp_dir = Path(tmp)
            missing_m = tmp_dir / "does_not_exist_markets.parquet"
            missing_q = tmp_dir / "does_not_exist_quant.parquet"
            b_valid = _build_test_boundary_json(tmp_dir / "b_valid.json")

            # Omitting boundary_path fails closed BEFORE touching any data files
            with self.assertRaises(study.BoundaryViolationError) as ctx_no_b:
                study.run_calibration_study(markets_path=missing_m, quant_path=missing_q)
            self.assertEqual(ctx_no_b.exception.error_code, "missing_boundary_projection")

            # With valid boundary_path, missing input files fail closed
            with self.assertRaises(study.CalibrationInputError) as ctx:
                study.run_calibration_study(markets_path=missing_m, quant_path=missing_q, boundary_path=b_valid)
            self.assertEqual(ctx.exception.error_code, "missing_input_file")

            # Verify CLI fails closed on missing --boundary-json (exit code 2)
            proc_no_b = subprocess.run(
                [
                    sys.executable,
                    str(Path(__file__).resolve().parent / "sii_calibration_study.py"),
                    "--markets",
                    str(missing_m),
                    "--quant",
                    str(missing_q),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc_no_b.returncode, 2)
            err_no_b = json.loads(proc_no_b.stderr.strip())
            self.assertEqual(err_no_b["ok"], False)
            self.assertEqual(err_no_b["errorCode"], "missing_boundary_projection")

            # Verify CLI fails closed on missing input files with valid --boundary-json
            proc = subprocess.run(
                [
                    sys.executable,
                    str(Path(__file__).resolve().parent / "sii_calibration_study.py"),
                    "--markets",
                    str(missing_m),
                    "--quant",
                    str(missing_q),
                    "--boundary-json",
                    str(b_valid),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 2)
            err = json.loads(proc.stderr.strip())
            self.assertEqual(err["ok"], False)
            self.assertEqual(err["errorCode"], "missing_input_file")

    def test_fail_closed_on_protected_window_overlap_purge_tamper_and_expiry(self) -> None:
        with tempfile.TemporaryDirectory(prefix="monday-pm-boundary-") as tmp:
            tmp_dir = Path(tmp)
            # Write CSV fixture with a trade inside Sep 2026 protected window
            m_sep_path = tmp_dir / "markets_sep.csv"
            q_sep_path = tmp_dir / "quant_sep.csv"
            with m_sep_path.open("w", encoding="utf-8", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=["id", "event_id", "category", "neg_risk", "end_date", "winning_outcome"])
                w.writeheader()
                w.writerow({
                    "id": "m_sep",
                    "event_id": "e_sep",
                    "category": "politics",
                    "neg_risk": "false",
                    "end_date": "2026-09-20T00:00:00Z",
                    "winning_outcome": "YES",
                })
            with q_sep_path.open("w", encoding="utf-8", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=["market_id", "timestamp", "price_token1", "usd_amount"])
                w.writeheader()
                w.writerow({
                    "market_id": "m_sep",
                    "timestamp": "2026-09-10T00:00:00Z",
                    "price_token1": "0.80",
                    "usd_amount": "100",
                })

            b_valid = _build_test_boundary_json(tmp_dir / "b_valid.json")
            with self.assertRaises(study.BoundaryViolationError) as ctx_ov:
                study.run_calibration_study(markets_path=m_sep_path, quant_path=q_sep_path, boundary_path=b_valid)
            self.assertEqual(ctx_ov.exception.error_code, "protected_window_temporal_overlap")

            # Tampered boundary digest fails closed BEFORE touching input data files
            m_safe, q_safe = _write_fixture_tables(tmp_dir, use_parquet=False)
            b_tampered = _build_test_boundary_json(tmp_dir / "b_tampered.json", tamper_digest=True)
            with self.assertRaises(study.BoundaryViolationError) as ctx_tamp:
                study.run_calibration_study(
                    markets_path=tmp_dir / "nonexistent_markets.csv",
                    quant_path=tmp_dir / "nonexistent_quant.csv",
                    boundary_path=b_tampered,
                )
            self.assertEqual(ctx_tamp.exception.error_code, "boundary_integrity_digest_mismatch")
            with self.assertRaises(study.BoundaryViolationError) as ctx_tamp2:
                study.run_calibration_study(markets_path=m_safe, quant_path=q_safe, boundary_path=b_tampered)
            self.assertEqual(ctx_tamp2.exception.error_code, "boundary_integrity_digest_mismatch")

            # Protected-window quant slice fails BEFORE joining corrupt/unreadable markets table
            bad_markets_never_joined = tmp_dir / "corrupt_markets.csv"
            bad_markets_never_joined.write_text("unrelated_col\nnot_a_market\n", encoding="utf-8")
            with self.assertRaises(study.BoundaryViolationError) as ctx_premat:
                study.run_calibration_study(
                    markets_path=bad_markets_never_joined,
                    quant_path=q_sep_path,
                    boundary_path=b_valid,
                )
            self.assertEqual(ctx_premat.exception.error_code, "protected_window_temporal_overlap")

            # Expired boundary fails closed
            b_expired = _build_test_boundary_json(tmp_dir / "b_expired.json", expires_at="2026-12-27T01:00:00.000Z")
            with self.assertRaises(study.BoundaryViolationError) as ctx_exp:
                study.run_calibration_study(markets_path=m_safe, quant_path=q_safe, boundary_path=b_expired)
            self.assertEqual(ctx_exp.exception.error_code, "expired_boundary_projection")

            # 24h purge margin violation (Aug 31 12:00 UTC is < 86400s before Sep 1 00:00 UTC)
            m_purge = tmp_dir / "markets_purge.csv"
            q_purge = tmp_dir / "quant_purge.csv"
            with m_purge.open("w", encoding="utf-8", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=["id", "event_id", "category", "neg_risk", "end_date", "winning_outcome"])
                w.writeheader()
                w.writerow({
                    "id": "m_aug31",
                    "event_id": "e_aug31",
                    "category": "politics",
                    "neg_risk": "false",
                    "end_date": "2026-08-31T20:00:00Z",
                    "winning_outcome": "YES",
                })
            with q_purge.open("w", encoding="utf-8", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=["market_id", "timestamp", "price_token1", "usd_amount"])
                w.writeheader()
                w.writerow({
                    "market_id": "m_aug31",
                    "timestamp": "2026-08-31T12:00:00Z",
                    "price_token1": "0.80",
                    "usd_amount": "100",
                })
            with self.assertRaises(study.BoundaryViolationError) as ctx_purge:
                study.run_calibration_study(markets_path=m_purge, quant_path=q_purge, boundary_path=b_valid)
            self.assertEqual(ctx_purge.exception.error_code, "protected_window_purge_gap_violation")

    def test_cross_language_js_boundary_interop_and_pit_as_of(self) -> None:
        with tempfile.TemporaryDirectory(prefix="monday-pm-interop-") as tmp:
            tmp_dir = Path(tmp)
            m_path, q_path = _write_fixture_tables(tmp_dir, use_parquet=False)

            # Generate real boundary JSON from sii-polymarket-catalog.mjs via Node and verify digest in Python
            js_proc = subprocess.run(
                [
                    "node",
                    "-e",
                    (
                        f"import({json.dumps(str(Path(__file__).resolve().parent / 'sii-polymarket-catalog.mjs'))})"
                        ".then((m) => process.stdout.write(JSON.stringify(m.buildSiiPolymarketBoundaryProjection())))"
                    ),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(js_proc.returncode, 0, msg=js_proc.stderr)
            js_boundary_path = tmp_dir / "js_boundary.json"
            js_boundary_path.write_text(js_proc.stdout, encoding="utf-8")

            # PIT as_of=2026-07-20 excludes the 683d (2028) and 45d (Aug 24) unresolved-as-of markets!
            art = study.run_calibration_study(
                markets_path=m_path,
                quant_path=q_path,
                boundary_path=js_boundary_path,
                as_of_utc="2026-07-20T00:00:00.000Z",
                known_at_utc="2026-12-28T00:00:00.000Z",
            )
            self.assertTrue(art["boundaryVerification"]["verified"])
            # Only the 10 short fav (5d -> Jul 15) + 10 short longshot (3d -> Jul 13) resolved before Jul 20
            self.assertEqual(art["overall"]["tradeCount"], 20)
            self.assertEqual(art["inputProvenance"]["skippedUnresolvedAsOfCount"], 15)

    def test_fail_closed_on_missing_columns_and_no_eligible_trades(self) -> None:
        with tempfile.TemporaryDirectory(prefix="monday-pm-badcols-") as tmp:
            tmp_dir = Path(tmp)
            b_valid = _build_test_boundary_json(tmp_dir / "b_valid.json")
            bad_m = tmp_dir / "bad_markets.csv"
            bad_q = tmp_dir / "bad_quant.csv"
            bad_m.write_text("foo,bar\n1,2\n", encoding="utf-8")
            bad_q.write_text("market_id,timestamp,price_token1\n1,2026-07-01T00:00:00Z,0.5\n", encoding="utf-8")
            with self.assertRaises(study.CalibrationInputError) as ctx_cols:
                study.run_calibration_study(markets_path=bad_m, quant_path=bad_q, boundary_path=b_valid)
            self.assertEqual(ctx_cols.exception.error_code, "missing_required_columns")

            # All markets unresolved -> fail closed with no_eligible_resolved_trades
            unres_m = tmp_dir / "unres_markets.csv"
            unres_m.write_text(
                "id,end_date,winning_outcome\n1,2026-07-10T00:00:00Z,unresolved\n",
                encoding="utf-8",
            )
            with self.assertRaises(study.CalibrationInputError) as ctx_empty:
                study.run_calibration_study(markets_path=unres_m, quant_path=bad_q, boundary_path=b_valid)
            self.assertEqual(ctx_empty.exception.error_code, "no_eligible_resolved_trades")

            # Missing both --duckdb and --markets/--quant (with valid boundary) -> missing_input_arguments
            with self.assertRaises(study.CalibrationInputError) as ctx_args:
                study.run_calibration_study(boundary_path=b_valid)
            self.assertEqual(ctx_args.exception.error_code, "missing_input_arguments")

    def test_mean_net_bps_has_no_double_division_and_prediction_metrics_matches_spec(self) -> None:
        with tempfile.TemporaryDirectory(prefix="monday-pm-meannet-") as tmp:
            tmp_dir = Path(tmp)
            m_path = tmp_dir / "markets.csv"
            q_path = tmp_dir / "quant.csv"
            base_ts = dt.datetime(2026, 7, 10, 0, 0, 0, tzinfo=dt.timezone.utc)
            end_ts = (base_ts + dt.timedelta(days=5)).isoformat().replace("+00:00", "Z")
            ts_str = base_ts.isoformat().replace("+00:00", "Z")

            # 10 identical winning YES favorite trades at p=0.90, fee_rate=0.02 -> fee = 0.0018, cost = 0.9018
            # Exact per-trade net return = (1.0 - 0.9018) / 0.9018 * 10000 ~= 1088.933245 bps
            with m_path.open("w", encoding="utf-8", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=["id", "event_id", "category", "neg_risk", "end_date", "winning_outcome"])
                w.writeheader()
                for i in range(10):
                    w.writerow({
                        "id": f"m_{i}",
                        "event_id": f"e_{i}",
                        "category": "politics",
                        "neg_risk": "false",
                        "end_date": end_ts,
                        "winning_outcome": "YES",
                    })
            with q_path.open("w", encoding="utf-8", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=["market_id", "timestamp", "price_token1", "usd_amount"])
                w.writeheader()
                for i in range(10):
                    w.writerow({
                        "market_id": f"m_{i}",
                        "timestamp": ts_str,
                        "price_token1": "0.90",
                        "usd_amount": "100.0",
                    })

            b_valid = _build_test_boundary_json(tmp_dir / "b_valid.json")
            art = study.run_calibration_study(
                markets_path=m_path,
                quant_path=q_path,
                boundary_path=b_valid,
                fee_rate=0.02,
                risk_free_rate=0.045,
                known_at_utc="2026-12-28T00:00:00.000Z",
            )
            expected_bps = ((1.0 - (0.90 + 0.02 * 0.90 * 0.10)) / (0.90 + 0.02 * 0.90 * 0.10)) * 10_000.0
            ev = art["evaluationReport"]
            self.assertEqual(ev["metrics"]["tradeCount"], 10)
            self.assertAlmostEqual(ev["metrics"]["netReturnBps"], expected_bps, places=4)
            self.assertAlmostEqual(ev["metrics"]["meanNetBps"], expected_bps, places=4)
            self.assertEqual(ev["predictionMetrics"]["sampleCount"], 10)
            self.assertAlmostEqual(ev["predictionMetrics"]["riskFreeRatePct"], 4.5, places=6)
            self.assertEqual(ev["costBreakdown"]["financingBps"], 0.0)
            self.assertAlmostEqual(ev["costBreakdown"]["totalCostBps"], ev["costBreakdown"]["venueFeeBps"], places=6)
            self.assertLessEqual(len(ev["predictionMetricsJson"]), 32768)

    def test_incoherent_negrisk_blocks_meets_objectives_conclusion(self) -> None:
        with tempfile.TemporaryDirectory(prefix="monday-pm-negrisk-gate-") as tmp:
            tmp_dir = Path(tmp)
            b_valid = _build_test_boundary_json(tmp_dir / "b_valid.json")
            m_path = tmp_dir / "markets.csv"
            q_path = tmp_dir / "quant.csv"
            base_ts = dt.datetime(2026, 7, 10, 0, 0, 0, tzinfo=dt.timezone.utc)
            end_ts = (base_ts + dt.timedelta(days=5)).isoformat().replace("+00:00", "Z")
            ts_str = base_ts.isoformat().replace("+00:00", "Z")

            # 4-outcome NegRisk events repeated 5x (20 trades): market probs [0.80, 0.10, 0.05, 0.05] (sum=1.0),
            # outcome 0 wins -> positive Brier advantage and positive annualized excess return,
            # YET univariate Page-Clemen breaks simplex coherence (requiresSimplexRenormalization=True) -> MUST be does_not_meet!
            probs = [0.80, 0.10, 0.05, 0.05]
            with m_path.open("w", encoding="utf-8", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=["id", "event_id", "category", "neg_risk", "end_date", "winning_outcome"])
                w.writeheader()
                for ev_i in range(5):
                    for leg_i in range(4):
                        w.writerow({
                            "id": f"m_{ev_i}_{leg_i}",
                            "event_id": f"ev_nr_{ev_i}",
                            "category": "politics",
                            "neg_risk": "true",
                            "end_date": end_ts,
                            "winning_outcome": "YES" if leg_i == 0 else "NO",
                        })
            with q_path.open("w", encoding="utf-8", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=["market_id", "timestamp", "price_token1", "usd_amount"])
                w.writeheader()
                for ev_i in range(5):
                    for leg_i, px in enumerate(probs):
                        w.writerow({
                            "market_id": f"m_{ev_i}_{leg_i}",
                            "timestamp": ts_str,
                            "price_token1": str(px),
                            "usd_amount": "100.0",
                        })

            art = study.run_calibration_study(
                markets_path=m_path,
                quant_path=q_path,
                boundary_path=b_valid,
                min_trades_for_conclusion=10,
                known_at_utc="2026-12-28T00:00:00.000Z",
            )
            self.assertGreater(art["overall"]["brierAdvantagePageClemen"], 0.0)
            self.assertGreater(art["overall"]["annualizedExcessReturnBps"], 0.0)
            self.assertTrue(art["negRiskSimplexCoherence"]["requiresSimplexRenormalization"])
            self.assertEqual(art["evaluationReport"]["conclusion"], "does_not_meet")

    def test_cli_end_to_end_csv_output_file(self) -> None:
        with tempfile.TemporaryDirectory(prefix="monday-pm-cli-") as tmp:
            tmp_dir = Path(tmp)
            m_path, q_path = _write_fixture_tables(tmp_dir, use_parquet=False)
            b_path = _build_test_boundary_json(tmp_dir / "boundary.json")
            out_path = tmp_dir / "artifact.json"

            proc = subprocess.run(
                [
                    sys.executable,
                    str(Path(__file__).resolve().parent / "sii_calibration_study.py"),
                    "--markets",
                    str(m_path),
                    "--quant",
                    str(q_path),
                    "--boundary-json",
                    str(b_path),
                    "--known-at",
                    "2026-12-28T00:00:00.000Z",
                    "--output",
                    str(out_path),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            art = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertEqual(art["overall"]["tradeCount"], 35)
            self.assertEqual(art["executable"], False)
            self.assertRegex(art["artifactSha256"], r"^[a-f0-9]{64}$")


if __name__ == "__main__":
    unittest.main()
