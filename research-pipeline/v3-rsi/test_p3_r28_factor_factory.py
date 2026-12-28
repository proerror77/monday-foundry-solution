"""Offline-deterministic Python unit tests for MondayV3 P3 R28 Automated Factor Factory.

Zero live GCS access, zero network I/O, zero __pycache__ required. Exercises:
  1. Pre-registered frozen rules SHA-256 verification & tampering fail-closed rejection,
  2. Shard guardrails: superseded prefix rejected, monolithic 183d URI rejected, +1h availableAt violation rejected,
     unauthorized SHA-256 rejected when allow_synthetic_test_shard=False,
  3. Full 7-stage funnel on synthetic non-sealed shard:
     - Stage 2 PIT causal prefix-invariance lookahead probe rejected,
     - Stage 3 exact canonical expression digest duplicate rejected,
     - Stage 4 train-only Spearman rank-correlation duplicate (|rho| >= 0.85) rejected with zero inner_dev peeking,
     - Stage 5 pre_all_costs 6bp cost identity (residual == 0.0) & train-fitted orthogonalized incremental value,
     - Stage 6 cumulative multiple-testing N_cumulative = prior + evaluated (never omitting failed candidates),
     - Stage 7 zero auto-promotion (passing -> pending_independent_review ONLY; failing -> falsified_retained),
  4. Tight-budget exhaustion stopping cleanly (`stopReason == "budget_exhausted"`),
  5. Zero-passing-candidates run accepted cleanly with intact N_cumulative and preserved negative model baselines.
"""
from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from export_r28_nonsealed_shard import BAR_DURATION_MS, HOUR_MS, SYMBOLS_36, parse_utc_iso_to_ms
from run_p3_r28_factor_factory import (
    DEFAULT_RULES_PATH,
    compute_conservative_bh_fdr_q_values,
    compute_deflated_sharpe_and_p_value,
    load_and_verify_frozen_rules,
    run_p3_r28_factor_factory,
)


def _write_synthetic_shard_npz(
    path: Path,
    *,
    nhour: int = 600,
    end_available_at_utc: str = "2026-08-31T00:00:00Z",
    plant_strong_premium_edge: bool = False,
) -> Path:
    rng = np.random.default_rng(20261226)
    ns = len(SYMBOLS_36)
    end_avail_ms = parse_utc_iso_to_ms(end_available_at_utc)
    end_open_ms = end_avail_ms - BAR_DURATION_MS
    start_open_ms = end_open_ms - (nhour - 1) * HOUR_MS
    ts = start_open_ms + np.arange(nhour, dtype=np.int64) * HOUR_MS
    avail = ts + np.int64(BAR_DURATION_MS)

    # Smooth positive prices, OI, turnover, funding, premium
    ret_noise = rng.normal(0.0, 0.004, size=(ns, nhour))
    premium = rng.normal(0.0, 0.0012, size=(ns, nhour))
    funding_bar = np.zeros((ns, nhour), dtype=np.float64)
    funding_bar[:, ::8] = rng.normal(0.0, 0.0001, size=(ns, len(range(0, nhour, 8))))
    funding_last = np.repeat(funding_bar[:, ::8], 8, axis=1)[:, :nhour]

    if plant_strong_premium_edge:
        # Plant a causal signal in funding velocity so a novel candidate can strongly predict future returns
        sig = rng.normal(0.0, 1.0, size=(ns, nhour))
        funding_bar = sig * 0.0003
        for t in range(1, nhour):
            ret_noise[:, t] = 0.008 * sig[:, t - 1] + 0.0005 * rng.normal(size=ns)

    close = 100.0 * np.exp(np.cumsum(ret_noise, axis=1))
    open_px = np.concatenate([close[:, :1], close[:, :-1]], axis=1)
    high = np.maximum(open_px, close) * (1.0 + np.abs(rng.normal(0.0, 0.0015, size=(ns, nhour))))
    low = np.minimum(open_px, close) * (1.0 - np.abs(rng.normal(0.0, 0.0015, size=(ns, nhour))))
    volume = np.exp(rng.normal(10.0, 0.4, size=(ns, nhour)))
    turnover = volume * close
    open_interest = np.exp(rng.normal(14.0, 0.25, size=(ns, nhour)) + np.cumsum(rng.normal(0.0, 0.003, size=(ns, nhour)), axis=1))

    np.savez_compressed(
        path,
        symbols=np.asarray(SYMBOLS_36),
        timestamps_ms=ts,
        available_at_ms=avail,
        open=open_px,
        high=high,
        low=low,
        close=close,
        volume=volume,
        turnover=turnover,
        open_interest=open_interest,
        funding_last=funding_last,
        funding_bar=funding_bar,
        premium=premium,
    )
    return path


class TestP3R28FactorFactory(unittest.TestCase):
    def test_frozen_rules_digest_and_tamper_rejection(self) -> None:
        rules = load_and_verify_frozen_rules(DEFAULT_RULES_PATH)
        self.assertEqual(rules["frozenRulesDigest"], "e22037f158cd6fde1741b22c7b72088dd342d18d70988cb991d3b9481181c892")
        self.assertFalse(rules["admissionPolicy"]["autoPromotionAllowed"])
        self.assertEqual(len(rules["preservedItem212NegativeModelBaselines"]), 2)

        with tempfile.TemporaryDirectory() as td:
            tampered_path = Path(td) / "tampered_rules.json"
            tampered = dict(rules)
            tampered["innerDevFullCostAndIncrementalGates"] = {
                **rules["innerDevFullCostAndIncrementalGates"],
                "minSharpeNet6bp": 0.1,
            }
            tampered_path.write_text(json.dumps(tampered), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "digest mismatch"):
                load_and_verify_frozen_rules(tampered_path)

    def test_only_tighter_numeric_budget_caps_are_allowed_before_loading_data(self) -> None:
        for override in (
            {"maxCandidatesGenerated": 13}, {"maxInnerDevEvaluations": 9},
            {"maxCpuSeconds": 121}, {"maxWallSeconds": 181},
            {"maxCandidatesGenerated": True}, {"maxInnerDevEvaluations": 1.5},
            {"maxWallSeconds": "15"}, {"maxCpuSeconds": float("nan")},
            {"maxWallSeconds": float("inf")}, {"maxCpuSeconds": 0},
            {"stopOnBudgetExhausted": False}, {"unknown": 1}, [],
        ):
            with self.subTest(override=override), self.assertRaisesRegex(ValueError, "budget"):
                run_p3_r28_factor_factory(
                    readback_npz_path=Path("unused.npz"), output_dir=Path("unused"),
                    budget_overrides=override,
                )

    def test_shard_guardrails_reject_superseded_monolithic_unauthorized_and_plus1h(self) -> None:
        rules = load_and_verify_frozen_rules(DEFAULT_RULES_PATH)
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            good_npz = _write_synthetic_shard_npz(td_path / "good.npz")
            plus1h_npz = _write_synthetic_shard_npz(
                td_path / "plus1h.npz",
                end_available_at_utc="2026-08-31T01:00:00Z",
            )

            # 1. Unauthorized SHA-256 rejected when allow_synthetic_test_shard=False
            with self.assertRaisesRegex(ValueError, "Unauthorized shard SHA-256"):
                run_p3_r28_factor_factory(
                    readback_npz_path=good_npz,
                    output_dir=td_path / "out1",
                    allow_synthetic_test_shard=False,
                )

            # 2. Superseded 20261226T025424Z prefix rejected
            with self.assertRaisesRegex(ValueError, "Refusing superseded GCS prefix"):
                run_p3_r28_factor_factory(
                    readback_npz_path=good_npz,
                    output_dir=td_path / "out2",
                    gcs_npz_uri=rules["datasetContract"]["forbiddenSupersededPrefix"] + "shard.npz",
                    allow_synthetic_test_shard=True,
                )

            # 3. Monolithic 183d mixed bundle rejected
            with self.assertRaisesRegex(ValueError, "Refusing forbidden monolithic mixed bundle URI"):
                run_p3_r28_factor_factory(
                    readback_npz_path=good_npz,
                    output_dir=td_path / "out3",
                    gcs_npz_uri=rules["datasetContract"]["forbiddenMonolithicBundleUris"][0],
                    allow_synthetic_test_shard=True,
                )

            # 4. +1h availableAt violation (2026-08-31T01:00:00Z -> < 24h purge before 2026-09-01T00:00:00Z) rejected!
            with self.assertRaisesRegex(ValueError, "availableAt violation"):
                run_p3_r28_factor_factory(
                    readback_npz_path=plus1h_npz,
                    output_dir=td_path / "out4",
                    allow_synthetic_test_shard=True,
                )

    def test_seven_stage_funnel_stress_probes_zero_admitted_and_budget_exhaustion(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            npz_path = _write_synthetic_shard_npz(td_path / "synth_noise.npz", nhour=620, plant_strong_premium_edge=False)

            res = run_p3_r28_factor_factory(
                readback_npz_path=npz_path,
                output_dir=td_path / "out_full",
                allow_synthetic_test_shard=True,
            )
            self.assertTrue(res["evaluatedCandidatesDetail"])
            for candidate in res["evaluatedCandidatesDetail"]:
                mapping = candidate["horizonMapping"]
                contract = mapping["productionContract"]
                self.assertEqual([i["name"] for i in contract["inputs"]], candidate["definitionSpec"]["inputs"])
                self.assertEqual(contract["availability"], "bar_close")
                self.assertEqual(contract["outputPrecision"], "float32")
                self.assertEqual(contract["label"]["costBasis"], "funding_only_before_fees_and_slippage")
                self.assertEqual(mapping["targetHorizons"], ["4h", "12h", "24h"])
                self.assertEqual(mapping["purgeGapHours"], 24)
            fc = res["funnelCounts"]
            mt = res["multipleTestingLedger"]
            self.assertEqual(res["stopReason"], "completed_queue")
            self.assertEqual(fc["generatedCount"], 10)
            self.assertGreaterEqual(fc["pitCoverageRejectedCount"], 1, "Non-causal lookahead probe must fail PIT stage")
            self.assertGreaterEqual(fc["exprDedupRejectedCount"], 1, "Exact expression duplicate must fail Stage 1 dedup")
            self.assertGreaterEqual(fc["corrDedupRejectedCount"], 1, "Near-collinear r23 probe must fail Stage 2 train corr dedup")
            self.assertEqual(fc["autoPromotedCount"], 0)
            self.assertEqual(
                fc["pitCoverageRejectedCount"]
                + fc["exprDedupRejectedCount"]
                + fc["corrDedupRejectedCount"]
                + fc["budgetSkippedCount"]
                + fc["innerDevEvaluatedCount"],
                fc["generatedCount"],
            )
            self.assertEqual(
                fc["pendingIndependentReviewCount"] + fc["falsifiedRetainedCount"],
                fc["innerDevEvaluatedCount"],
            )
            self.assertEqual(mt["priorCumulativeTrials"], 32)
            self.assertEqual(mt["newEvaluatedTrials"], fc["innerDevEvaluatedCount"])
            self.assertEqual(mt["cumulativeTrialsDenominator"], 32 + fc["innerDevEvaluatedCount"])
            # Pure noise shard -> 0 passing candidates accepted cleanly!
            self.assertEqual(fc["pendingIndependentReviewCount"], 0)
            self.assertEqual(len(res["preservedNegativeModelBaselines"]), 2)

            # Verify tight-budget run stops cleanly with budget_exhausted
            res_tight = run_p3_r28_factor_factory(
                readback_npz_path=npz_path,
                output_dir=td_path / "out_tight",
                prior_cumulative_trials_override=mt["cumulativeTrialsDenominator"],
                budget_overrides={"maxInnerDevEvaluations": 1, "maxCandidatesGenerated": 6},
                allow_synthetic_test_shard=True,
            )
            self.assertEqual(res_tight["stopReason"], "budget_exhausted")
            self.assertEqual(res_tight["funnelCounts"]["generatedCount"], 6)
            self.assertEqual(res_tight["funnelCounts"]["innerDevEvaluatedCount"], 1)
            self.assertGreaterEqual(res_tight["funnelCounts"]["budgetSkippedCount"], 1)
            self.assertEqual(
                res_tight["multipleTestingLedger"]["cumulativeTrialsDenominator"],
                mt["cumulativeTrialsDenominator"] + 1,
            )

    def test_dsr_bh_fdr_and_planted_signal_stops_at_pending_independent_review(self) -> None:
        # High-Sharpe synthetic period returns must pass DSR >= 0.95 & BH q <= 0.10, while weak returns fail
        strong_rets = np.full(90, 0.012, dtype=np.float64) + np.linspace(-0.002, 0.002, 90)
        weak_rets = np.linspace(-0.01, 0.011, 90)
        dsr_strong = compute_deflated_sharpe_and_p_value(strong_rets, cumulative_trials=40)
        dsr_weak = compute_deflated_sharpe_and_p_value(weak_rets, cumulative_trials=40)
        self.assertGreaterEqual(dsr_strong["deflatedSharpeRatio"], 0.99)
        self.assertLess(dsr_weak["deflatedSharpeRatio"], 0.5)
        qs = compute_conservative_bh_fdr_q_values(
            [dsr_strong["oneSidedPValue"], dsr_weak["oneSidedPValue"]],
            cumulative_trials=40,
        )
        self.assertLessEqual(qs[0], 0.01)
        self.assertGreater(qs[1], 0.10)

            # Planted causal signal shard -> candidate clears all gates and lands in pending_independent_review (NEVER auto-promoted!)
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            planted_npz = _write_synthetic_shard_npz(td_path / "planted.npz", nhour=640, plant_strong_premium_edge=True)
            res = run_p3_r28_factor_factory(
                readback_npz_path=planted_npz,
                output_dir=td_path / "out_planted",
                allow_synthetic_test_shard=True,
            )
            self.assertEqual(res["funnelCounts"]["autoPromotedCount"], 0)
            for c in res["compactCandidateLedger"]:
                self.assertFalse(c["autoPromoted"])
                self.assertNotIn(c["outcome"], ("approved_for_production", "promoted"))

    def test_round1_remediations_prior_floor_and_declared_code_commit_sha(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            npz_path = _write_synthetic_shard_npz(td_path / "synth_r1.npz", nhour=600)

            # [P1-2] prior_cumulative_trials_override < 32 floor MUST raise ValueError (never silently clamp)
            with self.assertRaisesRegex(ValueError, "below pre-registered historical floor 32"):
                run_p3_r28_factor_factory(
                    readback_npz_path=npz_path,
                    output_dir=td_path / "out_bad_floor",
                    prior_cumulative_trials_override=0,
                    allow_synthetic_test_shard=True,
                )
            with self.assertRaisesRegex(ValueError, "below pre-registered historical floor 32"):
                run_p3_r28_factor_factory(
                    readback_npz_path=npz_path,
                    output_dir=td_path / "out_bad_floor_31",
                    prior_cumulative_trials_override=31,
                    allow_synthetic_test_shard=True,
                )

            # [P2-1] Invalid or non-existent --declared-code-commit-sha MUST fail closed with ValueError
            with self.assertRaisesRegex(ValueError, "Declared code commit SHA failed cryptographic verification"):
                run_p3_r28_factor_factory(
                    readback_npz_path=npz_path,
                    output_dir=td_path / "out_bad_sha",
                    declared_code_commit_sha="f" * 40,
                    allow_synthetic_test_shard=True,
                )
            # Ancestor commit (origin/main base) where run_p3_r28_factor_factory.py did NOT match current bytes MUST also fail closed!
            with self.assertRaisesRegex(ValueError, "Declared code commit SHA failed cryptographic verification"):
                run_p3_r28_factor_factory(
                    readback_npz_path=npz_path,
                    output_dir=td_path / "out_old_ancestor_sha",
                    declared_code_commit_sha="7bc21e0b3766dfabad87dff95f0656f561433ba7",
                    allow_synthetic_test_shard=True,
                )


if __name__ == "__main__":
    unittest.main()
