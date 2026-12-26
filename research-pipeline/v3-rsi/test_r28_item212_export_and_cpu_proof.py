"""Offline deterministic unit tests for Item #212 source-isolated R28 exporter, local-CPU proof runner & V3 driver.

Zero network calls, zero GCS credentials, zero Docker/live MondayV3 calls — 100% CI offline-safe.
"""
from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from export_r28_nonsealed_shard import (
    BAR_DURATION_MS,
    DEFAULT_EARLIEST_PROTECTED_UTC,
    DEFAULT_END_UTC,
    DEFAULT_START_UTC,
    HOUR_MS,
    MAX_BAR_AVAILABLE_AT_UTC,
    REQUIRED_PANEL_ARRAYS,
    SUPERSEDED_OLD_GCS_PREFIX,
    SYMBOLS_36,
    assemble_symbol_series,
    assert_bar_open_and_available_at_in_window,
    assert_bar_timestamp_in_window,
    assert_gcs_prefix_not_superseded,
    assert_query_window_isolated,
    build_available_at_grid,
    build_hourly_grid,
    parse_utc_iso_to_ms,
    sha256_file,
    validate_readback_npz,
    validate_window_bounds,
)
from run_r28_local_cpu_real_proof import (
    DEFAULT_SPLIT_SPEC,
    compute_pre_all_costs_backtest_accounting,
    validate_available_at_split_isolation,
)


class TestR28Item212ExportAndCpuProofOffline(unittest.TestCase):
    def test_window_bounds_enforces_close_time_available_at_24h_purge(self) -> None:
        start_ms = parse_utc_iso_to_ms(DEFAULT_START_UTC)
        end_ms = parse_utc_iso_to_ms(DEFAULT_END_UTC)
        prot_ms = parse_utc_iso_to_ms(DEFAULT_EARLIEST_PROTECTED_UTC)

        meta = validate_window_bounds(start_ms=start_ms, end_ms=end_ms, earliest_protected_ms=prot_ms)
        self.assertEqual(meta["startUtc"], "2026-06-01T00:00:00Z")
        self.assertEqual(meta["endUtc"], "2026-08-30T23:00:00Z")
        self.assertEqual(meta["startAvailableAtUtc"], "2026-06-01T01:00:00Z")
        self.assertEqual(meta["endAvailableAtUtc"], "2026-08-31T00:00:00Z")
        self.assertEqual(meta["maxDecisionBarOpenUtc"], "2026-08-29T23:00:00Z")
        self.assertEqual(meta["maxDecisionBarAvailableAtUtc"], "2026-08-30T00:00:00Z")
        self.assertEqual(meta["purgeHoursFromMaxAvailableAtToProtected"], 24.0)
        self.assertEqual(meta["totalMarginHoursFromMaxDecisionAvailableAtToProtected"], 48.0)
        self.assertEqual(meta["nhour"], 2184)

        # +1h Boundary Violation #1: bar open_ts = 2026-08-31T00:00:00Z closes at 2026-08-31T01:00:00Z (only 23h purge!)
        bad_open_2026_08_31 = parse_utc_iso_to_ms("2026-08-31T00:00:00Z")
        with self.assertRaises(ValueError):
            validate_window_bounds(
                start_ms=start_ms,
                end_ms=bad_open_2026_08_31,
                earliest_protected_ms=prot_ms,
            )

    def test_query_bar_available_at_and_superseded_gcs_guards_fail_closed(self) -> None:
        start_ms = parse_utc_iso_to_ms(DEFAULT_START_UTC)
        end_ms = parse_utc_iso_to_ms(DEFAULT_END_UTC)  # 2026-08-30T23:00:00Z
        max_avail_ms = parse_utc_iso_to_ms(MAX_BAR_AVAILABLE_AT_UTC)  # 2026-08-31T00:00:00Z

        assert_query_window_isolated(start_ms, end_ms, min_ms=start_ms, max_ms=end_ms)
        assert_bar_open_and_available_at_in_window(
            end_ms,
            min_open_ms=start_ms,
            max_open_ms=end_ms,
            max_available_at_ms=max_avail_ms,
        )
        assert_bar_timestamp_in_window(max_avail_ms, min_ms=start_ms, max_ms=max_avail_ms)

        # Reject bar open_ts = 2026-08-31T00:00:00Z (availableAt = 2026-08-31T01:00:00Z)
        with self.assertRaises(ValueError):
            assert_bar_open_and_available_at_in_window(
                end_ms + HOUR_MS,
                min_open_ms=start_ms,
                max_open_ms=end_ms + HOUR_MS,
                max_available_at_ms=max_avail_ms,
            )
        with self.assertRaises(ValueError):
            assert_query_window_isolated(start_ms, end_ms + HOUR_MS, min_ms=start_ms, max_ms=end_ms)
        with self.assertRaises(ValueError):
            assert_bar_timestamp_in_window(max_avail_ms + 1, min_ms=start_ms, max_ms=max_avail_ms)

        # Superseded GCS prefix must never be touched or overwritten
        with self.assertRaises(RuntimeError):
            assert_gcs_prefix_not_superseded(SUPERSEDED_OLD_GCS_PREFIX)
        with self.assertRaises(RuntimeError):
            assert_gcs_prefix_not_superseded(SUPERSEDED_OLD_GCS_PREFIX.rstrip("/"))
        assert_gcs_prefix_not_superseded(
            "gs://monday-oi-research-2026/non-sealed-exports/r28-bybit-1h-20260601-20260830t23-avail20260831t00-item212-test/"
        )

    def test_assemble_symbol_series_close_time_available_at_oi_and_funding_mapping(self) -> None:
        start_ms = parse_utc_iso_to_ms("2026-06-01T00:00:00Z")
        end_ms = start_ms + 9 * HOUR_MS  # 10 bars: open 00:00..09:00Z, availableAt 01:00..10:00Z
        ts = build_hourly_grid(start_ms, end_ms)
        avail = build_available_at_grid(ts)

        klines = {
            int(t): (100.0 + i, 101.0 + i, 99.0 + i, 100.5 + i, 10.0, 1000.0)
            for i, t in enumerate(ts)
            if i != 3
        }
        # OI snapshots keyed by point-in-time snapshot timestamp == available_at_ms[i]
        oi = {int(a): 5000.0 + i * 10.0 for i, a in enumerate(avail) if i != 5}
        premium = {int(t): -0.0002 for t in ts}
        # Funding settlements:
        #   - 00:00Z (== start_ms): boundary settlement before bar 0 holding period -> seeds funding_last[0..6], funding_bar[0] = 0.0
        #   - 08:00Z (== avail[7], open[7]=07:00Z): settles at close of bar 7 -> funding_bar[7] = -0.0003, funding_last[7..] = -0.0003
        #   - 10:00Z (== avail[9], open[9]=09:00Z): settles at close of bar 9 -> funding_bar[9] = +0.0002, funding_last[9] = +0.0002
        funding = {
            int(start_ms): 0.0001,
            int(avail[7]): -0.0003,
            int(avail[9]): 0.0002,
        }

        arrays, quality = assemble_symbol_series(
            ts,
            symbol="BTCUSDT",
            kline_rows=klines,
            oi_rows=oi,
            funding_rows=funding,
            premium_rows=premium,
            start_ms=start_ms,
            end_ms=end_ms,
        )
        self.assertEqual(set(arrays.keys()), set(REQUIRED_PANEL_ARRAYS))
        self.assertAlmostEqual(float(arrays["close"][3]), float(arrays["close"][2]))
        self.assertEqual(float(arrays["volume"][3]), 0.0)
        self.assertAlmostEqual(float(arrays["open_interest"][5]), float(arrays["open_interest"][4]))

        # Verify causal funding mapping
        self.assertEqual(float(arrays["funding_bar"][0]), 0.0)
        self.assertAlmostEqual(float(arrays["funding_last"][0]), 0.0001)
        self.assertAlmostEqual(float(arrays["funding_last"][6]), 0.0001)
        self.assertAlmostEqual(float(arrays["funding_bar"][7]), -0.0003)
        self.assertEqual(float(arrays["funding_bar"][8]), 0.0)
        self.assertAlmostEqual(float(arrays["funding_last"][7]), -0.0003)
        self.assertAlmostEqual(float(arrays["funding_last"][8]), -0.0003)
        self.assertAlmostEqual(float(arrays["funding_bar"][9]), 0.0002)
        self.assertAlmostEqual(float(arrays["funding_last"][9]), 0.0002)
        self.assertTrue(quality["fundingInitialBoundarySettlementPresent"])
        self.assertEqual(quality["fundingLeadingZeroBarsBeforeFirstSettlement"], 0)
        self.assertEqual(quality["fundingSettlementBars"], 2)
        self.assertFalse(quality["anyNonFinite"])

        # Reject kline open_ts past end_ms (whose availableAt exceeds end_ms + 1h)
        bad_klines = dict(klines)
        bad_klines[end_ms + HOUR_MS] = (100.0, 101.0, 99.0, 100.0, 1.0, 100.0)
        with self.assertRaises(ValueError):
            assemble_symbol_series(
                ts,
                symbol="BTCUSDT",
                kline_rows=bad_klines,
                oi_rows=oi,
                funding_rows=funding,
                premium_rows=premium,
                start_ms=start_ms,
                end_ms=end_ms,
            )

        # Reject funding event even 1ms past max availableAt (end_ms + 1h)
        bad_funding = dict(funding)
        bad_funding[int(avail[-1]) + 1] = 0.0001
        with self.assertRaises(ValueError):
            assemble_symbol_series(
                ts,
                symbol="BTCUSDT",
                kline_rows=klines,
                oi_rows=oi,
                funding_rows=bad_funding,
                premium_rows=premium,
                start_ms=start_ms,
                end_ms=end_ms,
            )

    def test_validate_readback_npz_verifies_available_at_ms_and_cutoff(self) -> None:
        start_ms = parse_utc_iso_to_ms(DEFAULT_START_UTC)
        end_ms = parse_utc_iso_to_ms(DEFAULT_END_UTC)  # 2026-08-30T23:00:00Z
        max_avail_ms = parse_utc_iso_to_ms(MAX_BAR_AVAILABLE_AT_UTC)  # 2026-08-31T00:00:00Z
        ts = build_hourly_grid(start_ms, end_ms)
        avail = build_available_at_grid(ts)
        ns, nb = len(SYMBOLS_36), len(ts)
        self.assertEqual(nb, 2184)
        panel = {k: np.ones((ns, nb), dtype=np.float64) for k in REQUIRED_PANEL_ARRAYS}

        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "shard.npz"
            np.savez_compressed(
                p,
                timestamps_ms=ts,
                available_at_ms=avail,
                symbols=np.array(SYMBOLS_36, dtype="<U24"),
                **panel,
            )
            sha = sha256_file(p)
            res = validate_readback_npz(
                p,
                expected_sha256=sha,
                expected_start_ms=start_ms,
                expected_max_end_ms=end_ms,
                expected_max_available_at_ms=max_avail_ms,
                expected_symbols=SYMBOLS_36,
            )
            self.assertTrue(res["verified"])
            self.assertEqual(res["nhour"], 2184)
            self.assertEqual(res["tMaxUtc"], "2026-08-30T23:00:00Z")
            self.assertEqual(res["availableAtMaxUtc"], "2026-08-31T00:00:00Z")
            self.assertEqual(res["timestampsExceedingCutoffCount"], 0)
            self.assertEqual(res["availableAtExceedingCutoffCount"], 0)

            # Fail closed if .npz omits available_at_ms
            p_no_avail = Path(td) / "no_avail.npz"
            np.savez_compressed(p_no_avail, timestamps_ms=ts, symbols=np.array(SYMBOLS_36, dtype="<U24"), **panel)
            with self.assertRaises(ValueError):
                validate_readback_npz(
                    p_no_avail,
                    expected_sha256=sha256_file(p_no_avail),
                    expected_start_ms=start_ms,
                    expected_max_end_ms=end_ms,
                    expected_max_available_at_ms=max_avail_ms,
                )

            # Fail closed if .npz includes open_ts = 2026-08-31T00:00:00Z (availableAt = 2026-08-31T01:00:00Z)
            ts_bad = build_hourly_grid(start_ms, end_ms + HOUR_MS)
            avail_bad = build_available_at_grid(ts_bad)
            panel_bad = {k: np.ones((ns, len(ts_bad)), dtype=np.float64) for k in REQUIRED_PANEL_ARRAYS}
            p_bad = Path(td) / "bad_0831.npz"
            np.savez_compressed(
                p_bad,
                timestamps_ms=ts_bad,
                available_at_ms=avail_bad,
                symbols=np.array(SYMBOLS_36, dtype="<U24"),
                **panel_bad,
            )
            with self.assertRaises(ValueError):
                validate_readback_npz(
                    p_bad,
                    expected_sha256=sha256_file(p_bad),
                    expected_start_ms=start_ms,
                    expected_max_end_ms=end_ms,
                    expected_max_available_at_ms=max_avail_ms,
                )

    def test_available_at_split_isolation_and_all_plus_1h_boundary_rejections(self) -> None:
        start_ms = parse_utc_iso_to_ms(DEFAULT_START_UTC)
        end_ms = parse_utc_iso_to_ms(DEFAULT_END_UTC)  # 2026-08-30T23:00:00Z
        ts = build_hourly_grid(start_ms, end_ms)
        avail = build_available_at_grid(ts)

        split_meta = validate_available_at_split_isolation(ts, DEFAULT_SPLIT_SPEC, available_at_ms=avail)
        self.assertEqual(split_meta["nhour"], 2184)
        self.assertEqual(split_meta["trainDecisionBarCount"], 1248)
        self.assertEqual(split_meta["trainDecisionOpenWindowUtc"], ["2026-06-08T00:00:00Z", "2026-07-29T23:00:00Z"])
        self.assertEqual(split_meta["trainDecisionAvailableAtWindowUtc"], ["2026-06-08T01:00:00Z", "2026-07-30T00:00:00Z"])
        self.assertEqual(split_meta["trainOuter"]["maxLabelAvailableAtUtc"], "2026-07-31T00:00:00Z")
        self.assertEqual(split_meta["trainToInnerDevPurge"]["purgeHoursFromLabelAvailableAtToInnerDevOpen"], 24.0)

        tcn_meta = split_meta["tcnInternalEarlyStop"]
        self.assertEqual(tcn_meta["innerTrainDecisionIdxRange"], [168, 1151])
        self.assertEqual(tcn_meta["innerTrainDecisionBarCount"], 984)
        self.assertEqual(tcn_meta["innerTrainMaxLabelAvailableAtUtc"], "2026-07-20T00:00:00Z")
        self.assertEqual(tcn_meta["internalPurgeIdxRange"], [1176, 1199])
        self.assertEqual(tcn_meta["internalPurgeHoursFromLabelAvailableAtToEsOpen"], 24.0)
        self.assertEqual(tcn_meta["internalPurgeHoursFromLabelAvailableAtToEsAvailableAt"], 25.0)
        self.assertEqual(tcn_meta["innerEsDecisionIdxRange"], [1200, 1415])
        self.assertEqual(tcn_meta["innerEsDecisionBarCount"], 216)

        for fold in split_meta["arm0bInternalPurgedCv"]["folds"]:
            self.assertEqual(fold["internalPurgeHoursFromLabelAvailableAtToValOpen"], 24.0)

        self.assertEqual(split_meta["innerDevDecisionBarCount"], 696)
        self.assertEqual(split_meta["innerDevDecisionOpenWindowUtc"], ["2026-08-01T00:00:00Z", "2026-08-29T23:00:00Z"])
        self.assertEqual(split_meta["innerDevDecisionAvailableAtWindowUtc"], ["2026-08-01T01:00:00Z", "2026-08-30T00:00:00Z"])
        self.assertEqual(split_meta["maxLabelAvailableAtUtc"], "2026-08-31T00:00:00Z")
        self.assertEqual(split_meta["innerDevToProtectedPurge"]["purgeHoursFromLabelAvailableAtToProtectedStart"], 24.0)
        self.assertEqual(split_meta["innerDevToProtectedPurge"]["marginHoursFromMaxDecisionAvailableAtToProtectedStart"], 48.0)

        # Rejection 1: Grid containing bar open_ts = 2026-08-31T00:00:00Z (availableAt = 2026-08-31T01:00:00Z -> only 23h before 09-01)
        ts_2185 = build_hourly_grid(start_ms, parse_utc_iso_to_ms("2026-08-31T00:00:00Z"))
        with self.assertRaises(ValueError):
            validate_available_at_split_isolation(ts_2185, DEFAULT_SPLIT_SPEC)

        # Rejection 2: Decision bar open_ts = 2026-08-30T00:00:00Z (idx 2160 -> +24h label bar 2184 -> label_availableAt 2026-08-31T01:00:00Z)
        bad_decision_0830 = dict(DEFAULT_SPLIT_SPEC)
        bad_decision_0830["inner_dev_decision_hi"] = 2161
        bad_decision_0830["inner_dev_label_end_idx"] = 2184
        with self.assertRaises(ValueError):
            validate_available_at_split_isolation(ts, bad_decision_0830)
        with self.assertRaises(ValueError):
            validate_available_at_split_isolation(ts_2185, bad_decision_0830)

        # Rejection 3: train -> inner_dev split off by 1h (only 23h between train_label_availableAt and inner_dev_first_open!)
        bad_train_plus_1h = dict(DEFAULT_SPLIT_SPEC)
        bad_train_plus_1h["train_decision_hi"] = 1417  # last decision 1416 -> label 1440 -> label_avail 07-31T01:00Z (23h before 08-01T00:00Z)
        bad_train_plus_1h["train_label_end_idx"] = 1440
        with self.assertRaises(ValueError):
            validate_available_at_split_isolation(ts, bad_train_plus_1h)

        bad_dev_minus_1h = dict(DEFAULT_SPLIT_SPEC)
        bad_dev_minus_1h["inner_dev_decision_lo"] = 1463  # open 07-31T23:00Z -> only 23h after train label_avail 07-31T00:00Z
        with self.assertRaises(ValueError):
            validate_available_at_split_isolation(ts, bad_dev_minus_1h)

        # Rejection 4A: Old TCN internal split tr_last=1175 (hi=1176), es_start=1200 (0h post-label_availableAt purge!)
        bad_tcn_0h = dict(DEFAULT_SPLIT_SPEC)
        bad_tcn_0h["tcn_inner_tr_hi"] = 1176
        bad_tcn_0h["tcn_inner_tr_label_end_idx"] = 1199
        with self.assertRaises(ValueError):
            validate_available_at_split_isolation(ts, bad_tcn_0h)

        # Rejection 4B: Off-by-1h TCN internal split tr_last=1152 (hi=1153), es_start=1200 (only 23h post-label_availableAt purge!)
        bad_tcn_23h = dict(DEFAULT_SPLIT_SPEC)
        bad_tcn_23h["tcn_inner_tr_hi"] = 1153
        bad_tcn_23h["tcn_inner_tr_label_end_idx"] = 1176
        with self.assertRaises(ValueError):
            validate_available_at_split_isolation(ts, bad_tcn_23h)

        # Rejection 5: arm0b inner CV index gap < 48h (e.g. 24h -> 0h post-label purge; 47h -> 23h post-label purge)
        for bad_cv_gap in (24, 47):
            bad_arm0b = dict(DEFAULT_SPLIT_SPEC)
            bad_arm0b["arm0b_inner_cv_index_gap_hours"] = bad_cv_gap
            with self.assertRaises(ValueError):
                validate_available_at_split_isolation(ts, bad_arm0b)

    def test_pre_all_costs_identity_and_honest_december_timestamps_no_backdating(self) -> None:
        rng = np.random.default_rng(7)
        ns, L = 12, 96
        alpha = rng.normal(0.0, 1.0, size=(ns, L))
        rv72 = np.full((ns, L), 30.0, dtype=np.float64)
        rets = rng.normal(0.0, 0.004, size=(ns, L))
        close = 100.0 * np.exp(np.cumsum(rets, axis=1))
        funding_bar = np.zeros((ns, L), dtype=np.float64)

        bt = compute_pre_all_costs_backtest_accounting(alpha, rv72, close, funding_bar, rebal_hours=8, smooth=0.35)
        self.assertEqual(bt["grossAccountingBasis"], "pre_all_costs")
        self.assertGreaterEqual(bt["venueFeeBps"], 0.0)
        self.assertGreaterEqual(bt["slippageBps"], 0.0)
        self.assertAlmostEqual(bt["venueFeeBps"] + bt["slippageBps"], bt["totalCostBps"], places=4)
        self.assertAlmostEqual(bt["grossReturnBps"] - bt["totalCostBps"], bt["netReturnBps"], places=4)
        self.assertEqual(bt["identityResidualBps"], 0.0)

        # Offline Node verification of honest December 2026 registration timestamp schedule & August backdating rejection
        driver_mjs = (HERE / "p2-r28-real-cpu-v3-driver.mjs").resolve()
        node_script = (
            f"import {{ assertHonestDecemberTimestamp, deriveHonestRegistrationTimestamps, HISTORICAL_AUGUST_END_AS_OF_UTC }} "
            f"from {json.dumps(driver_mjs.as_uri())};\n"
            "const sched = deriveHonestRegistrationTimestamps({\n"
            "  runGeneratedAtUtc: '2026-12-26T04:00:00.000Z',\n"
            "  registrationStartedAtUtc: '2026-12-26T04:00:05.000Z',\n"
            "});\n"
            "let rejectedAug = false;\n"
            "try { assertHonestDecemberTimestamp('2026-08-31T06:00:00.000Z', 'Factor.knownAt'); } catch { rejectedAug = true; }\n"
            "let rejectedRunAug = false;\n"
            "try { deriveHonestRegistrationTimestamps({ runGeneratedAtUtc: '2026-08-31T23:00:00.000Z', registrationStartedAtUtc: '2026-12-26T04:00:05.000Z' }); } catch { rejectedRunAug = true; }\n"
            "console.log(JSON.stringify({ sched, rejectedAug, rejectedRunAug, augEnd: HISTORICAL_AUGUST_END_AS_OF_UTC }));\n"
        )
        proc = subprocess.run(["node", "--input-type=module", "-e", node_script], capture_output=True, text=True, check=False)
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        res = json.loads(proc.stdout)
        self.assertTrue(res["rejectedAug"])
        self.assertTrue(res["rejectedRunAug"])
        self.assertEqual(res["augEnd"], "2026-08-31T23:59:59.000Z")
        sched = res["sched"]
        self.assertEqual(sched["historicalMarketWindows"]["innerDevRangeToUtc"], "2026-08-31T00:00:00.000Z")
        ordered_ts = [
            sched["runGeneratedAtUtc"],
            sched["registrationStartedAtUtc"],
            sched["studyKnownAt"],
            sched["trainSplitKnownAt"],
            sched["innerDevSplitKnownAt"],
            sched["factorKnownAt"],
            sched["factorVersionKnownAt"],
            sched["evaluationKnownAt"],
            sched["directiveRecordedAt"],
            sched["factorEvaluatedAt"],
            sched["playbookKnownAt"],
            sched["consumptionRecordedAt"],
        ]
        for iso_val in ordered_ts:
            self.assertTrue(iso_val.startswith("2026-12-"), msg=f"Expected December 2026 UTC, got {iso_val}")
        self.assertEqual(ordered_ts, sorted(ordered_ts))


if __name__ == "__main__":
    unittest.main()
