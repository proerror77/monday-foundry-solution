"""Offline deterministic unit tests for Item #212 source-isolated R28 exporter & local-CPU proof runner.

Zero network calls, zero GCS credentials, zero live MondayV3 calls — 100% CI offline-safe.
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

from export_r28_nonsealed_shard import (
    DEFAULT_EARLIEST_PROTECTED_UTC,
    DEFAULT_END_UTC,
    DEFAULT_START_UTC,
    HOUR_MS,
    REQUIRED_PANEL_ARRAYS,
    SYMBOLS_36,
    assemble_symbol_series,
    assert_bar_timestamp_in_window,
    assert_query_window_isolated,
    build_hourly_grid,
    parse_utc_iso_to_ms,
    sha256_file,
    validate_readback_npz,
    validate_window_bounds,
)
from run_r28_local_cpu_real_proof import (
    DEFAULT_SPLIT_SPEC,
    compute_pre_all_costs_backtest_accounting,
    verify_split_isolation,
)


class TestR28Item212ExportAndCpuProofOffline(unittest.TestCase):
    def test_window_bounds_enforces_24h_purge_before_earliest_protected_window(self) -> None:
        start_ms = parse_utc_iso_to_ms(DEFAULT_START_UTC)
        end_ms = parse_utc_iso_to_ms(DEFAULT_END_UTC)
        prot_ms = parse_utc_iso_to_ms(DEFAULT_EARLIEST_PROTECTED_UTC)

        meta = validate_window_bounds(start_ms=start_ms, end_ms=end_ms, earliest_protected_ms=prot_ms)
        self.assertEqual(meta["startUtc"], "2026-06-01T00:00:00Z")
        self.assertEqual(meta["endUtc"], "2026-08-31T00:00:00Z")
        self.assertEqual(meta["maxDecisionBarUtc"], "2026-08-30T00:00:00Z")
        self.assertEqual(meta["totalMarginHoursFromMaxDecisionToProtected"], 48)
        self.assertEqual(meta["nhour"], 2185)

        # Fail closed if end_ms encroaches even 1h into the 24h purge gap before 2026-09-01T00:00:00Z
        with self.assertRaises(ValueError):
            validate_window_bounds(
                start_ms=start_ms,
                end_ms=end_ms + HOUR_MS,
                earliest_protected_ms=prot_ms,
            )

    def test_query_and_bar_timestamp_guards_fail_closed_outside_window(self) -> None:
        start_ms = parse_utc_iso_to_ms(DEFAULT_START_UTC)
        end_ms = parse_utc_iso_to_ms(DEFAULT_END_UTC)

        assert_query_window_isolated(start_ms, end_ms, min_ms=start_ms, max_ms=end_ms)
        assert_bar_timestamp_in_window(start_ms, min_ms=start_ms, max_ms=end_ms)
        assert_bar_timestamp_in_window(end_ms, min_ms=start_ms, max_ms=end_ms)

        with self.assertRaises(ValueError):
            assert_query_window_isolated(start_ms, end_ms + HOUR_MS, min_ms=start_ms, max_ms=end_ms)
        with self.assertRaises(ValueError):
            assert_query_window_isolated(start_ms - HOUR_MS, end_ms, min_ms=start_ms, max_ms=end_ms)
        with self.assertRaises(ValueError):
            assert_bar_timestamp_in_window(end_ms + HOUR_MS, min_ms=start_ms, max_ms=end_ms)
        with self.assertRaises(ValueError):
            assert_bar_timestamp_in_window(start_ms - 1, min_ms=start_ms, max_ms=end_ms)

    def test_assemble_symbol_series_funding_mapping_and_missing_fill_diagnostics(self) -> None:
        start_ms = parse_utc_iso_to_ms("2026-06-01T00:00:00Z")
        end_ms = start_ms + 9 * HOUR_MS
        ts = build_hourly_grid(start_ms, end_ms)

        # Leave bar index 3 missing in kline and bar index 5 missing in OI to test causal ffill accounting
        klines = {
            int(t): (100.0 + i, 101.0 + i, 99.0 + i, 100.5 + i, 10.0, 1000.0)
            for i, t in enumerate(ts)
            if i != 3
        }
        oi = {int(t): 5000.0 + i * 10.0 for i, t in enumerate(ts) if i != 5}
        premium = {int(t): -0.0002 for t in ts}
        funding = {int(ts[0]): 0.0001, int(ts[8]): -0.0003}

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
        self.assertAlmostEqual(float(arrays["funding_bar"][0]), 0.0001)
        self.assertEqual(float(arrays["funding_bar"][1]), 0.0)
        self.assertAlmostEqual(float(arrays["funding_last"][7]), 0.0001)
        self.assertAlmostEqual(float(arrays["funding_last"][8]), -0.0003)
        self.assertAlmostEqual(float(arrays["funding_last"][9]), -0.0003)
        self.assertEqual(quality["klineFill"]["forwardFilledBars"], 1)
        self.assertEqual(quality["openInterestFill"]["forwardFilledBars"], 1)
        self.assertEqual(quality["fundingSettlementEvents"], 2)
        self.assertFalse(quality["anyNonFinite"])

        # Reject out-of-window bar injected into any source map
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

    def test_validate_readback_npz_checks_sha_btc_index_and_cutoff(self) -> None:
        start_ms = parse_utc_iso_to_ms(DEFAULT_START_UTC)
        end_ms = start_ms + 47 * HOUR_MS
        ts = build_hourly_grid(start_ms, end_ms)
        ns, nb = len(SYMBOLS_36), len(ts)
        panel = {k: np.ones((ns, nb), dtype=np.float64) for k in REQUIRED_PANEL_ARRAYS}

        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "shard.npz"
            np.savez_compressed(p, timestamps_ms=ts, symbols=np.array(SYMBOLS_36, dtype="<U24"), **panel)
            sha = sha256_file(p)
            res = validate_readback_npz(
                p,
                expected_sha256=sha,
                expected_start_ms=start_ms,
                expected_max_end_ms=end_ms,
                expected_symbols=SYMBOLS_36,
            )
            self.assertTrue(res["verified"])
            self.assertEqual(res["btcReferenceSymbol"], "BTCUSDT")
            self.assertEqual(res["timestampsExceedingCutoffCount"], 0)

            # Fail closed on SHA mismatch
            with self.assertRaises(ValueError):
                validate_readback_npz(
                    p,
                    expected_sha256="0" * 64,
                    expected_start_ms=start_ms,
                    expected_max_end_ms=end_ms,
                    expected_symbols=SYMBOLS_36,
                )

            # Fail closed if max_end_ms cutoff is exceeded
            with self.assertRaises(ValueError):
                validate_readback_npz(
                    p,
                    expected_sha256=sha,
                    expected_start_ms=start_ms,
                    expected_max_end_ms=end_ms - HOUR_MS,
                    expected_symbols=SYMBOLS_36,
                )

    def test_split_isolation_and_pre_all_costs_identity_offline(self) -> None:
        start_ms = parse_utc_iso_to_ms(DEFAULT_START_UTC)
        end_ms = parse_utc_iso_to_ms(DEFAULT_END_UTC)
        ts = build_hourly_grid(start_ms, end_ms)

        split_meta = verify_split_isolation(ts, DEFAULT_SPLIT_SPEC)
        self.assertEqual(split_meta["trainDecisionWindowUtc"], ["2026-06-08T00:00:00Z", "2026-07-30T00:00:00Z"])
        self.assertEqual(split_meta["trainSplitRangeUtc"], ["2026-06-08T00:00:00Z", "2026-07-31T00:00:00Z"])
        self.assertEqual(split_meta["innerDevDecisionWindowUtc"], ["2026-08-01T00:00:00Z", "2026-08-30T00:00:00Z"])
        self.assertEqual(split_meta["innerDevSplitRangeUtc"], ["2026-08-01T00:00:00Z", "2026-08-31T00:00:00Z"])
        self.assertEqual(split_meta["maxDecisionBarTsUtc"], "2026-08-30T00:00:00Z")
        self.assertEqual(split_meta["maxLabelEndTsUtc"], "2026-08-31T00:00:00Z")

        # Violating purge gap between train and inner_dev must fail closed
        bad_spec = dict(DEFAULT_SPLIT_SPEC)
        bad_spec["inner_dev_decision_lo"] = DEFAULT_SPLIT_SPEC["train_label_end_idx"] + 12
        with self.assertRaises(ValueError):
            verify_split_isolation(ts, bad_spec)

        # Deterministic offline synthetic check of pre_all_costs identity math (`gross - fee - slip == net`)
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


if __name__ == "__main__":
    unittest.main()
