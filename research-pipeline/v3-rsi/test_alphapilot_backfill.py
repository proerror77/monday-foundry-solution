"""Offline deterministic unit tests for AlphaPilot historical gap detection,
partition-level ProtectedWindowBoundary safety gate, zero Bybit substitution,
non-overwriting authoritative conflict preservation, anomaly quarantine,
repo-path staging protection, and idempotent re-run invariance.
"""
from __future__ import annotations

import datetime as dt
import http.server
import io
import json
import math
import tempfile
import threading
import unittest
import urllib.parse
from pathlib import Path
from typing import Any, Dict, List

import pyarrow as pa
import pyarrow.parquet as pq

from alphapilot_backfill import (
    ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
    BOUNDARY_PROJECTION_VERSION,
    BackfillGateError,
    canonical_json,
    compute_partition_time_bounds,
    default_https_fetcher,
    detect_gaps,
    normalize_symbol_to_coin,
    run_on_demand_backfill,
    sha256_hex_bytes,
    sha256_hex_str,
)


def make_test_boundary_projection(
    dataset_family: str = "monday.alphapilot_historical.v1",
    protected_windows: List[Dict[str, Any]] | None = None,
    producer: str = "independent-evaluator",
    completeness: str = "complete",
    generated_at: str = "2026-12-25T00:00:00.000Z",
    expires_at: str = "2027-01-25T00:00:00.000Z",
    tamper_digest: bool = False,
) -> Dict[str, Any]:
    if protected_windows is None:
        protected_windows = [
            {
                "windowId": "src:split:r28-blind-oos-sep-nov",
                "role": "validation",
                "rangeFrom": "2026-09-01T00:00:00.000Z",
                "rangeTo": "2026-12-01T00:00:00.000Z",
                "purgeGapSeconds": 86400,
            },
            {
                "windowId": "src:split:r31-sealed-holdout-dec08-15",
                "role": "sealed_holdout",
                "rangeFrom": "2026-12-08T00:00:00.000Z",
                "rangeTo": "2026-12-15T04:00:00.000Z",
                "purgeGapSeconds": 86400,
            },
        ]
    digest = sha256_hex_str(canonical_json({
        "boundaryAuthorityProducer": producer,
        "boundaryCompleteness": completeness,
        "boundaryExpiresAt": expires_at,
        "boundaryGeneratedAt": generated_at,
        "boundaryProjectionVersion": BOUNDARY_PROJECTION_VERSION,
        "datasetFamily": dataset_family,
        "protectedWindowCount": len(protected_windows),
        "protectedWindows": protected_windows,
        "restrictedRefDigests": [],
    }))
    if tamper_digest:
        digest = "0" * 64
    return {
        "splitId": f"gov:boundary:{dataset_family}",
        "role": "boundary_projection",
        "datasetFamily": dataset_family,
        "boundaryProjectionVersion": BOUNDARY_PROJECTION_VERSION,
        "boundaryAuthorityProducer": producer,
        "boundaryCompleteness": completeness,
        "boundaryGeneratedAt": generated_at,
        "boundaryExpiresAt": expires_at,
        "protectedWindowCount": len(protected_windows),
        "protectedWindowsJson": json.dumps(protected_windows),
        "restrictedRefDigestsJson": "[]",
        "boundaryIntegrityDigest": digest,
        "dataClassification": {"sensitivity": "INTERNAL", "compartments": []},
        "markings": [],
    }


def make_test_catalog_source(dataset_family: str = "monday.alphapilot_historical.v1") -> Dict[str, Any]:
    periods = [f"{yr:04d}-{mo:02d}" for yr in range(2020, 2027) for mo in range(1, 13)]
    return {
        "sourceId": "gov:hist-src:alphapilot",
        "sourceSlug": "alphapilot",
        "indexUrl": "https://data.alphapilot.tech/index.json",
        "indexSha256": "6e723643a831265905ed0dc9e3b839babbf0d213a097fe92d5dbd1039668ff3e",
        "changelogRevision": "2026-12-26",
        "datasetFamily": dataset_family,
        "supportedVenues": ["binance", "crypto", "hyperliquid", "hyperliquid-spot"],
        "excludedVenues": ["bybit"],
        "supportedGranularities": ["1h", "1d"],
        "matchingSeries": [
            {
                "seriesPath": "kline/1h/binance",
                "seriesKind": "kline",
                "venue": "binance",
                "quote": "USDT",
                "granularity": "1h",
                "partitionUnit": "month",
                "periods": periods,
                "urlTemplate": "https://data.alphapilot.tech/kline/1h/binance/{period}.parquet",
                "symbols": ["BTC", "ETH", "1000PEPE"],
            },
            {
                "seriesPath": "kline/1d/binance",
                "seriesKind": "kline",
                "venue": "binance",
                "quote": "USDT",
                "granularity": "1d",
                "partitionUnit": "year",
                "periods": ["2020", "2021", "2022", "2023", "2024", "2025", "2026"],
                "urlTemplate": "https://data.alphapilot.tech/kline/1d/binance/{period}.parquet",
                "symbols": ["BTC", "ETH"],
            },
            {
                "seriesPath": "splits/us",
                "seriesKind": "splits",
                "venue": "crypto",
                "quote": "USD",
                "granularity": "1d",
                "partitionUnit": "none",
                "periods": [],
                "urlTemplate": "https://data.alphapilot.tech/splits/us.parquet",
                "symbols": ["BTC"],
            },
        ],
    }


def build_parquet_bytes(rows: List[Dict[str, Any]]) -> bytes:
    table = pa.Table.from_pylist(
        rows,
        schema=pa.schema([
            ("datetime", pa.timestamp("us")),
            ("coin", pa.large_string()),
            ("open", pa.float64()),
            ("high", pa.float64()),
            ("low", pa.float64()),
            ("close", pa.float64()),
            ("volume", pa.float64()),
            ("trade_count", pa.int64()),
            ("vwap", pa.float64()),
            ("taker_buy_volume", pa.float64()),
        ]),
    )
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


class TestAlphaPilotBackfill(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_obj = tempfile.TemporaryDirectory(prefix="test-alphapilot-bf-")
        self.staging_dir = Path(self.tmp_obj.name)
        self.catalog = make_test_catalog_source()
        self.boundary = make_test_boundary_projection()
        self.now_ms = int(dt.datetime(2026, 12, 26, 3, 0, 0, tzinfo=dt.timezone.utc).timestamp() * 1000)

    def tearDown(self) -> None:
        self.tmp_obj.cleanup()

    def test_empty_gaps_performs_zero_http_requests(self) -> None:
        auth = [
            {"timestampUtc": "2026-07-10T00:00:00.000Z", "coin": "BTC", "open": 58000.0, "high": 58100.0, "low": 57900.0, "close": 58050.0, "volume": 100.0},
            {"timestampUtc": "2026-07-10T01:00:00.000Z", "coin": "BTC", "open": 58050.0, "high": 58200.0, "low": 58000.0, "close": 58150.0, "volume": 120.0},
        ]
        called = 0

        def fail_if_called(url: str) -> bytes:
            nonlocal called
            called += 1
            raise AssertionError(f"Unexpected HTTP call to {url}")

        res = run_on_demand_backfill(
            authoritative_rows=auth,
            catalog_source=self.catalog,
            boundary_projection=self.boundary,
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-10T02:00:00.000Z",
            staging_dir=self.staging_dir,
            http_fetcher=fail_if_called,
            now_ms=self.now_ms,
        )
        self.assertTrue(res["ok"])
        self.assertTrue(res["noopNoGaps"])
        self.assertEqual(res["httpRequestsSent"], 0)
        self.assertEqual(called, 0)

    def test_bybit_rejected_fail_closed_with_zero_http_requests_no_substitution(self) -> None:
        called = 0

        def fail_if_called(url: str) -> bytes:
            nonlocal called
            called += 1
            raise AssertionError(f"Must never issue HTTP request for Bybit: {url}")

        res = run_on_demand_backfill(
            authoritative_rows=[],
            catalog_source=self.catalog,
            boundary_projection=self.boundary,
            venue="bybit",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-10T04:00:00.000Z",
            staging_dir=self.staging_dir,
            http_fetcher=fail_if_called,
            now_ms=self.now_ms,
        )
        self.assertFalse(res["ok"])
        self.assertEqual(res["errorCode"], "unsupported_venue_no_cross_market_substitution")
        self.assertEqual(res["httpRequestsSent"], 0)
        self.assertEqual(called, 0)
        self.assertFalse(res["errorDetails"]["crossMarketSubstitutionAllowed"])

    def test_protected_mixed_unknown_and_broken_boundary_partitions_send_zero_http_requests(self) -> None:
        called = 0

        def fail_if_called(url: str) -> bytes:
            nonlocal called
            called += 1
            raise AssertionError(f"Must never issue HTTP request on unsafe partition: {url}")

        # 1. 2026-08 monthly partition ends 2026-09-01T00:00:00Z -> violates 24h purge margin before 2026-09-01 OOS window!
        res_aug = run_on_demand_backfill(
            authoritative_rows=[],
            catalog_source=self.catalog,
            boundary_projection=self.boundary,
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2026-08-05T00:00:00.000Z",
            range_end_utc="2026-08-05T04:00:00.000Z",
            staging_dir=self.staging_dir,
            purge_gap_seconds=86400,
            http_fetcher=fail_if_called,
            now_ms=self.now_ms,
        )
        self.assertFalse(res_aug["ok"])
        self.assertIn(res_aug["errorCode"], ("partition_overlaps_protected_window", "partition_violates_protected_purge_margin"))
        self.assertEqual(res_aug["httpRequestsSent"], 0)

        # 2. 2026-09, 2026-11, 2026-12 protected partitions -> direct overlap -> 0 HTTP requests!
        for start_iso, end_iso in [
            ("2026-09-10T00:00:00.000Z", "2026-09-10T04:00:00.000Z"),
            ("2026-11-15T00:00:00.000Z", "2026-11-15T04:00:00.000Z"),
            ("2026-12-10T00:00:00.000Z", "2026-12-10T04:00:00.000Z"),
        ]:
            res_prot = run_on_demand_backfill(
                authoritative_rows=[],
                catalog_source=self.catalog,
                boundary_projection=self.boundary,
                venue="binance",
                symbol="BTCUSDT",
                granularity="1h",
                range_start_utc=start_iso,
                range_end_utc=end_iso,
                staging_dir=self.staging_dir,
                http_fetcher=fail_if_called,
                now_ms=self.now_ms,
            )
            self.assertFalse(res_prot["ok"])
            self.assertEqual(res_prot["errorCode"], "partition_overlaps_protected_window")
            self.assertEqual(res_prot["httpRequestsSent"], 0)

        # 3. 2026 yearly mixed bundle (kline/1d/binance/2026.parquet spans Jan..Dec 2026, even if gap is in Feb 2026!) -> 0 HTTP requests!
        res_yearly_mixed = run_on_demand_backfill(
            authoritative_rows=[],
            catalog_source=self.catalog,
            boundary_projection=self.boundary,
            venue="binance",
            symbol="BTCUSDT",
            granularity="1d",
            range_start_utc="2026-02-01T00:00:00.000Z",
            range_end_utc="2026-02-05T00:00:00.000Z",
            staging_dir=self.staging_dir,
            http_fetcher=fail_if_called,
            now_ms=self.now_ms,
        )
        self.assertFalse(res_yearly_mixed["ok"])
        self.assertEqual(res_yearly_mixed["errorCode"], "partition_overlaps_protected_window")
        self.assertEqual(res_yearly_mixed["httpRequestsSent"], 0)

        # 4. Unpartitioned table (partitionUnit='none') -> mixed_or_unpartitioned_bundle_forbidden -> 0 HTTP requests!
        res_unpart = run_on_demand_backfill(
            authoritative_rows=[],
            catalog_source=self.catalog,
            boundary_projection=self.boundary,
            venue="crypto",
            symbol="BTC",
            granularity="1d",
            series_kind="splits",
            range_start_utc="2025-05-01T00:00:00.000Z",
            range_end_utc="2025-05-03T00:00:00.000Z",
            staging_dir=self.staging_dir,
            http_fetcher=fail_if_called,
            now_ms=self.now_ms,
        )
        self.assertFalse(res_unpart["ok"])
        self.assertEqual(res_unpart["errorCode"], "mixed_or_unpartitioned_bundle_forbidden")
        self.assertEqual(res_unpart["httpRequestsSent"], 0)

        # 5. Unknown period absent from official index (e.g. 2019-05) -> 0 HTTP requests!
        res_unknown_period = run_on_demand_backfill(
            authoritative_rows=[],
            catalog_source=self.catalog,
            boundary_projection=self.boundary,
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2019-05-01T00:00:00.000Z",
            range_end_utc="2019-05-01T03:00:00.000Z",
            staging_dir=self.staging_dir,
            http_fetcher=fail_if_called,
            now_ms=self.now_ms,
        )
        self.assertFalse(res_unknown_period["ok"])
        self.assertEqual(res_unknown_period["errorCode"], "partition_period_absent_from_official_index")
        self.assertEqual(res_unknown_period["httpRequestsSent"], 0)

        # 6. Missing, expired, and tampered-digest boundary projections -> ALL fail closed with 0 HTTP requests!
        for bad_boundary, expected_code in [
            (None, "missing_boundary_projection"),
            (
                make_test_boundary_projection(
                    generated_at="2026-12-01T00:00:00.000Z",
                    expires_at="2026-12-20T00:00:00.000Z",
                ),
                "expired_boundary_projection",
            ),
            (make_test_boundary_projection(tamper_digest=True), "boundary_integrity_digest_mismatch"),
        ]:
            res_bad_b = run_on_demand_backfill(
                authoritative_rows=[],
                catalog_source=self.catalog,
                boundary_projection=bad_boundary,  # type: ignore[arg-type]
                venue="binance",
                symbol="BTCUSDT",
                granularity="1h",
                range_start_utc="2026-07-10T00:00:00.000Z",
                range_end_utc="2026-07-10T04:00:00.000Z",
                staging_dir=self.staging_dir,
                http_fetcher=fail_if_called,
                now_ms=self.now_ms,
            )
            self.assertFalse(res_bad_b["ok"])
            self.assertEqual(res_bad_b["errorCode"], expected_code)
            self.assertEqual(res_bad_b["httpRequestsSent"], 0)

        self.assertEqual(called, 0)

    def test_conflict_preservation_anomaly_quarantine_remaining_gaps_and_idempotency(self) -> None:
        # Build synthetic 2026-07 Parquet covering 00:00..05:00 with:
        # - 00:00: authoritative bar exists with intentional close=58500.0 vs source close=58548.7 -> conflict preserved!
        # - 01:00: clean missing bar + identical duplicate row -> deduped & filled!
        # - 02:00: clean missing bar -> filled!
        # - 03:00: anomalous bar (high < open) -> quarantined, becomes remainingGap!
        # - 04:00: absent from upstream file -> becomes remainingGap!
        # - 05:00: conflicting duplicate timestamps in upstream file -> quarantined, becomes remainingGap!
        parquet_rows = [
            {
                "datetime": dt.datetime(2026, 7, 10, 0, 0, 0),
                "coin": "BTC",
                "open": 58600.0, "high": 58700.0, "low": 58400.0, "close": 58548.7,
                "volume": 1000.0, "trade_count": 500, "vwap": 58550.0, "taker_buy_volume": 480.0,
            },
            {
                "datetime": dt.datetime(2026, 7, 10, 1, 0, 0),
                "coin": "BTC",
                "open": 58548.7, "high": 58800.0, "low": 58500.0, "close": 58750.0,
                "volume": 1200.0, "trade_count": 600, "vwap": 58680.0, "taker_buy_volume": 610.0,
            },
            # Identical duplicate at 01:00 -> safely deduplicated
            {
                "datetime": dt.datetime(2026, 7, 10, 1, 0, 0),
                "coin": "BTC",
                "open": 58548.7, "high": 58800.0, "low": 58500.0, "close": 58750.0,
                "volume": 1200.0, "trade_count": 600, "vwap": 58680.0, "taker_buy_volume": 610.0,
            },
            {
                "datetime": dt.datetime(2026, 7, 10, 2, 0, 0),
                "coin": "BTC",
                "open": 58750.0, "high": 58900.0, "low": 58600.0, "close": 58820.0,
                "volume": 900.0, "trade_count": 420, "vwap": 58790.0, "taker_buy_volume": 450.0,
            },
            # Anomaly at 03:00: high (58000) < open (58820)
            {
                "datetime": dt.datetime(2026, 7, 10, 3, 0, 0),
                "coin": "BTC",
                "open": 58820.0, "high": 58000.0, "low": 57900.0, "close": 58100.0,
                "volume": 800.0, "trade_count": 300, "vwap": 58100.0, "taker_buy_volume": 400.0,
            },
            # Conflicting duplicate at 05:00
            {
                "datetime": dt.datetime(2026, 7, 10, 5, 0, 0),
                "coin": "BTC",
                "open": 58100.0, "high": 58300.0, "low": 58000.0, "close": 58200.0,
                "volume": 700.0, "trade_count": 250, "vwap": 58180.0, "taker_buy_volume": 350.0,
            },
            {
                "datetime": dt.datetime(2026, 7, 10, 5, 0, 0),
                "coin": "BTC",
                "open": 58100.0, "high": 58300.0, "low": 58000.0, "close": 59999.0,
                "volume": 700.0, "trade_count": 250, "vwap": 58180.0, "taker_buy_volume": 350.0,
            },
        ]
        fixture_bytes = build_parquet_bytes(parquet_rows)
        expected_sha = sha256_hex_bytes(fixture_bytes)

        authoritative = [
            {
                "timestampUtc": "2026-07-10T00:00:00.000Z",
                "coin": "BTC",
                "open": 58600.0,
                "high": 58700.0,
                "low": 58400.0,
                "close": 58500.0,  # Intentional authoritative difference vs 58548.7!
                "volume": 1000.0,
                "provenance": "authoritative",
            }
        ]

        fetch_calls: List[str] = []

        def mock_fetcher(url: str) -> bytes:
            fetch_calls.append(url)
            self.assertEqual(url, "https://data.alphapilot.tech/kline/1h/binance/2026-07.parquet")
            return fixture_bytes

        run1 = run_on_demand_backfill(
            authoritative_rows=authoritative,
            catalog_source=self.catalog,
            boundary_projection=self.boundary,
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-10T06:00:00.000Z",
            staging_dir=self.staging_dir,
            simulated_gap=True,
            http_fetcher=mock_fetcher,
            use_disk_partition_cache=True,
            now_ms=self.now_ms,
        )
        self.assertTrue(run1["ok"])
        self.assertEqual(run1["httpRequestsSent"], 1)
        self.assertEqual(run1["partitionsFetched"][0]["partitionSha256"], expected_sha)
        self.assertEqual(run1["filledSlotCount"], 2)
        self.assertEqual(run1["filledSlotTimestamps"], ["2026-07-10T01:00:00.000Z", "2026-07-10T02:00:00.000Z"])

        # Authoritative bar at 00:00 MUST NOT be overwritten!
        bar_00 = next(r for r in run1["mergedRows"] if r["timestampUtc"] == "2026-07-10T00:00:00.000Z")
        self.assertEqual(bar_00["close"], 58500.0)
        self.assertEqual(bar_00["provenance"], "authoritative")
        self.assertEqual(run1["conflictCount"], 1)
        self.assertEqual(run1["preservedAuthoritativeCount"], 1)
        self.assertEqual(run1["conflictsPreservedAuthoritative"][0]["timestampUtc"], "2026-07-10T00:00:00.000Z")

        # Remaining gaps: 03:00..06:00 (3 slots: 03:00 anomalous, 04:00 missing, 05:00 conflicting duplicate)
        self.assertEqual(run1["quarantinedAnomalyCount"], 2)
        self.assertEqual(len(run1["remainingGaps"]), 1)
        self.assertEqual(run1["remainingGaps"][0], {
            "startUtc": "2026-07-10T03:00:00.000Z",
            "endUtc": "2026-07-10T06:00:00.000Z",
            "missingSlots": 3,
        })

        # Idempotent re-run: identical stagedOutputSha256, identical receiptId, 0 additional HTTP requests with disk cache!
        run2 = run_on_demand_backfill(
            authoritative_rows=authoritative,
            catalog_source=self.catalog,
            boundary_projection=self.boundary,
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-10T06:00:00.000Z",
            staging_dir=self.staging_dir,
            simulated_gap=True,
            http_fetcher=mock_fetcher,
            use_disk_partition_cache=True,
            now_ms=self.now_ms,
        )
        self.assertTrue(run2["ok"])
        self.assertEqual(run2["httpRequestsSent"], 0)
        self.assertEqual(run2["stagedOutputSha256"], run1["stagedOutputSha256"])
        self.assertEqual(len(run2["mergedRows"]), len(run1["mergedRows"]))
        self.assertEqual(
            run2["ontologyReceiptInputs"][0]["receiptId"],
            run1["ontologyReceiptInputs"][0]["receiptId"],
        )

    def test_repo_staging_dir_is_rejected_fail_closed(self) -> None:
        repo_inside = Path(__file__).resolve().parent / "forbidden_staging"
        res = run_on_demand_backfill(
            authoritative_rows=[],
            catalog_source=self.catalog,
            boundary_projection=self.boundary,
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-10T02:00:00.000Z",
            staging_dir=repo_inside,
            now_ms=self.now_ms,
        )
        self.assertFalse(res["ok"])
        self.assertEqual(res["errorCode"], "staging_dir_inside_git_repo_forbidden")
        self.assertEqual(res["httpRequestsSent"], 0)
        self.assertFalse(repo_inside.exists())

    def test_sha256_mismatch_and_leaked_out_of_bounds_parquet_rows_fail_closed(self) -> None:
        from alphapilot_backfill import parse_and_validate_partition_bytes

        good_rows = [
            {
                "datetime": dt.datetime(2026, 7, 10, 0, 0, 0),
                "coin": "BTC",
                "open": 58000.0, "high": 58100.0, "low": 57900.0, "close": 58050.0,
                "volume": 100.0, "trade_count": 10, "vwap": 58020.0, "taker_buy_volume": 50.0,
            }
        ]
        good_bytes = build_parquet_bytes(good_rows)
        with self.assertRaises(BackfillGateError) as ctx_sha:
            parse_and_validate_partition_bytes(
                raw_bytes=good_bytes,
                expected_coin="BTC",
                granularity="1h",
                series_kind="kline",
                partition_start_utc="2026-07-01T00:00:00.000Z",
                partition_end_utc="2026-08-01T00:00:00.000Z",
                dynamic_windows=json.loads(self.boundary["protectedWindowsJson"]),
                expected_sha256="a" * 64,
            )
        self.assertEqual(ctx_sha.exception.code, "partition_sha256_mismatch")

        # Row inside a supposedly 2026-07 Parquet file that actually has a 2026-09-02 protected timestamp -> fail closed!
        leaked_rows = good_rows + [
            {
                "datetime": dt.datetime(2026, 9, 2, 0, 0, 0),
                "coin": "ETH",
                "open": 2500.0, "high": 2520.0, "low": 2490.0, "close": 2510.0,
                "volume": 500.0, "trade_count": 20, "vwap": 2505.0, "taker_buy_volume": 200.0,
            }
        ]
        leaked_bytes = build_parquet_bytes(leaked_rows)
        with self.assertRaises(BackfillGateError) as ctx_leak:
            parse_and_validate_partition_bytes(
                raw_bytes=leaked_bytes,
                expected_coin="BTC",
                granularity="1h",
                series_kind="kline",
                partition_start_utc="2026-07-01T00:00:00.000Z",
                partition_end_utc="2026-08-01T00:00:00.000Z",
                dynamic_windows=json.loads(self.boundary["protectedWindowsJson"]),
            )
        self.assertEqual(ctx_leak.exception.code, "downloaded_row_outside_declared_partition_bounds")

    def test_nan_inf_and_negative_volume_bars_are_quarantined_never_injected(self) -> None:
        from alphapilot_backfill import parse_and_validate_partition_bytes

        bad_rows = [
            {
                "datetime": dt.datetime(2026, 7, 10, 0, 0, 0),
                "coin": "BTC",
                "open": float("nan"), "high": 58100.0, "low": 57900.0, "close": 58050.0,
                "volume": 100.0, "trade_count": 10, "vwap": 58020.0, "taker_buy_volume": 50.0,
            },
            {
                "datetime": dt.datetime(2026, 7, 10, 1, 0, 0),
                "coin": "BTC",
                "open": 58000.0, "high": 58100.0, "low": 57900.0, "close": 58050.0,
                "volume": -5.0, "trade_count": 10, "vwap": 58020.0, "taker_buy_volume": 50.0,
            },
        ]
        parsed = parse_and_validate_partition_bytes(
            raw_bytes=build_parquet_bytes(bad_rows),
            expected_coin="BTC",
            granularity="1h",
            series_kind="kline",
            partition_start_utc="2026-07-01T00:00:00.000Z",
            partition_end_utc="2026-08-01T00:00:00.000Z",
            dynamic_windows=json.loads(self.boundary["protectedWindowsJson"]),
        )
        self.assertEqual(len(parsed["validBarsByMs"]), 0)
        self.assertEqual(len(parsed["quarantinedAnomalies"]), 2)

    def test_p0_2_multi_boundary_union_blocks_zero_http_and_rotation_succeeds(self) -> None:
        # 1. Two active ProtectedWindowBoundary projections: first covers Sep-Dec, second protects 2026-07!
        july_fold_boundary = make_test_boundary_projection(
            protected_windows=[
                {
                    "windowId": "gov:split:july-2026-protected-fold",
                    "role": "validation",
                    "rangeFrom": "2026-07-01T00:00:00.000Z",
                    "rangeTo": "2026-08-01T00:00:00.000Z",
                    "purgeGapSeconds": 86400,
                }
            ],
            generated_at="2026-12-25T01:00:00.000Z",
            expires_at="2027-01-25T00:00:00.000Z",
        )
        july_fold_boundary["splitId"] = "gov:boundary:zzz-july-fold"

        http_calls: List[str] = []

        def forbidden_fetcher(url: str) -> bytes:
            http_calls.append(url)
            raise AssertionError(f"Zero HTTP requests permitted when second boundary protects 2026-07 (got {url})")

        blocked_multi = run_on_demand_backfill(
            authoritative_rows=[],
            catalog_source=self.catalog,
            boundary_projections=[self.boundary, july_fold_boundary],
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-10T04:00:00.000Z",
            staging_dir=self.staging_dir / "multi_blocked",
            http_fetcher=forbidden_fetcher,
            now_ms=self.now_ms,
        )
        self.assertFalse(blocked_multi["ok"])
        self.assertEqual(blocked_multi["errorCode"], "partition_overlaps_protected_window")
        self.assertEqual(blocked_multi["httpRequestsSent"], 0)
        self.assertEqual(len(http_calls), 0)

        # 2. Rotation: older expired projection sorting BEFORE newer active valid projection -> succeeds cleanly!
        older_expired = make_test_boundary_projection(
            generated_at="2026-11-01T00:00:00.000Z",
            expires_at="2026-12-01T00:00:00.000Z",
        )
        older_expired["splitId"] = "gov:boundary:000-expired-old"
        good_bytes = build_parquet_bytes([
            {
                "datetime": dt.datetime(2026, 7, 10, 0, 0, 0),
                "coin": "BTC",
                "open": 58000.0, "high": 58100.0, "low": 57900.0, "close": 58050.0,
                "volume": 100.0, "trade_count": 10, "vwap": 58020.0, "taker_buy_volume": 50.0,
            }
        ])
        rotated_ok = run_on_demand_backfill(
            authoritative_rows=[],
            catalog_source=self.catalog,
            boundary_projections=[older_expired, self.boundary],
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-10T01:00:00.000Z",
            staging_dir=self.staging_dir / "rotated_ok",
            http_fetcher=lambda _u: good_bytes,
            now_ms=self.now_ms,
        )
        self.assertTrue(rotated_ok["ok"])
        self.assertEqual(rotated_ok["httpRequestsSent"], 1)
        self.assertEqual(rotated_ok["filledSlotCount"], 1)

        # 3. Stale shadowing: newer projection expired while older stale projection is still unexpired -> fail closed with 0 HTTP!
        newer_expired = make_test_boundary_projection(
            generated_at="2026-12-25T12:00:00.000Z",
            expires_at="2026-12-25T18:00:00.000Z",
        )
        shadow_blocked = run_on_demand_backfill(
            authoritative_rows=[],
            catalog_source=self.catalog,
            boundary_projections=[self.boundary, newer_expired],
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-10T01:00:00.000Z",
            staging_dir=self.staging_dir / "shadow_blocked",
            http_fetcher=forbidden_fetcher,
            now_ms=self.now_ms,
        )
        self.assertFalse(shadow_blocked["ok"])
        self.assertEqual(shadow_blocked["errorCode"], "expired_boundary_projection")
        self.assertEqual(shadow_blocked["httpRequestsSent"], 0)

    def test_p1_3_symbol_normalization_feusd_fdusd_compound_perp_and_sample_symbols_non_exhaustive(self) -> None:
        from alphapilot_backfill import normalize_symbol_to_coin, select_safe_partitions

        self.assertEqual(normalize_symbol_to_coin("FEUSD", quote="USDC", declared_symbols=["PURR", "FEUSD", "HYPE"]), "FEUSD")
        self.assertEqual(normalize_symbol_to_coin("FEUSD", quote="USDC", declared_symbols=None), "FEUSD")
        self.assertEqual(normalize_symbol_to_coin("FDUSD", quote="USDT", declared_symbols=None), "FDUSD")
        self.assertEqual(normalize_symbol_to_coin("FDUSDUSDT", quote="USDT", declared_symbols=None), "FDUSD")
        self.assertEqual(normalize_symbol_to_coin("BTCUSDT-PERP", quote="USDT"), "BTC")
        self.assertEqual(normalize_symbol_to_coin("BTC_USDT", quote="USDT"), "BTC")
        self.assertEqual(normalize_symbol_to_coin("BTC-USDT-PERP", quote="USDT"), "BTC")
        self.assertEqual(normalize_symbol_to_coin("1000PEPEUSDT", quote="USDT"), "1000PEPE")

        # Partial sampleSymbols preview (without exhaustive `symbols` list) MUST NOT block LINKUSDT!
        sample_only_catalog = json.loads(json.dumps(self.catalog))
        del sample_only_catalog["matchingSeries"][0]["symbols"]
        sample_only_catalog["matchingSeries"][0]["sampleSymbols"] = ["BTC", "ETH"]
        plan = select_safe_partitions(
            catalog_source=sample_only_catalog,
            gaps=[{"startUtc": "2026-07-10T00:00:00.000Z", "endUtc": "2026-07-10T02:00:00.000Z", "missingSlots": 2}],
            venue="binance",
            symbol="LINKUSDT",
            granularity="1h",
            series_kind="kline",
            boundary_projection=self.boundary,
            now_ms=self.now_ms,
        )
        self.assertEqual(plan["coin"], "LINK")
        self.assertEqual(len(plan["partitions"]), 1)

    def test_p1_5_all_null_datetime_parquet_fails_closed_without_value_error(self) -> None:
        from alphapilot_backfill import parse_and_validate_partition_bytes

        schema = pa.schema([
            ("datetime", pa.timestamp("us")),
            ("coin", pa.large_string()),
            ("open", pa.float64()),
            ("high", pa.float64()),
            ("low", pa.float64()),
            ("close", pa.float64()),
            ("volume", pa.float64()),
        ])
        null_dt_table = pa.Table.from_pylist(
            [{"datetime": None, "coin": "BTC", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 10.0}],
            schema=schema,
        )
        buf = io.BytesIO()
        pq.write_table(null_dt_table, buf)
        null_dt_bytes = buf.getvalue()

        with self.assertRaises(BackfillGateError) as ctx:
            parse_and_validate_partition_bytes(
                raw_bytes=null_dt_bytes,
                expected_coin="BTC",
                granularity="1h",
                series_kind="kline",
                partition_start_utc="2026-07-01T00:00:00.000Z",
                partition_end_utc="2026-08-01T00:00:00.000Z",
                dynamic_windows=json.loads(self.boundary["protectedWindowsJson"]),
            )
        self.assertEqual(ctx.exception.code, "all_null_parquet_datetimes")

        res = run_on_demand_backfill(
            authoritative_rows=[],
            catalog_source=self.catalog,
            boundary_projection=self.boundary,
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-10T01:00:00.000Z",
            staging_dir=self.staging_dir / "null_dt",
            http_fetcher=lambda _u: null_dt_bytes,
            now_ms=self.now_ms,
        )
        self.assertFalse(res["ok"])
        self.assertEqual(res["errorCode"], "all_null_parquet_datetimes")

    def test_p2_3_sparse_8h_binance_funding_backfills_cleanly_with_zero_fake_hourly_gaps(self) -> None:
        funding_catalog = json.loads(json.dumps(self.catalog))
        funding_catalog["matchingSeries"].append({
            "seriesPath": "funding/1h/binance",
            "seriesKind": "funding",
            "venue": "binance",
            "quote": "USDT",
            "granularity": "1h",
            "settlementIntervalHours": 8,
            "partitionUnit": "month",
            "periods": [f"{yr:04d}-{mo:02d}" for yr in range(2020, 2027) for mo in range(1, 13)],
            "urlTemplate": "https://data.alphapilot.tech/funding/1h/binance/{period}.parquet",
            "symbols": ["BTC", "ETH"],
        })
        f_schema = pa.schema([
            ("datetime", pa.timestamp("us")),
            ("coin", pa.large_string()),
            ("funding_rate", pa.float64()),
            ("interval_hours", pa.int64()),
        ])
        f_table = pa.Table.from_pylist([
            {"datetime": dt.datetime(2026, 7, 10, 0, 0, 0), "coin": "BTC", "funding_rate": 0.0001, "interval_hours": 8},
            {"datetime": dt.datetime(2026, 7, 10, 8, 0, 0), "coin": "BTC", "funding_rate": 0.00012, "interval_hours": 8},
            {"datetime": dt.datetime(2026, 7, 10, 16, 0, 0), "coin": "BTC", "funding_rate": 0.00009, "interval_hours": 8},
        ], schema=f_schema)
        buf = io.BytesIO()
        pq.write_table(f_table, buf)
        f_bytes = buf.getvalue()

        auth_funding = [
            {"timestampUtc": "2026-07-10T00:00:00.000Z", "coin": "BTC", "funding_rate": 0.0001, "interval_hours": 8},
            {"timestampUtc": "2026-07-10T16:00:00.000Z", "coin": "BTC", "funding_rate": 0.00009, "interval_hours": 8},
        ]
        res = run_on_demand_backfill(
            authoritative_rows=auth_funding,
            catalog_source=funding_catalog,
            boundary_projection=self.boundary,
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            series_kind="funding",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-11T00:00:00.000Z",
            staging_dir=self.staging_dir / "sparse_funding",
            http_fetcher=lambda _u: f_bytes,
            now_ms=self.now_ms,
        )
        self.assertTrue(res["ok"])
        self.assertEqual(res["gapReportBefore"]["expectedSlots"], 3)
        self.assertEqual(res["gapReportBefore"]["missingSlotCount"], 1)
        self.assertEqual(res["filledSlotCount"], 1)
        self.assertEqual(res["filledSlotTimestamps"], ["2026-07-10T08:00:00.000Z"])
        self.assertEqual(res["remainingGaps"], [])

    def test_round3_fix2_http_redirects_301_302_303_307_308_refused_with_zero_target_hits(self) -> None:
        """Coordinator Round-3 Fix #2: default_https_fetcher refuses ALL 301/302/303/307/308 redirects
        before reading any body and sends ZERO requests to the redirect Location target."""
        valid_parquet_bytes = build_parquet_bytes([
            {
                "datetime": dt.datetime(2026, 7, 10, 0, 0, 0),
                "coin": "BTC",
                "open": 58000.0,
                "high": 58100.0,
                "low": 57900.0,
                "close": 58050.0,
                "volume": 100.0,
                "trade_count": 50,
                "vwap": 58025.0,
                "taker_buy_volume": 45.0,
            }
        ])
        hit_counts: Dict[str, int] = {
            "redirect_source": 0,
            "redirect_target_mixed_2026": 0,
            "redirect_target_sealed_2026_12": 0,
            "direct_200_ok": 0,
        }

        class _RedirectTestHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                pass

            def do_GET(self) -> None:  # noqa: N802
                parsed = urllib.parse.urlsplit(self.path)
                qs = urllib.parse.parse_qs(parsed.query)
                if parsed.path == "/kline/1h/binance/2026-07.parquet":
                    hit_counts["redirect_source"] += 1
                    code = int(qs.get("code", ["302"])[0])
                    target_kind = qs.get("target", ["mixed"])[0]
                    target_path = (
                        "/kline/1d/binance/2026.parquet"
                        if target_kind == "mixed"
                        else "/kline/1h/binance/2026-12.parquet"
                    )
                    self.send_response(code)
                    self.send_header("Location", target_path)
                    self.send_header("Content-Type", "application/octet-stream")
                    body = b"POISON_REDIRECT_BODY_MUST_NEVER_BE_STAGED"
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if parsed.path == "/kline/1d/binance/2026.parquet":
                    hit_counts["redirect_target_mixed_2026"] += 1
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(valid_parquet_bytes)))
                    self.end_headers()
                    self.wfile.write(valid_parquet_bytes)
                    return
                if parsed.path == "/kline/1h/binance/2026-12.parquet":
                    hit_counts["redirect_target_sealed_2026_12"] += 1
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(valid_parquet_bytes)))
                    self.end_headers()
                    self.wfile.write(valid_parquet_bytes)
                    return
                if parsed.path == "/kline/1h/binance/2026-07-ok.parquet":
                    hit_counts["direct_200_ok"] += 1
                    self.send_response(200)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Content-Length", str(len(valid_parquet_bytes)))
                    self.end_headers()
                    self.wfile.write(valid_parquet_bytes)
                    return
                self.send_response(404)
                self.end_headers()

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _RedirectTestHandler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            # Production default_https_fetcher strictly rejects plain http:// even on 127.0.0.1
            with self.assertRaises(BackfillGateError) as https_ctx:
                default_https_fetcher(f"http://127.0.0.1:{port}/kline/1h/binance/2026-07-ok.parquet")
            self.assertEqual(https_ctx.exception.code, "https_required")
            self.assertEqual(hit_counts["direct_200_ok"], 0)

            for idx, (code, target_kind) in enumerate([
                (301, "mixed"),
                (302, "mixed"),
                (302, "sealed"),
                (303, "mixed"),
                (307, "sealed"),
                (308, "mixed"),
            ]):
                redir_stage = self.staging_dir / f"redir_{code}_{idx}"
                res = run_on_demand_backfill(
                    authoritative_rows=[],
                    catalog_source=self.catalog,
                    boundary_projection=self.boundary,
                    venue="binance",
                    symbol="BTCUSDT",
                    granularity="1h",
                    range_start_utc="2026-07-10T00:00:00.000Z",
                    range_end_utc="2026-07-10T01:00:00.000Z",
                    staging_dir=redir_stage,
                    http_fetcher=lambda _u, c=code, tk=target_kind: default_https_fetcher(
                        f"http://127.0.0.1:{port}/kline/1h/binance/2026-07.parquet?code={c}&target={tk}",
                        _allow_loopback_http_for_testing=True,
                    ),
                    now_ms=self.now_ms,
                )
                self.assertFalse(res["ok"])
                self.assertEqual(res["errorCode"], "http_redirect_refused")
                self.assertEqual(res["errorDetails"]["status"], code)
                self.assertEqual(hit_counts["redirect_target_mixed_2026"], 0)
                self.assertEqual(hit_counts["redirect_target_sealed_2026_12"], 0)
                staged_files = list(redir_stage.rglob("*.parquet")) + list(redir_stage.rglob("*.jsonl"))
                self.assertEqual(staged_files, [], "Zero Parquet or staged JSONL bytes may be written on redirect")

            # Positive control: non-redirected 200 OK partition succeeds cleanly
            ok_bytes = default_https_fetcher(
                f"http://127.0.0.1:{port}/kline/1h/binance/2026-07-ok.parquet",
                _allow_loopback_http_for_testing=True,
            )
            self.assertEqual(ok_bytes, valid_parquet_bytes)
            self.assertEqual(hit_counts["direct_200_ok"], 1)
            self.assertEqual(hit_counts["redirect_target_mixed_2026"], 0)
            self.assertEqual(hit_counts["redirect_target_sealed_2026_12"], 0)
        finally:
            server.shutdown()
            server.server_close()

    def test_round3_fix3_non_downgradeable_24h_purge_floor_caller_and_short_window(self) -> None:
        """Coordinator Round-3 Fix #3: 24h (86,400s) purge floor cannot be downgraded by caller args
        (<86400/None/invalid) OR by short window.purgeGapSeconds (0 or 3600) in ProtectedWindowBoundary."""
        self.assertEqual(ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS, 86400)
        fetcher_calls = 0

        def counting_fetcher(_url: str) -> bytes:
            nonlocal fetcher_calls
            fetcher_calls += 1
            return b""

        # 1. Caller attempts to downgrade purge_gap_seconds or purge_margin_seconds (< 86400 or invalid)
        for bad_purge in (0, 3600, 28800, 86399, -1, None, False, float("nan")):
            res_gap = run_on_demand_backfill(
                authoritative_rows=[],
                catalog_source=self.catalog,
                boundary_projection=self.boundary,
                venue="binance",
                symbol="BTCUSDT",
                granularity="1h",
                range_start_utc="2026-07-10T00:00:00.000Z",
                range_end_utc="2026-07-10T02:00:00.000Z",
                staging_dir=self.staging_dir / "bad_caller_purge",
                purge_gap_seconds=bad_purge,
                http_fetcher=counting_fetcher,
                now_ms=self.now_ms,
            )
            self.assertFalse(res_gap["ok"])
            self.assertEqual(res_gap["errorCode"], "purge_margin_below_minimum_floor")
            self.assertEqual(res_gap["httpRequestsSent"], 0)

            res_margin = run_on_demand_backfill(
                authoritative_rows=[],
                catalog_source=self.catalog,
                boundary_projection=self.boundary,
                venue="binance",
                symbol="BTCUSDT",
                granularity="1h",
                range_start_utc="2026-07-10T00:00:00.000Z",
                range_end_utc="2026-07-10T02:00:00.000Z",
                staging_dir=self.staging_dir / "bad_caller_margin",
                purge_margin_seconds=bad_purge,
                http_fetcher=counting_fetcher,
                now_ms=self.now_ms,
            )
            self.assertFalse(res_margin["ok"])
            self.assertEqual(res_margin["errorCode"], "purge_margin_below_minimum_floor")
            self.assertEqual(res_margin["httpRequestsSent"], 0)

        self.assertEqual(fetcher_calls, 0)

        # 2. Boundary window configured with purgeGapSeconds = 0 or 3600 starting 12h after 2026-07 end (2026-08-01T12:00:00Z)
        for short_win_purge in (0, 3600):
            short_boundary = make_test_boundary_projection(
                protected_windows=[
                    {
                        "windowId": f"src:split:aug1-noon-short-{short_win_purge}",
                        "role": "validation",
                        "rangeFrom": "2026-08-01T12:00:00.000Z",
                        "rangeTo": "2026-08-15T00:00:00.000Z",
                        "purgeGapSeconds": short_win_purge,
                    }
                ]
            )
            res_short = run_on_demand_backfill(
                authoritative_rows=[],
                catalog_source=self.catalog,
                boundary_projection=short_boundary,
                venue="binance",
                symbol="BTCUSDT",
                granularity="1h",
                range_start_utc="2026-07-10T00:00:00.000Z",
                range_end_utc="2026-07-10T02:00:00.000Z",
                staging_dir=self.staging_dir / f"short_win_{short_win_purge}",
                http_fetcher=counting_fetcher,
                now_ms=self.now_ms,
            )
            self.assertFalse(res_short["ok"])
            self.assertEqual(res_short["errorCode"], "partition_overlaps_protected_window")
            self.assertEqual(res_short["httpRequestsSent"], 0)

        self.assertEqual(fetcher_calls, 0)

        # 3. Positive monthly partition check: 2026-07 (>=24h clear of 2026-09-01 protected window) succeeds cleanly!
        july_ok_bytes = build_parquet_bytes([
            {
                "datetime": dt.datetime(2026, 7, 10, 0, 0, 0),
                "coin": "BTC",
                "open": 58000.0,
                "high": 58100.0,
                "low": 57900.0,
                "close": 58050.0,
                "volume": 100.0,
                "trade_count": 50,
                "vwap": 58025.0,
                "taker_buy_volume": 45.0,
            }
        ])
        res_ok = run_on_demand_backfill(
            authoritative_rows=[],
            catalog_source=self.catalog,
            boundary_projection=self.boundary,
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-10T01:00:00.000Z",
            staging_dir=self.staging_dir / "july_positive_24h_clear",
            http_fetcher=lambda _u: july_ok_bytes,
            now_ms=self.now_ms,
        )
        self.assertTrue(res_ok["ok"])
        self.assertEqual(res_ok["httpRequestsSent"], 1)
        self.assertEqual(res_ok["filledSlotCount"], 1)
        self.assertEqual(res_ok["conflictCount"], 0)

    def test_pr157_thread2_clip_remaining_gaps_cross_month_and_cross_year(self) -> None:
        """PR #157 Thread 2 (5061562846): When an unresolved gap crosses a month or year boundary,
        each partition receipt clips remainingGaps to its own [gapStartUtc, gapEndUtc] and recomputes missingSlots."""
        # 1. Cross-month 1h unresolved gap: 2026-06-30T23:00Z .. 2026-07-01T01:00Z (2 missing 1h slots: 1 in June, 1 in July)
        empty_june = build_parquet_bytes([
            {
                "datetime": dt.datetime(2026, 6, 30, 22, 0, 0),
                "coin": "BTC",
                "open": 58000.0,
                "high": 58100.0,
                "low": 57900.0,
                "close": 58050.0,
                "volume": 100.0,
                "trade_count": 50,
                "vwap": 58025.0,
                "taker_buy_volume": 45.0,
            }
        ])
        empty_july = build_parquet_bytes([
            {
                "datetime": dt.datetime(2026, 7, 1, 1, 0, 0),
                "coin": "BTC",
                "open": 58100.0,
                "high": 58200.0,
                "low": 58000.0,
                "close": 58150.0,
                "volume": 110.0,
                "trade_count": 55,
                "vwap": 58125.0,
                "taker_buy_volume": 50.0,
            }
        ])
        res_month = run_on_demand_backfill(
            authoritative_rows=[
                {"timestampUtc": "2026-06-30T22:00:00.000Z", "coin": "BTC", "open": 58000.0, "high": 58100.0, "low": 57900.0, "close": 58050.0, "volume": 100.0},
                {"timestampUtc": "2026-07-01T01:00:00.000Z", "coin": "BTC", "open": 58100.0, "high": 58200.0, "low": 58000.0, "close": 58150.0, "volume": 110.0},
            ],
            catalog_source=self.catalog,
            boundary_projection=self.boundary,
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2026-06-30T22:00:00.000Z",
            range_end_utc="2026-07-01T02:00:00.000Z",
            staging_dir=self.staging_dir / "thread2_cross_month",
            http_fetcher=lambda u: empty_june if u.endswith("2026-06.parquet") else empty_july,
            now_ms=self.now_ms,
        )
        self.assertTrue(res_month["ok"])
        self.assertEqual(len(res_month["ontologyReceiptInputs"]), 2)
        rcpt_june, rcpt_july = res_month["ontologyReceiptInputs"]
        self.assertEqual(rcpt_june["partitionPeriod"], "2026-06")
        self.assertEqual(rcpt_june["gapStartUtc"], "2026-06-30T23:00:00.000Z")
        self.assertEqual(rcpt_june["gapEndUtc"], "2026-07-01T00:00:00.000Z")
        self.assertEqual(
            json.loads(rcpt_june["remainingGapsJson"]),
            [{"startUtc": "2026-06-30T23:00:00.000Z", "endUtc": "2026-07-01T00:00:00.000Z", "missingSlots": 1}],
        )
        self.assertEqual(rcpt_july["partitionPeriod"], "2026-07")
        self.assertEqual(rcpt_july["gapStartUtc"], "2026-07-01T00:00:00.000Z")
        self.assertEqual(rcpt_july["gapEndUtc"], "2026-07-01T01:00:00.000Z")
        self.assertEqual(
            json.loads(rcpt_july["remainingGapsJson"]),
            [{"startUtc": "2026-07-01T00:00:00.000Z", "endUtc": "2026-07-01T01:00:00.000Z", "missingSlots": 1}],
        )

        # 2. Cross-year 1d unresolved gap: 2024-12-30 .. 2025-01-02 across yearly partitions 2024 and 2025 (2 slots in 2024, 1 slot in 2025)
        yearly_catalog = json.loads(json.dumps(self.catalog))
        yearly_catalog["supportedGranularities"] = ["1h", "1d"]
        yearly_catalog["matchingSeries"].append({
            "seriesPath": "kline/1d/binance-yearly",
            "seriesKind": "kline",
            "venue": "binance",
            "quote": "USDT",
            "granularity": "1d",
            "partitionUnit": "year",
            "periods": ["2024", "2025"],
            "urlTemplate": "https://data.alphapilot.tech/kline/1d/binance-yearly/{period}.parquet",
            "columns": ["datetime", "coin", "open", "high", "low", "close", "volume", "trade_count", "vwap", "taker_buy_volume"],
            "symbols": ["BTC", "ETH"],
        })
        p_2024 = build_parquet_bytes([
            {
                "datetime": dt.datetime(2024, 12, 29, 0, 0, 0),
                "coin": "BTC",
                "open": 95000.0,
                "high": 95500.0,
                "low": 94500.0,
                "close": 95100.0,
                "volume": 200.0,
                "trade_count": 100,
                "vwap": 95050.0,
                "taker_buy_volume": 90.0,
            }
        ])
        p_2025 = build_parquet_bytes([
            {
                "datetime": dt.datetime(2025, 1, 2, 0, 0, 0),
                "coin": "BTC",
                "open": 96000.0,
                "high": 96500.0,
                "low": 95500.0,
                "close": 96200.0,
                "volume": 210.0,
                "trade_count": 105,
                "vwap": 96100.0,
                "taker_buy_volume": 95.0,
            }
        ])
        res_year = run_on_demand_backfill(
            authoritative_rows=[
                {"timestampUtc": "2024-12-29T00:00:00.000Z", "coin": "BTC", "open": 95000.0, "high": 95500.0, "low": 94500.0, "close": 95100.0, "volume": 200.0},
                {"timestampUtc": "2025-01-02T00:00:00.000Z", "coin": "BTC", "open": 96000.0, "high": 96500.0, "low": 95500.0, "close": 96200.0, "volume": 210.0},
            ],
            catalog_source=yearly_catalog,
            boundary_projection=self.boundary,
            venue="binance",
            symbol="BTCUSDT",
            granularity="1d",
            range_start_utc="2024-12-29T00:00:00.000Z",
            range_end_utc="2025-01-03T00:00:00.000Z",
            staging_dir=self.staging_dir / "thread2_cross_year",
            http_fetcher=lambda u: p_2024 if u.endswith("2024.parquet") else p_2025,
            now_ms=self.now_ms,
        )
        self.assertTrue(res_year["ok"])
        self.assertEqual(len(res_year["ontologyReceiptInputs"]), 2)
        rcpt_2024, rcpt_2025 = res_year["ontologyReceiptInputs"]
        self.assertEqual(rcpt_2024["partitionPeriod"], "2024")
        self.assertEqual(rcpt_2024["gapStartUtc"], "2024-12-30T00:00:00.000Z")
        self.assertEqual(rcpt_2024["gapEndUtc"], "2025-01-01T00:00:00.000Z")
        self.assertEqual(
            json.loads(rcpt_2024["remainingGapsJson"]),
            [{"startUtc": "2024-12-30T00:00:00.000Z", "endUtc": "2025-01-01T00:00:00.000Z", "missingSlots": 2}],
        )
        self.assertEqual(rcpt_2025["partitionPeriod"], "2025")
        self.assertEqual(rcpt_2025["gapStartUtc"], "2025-01-01T00:00:00.000Z")
        self.assertEqual(rcpt_2025["gapEndUtc"], "2025-01-02T00:00:00.000Z")
        self.assertEqual(
            json.loads(rcpt_2025["remainingGapsJson"]),
            [{"startUtc": "2025-01-01T00:00:00.000Z", "endUtc": "2025-01-02T00:00:00.000Z", "missingSlots": 1}],
        )

    def test_pr157_thread4_reject_explicit_quote_mismatch_with_zero_http(self) -> None:
        """PR #157 Thread 4 (5061562855): Explicit quote mismatching series.quote fails closed with
        symbol_quote_mismatch and 0 HTTP requests, even when base coin is in exhaustive symbols list."""
        quote_catalog = json.loads(json.dumps(self.catalog))
        quote_catalog["supportedVenues"] = ["binance", "hyperliquid"]
        quote_catalog["matchingSeries"][0]["symbols"] = ["BTC", "ETH", "1000PEPE", "USDC", "FDUSD"]
        quote_catalog["matchingSeries"].append({
            "seriesPath": "kline/1h/hyperliquid",
            "seriesKind": "kline",
            "venue": "hyperliquid",
            "quote": "USDC",
            "granularity": "1h",
            "partitionUnit": "month",
            "periods": ["2026-06", "2026-07"],
            "urlTemplate": "https://data.alphapilot.tech/kline/1h/hyperliquid/{period}.parquet",
            "columns": ["datetime", "coin", "open", "high", "low", "close", "volume", "trade_count"],
            "symbols": ["BTC", "ETH", "FEUSD", "USDC", "USDE"],
        })

        http_hits = 0

        def never_called_fetcher(_u: str) -> bytes:
            nonlocal http_hits
            http_hits += 1
            return b""

        for bad_bin_sym in ("BTC/USDC", "BTC-USDC-PERP", "BTC_USDC", "BTC:USDC", "BTCUSDC", "BTC-USD-PERP", "BTCUSD"):
            res = run_on_demand_backfill(
                authoritative_rows=[],
                catalog_source=quote_catalog,
                boundary_projection=self.boundary,
                venue="binance",
                symbol=bad_bin_sym,
                granularity="1h",
                range_start_utc="2026-07-10T00:00:00.000Z",
                range_end_utc="2026-07-10T02:00:00.000Z",
                staging_dir=self.staging_dir / "thread4_bad_bin",
                http_fetcher=never_called_fetcher,
                now_ms=self.now_ms,
            )
            self.assertFalse(res["ok"], f"{bad_bin_sym} must be rejected against Binance USDT")
            self.assertEqual(res["errorCode"], "symbol_quote_mismatch")
            self.assertEqual(res["httpRequestsSent"], 0)

        for bad_hl_sym in ("BTC/USDT", "BTCUSDT", "BTC-USDT-PERP", "FEUSD/USDT"):
            res = run_on_demand_backfill(
                authoritative_rows=[],
                catalog_source=quote_catalog,
                boundary_projection=self.boundary,
                venue="hyperliquid",
                symbol=bad_hl_sym,
                granularity="1h",
                range_start_utc="2026-07-10T00:00:00.000Z",
                range_end_utc="2026-07-10T02:00:00.000Z",
                staging_dir=self.staging_dir / "thread4_bad_hl",
                http_fetcher=never_called_fetcher,
                now_ms=self.now_ms,
            )
            self.assertFalse(res["ok"], f"{bad_hl_sym} must be rejected against Hyperliquid USDC")
            self.assertEqual(res["errorCode"], "symbol_quote_mismatch")
            self.assertEqual(res["httpRequestsSent"], 0)

        self.assertEqual(http_hits, 0)

        # Positive controls on normalize_symbol_to_coin
        for good_bin in ("BTC", "BTCUSDT", "BTC/USDT", "BTC-USDT-PERP"):
            self.assertEqual(normalize_symbol_to_coin(good_bin, "USDT", ["BTC", "ETH", "USDC"]), "BTC")
        for good_hl in ("BTC", "BTCUSDC", "BTC/USDC", "BTC-USDC-PERP"):
            self.assertEqual(normalize_symbol_to_coin(good_hl, "USDC", ["BTC", "FEUSD", "USDC"]), "BTC")
        for good_feusd in ("FEUSD", "FEUSD/USDC"):
            self.assertEqual(normalize_symbol_to_coin(good_feusd, "USDC", ["BTC", "FEUSD", "USDC"]), "FEUSD")

    def test_pr157_thread6_all_declared_measures_conflict_detection_kline_funding_oi(self) -> None:
        """PR #157 Thread 6 (5061562858): Conflict detection compares ALL declared market measures
        (vwap, trade_count, taker_buy_volume, funding premium, and OI open_interest/ratios) and preserves authoritative rows."""
        # 1. kline/1h/binance: discrepancy ONLY in vwap (t0), ONLY in trade_count (t1), ONLY in taker_buy_volume (t2), plus gap at t3
        kline_bytes = build_parquet_bytes([
            {"datetime": dt.datetime(2026, 7, 10, 0, 0, 0), "coin": "BTC", "open": 58000.0, "high": 58100.0, "low": 57900.0, "close": 58050.0, "volume": 100.0, "trade_count": 50, "vwap": 58099.5, "taker_buy_volume": 45.0},
            {"datetime": dt.datetime(2026, 7, 10, 1, 0, 0), "coin": "BTC", "open": 58050.0, "high": 58150.0, "low": 57950.0, "close": 58100.0, "volume": 120.0, "trade_count": 999, "vwap": 58075.0, "taker_buy_volume": 60.0},
            {"datetime": dt.datetime(2026, 7, 10, 2, 0, 0), "coin": "BTC", "open": 58100.0, "high": 58200.0, "low": 58000.0, "close": 58150.0, "volume": 140.0, "trade_count": 70, "vwap": 58125.0, "taker_buy_volume": 12.5},
            {"datetime": dt.datetime(2026, 7, 10, 3, 0, 0), "coin": "BTC", "open": 58150.0, "high": 58250.0, "low": 58050.0, "close": 58200.0, "volume": 150.0, "trade_count": 80, "vwap": 58175.0, "taker_buy_volume": 75.0},
        ])
        auth_kline = [
            {"timestampUtc": "2026-07-10T00:00:00.000Z", "coin": "BTC", "open": 58000.0, "high": 58100.0, "low": 57900.0, "close": 58050.0, "volume": 100.0, "trade_count": 50, "vwap": 58025.0, "taker_buy_volume": 45.0},
            {"timestampUtc": "2026-07-10T01:00:00.000Z", "coin": "BTC", "open": 58050.0, "high": 58150.0, "low": 57950.0, "close": 58100.0, "volume": 120.0, "trade_count": 60, "vwap": 58075.0, "taker_buy_volume": 60.0},
            {"timestampUtc": "2026-07-10T02:00:00.000Z", "coin": "BTC", "open": 58100.0, "high": 58200.0, "low": 58000.0, "close": 58150.0, "volume": 140.0, "trade_count": 70, "vwap": 58125.0, "taker_buy_volume": 88.0},
        ]
        res_kline = run_on_demand_backfill(
            authoritative_rows=auth_kline,
            catalog_source=self.catalog,
            boundary_projection=self.boundary,
            venue="binance",
            symbol="BTCUSDT",
            granularity="1h",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-10T04:00:00.000Z",
            staging_dir=self.staging_dir / "thread6_kline",
            http_fetcher=lambda _u: kline_bytes,
            now_ms=self.now_ms,
        )
        self.assertTrue(res_kline["ok"])
        self.assertEqual(res_kline["filledSlotCount"], 1)
        self.assertEqual(res_kline["conflictCount"], 3)
        self.assertEqual(res_kline["preservedAuthoritativeCount"], 3)
        diff_fields = [list(c["fieldDiffs"].keys()) for c in res_kline["conflictsPreservedAuthoritative"]]
        self.assertEqual(diff_fields, [["vwap"], ["trade_count"], ["taker_buy_volume"]])
        self.assertEqual(res_kline["mergedRows"][0]["vwap"], 58025.0)
        self.assertEqual(res_kline["mergedRows"][1]["trade_count"], 60)
        self.assertEqual(res_kline["mergedRows"][2]["taker_buy_volume"], 88.0)

        # 2. funding/1h/hyperliquid: discrepancy ONLY in premium
        hl_fund_catalog = json.loads(json.dumps(self.catalog))
        hl_fund_catalog["supportedVenues"] = ["binance", "hyperliquid", "crypto"]
        hl_fund_catalog["matchingSeries"].append({
            "seriesPath": "funding/1h/hyperliquid",
            "seriesKind": "funding",
            "venue": "hyperliquid",
            "quote": "USDC",
            "granularity": "1h",
            "settlementIntervalHours": 1,
            "partitionUnit": "month",
            "periods": ["2026-07"],
            "urlTemplate": "https://data.alphapilot.tech/funding/1h/hyperliquid/{period}.parquet",
            "columns": ["datetime", "coin", "funding_rate", "premium"],
            "symbols": ["BTC", "ETH"],
        })
        hl_f_schema = pa.schema([
            ("datetime", pa.timestamp("us")),
            ("coin", pa.large_string()),
            ("funding_rate", pa.float64()),
            ("premium", pa.float64()),
        ])
        hl_f_buf = io.BytesIO()
        pq.write_table(pa.Table.from_pylist([
            {"datetime": dt.datetime(2026, 7, 10, 0, 0, 0), "coin": "BTC", "funding_rate": 0.0001, "premium": 0.00095},
            {"datetime": dt.datetime(2026, 7, 10, 1, 0, 0), "coin": "BTC", "funding_rate": 0.00012, "premium": 0.00020},
        ], schema=hl_f_schema), hl_f_buf)
        res_hl_fund = run_on_demand_backfill(
            authoritative_rows=[
                {"timestampUtc": "2026-07-10T00:00:00.000Z", "coin": "BTC", "funding_rate": 0.0001, "premium": 0.00015},
            ],
            catalog_source=hl_fund_catalog,
            boundary_projection=self.boundary,
            venue="hyperliquid",
            symbol="BTCUSDC",
            granularity="1h",
            series_kind="funding",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-10T02:00:00.000Z",
            staging_dir=self.staging_dir / "thread6_hl_funding",
            http_fetcher=lambda _u: hl_f_buf.getvalue(),
            now_ms=self.now_ms,
        )
        self.assertTrue(res_hl_fund["ok"])
        self.assertEqual(res_hl_fund["conflictCount"], 1)
        self.assertEqual(res_hl_fund["preservedAuthoritativeCount"], 1)
        self.assertEqual(list(res_hl_fund["conflictsPreservedAuthoritative"][0]["fieldDiffs"].keys()), ["premium"])
        self.assertEqual(res_hl_fund["mergedRows"][0]["premium"], 0.00015)

        # 3. oi/1h/crypto: discrepancies in open_interest, top_account_ratio, top_position_ratio, and account_ratio
        hl_fund_catalog["matchingSeries"].append({
            "seriesPath": "oi/1h/crypto",
            "seriesKind": "oi",
            "venue": "crypto",
            "quote": "USD",
            "granularity": "1h",
            "partitionUnit": "month",
            "periods": ["2026-07"],
            "urlTemplate": "https://data.alphapilot.tech/oi/1h/crypto/{period}.parquet",
            "columns": ["datetime", "coin", "open_interest", "top_account_ratio", "top_position_ratio", "account_ratio"],
            "symbols": ["BTC", "ETH"],
        })
        oi_schema = pa.schema([
            ("datetime", pa.timestamp("us")),
            ("coin", pa.large_string()),
            ("open_interest", pa.float64()),
            ("top_account_ratio", pa.float64()),
            ("top_position_ratio", pa.float64()),
            ("account_ratio", pa.float64()),
        ])
        oi_buf = io.BytesIO()
        pq.write_table(pa.Table.from_pylist([
            {"datetime": dt.datetime(2026, 7, 10, 0, 0, 0), "coin": "BTC", "open_interest": 999999.0, "top_account_ratio": 1.1, "top_position_ratio": 1.2, "account_ratio": 0.9},
            {"datetime": dt.datetime(2026, 7, 10, 1, 0, 0), "coin": "BTC", "open_interest": 500000.0, "top_account_ratio": 1.9, "top_position_ratio": 1.2, "account_ratio": 0.9},
            {"datetime": dt.datetime(2026, 7, 10, 2, 0, 0), "coin": "BTC", "open_interest": 500000.0, "top_account_ratio": 1.1, "top_position_ratio": 2.4, "account_ratio": 0.9},
            {"datetime": dt.datetime(2026, 7, 10, 3, 0, 0), "coin": "BTC", "open_interest": 500000.0, "top_account_ratio": 1.1, "top_position_ratio": 1.2, "account_ratio": 0.55},
            {"datetime": dt.datetime(2026, 7, 10, 4, 0, 0), "coin": "BTC", "open_interest": 510000.0, "top_account_ratio": 1.15, "top_position_ratio": 1.25, "account_ratio": 0.95},
        ], schema=oi_schema), oi_buf)
        res_oi = run_on_demand_backfill(
            authoritative_rows=[
                {"timestampUtc": "2026-07-10T00:00:00.000Z", "coin": "BTC", "open_interest": 500000.0, "top_account_ratio": 1.1, "top_position_ratio": 1.2, "account_ratio": 0.9},
                {"timestampUtc": "2026-07-10T01:00:00.000Z", "coin": "BTC", "open_interest": 500000.0, "top_account_ratio": 1.1, "top_position_ratio": 1.2, "account_ratio": 0.9},
                {"timestampUtc": "2026-07-10T02:00:00.000Z", "coin": "BTC", "open_interest": 500000.0, "top_account_ratio": 1.1, "top_position_ratio": 1.2, "account_ratio": 0.9},
                {"timestampUtc": "2026-07-10T03:00:00.000Z", "coin": "BTC", "open_interest": 500000.0, "top_account_ratio": 1.1, "top_position_ratio": 1.2, "account_ratio": 0.9},
            ],
            catalog_source=hl_fund_catalog,
            boundary_projection=self.boundary,
            venue="crypto",
            symbol="BTCUSD",
            granularity="1h",
            series_kind="oi",
            range_start_utc="2026-07-10T00:00:00.000Z",
            range_end_utc="2026-07-10T05:00:00.000Z",
            staging_dir=self.staging_dir / "thread6_oi",
            http_fetcher=lambda _u: oi_buf.getvalue(),
            now_ms=self.now_ms,
        )
        self.assertTrue(res_oi["ok"])
        self.assertEqual(res_oi["filledSlotCount"], 1)
        self.assertEqual(res_oi["conflictCount"], 4)
        self.assertEqual(res_oi["preservedAuthoritativeCount"], 4)
        oi_diff_fields = [list(c["fieldDiffs"].keys()) for c in res_oi["conflictsPreservedAuthoritative"]]
        self.assertEqual(
            oi_diff_fields,
            [["open_interest"], ["top_account_ratio"], ["top_position_ratio"], ["account_ratio"]],
        )
        self.assertEqual(res_oi["mergedRows"][0]["open_interest"], 500000.0)
        self.assertEqual(res_oi["mergedRows"][1]["top_account_ratio"], 1.1)
        self.assertEqual(res_oi["mergedRows"][2]["top_position_ratio"], 1.2)
        self.assertEqual(res_oi["mergedRows"][3]["account_ratio"], 0.9)


if __name__ == "__main__":
    unittest.main()
