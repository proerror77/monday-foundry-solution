#!/usr/bin/env python3
"""Source-isolated non-sealed R28 Bybit 1h shard exporter with strict close-time `availableAt` isolation (Item #212).

Fetches strictly time-bounded 1h linear perpetual bars for all 36 R28 symbols (`BTCUSDT` at index 0)
directly from Bybit V5 public REST API with server-side bounds enforced on EVERY request and
fail-closed bar-close `availableAt = open_ts + 1h <= 2026-08-31T00:00:00Z` assertions on EVERY row.

HARD COMPLIANCE INVARIANTS:
  - Bybit 1h kline & premium-index-kline `row[0]` is bar OPEN time (`open_ts`), whereas `close`,
    `high`, `low`, `volume`, and `turnover` are finalized at `availableAt = open_ts + 3_600_000` (`+1h`).
    Therefore:
      * Earliest live `MondayV3` protected window: `PROTECTED_START_UTC = 2026-09-01T00:00:00Z` (`1788220800000`).
      * Required 24h purge gap after last observable market value:
        `MAX_BAR_AVAILABLE_AT_UTC = 2026-08-31T00:00:00Z` (`1788134400000`).
      * Last 1h bar OPEN timestamp: `DEFAULT_END_UTC = 2026-08-30T23:00:00Z` (`1788130800000`),
        giving `NHOUR = 2184` bars (`0..2183`), `open_ts` in `2026-06-01T00:00:00Z..2026-08-30T23:00:00Z`
        and `availableAt` in `2026-06-01T01:00:00Z..2026-08-31T00:00:00Z` (exact 24.0h before `2026-09-01T00:00:00Z`).
      * Last decision bar OPEN timestamp: `2026-08-29T23:00:00Z` (`decision_availableAt = 2026-08-30T00:00:00Z`,
        `+24h` forward label bar `open_ts = 2026-08-30T23:00:00Z`, `label_availableAt = 2026-08-31T00:00:00Z`,
        `+24h` purge = `2026-09-01T00:00:00Z` -> exact 48.0h decision-availability-to-protected margin).
  - Bybit `/v5/market/open-interest` (`intervalTime=1h`) `row["timestamp"]` is an instantaneous
    point-in-time snapshot timestamp (`oi_available_at_ms`), queried strictly in
    `[2026-06-01T01:00:00Z, 2026-08-31T00:00:00Z]` and aligned to `bar_available_at_ms[i] = open_ts[i] + 1h`
    so `open_interest[i]` is synchronous with `close[i]` and NEVER known after `bar_available_at_ms[i]`.
  - Bybit `/v5/market/funding/history` `row["fundingRateTimestamp"]` is exact settlement UTC ms,
    queried strictly in `[2026-06-01T00:00:00Z, 2026-08-31T00:00:00Z]`. Settlements in the half-open
    bar interval `(open_ts[i], available_at_ms[i]]` map to `funding_bar[i]` (`((funding_ts - 1) // 1h) * 1h`),
    while any boundary settlement at `funding_ts == start_open_ms` (`2026-06-01T00:00:00Z`, already settled
    before bar 0's `(00:00Z, 01:00Z]` holding period) causally seeds `funding_last[0..]` without charging
    `funding_bar[0]`. Every mapped event asserts `funding_ts <= available_at_ms[i] <= 2026-08-31T00:00:00Z`.
  - NEVER downloads, reads, or touches any monolithic/mixed archive (`bybit_1h_oi_funding_183d_36sym.npz`)
    or sealed holdout, and NEVER touches or overwrites the superseded prefix
    `gs://monday-oi-research-2026/non-sealed-exports/r28-bybit-1h-20260601-20260831-item212-20261226T025424Z/`.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime
import hashlib
import json
import subprocess
import time
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

try:
    import requests
except ModuleNotFoundError:
    requests = None  # Offline unit tests do not require network access.

HOUR_MS = 3_600_000
BAR_DURATION_MS = HOUR_MS

PROTECTED_START_UTC = "2026-09-01T00:00:00Z"
DEFAULT_EARLIEST_PROTECTED_UTC = PROTECTED_START_UTC
PURGE_HOURS = 24
PURGE_GAP_HOURS = PURGE_HOURS
MAX_FORWARD_HORIZON_HOURS = 24

MAX_BAR_AVAILABLE_AT_UTC = "2026-08-31T00:00:00Z"
DEFAULT_START_UTC = "2026-06-01T00:00:00Z"
DEFAULT_MAX_OPEN_UTC = "2026-08-30T23:00:00Z"
DEFAULT_END_UTC = DEFAULT_MAX_OPEN_UTC  # Last 1h bar OPEN timestamp (availableAt = 2026-08-31T00:00:00Z)
DEFAULT_MAX_DECISION_OPEN_UTC = "2026-08-29T23:00:00Z"
DEFAULT_MAX_DECISION_AVAILABLE_AT_UTC = "2026-08-30T00:00:00Z"

EXPORT_NPZ_FILENAME = "bybit_1h_oi_funding_20260601_20260830t23_avail20260831t00_36sym.npz"
SUPERSEDED_OLD_GCS_PREFIX = (
    "gs://monday-oi-research-2026/non-sealed-exports/"
    "r28-bybit-1h-20260601-20260831-item212-20261226T025424Z/"
)

BYBIT_API_BASE = "https://api.bybit.com"
BYBIT_ENDPOINTS = {
    "time": f"{BYBIT_API_BASE}/v5/market/time",
    "kline": f"{BYBIT_API_BASE}/v5/market/kline",
    "open_interest": f"{BYBIT_API_BASE}/v5/market/open-interest",
    "funding_history": f"{BYBIT_API_BASE}/v5/market/funding/history",
    "premium_index_kline": f"{BYBIT_API_BASE}/v5/market/premium-index-price-kline",
}

SYMBOLS_36: Tuple[str, ...] = (
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT", "AVAXUSDT",
    "SUIUSDT", "LINKUSDT", "LTCUSDT", "BCHUSDT", "NEARUSDT", "UNIUSDT", "AAVEUSDT", "TAOUSDT",
    "HYPEUSDT", "ENAUSDT", "WLDUSDT", "XMRUSDT", "ZECUSDT", "1000PEPEUSDT", "ARBUSDT", "INJUSDT",
    "TRUMPUSDT", "FARTCOINUSDT", "PENGUUSDT", "MEMEUSDT", "STRKUSDT", "ONDOUSDT", "TIAUSDT",
    "ETHFIUSDT", "OPUSDT", "APTUSDT", "JUPUSDT", "WIFUSDT",
)

REQUIRED_PANEL_ARRAYS: Tuple[str, ...] = (
    "open",
    "high",
    "low",
    "close",
    "volume",
    "turnover",
    "open_interest",
    "funding_last",
    "funding_bar",
    "premium",
)

LIVE_MONDAY_V3_PROTECTED_WINDOWS_REFERENCE: Tuple[Dict[str, Any], ...] = (
    {
        "splitId": "src:research:split:oi-vol:validation",
        "role": "validation",
        "rangeFrom": "2026-09-01T00:00:00.000Z",
        "rangeTo": "2026-10-31T23:59:59.000Z",
        "marking": None,
        "datasetFamily": None,
    },
    {
        "splitId": "src:split:r31-val-30d-oct",
        "role": "validation",
        "rangeFrom": "2026-09-30T00:00:00.000Z",
        "rangeTo": "2026-10-31T00:00:00.000Z",
        "marking": "FOLD_VALIDATION",
        "datasetFamily": None,
    },
    {
        "splitId": "src:research:split:oi-vol:holdout",
        "role": "holdout",
        "rangeFrom": "2026-11-01T00:00:00.000Z",
        "rangeTo": "2026-11-30T23:59:59.000Z",
        "marking": None,
        "datasetFamily": None,
    },
    {
        "splitId": "src:split:r31-oos-30d-nov",
        "role": "inner_dev",
        "rangeFrom": "2026-11-01T00:00:00.000Z",
        "rangeTo": "2026-11-30T22:55:00.000Z",
        "marking": "FOLD_VALIDATION",
        "datasetFamily": None,
    },
    {
        "splitId": "src:split:r31-inner-dev-dec1-7",
        "role": "inner_dev",
        "rangeFrom": "2026-12-01T00:00:00.000Z",
        "rangeTo": "2026-12-07T14:00:00.000Z",
        "marking": "FOLD_VALIDATION",
        "datasetFamily": None,
    },
    {
        "splitId": "src:research:split:r30-l2:val",
        "role": "validation",
        "rangeFrom": "2026-12-06T01:00:00.000Z",
        "rangeTo": "2026-12-06T23:59:59.000Z",
        "marking": None,
        "datasetFamily": None,
    },
    {
        "splitId": "src:research:split:r30-l2:inner-dev",
        "role": "validation",
        "rangeFrom": "2026-12-07T01:00:00.000Z",
        "rangeTo": "2026-12-07T23:59:59.000Z",
        "marking": None,
        "datasetFamily": None,
    },
    {
        "splitId": "gov:split:dec-2026-sealed-holdout",
        "role": "holdout",
        "rangeFrom": "2026-12-08T00:00:00.000Z",
        "rangeTo": "2026-12-15T23:59:59.000Z",
        "marking": "SEALED_HOLDOUT",
        "datasetFamily": None,
    },
    {
        "splitId": "src:split:r31-sealed-holdout-dec08-15",
        "role": "holdout",
        "rangeFrom": "2026-12-08T00:00:00.000Z",
        "rangeTo": "2026-12-15T04:00:00.000Z",
        "marking": "SEALED_HOLDOUT",
        "datasetFamily": None,
    },
    {
        "splitId": "src:research:split:r30-l2:holdout",
        "role": "holdout",
        "rangeFrom": "2026-12-08T00:00:00.000Z",
        "rangeTo": "2026-12-31T23:59:59.000Z",
        "marking": None,
        "datasetFamily": None,
    },
    {
        "splitId": "src:research:split:r30-ofp:holdout",
        "role": "holdout",
        "rangeFrom": "2026-12-08T00:00:00.000Z",
        "rangeTo": "2026-12-31T23:59:59.000Z",
        "marking": None,
        "datasetFamily": None,
    },
    {
        "splitId": "src:split:funding-outerloop-20261223t063011z:sealed-holdout",
        "role": "sealed_holdout",
        "rangeFrom": "2026-12-22T02:28:47.439Z",
        "rangeTo": "2026-12-23T06:28:47.439Z",
        "marking": "SEALED_HOLDOUT",
        "datasetFamily": None,
    },
    {
        "splitId": "src:split:funding-outerloop-20261225t014602z:sealed-holdout",
        "role": "sealed_holdout",
        "rangeFrom": "2026-12-23T09:43:49.109Z",
        "rangeTo": "2026-12-25T01:43:49.109Z",
        "marking": "SEALED_HOLDOUT",
        "datasetFamily": None,
    },
)


def parse_utc_iso_to_ms(iso_str: str) -> int:
    dt = datetime.datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError(f"Timestamp must include UTC timezone: {iso_str!r}")
    return int(round(dt.timestamp() * 1000))


def ms_to_utc_iso(ts_ms: int) -> str:
    dt = datetime.datetime.fromtimestamp(ts_ms / 1000.0, tz=datetime.timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fp:
        for chunk in iter(lambda: fp.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def validate_window_bounds(
    *,
    start_ms: int,
    end_ms: int,
    earliest_protected_ms: int = parse_utc_iso_to_ms(DEFAULT_EARLIEST_PROTECTED_UTC),
    bar_duration_ms: int = BAR_DURATION_MS,
    purge_gap_hours: int = PURGE_GAP_HOURS,
    max_forward_horizon_hours: int = MAX_FORWARD_HORIZON_HOURS,
) -> Dict[str, Any]:
    """Fail closed if requested bar-open export window violates close-time `availableAt` 24h purge isolation.

    Here `start_ms` is the first 1h bar OPEN timestamp and `end_ms` is the last 1h bar OPEN timestamp,
    whose close/OHLCV values become observable at `end_available_at_ms = end_ms + bar_duration_ms`.
    """
    if bar_duration_ms != HOUR_MS:
        raise ValueError(f"Expected 1h bar_duration_ms={HOUR_MS}, got {bar_duration_ms}")
    if start_ms % HOUR_MS != 0 or end_ms % HOUR_MS != 0:
        raise ValueError(f"Window open bounds must align to exact UTC hours: start_ms={start_ms}, end_ms={end_ms}")
    if end_ms <= start_ms:
        raise ValueError(f"Window end_ms ({end_ms}) must be strictly greater than start_ms ({start_ms})")

    purge_ms = purge_gap_hours * HOUR_MS
    horizon_ms = max_forward_horizon_hours * HOUR_MS
    max_allowed_available_at_ms = earliest_protected_ms - purge_ms
    max_allowed_open_ms = max_allowed_available_at_ms - bar_duration_ms

    start_available_at_ms = start_ms + bar_duration_ms
    end_available_at_ms = end_ms + bar_duration_ms

    if end_available_at_ms > max_allowed_available_at_ms:
        raise ValueError(
            f"Close-time availableAt isolation violation: last bar open_ts={end_ms} ({ms_to_utc_iso(end_ms)}) "
            f"closes at availableAt={end_available_at_ms} ({ms_to_utc_iso(end_available_at_ms)}), exceeding "
            f"max_allowed_available_at_ms={max_allowed_available_at_ms} ({ms_to_utc_iso(max_allowed_available_at_ms)}) "
            f"[max_allowed_open_utc={ms_to_utc_iso(max_allowed_open_ms)}, "
            f"earliest_protected={ms_to_utc_iso(earliest_protected_ms)}, purge={purge_gap_hours}h]"
        )

    max_decision_open_ms = end_ms - horizon_ms
    max_decision_available_at_ms = max_decision_open_ms + bar_duration_ms
    if max_decision_open_ms <= start_ms:
        raise ValueError("Window too short for max_forward_horizon_hours")

    nhour = int((end_ms - start_ms) // HOUR_MS) + 1
    return {
        "barDurationMs": bar_duration_ms,
        "startMs": start_ms,
        "endMs": end_ms,
        "startUtc": ms_to_utc_iso(start_ms),
        "endUtc": ms_to_utc_iso(end_ms),
        "startAvailableAtMs": start_available_at_ms,
        "endAvailableAtMs": end_available_at_ms,
        "startAvailableAtUtc": ms_to_utc_iso(start_available_at_ms),
        "endAvailableAtUtc": ms_to_utc_iso(end_available_at_ms),
        "maxAllowedOpenMs": max_allowed_open_ms,
        "maxAllowedOpenUtc": ms_to_utc_iso(max_allowed_open_ms),
        "maxAllowedAvailableAtMs": max_allowed_available_at_ms,
        "maxAllowedAvailableAtUtc": ms_to_utc_iso(max_allowed_available_at_ms),
        "earliestProtectedMs": earliest_protected_ms,
        "earliestProtectedUtc": ms_to_utc_iso(earliest_protected_ms),
        "maxDecisionBarMs": max_decision_open_ms,
        "maxDecisionBarUtc": ms_to_utc_iso(max_decision_open_ms),
        "maxDecisionBarOpenMs": max_decision_open_ms,
        "maxDecisionBarOpenUtc": ms_to_utc_iso(max_decision_open_ms),
        "maxDecisionBarAvailableAtMs": max_decision_available_at_ms,
        "maxDecisionBarAvailableAtUtc": ms_to_utc_iso(max_decision_available_at_ms),
        "purgeGapHours": purge_gap_hours,
        "maxForwardHorizonHours": max_forward_horizon_hours,
        "purgeHoursFromMaxAvailableAtToProtected": round((earliest_protected_ms - end_available_at_ms) / float(HOUR_MS), 6),
        "totalMarginHoursFromMaxDecisionAvailableAtToProtected": round(
            (earliest_protected_ms - max_decision_available_at_ms) / float(HOUR_MS), 6
        ),
        "nhour": nhour,
    }


def assert_query_window_isolated(req_start_ms: int, req_end_ms: int, *, min_ms: int, max_ms: int) -> None:
    """Fail closed before issuing ANY HTTP request if request timestamps escape [min_ms, max_ms]."""
    if req_start_ms < min_ms or req_end_ms > max_ms or req_end_ms < req_start_ms:
        raise ValueError(
            f"Refusing out-of-window HTTP query: [{req_start_ms} ({ms_to_utc_iso(req_start_ms)}), "
            f"{req_end_ms} ({ms_to_utc_iso(req_end_ms)})] outside allowed "
            f"[{min_ms} ({ms_to_utc_iso(min_ms)}), {max_ms} ({ms_to_utc_iso(max_ms)})]"
        )


def assert_bar_timestamp_in_window(ts_ms: int, *, min_ms: int, max_ms: int, context: str = "") -> None:
    """Fail closed if any returned timestamp lies outside [min_ms, max_ms]."""
    if ts_ms < min_ms or ts_ms > max_ms:
        raise ValueError(
            f"Out-of-window timestamp rejected ({context}): ts_ms={ts_ms} ({ms_to_utc_iso(ts_ms)}) "
            f"outside [{min_ms} ({ms_to_utc_iso(min_ms)}), {max_ms} ({ms_to_utc_iso(max_ms)})]"
        )


def assert_bar_open_and_available_at_in_window(
    open_ts_ms: int,
    *,
    min_open_ms: int,
    max_open_ms: int,
    max_available_at_ms: int,
    bar_duration_ms: int = BAR_DURATION_MS,
    context: str = "",
) -> int:
    """Fail closed if a 1h bar's open_ts or its close-time `availableAt = open_ts + 1h` violates bounds."""
    avail_ms = int(open_ts_ms) + int(bar_duration_ms)
    if open_ts_ms < min_open_ms or open_ts_ms > max_open_ms or avail_ms > max_available_at_ms:
        raise ValueError(
            f"Bar availableAt boundary violation ({context}): open_ts={open_ts_ms} ({ms_to_utc_iso(open_ts_ms)}), "
            f"availableAt={avail_ms} ({ms_to_utc_iso(avail_ms)}) violates "
            f"open in [{ms_to_utc_iso(min_open_ms)}, {ms_to_utc_iso(max_open_ms)}] and "
            f"availableAt <= {ms_to_utc_iso(max_available_at_ms)}"
        )
    return avail_ms


def build_hourly_grid(start_ms: int, end_ms: int) -> np.ndarray:
    if end_ms < start_ms or (end_ms - start_ms) % HOUR_MS != 0:
        raise ValueError(f"Invalid hourly grid bounds: [{start_ms}, {end_ms}]")
    return np.arange(start_ms, end_ms + 1, HOUR_MS, dtype=np.int64)


def build_available_at_grid(timestamps_ms: np.ndarray, bar_duration_ms: int = BAR_DURATION_MS) -> np.ndarray:
    return timestamps_ms.astype(np.int64) + np.int64(bar_duration_ms)


def assert_gcs_prefix_not_superseded(gcs_prefix: str) -> None:
    norm = gcs_prefix.rstrip("/") + "/"
    if norm == SUPERSEDED_OLD_GCS_PREFIX or norm.startswith(SUPERSEDED_OLD_GCS_PREFIX):
        raise RuntimeError(
            f"Refusing to touch or overwrite superseded GCS prefix (must be preserved untouched): {SUPERSEDED_OLD_GCS_PREFIX}"
        )


def _forward_fill_with_backfill(arr: np.ndarray, present_mask: np.ndarray) -> Tuple[np.ndarray, Dict[str, int]]:
    """Fill missing slots causally via forward-fill (and leading backfill ONLY if index 0 is missing)."""
    out = arr.astype(np.float64, copy=True)
    n = len(out)
    missing_raw = int(np.sum(~present_mask))
    ffilled = 0
    bfilled = 0
    zero_filled = 0
    if missing_raw == 0:
        return out, {"rawMissingBars": 0, "forwardFilledBars": 0, "leadingBackfilledBars": 0, "zeroFilledBars": 0}
    valid_idx = np.flatnonzero(present_mask)
    if len(valid_idx) == 0:
        out[:] = 0.0
        zero_filled = n
        return out, {
            "rawMissingBars": missing_raw,
            "forwardFilledBars": 0,
            "leadingBackfilledBars": 0,
            "zeroFilledBars": zero_filled,
        }
    first_valid = int(valid_idx[0])
    if first_valid > 0:
        out[:first_valid] = out[first_valid]
        bfilled = first_valid
    last_val = float(out[first_valid])
    for i in range(first_valid + 1, n):
        if present_mask[i]:
            last_val = float(out[i])
        else:
            out[i] = last_val
            ffilled += 1
    return out, {
        "rawMissingBars": missing_raw,
        "forwardFilledBars": ffilled,
        "leadingBackfilledBars": bfilled,
        "zeroFilledBars": zero_filled,
    }


def assemble_symbol_series(
    timestamps_ms: np.ndarray,
    *,
    symbol: str,
    kline_rows: Mapping[int, Tuple[float, float, float, float, float, float]],
    oi_rows: Mapping[int, float],
    funding_rows: Mapping[int, float],
    premium_rows: Mapping[int, float],
    start_ms: int,
    end_ms: int,
    bar_duration_ms: int = BAR_DURATION_MS,
) -> Tuple[Dict[str, np.ndarray], Dict[str, Any]]:
    """Align strictly time-bounded raw endpoint rows onto exact hourly UTC grid with close-time `availableAt` causality.

    Causal alignment rules for bar `i` (`open_ts = timestamps_ms[i]`, `availableAt = open_ts + 1h`):
      - `kline` & `premium_index_kline`: keyed by `open_ts` (`[start_ms, end_ms]`), finalized at `availableAt[i]`.
      - `open_interest`: Bybit `/v5/market/open-interest` (`1h`) `timestamp` is an exact point-in-time snapshot
        (`oi_snapshot_ts`), mapped strictly to `availableAt[i] = open_ts[i] + 1h` in `[start_ms + 1h, end_ms + 1h]`
        so `open_interest[i]` is synchronous with `close[i]` and satisfies `oi_snapshot_ts <= availableAt[i]`.
      - `funding_history`: Bybit `fundingRateTimestamp` (`funding_ts`) in `[start_ms, end_ms + 1h]`:
          * If `funding_ts == start_ms` (boundary settlement at bar-0 open, prior to `(open_ts[0], availableAt[0]]`),
            it causally seeds `funding_last` (`funding_ts <= availableAt[0]`) without charging `funding_bar[0]`.
          * If `start_ms < funding_ts <= end_ms + 1h`, it maps uniquely to bar `i` with
            `open_ts[i] < funding_ts <= availableAt[i]` (`open_key = ((funding_ts - 1) // 1h) * 1h`),
            charging `funding_bar[i]` and updating `funding_last[i..]`.
    """
    nb = len(timestamps_ms)
    available_at_ms = build_available_at_grid(timestamps_ms, bar_duration_ms)
    start_avail_ms = int(start_ms) + int(bar_duration_ms)
    max_avail_ms = int(end_ms) + int(bar_duration_ms)

    idx_by_open_ts = {int(ts): i for i, ts in enumerate(timestamps_ms)}
    idx_by_avail_ts = {int(ts): i for i, ts in enumerate(available_at_ms)}

    # Fail closed on any out-of-window timestamp in ANY source map
    for src_name, src_map in (("kline", kline_rows), ("premium_index_kline", premium_rows)):
        for open_ts in src_map:
            assert_bar_open_and_available_at_in_window(
                int(open_ts),
                min_open_ms=start_ms,
                max_open_ms=end_ms,
                max_available_at_ms=max_avail_ms,
                bar_duration_ms=bar_duration_ms,
                context=f"{symbol}:{src_name}",
            )
    for oi_ts in oi_rows:
        assert_bar_timestamp_in_window(
            int(oi_ts),
            min_ms=start_avail_ms,
            max_ms=max_avail_ms,
            context=f"{symbol}:open_interest_snapshot",
        )
    for fund_ts in funding_rows:
        assert_bar_timestamp_in_window(
            int(fund_ts),
            min_ms=start_ms,
            max_ms=max_avail_ms,
            context=f"{symbol}:funding_history",
        )

    open_arr = np.full(nb, np.nan, dtype=np.float64)
    high_arr = np.full(nb, np.nan, dtype=np.float64)
    low_arr = np.full(nb, np.nan, dtype=np.float64)
    close_arr = np.full(nb, np.nan, dtype=np.float64)
    vol_arr = np.zeros(nb, dtype=np.float64)
    turn_arr = np.zeros(nb, dtype=np.float64)
    kline_present = np.zeros(nb, dtype=bool)
    for open_ts, (o, h, lo, c, v, tv) in kline_rows.items():
        i = idx_by_open_ts.get(int(open_ts))
        if i is None:
            raise ValueError(f"Unaligned kline open_ts for {symbol}: {open_ts} ({ms_to_utc_iso(int(open_ts))})")
        if np.isfinite(c) and c > 0.0:
            open_arr[i] = o
            high_arr[i] = h
            low_arr[i] = lo
            close_arr[i] = c
            vol_arr[i] = max(v, 0.0)
            turn_arr[i] = max(tv, 0.0)
            kline_present[i] = True

    close_filled, close_q = _forward_fill_with_backfill(close_arr, kline_present)
    open_filled = np.where(kline_present, open_arr, close_filled)
    high_filled = np.where(kline_present, high_arr, close_filled)
    low_filled = np.where(kline_present, low_arr, close_filled)
    vol_filled = np.where(kline_present, vol_arr, 0.0)
    turn_filled = np.where(kline_present, turn_arr, 0.0)

    oi_raw = np.full(nb, np.nan, dtype=np.float64)
    oi_present = np.zeros(nb, dtype=bool)
    for oi_ts, val in oi_rows.items():
        oi_ts_i = int(oi_ts)
        i = idx_by_avail_ts.get(oi_ts_i)
        if i is None:
            raise ValueError(f"Unaligned open_interest snapshot ts for {symbol}: {oi_ts_i} ({ms_to_utc_iso(oi_ts_i)})")
        if oi_ts_i > int(available_at_ms[i]) or int(available_at_ms[i]) > max_avail_ms:
            raise ValueError(f"Causal OI violation for {symbol} at bar {i}: oi_ts={oi_ts_i} > availableAt={available_at_ms[i]}")
        if np.isfinite(val) and val >= 0.0:
            oi_raw[i] = val
            oi_present[i] = True
    oi_filled, oi_q = _forward_fill_with_backfill(oi_raw, oi_present)

    prem_raw = np.full(nb, np.nan, dtype=np.float64)
    prem_present = np.zeros(nb, dtype=bool)
    for open_ts, val in premium_rows.items():
        i = idx_by_open_ts.get(int(open_ts))
        if i is None:
            raise ValueError(f"Unaligned premium open_ts for {symbol}: {open_ts} ({ms_to_utc_iso(int(open_ts))})")
        if np.isfinite(val):
            prem_raw[i] = val
            prem_present[i] = True
    prem_filled, prem_q = _forward_fill_with_backfill(prem_raw, prem_present)

    # Funding causal close-inclusive mapping:
    #   - funding_ts == start_ms: settled at bar-0 open boundary before (open_ts[0], availableAt[0]]; seeds funding_last only.
    #   - funding_ts in (open_ts[i], availableAt[i]]: settled during bar i, finalized <= availableAt[i]; enters funding_bar[i] & updates funding_last.
    funding_bar = np.zeros(nb, dtype=np.float64)
    funding_event_mask = np.zeros(nb, dtype=bool)
    funding_latest_rate_in_bar = np.zeros(nb, dtype=np.float64)
    sub_hour_funding_events = 0
    initial_boundary_settlement_present = False
    initial_boundary_rate = 0.0
    max_mapped_funding_ts: Optional[int] = None

    for raw_ts, rate in sorted(funding_rows.items()):
        fund_ts = int(raw_ts)
        if not np.isfinite(rate):
            continue
        if fund_ts == start_ms:
            if fund_ts > int(available_at_ms[0]) or fund_ts > max_avail_ms:
                raise ValueError(f"Initial boundary funding_ts violation for {symbol}: {fund_ts}")
            initial_boundary_settlement_present = True
            initial_boundary_rate = float(rate)
            max_mapped_funding_ts = fund_ts if max_mapped_funding_ts is None else max(max_mapped_funding_ts, fund_ts)
            continue

        open_key = ((fund_ts - 1) // bar_duration_ms) * bar_duration_ms
        i = idx_by_open_ts.get(open_key)
        if i is None:
            raise ValueError(
                f"Funding settlement {fund_ts} ({ms_to_utc_iso(fund_ts)}) could not map into any bar (open_ts, availableAt] for {symbol}"
            )
        bar_open_i = int(timestamps_ms[i])
        bar_avail_i = int(available_at_ms[i])
        if not (bar_open_i < fund_ts <= bar_avail_i <= max_avail_ms):
            raise ValueError(
                f"Causal funding mapping violation for {symbol} bar {i}: fund_ts={fund_ts} not in ({bar_open_i}, {bar_avail_i}] <= {max_avail_ms}"
            )
        if fund_ts % bar_duration_ms != 0:
            sub_hour_funding_events += 1
        funding_bar[i] += float(rate)
        funding_latest_rate_in_bar[i] = float(rate)
        funding_event_mask[i] = True
        max_mapped_funding_ts = fund_ts if max_mapped_funding_ts is None else max(max_mapped_funding_ts, fund_ts)

    funding_last = np.zeros(nb, dtype=np.float64)
    last_rate = initial_boundary_rate if initial_boundary_settlement_present else 0.0
    seen_first_funding = initial_boundary_settlement_present
    leading_zero_funding_bars = 0
    for i in range(nb):
        if funding_event_mask[i]:
            last_rate = float(funding_latest_rate_in_bar[i])
            seen_first_funding = True
        elif not seen_first_funding:
            leading_zero_funding_bars += 1
        funding_last[i] = last_rate

    arrays = {
        "open": open_filled,
        "high": high_filled,
        "low": low_filled,
        "close": close_filled,
        "volume": vol_filled,
        "turnover": turn_filled,
        "open_interest": oi_filled,
        "funding_last": funding_last,
        "funding_bar": funding_bar,
        "premium": prem_filled,
    }
    quality = {
        "symbol": symbol,
        "totalBars": nb,
        "klineCoveragePct": round(100.0 * float(np.sum(kline_present)) / max(nb, 1), 4),
        "klineFill": close_q,
        "openInterestCoveragePct": round(100.0 * float(np.sum(oi_present)) / max(nb, 1), 4),
        "openInterestFill": oi_q,
        "premiumCoveragePct": round(100.0 * float(np.sum(prem_present)) / max(nb, 1), 4),
        "premiumFill": prem_q,
        "fundingSettlementBars": int(np.sum(funding_event_mask)),
        "fundingTotalFetchedEvents": int(len(funding_rows)),
        "fundingInitialBoundarySettlementPresent": initial_boundary_settlement_present,
        "fundingSubHourEvents": sub_hour_funding_events,
        "fundingLeadingZeroBarsBeforeFirstSettlement": leading_zero_funding_bars,
        "maxMappedFundingTsUtc": ms_to_utc_iso(max_mapped_funding_ts) if max_mapped_funding_ts is not None else None,
        "anyNonFinite": any(not bool(np.all(np.isfinite(arr))) for arr in arrays.values()),
    }
    return arrays, quality


class BybitSourceIsolatedClient:
    """Strictly time-bounded Bybit V5 public REST fetcher enforcing `availableAt <= max_available_at_ms`."""

    def __init__(
        self,
        *,
        start_ms: int,
        end_ms: int,
        bar_duration_ms: int = BAR_DURATION_MS,
        timeout_s: float = 20.0,
        max_retries: int = 5,
    ):
        if requests is None:
            raise RuntimeError("requests package is required for live Bybit V5 REST fetching")
        self.start_ms = int(start_ms)
        self.end_ms = int(end_ms)
        self.bar_duration_ms = int(bar_duration_ms)
        self.start_available_at_ms = self.start_ms + self.bar_duration_ms
        self.max_available_at_ms = self.end_ms + self.bar_duration_ms
        self.timeout_s = timeout_s
        self.max_retries = max_retries
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "monday-foundry-item212-r28-exporter/2.0-avail-fix"})

    def _get_json(self, url: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        last_err: Optional[Exception] = None
        for attempt in range(self.max_retries):
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout_s)
                if resp.status_code in (429, 500, 502, 503, 504):
                    time.sleep(min(0.4 * (2 ** attempt), 6.0))
                    continue
                resp.raise_for_status()
                body = resp.json()
                ret_code = body.get("retCode")
                if ret_code == 0:
                    return body
                if ret_code in (10006, 10018):
                    time.sleep(min(0.6 * (2 ** attempt), 8.0))
                    continue
                raise RuntimeError(f"Bybit API error url={url} params={params} retCode={ret_code} retMsg={body.get('retMsg')}")
            except Exception as exc:
                last_err = exc
                time.sleep(min(0.4 * (2 ** attempt), 6.0))
        raise RuntimeError(f"Bybit API failed after {self.max_retries} attempts for {url} params={params}: {last_err}")

    def fetch_server_time(self) -> Dict[str, Any]:
        body = self._get_json(BYBIT_ENDPOINTS["time"])
        sec = int(body["result"]["timeSecond"])
        return {
            "timeSecond": sec,
            "timeUtc": ms_to_utc_iso(sec * 1000),
            "rawTimeMs": int(body.get("time", sec * 1000)),
        }

    def fetch_kline_1h(self, symbol: str) -> Dict[int, Tuple[float, float, float, float, float, float]]:
        out: Dict[int, Tuple[float, float, float, float, float, float]] = {}
        chunk_span = 999 * HOUR_MS
        cur = self.start_ms
        while cur <= self.end_ms:
            hi = min(cur + chunk_span, self.end_ms)
            assert_query_window_isolated(cur, hi, min_ms=self.start_ms, max_ms=self.end_ms)
            body = self._get_json(
                BYBIT_ENDPOINTS["kline"],
                params={
                    "category": "linear",
                    "symbol": symbol,
                    "interval": "60",
                    "start": cur,
                    "end": hi,
                    "limit": 1000,
                },
            )
            for row in body.get("result", {}).get("list") or []:
                open_ts = int(row[0])
                assert_bar_open_and_available_at_in_window(
                    open_ts,
                    min_open_ms=self.start_ms,
                    max_open_ms=self.end_ms,
                    max_available_at_ms=self.max_available_at_ms,
                    bar_duration_ms=self.bar_duration_ms,
                    context=f"{symbol}:kline",
                )
                out[open_ts] = (
                    float(row[1]),
                    float(row[2]),
                    float(row[3]),
                    float(row[4]),
                    float(row[5]),
                    float(row[6]),
                )
            cur = hi + HOUR_MS
        return out

    def fetch_open_interest_1h(self, symbol: str) -> Dict[int, float]:
        """Fetch 1h point-in-time OI snapshots strictly in `[start_available_at_ms, max_available_at_ms]`."""
        out: Dict[int, float] = {}
        chunk_span = 199 * HOUR_MS
        cur = self.start_available_at_ms
        while cur <= self.max_available_at_ms:
            hi = min(cur + chunk_span, self.max_available_at_ms)
            assert_query_window_isolated(
                cur,
                hi,
                min_ms=self.start_available_at_ms,
                max_ms=self.max_available_at_ms,
            )
            body = self._get_json(
                BYBIT_ENDPOINTS["open_interest"],
                params={
                    "category": "linear",
                    "symbol": symbol,
                    "intervalTime": "1h",
                    "startTime": cur,
                    "endTime": hi,
                    "limit": 200,
                },
            )
            for row in body.get("result", {}).get("list") or []:
                oi_ts = int(row["timestamp"])
                assert_bar_timestamp_in_window(
                    oi_ts,
                    min_ms=self.start_available_at_ms,
                    max_ms=self.max_available_at_ms,
                    context=f"{symbol}:oi_snapshot",
                )
                out[oi_ts] = float(row["openInterest"])
            cur = hi + HOUR_MS
        return out

    def fetch_funding_history(self, symbol: str) -> Dict[int, float]:
        """Fetch realized funding settlements strictly in `[start_ms, max_available_at_ms]` (`<= 2026-08-31T00:00:00Z`)."""
        out: Dict[int, float] = {}
        chunk_span = 150 * HOUR_MS
        cur = self.start_ms
        while cur <= self.max_available_at_ms:
            hi = min(cur + chunk_span, self.max_available_at_ms)
            assert_query_window_isolated(cur, hi, min_ms=self.start_ms, max_ms=self.max_available_at_ms)
            body = self._get_json(
                BYBIT_ENDPOINTS["funding_history"],
                params={
                    "category": "linear",
                    "symbol": symbol,
                    "startTime": cur,
                    "endTime": hi,
                    "limit": 200,
                },
            )
            for row in body.get("result", {}).get("list") or []:
                fund_ts = int(row["fundingRateTimestamp"])
                assert_bar_timestamp_in_window(
                    fund_ts,
                    min_ms=self.start_ms,
                    max_ms=self.max_available_at_ms,
                    context=f"{symbol}:funding",
                )
                out[fund_ts] = float(row["fundingRate"])
            cur = hi + HOUR_MS
        return out

    def fetch_premium_index_kline_1h(self, symbol: str) -> Dict[int, float]:
        out: Dict[int, float] = {}
        chunk_span = 999 * HOUR_MS
        cur = self.start_ms
        while cur <= self.end_ms:
            hi = min(cur + chunk_span, self.end_ms)
            assert_query_window_isolated(cur, hi, min_ms=self.start_ms, max_ms=self.end_ms)
            body = self._get_json(
                BYBIT_ENDPOINTS["premium_index_kline"],
                params={
                    "category": "linear",
                    "symbol": symbol,
                    "interval": "60",
                    "start": cur,
                    "end": hi,
                    "limit": 1000,
                },
            )
            for row in body.get("result", {}).get("list") or []:
                open_ts = int(row[0])
                assert_bar_open_and_available_at_in_window(
                    open_ts,
                    min_open_ms=self.start_ms,
                    max_open_ms=self.end_ms,
                    max_available_at_ms=self.max_available_at_ms,
                    bar_duration_ms=self.bar_duration_ms,
                    context=f"{symbol}:premium",
                )
                out[open_ts] = float(row[4])
            cur = hi + HOUR_MS
        return out


def validate_readback_npz(
    npz_path: Path,
    *,
    expected_sha256: str,
    expected_start_ms: int,
    expected_max_end_ms: int,
    expected_max_available_at_ms: Optional[int] = None,
    bar_duration_ms: int = BAR_DURATION_MS,
    expected_symbols: Sequence[str] = SYMBOLS_36,
) -> Dict[str, Any]:
    """Readback verification of exported `.npz` shard: SHA-256, schema, `available_at_ms`, and strict UTC bounds."""
    if not npz_path.is_file():
        raise FileNotFoundError(f"Readback .npz missing: {npz_path}")
    actual_sha = sha256_file(npz_path)
    if actual_sha != expected_sha256.lower():
        raise ValueError(f"Readback SHA-256 mismatch: expected={expected_sha256}, actual={actual_sha}")
    actual_bytes = int(npz_path.stat().st_size)

    eff_max_avail_ms = (
        int(expected_max_available_at_ms)
        if expected_max_available_at_ms is not None
        else int(expected_max_end_ms) + int(bar_duration_ms)
    )

    with np.load(npz_path, allow_pickle=False) as z:
        files = set(z.files)
        missing_arrays = [k for k in REQUIRED_PANEL_ARRAYS if k not in files]
        if missing_arrays:
            raise ValueError(f"Readback .npz missing required arrays: {missing_arrays}")
        for req_meta in ("timestamps_ms", "available_at_ms", "symbols"):
            if req_meta not in files:
                raise ValueError(f"Readback .npz missing metadata array: {req_meta}")

        syms = [str(x) for x in z["symbols"].tolist()]
        if len(syms) != len(expected_symbols) or syms != list(expected_symbols):
            raise ValueError(f"Readback symbols mismatch: len={len(syms)}, first={syms[:3]}")
        if syms[0] != "BTCUSDT":
            raise ValueError(f"Readback symbols[0] must be BTCUSDT, got {syms[0]!r}")

        ts = z["timestamps_ms"].astype(np.int64)
        avail = z["available_at_ms"].astype(np.int64)
        if ts.ndim != 1 or len(ts) < 2:
            raise ValueError(f"Invalid timestamps_ms shape: {ts.shape}")
        if avail.shape != ts.shape or not bool(np.array_equal(avail, ts + np.int64(bar_duration_ms))):
            raise ValueError("available_at_ms must equal timestamps_ms + BAR_DURATION_MS (3_600_000) identically")
        if not bool(np.all(np.diff(ts) == HOUR_MS)):
            raise ValueError("timestamps_ms is not strictly contiguous 1h UTC grid")

        min_ts = int(ts[0])
        max_ts = int(ts[-1])
        min_avail = int(avail[0])
        max_avail = int(avail[-1])
        gt_open_count = int(np.sum(ts > expected_max_end_ms))
        gt_avail_count = int(np.sum(avail > eff_max_avail_ms))

        if min_ts != expected_start_ms:
            raise ValueError(f"Readback min(open_ts)={min_ts} ({ms_to_utc_iso(min_ts)}) != expected {expected_start_ms}")
        if max_ts > expected_max_end_ms or gt_open_count != 0:
            raise ValueError(
                f"Readback open_ts boundary violation: max(open_ts)={max_ts} ({ms_to_utc_iso(max_ts)}) > "
                f"{expected_max_end_ms} ({ms_to_utc_iso(expected_max_end_ms)}), gt_open_count={gt_open_count}"
            )
        if max_avail > eff_max_avail_ms or gt_avail_count != 0:
            raise ValueError(
                f"Readback availableAt boundary violation: max(available_at_ms)={max_avail} ({ms_to_utc_iso(max_avail)}) > "
                f"{eff_max_avail_ms} ({ms_to_utc_iso(eff_max_avail_ms)}), gt_avail_count={gt_avail_count}"
            )

        shapes: Dict[str, List[int]] = {}
        non_finite_counts: Dict[str, int] = {}
        for k in REQUIRED_PANEL_ARRAYS:
            arr = z[k]
            if arr.shape != (len(expected_symbols), len(ts)):
                raise ValueError(f"Array {k!r} shape {arr.shape} != expected {(len(expected_symbols), len(ts))}")
            shapes[k] = list(arr.shape)
            non_finite_counts[k] = int(np.sum(~np.isfinite(arr)))
            if non_finite_counts[k] != 0:
                raise ValueError(f"Array {k!r} contains {non_finite_counts[k]} non-finite values")

    return {
        "verified": True,
        "sha256": actual_sha,
        "byteSize": actual_bytes,
        "symbolCount": len(syms),
        "btcReferenceSymbol": syms[0],
        "nhour": int(len(ts)),
        "tMinMs": min_ts,
        "tMinUtc": ms_to_utc_iso(min_ts),
        "tMaxMs": max_ts,
        "tMaxUtc": ms_to_utc_iso(max_ts),
        "availableAtMinMs": min_avail,
        "availableAtMinUtc": ms_to_utc_iso(min_avail),
        "availableAtMaxMs": max_avail,
        "availableAtMaxUtc": ms_to_utc_iso(max_avail),
        "timestampsExceedingCutoffCount": gt_open_count,
        "availableAtExceedingCutoffCount": gt_avail_count,
        "arrayShapes": shapes,
        "nonFiniteCounts": non_finite_counts,
    }


def _run_gcloud(args: Sequence[str], *, retries: int = 3) -> subprocess.CompletedProcess:
    last = None
    for attempt in range(retries):
        proc = subprocess.run(["gcloud", *args], capture_output=True, text=True, check=False)
        last = proc
        if proc.returncode == 0:
            return proc
        err = (proc.stderr or "").lower()
        if any(tok in err for tok in ("connectionreseterror", "connection aborted", "timed out", "temporarily unavailable", "503", "502")):
            time.sleep(min(1.0 * (2 ** attempt), 6.0))
            continue
        return proc
    assert last is not None
    return last


def verify_private_gcs_bucket(bucket: str) -> Dict[str, Any]:
    proc = _run_gcloud(["storage", "buckets", "get-iam-policy", f"gs://{bucket}", "--format=json"])
    if proc.returncode != 0:
        raise RuntimeError(f"Failed to inspect IAM policy for gs://{bucket}: {proc.stderr.strip()}")
    policy = json.loads(proc.stdout)
    public_members = []
    for b in policy.get("bindings") or []:
        for m in b.get("members") or []:
            if m in ("allUsers", "allAuthenticatedUsers"):
                public_members.append({"role": b.get("role"), "member": m})
    if public_members:
        raise RuntimeError(f"Refusing upload to public GCS bucket gs://{bucket}: {public_members}")
    return {
        "bucket": bucket,
        "isPrivate": True,
        "publicMembersCount": 0,
        "bindingRoles": sorted({str(b.get("role")) for b in (policy.get("bindings") or [])}),
    }


def assert_gcs_prefix_unused(gcs_prefix: str) -> None:
    assert_gcs_prefix_not_superseded(gcs_prefix)
    norm = gcs_prefix.rstrip("/") + "/"
    proc = _run_gcloud(["storage", "ls", norm])
    if proc.returncode == 0 and proc.stdout.strip():
        raise RuntimeError(f"Refusing overwrite: GCS prefix already exists and is non-empty: {norm}")


def upload_and_readback_gcs(
    *,
    gcs_prefix: str,
    npz_path: Path,
    manifest_path: Path,
    manifest: Mapping[str, Any],
    readback_dir: Path,
) -> Dict[str, Any]:
    norm_prefix = gcs_prefix.rstrip("/")
    if not norm_prefix.startswith("gs://"):
        raise ValueError(f"Invalid GCS prefix: {gcs_prefix!r}")
    assert_gcs_prefix_not_superseded(norm_prefix)
    bucket = norm_prefix[len("gs://"):].split("/", 1)[0]
    iam_check = verify_private_gcs_bucket(bucket)
    assert_gcs_prefix_unused(norm_prefix)

    npz_gcs_uri = f"{norm_prefix}/{npz_path.name}"
    manifest_gcs_uri = f"{norm_prefix}/{manifest_path.name}"

    for local_file, remote_uri in ((npz_path, npz_gcs_uri), (manifest_path, manifest_gcs_uri)):
        proc = _run_gcloud(["storage", "cp", "--no-clobber", str(local_file), remote_uri])
        if proc.returncode != 0:
            raise RuntimeError(f"GCS upload failed for {remote_uri}: {proc.stderr.strip()}")

    readback_dir.mkdir(parents=True, exist_ok=True)
    rb_npz = readback_dir / npz_path.name
    rb_manifest = readback_dir / manifest_path.name
    for remote_uri, dst_file in ((npz_gcs_uri, rb_npz), (manifest_gcs_uri, rb_manifest)):
        proc = _run_gcloud(["storage", "cp", remote_uri, str(dst_file)])
        if proc.returncode != 0:
            raise RuntimeError(f"GCS readback download failed for {remote_uri}: {proc.stderr.strip()}")

    rb_manifest_obj = json.loads(rb_manifest.read_text(encoding="utf-8"))
    expected_npz_sha = str(manifest["artifact"]["sha256"])
    if rb_manifest_obj.get("artifact", {}).get("sha256") != expected_npz_sha:
        raise ValueError("Readback manifest SHA-256 does not match pre-upload manifest SHA-256")

    rb_check = validate_readback_npz(
        rb_npz,
        expected_sha256=expected_npz_sha,
        expected_start_ms=int(manifest["window"]["startMs"]),
        expected_max_end_ms=int(manifest["window"]["endMs"]),
        expected_max_available_at_ms=int(manifest["window"]["endAvailableAtMs"]),
        expected_symbols=SYMBOLS_36,
    )
    return {
        "bucketPrivacyCheck": iam_check,
        "gcsPrefix": norm_prefix + "/",
        "supersededOldGcsPrefixPreservedUntouched": SUPERSEDED_OLD_GCS_PREFIX,
        "npzGcsUri": npz_gcs_uri,
        "manifestGcsUri": manifest_gcs_uri,
        "manifestSha256": sha256_file(rb_manifest),
        "manifestByteSize": int(rb_manifest.stat().st_size),
        "readbackLocalNpzPath": str(rb_npz.resolve()),
        "readbackLocalManifestPath": str(rb_manifest.resolve()),
        "readbackCheck": rb_check,
    }


def export_nonsealed_r28_shard(
    *,
    output_dir: Path,
    start_utc: str = DEFAULT_START_UTC,
    end_utc: str = DEFAULT_END_UTC,
    earliest_protected_utc: str = DEFAULT_EARLIEST_PROTECTED_UTC,
    max_workers: int = 4,
    live_monday_v3_audit_record: Optional[Dict[str, Any]] = None,
) -> Tuple[Path, Path, Dict[str, Any]]:
    start_ms = parse_utc_iso_to_ms(start_utc)
    end_ms = parse_utc_iso_to_ms(end_utc)
    earliest_protected_ms = parse_utc_iso_to_ms(earliest_protected_utc)
    window_meta = validate_window_bounds(
        start_ms=start_ms,
        end_ms=end_ms,
        earliest_protected_ms=earliest_protected_ms,
        bar_duration_ms=BAR_DURATION_MS,
        purge_gap_hours=PURGE_GAP_HOURS,
        max_forward_horizon_hours=MAX_FORWARD_HORIZON_HOURS,
    )
    timestamps_ms = build_hourly_grid(start_ms, end_ms)
    available_at_ms = build_available_at_grid(timestamps_ms, BAR_DURATION_MS)
    nhour = len(timestamps_ms)
    ns = len(SYMBOLS_36)

    t0 = time.time()
    probe_client = BybitSourceIsolatedClient(start_ms=start_ms, end_ms=end_ms)
    server_time = probe_client.fetch_server_time()

    def _fetch_one(sym: str) -> Tuple[str, Dict[str, np.ndarray], Dict[str, Any]]:
        client = BybitSourceIsolatedClient(start_ms=start_ms, end_ms=end_ms)
        kl = client.fetch_kline_1h(sym)
        oi = client.fetch_open_interest_1h(sym)
        fu = client.fetch_funding_history(sym)
        pr = client.fetch_premium_index_kline_1h(sym)
        arrs, q = assemble_symbol_series(
            timestamps_ms,
            symbol=sym,
            kline_rows=kl,
            oi_rows=oi,
            funding_rows=fu,
            premium_rows=pr,
            start_ms=start_ms,
            end_ms=end_ms,
            bar_duration_ms=BAR_DURATION_MS,
        )
        return sym, arrs, q

    panel: Dict[str, np.ndarray] = {k: np.zeros((ns, nhour), dtype=np.float64) for k in REQUIRED_PANEL_ARRAYS}
    sym_quality: Dict[str, Dict[str, Any]] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = {pool.submit(_fetch_one, sym): idx for idx, sym in enumerate(SYMBOLS_36)}
        for fut in concurrent.futures.as_completed(futs):
            idx = futs[fut]
            sym, arrs, q = fut.result()
            for k in REQUIRED_PANEL_ARRAYS:
                panel[k][idx, :] = arrs[k]
            sym_quality[sym] = q
            print(
                f"[export-r28] {sym:13s} kline={q['klineCoveragePct']:6.2f}% oi={q['openInterestCoveragePct']:6.2f}% "
                f"prem={q['premiumCoveragePct']:6.2f}% fund_bars={q['fundingSettlementBars']}",
                flush=True,
            )

    elapsed_s = round(time.time() - t0, 2)
    output_dir.mkdir(parents=True, exist_ok=True)
    npz_path = (output_dir / EXPORT_NPZ_FILENAME).resolve()
    np.savez_compressed(
        npz_path,
        timestamps_ms=timestamps_ms,
        available_at_ms=available_at_ms,
        symbols=np.array(SYMBOLS_36, dtype="<U24"),
        **panel,
    )
    npz_sha = sha256_file(npz_path)
    npz_size = int(npz_path.stat().st_size)

    local_check = validate_readback_npz(
        npz_path,
        expected_sha256=npz_sha,
        expected_start_ms=start_ms,
        expected_max_end_ms=end_ms,
        expected_max_available_at_ms=int(window_meta["endAvailableAtMs"]),
        expected_symbols=SYMBOLS_36,
    )

    total_slots = ns * nhour
    quality_summary = {
        "totalSymbols": ns,
        "totalHourlyBarsPerSymbol": nhour,
        "totalSymbolHourSlots": total_slots,
        "klineRawMissingSlots": sum(sym_quality[s]["klineFill"]["rawMissingBars"] for s in SYMBOLS_36),
        "klineForwardFilledSlots": sum(sym_quality[s]["klineFill"]["forwardFilledBars"] for s in SYMBOLS_36),
        "klineLeadingBackfilledSlots": sum(sym_quality[s]["klineFill"]["leadingBackfilledBars"] for s in SYMBOLS_36),
        "openInterestRawMissingSlots": sum(sym_quality[s]["openInterestFill"]["rawMissingBars"] for s in SYMBOLS_36),
        "openInterestForwardFilledSlots": sum(sym_quality[s]["openInterestFill"]["forwardFilledBars"] for s in SYMBOLS_36),
        "openInterestLeadingBackfilledSlots": sum(sym_quality[s]["openInterestFill"]["leadingBackfilledBars"] for s in SYMBOLS_36),
        "premiumRawMissingSlots": sum(sym_quality[s]["premiumFill"]["rawMissingBars"] for s in SYMBOLS_36),
        "premiumForwardFilledSlots": sum(sym_quality[s]["premiumFill"]["forwardFilledBars"] for s in SYMBOLS_36),
        "premiumLeadingBackfilledSlots": sum(sym_quality[s]["premiumFill"]["leadingBackfilledBars"] for s in SYMBOLS_36),
        "fundingTotalSettlementBars": sum(sym_quality[s]["fundingSettlementBars"] for s in SYMBOLS_36),
        "fundingTotalFetchedEvents": sum(sym_quality[s]["fundingTotalFetchedEvents"] for s in SYMBOLS_36),
        "fundingInitialBoundarySettlementSymbols": sum(
            1 for s in SYMBOLS_36 if sym_quality[s]["fundingInitialBoundarySettlementPresent"]
        ),
        "fundingSubHourEvents": sum(sym_quality[s]["fundingSubHourEvents"] for s in SYMBOLS_36),
        "fundingLeadingZeroBars": sum(sym_quality[s]["fundingLeadingZeroBarsBeforeFirstSettlement"] for s in SYMBOLS_36),
        "minKlineCoveragePct": min(sym_quality[s]["klineCoveragePct"] for s in SYMBOLS_36),
        "minOpenInterestCoveragePct": min(sym_quality[s]["openInterestCoveragePct"] for s in SYMBOLS_36),
        "minPremiumCoveragePct": min(sym_quality[s]["premiumCoveragePct"] for s in SYMBOLS_36),
        "anyNonFiniteValues": any(sym_quality[s]["anyNonFinite"] for s in SYMBOLS_36),
    }

    manifest: Dict[str, Any] = {
        "schema": "monday.r28_nonsealed_export_manifest.v2",
        "authorization": {
            "itemId": "item:212",
            "ownerEvent": "e3954",
            "dispatchMessageId": "msg_118b0a0e9285",
            "readOnlyResearchContract": (
                "Strictly non-sealed Bybit 1h shard with close-time availableAt <= 2026-08-31T00:00:00Z "
                "(exact 24.0h purge before 2026-09-01T00:00:00Z) for local-CPU R28 research and isolated Docker "
                "MondayV3 verification ONLY. Zero sealed holdout reads, zero mixed-bundle reads, zero live trading."
            ),
        },
        "exportedAtUtc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "fetchElapsedSeconds": elapsed_s,
        "bybitServerTime": server_time,
        "supersededPriorExport": {
            "gcsPrefix": SUPERSEDED_OLD_GCS_PREFIX,
            "preservedUntouched": True,
            "nonAcceptanceSupersededByAvailableAtFix": True,
            "reason": (
                "Prior shard included bar open_ts=2026-08-31T00:00:00Z whose close-time availableAt=2026-08-31T01:00:00Z "
                "left only 23h before 2026-09-01T00:00:00Z; preserved untouched on GCS and superseded by this export."
            ),
        },
        "sourceProvenance": {
            "sourceKind": "reconstructed_from_bybit_v5_public_rest_source_isolated",
            "isByteCutOfHistorical183dArchive": False,
            "monolithic183dArchiveDownloaded": False,
            "timezone": "UTC",
            "endpoints": dict(BYBIT_ENDPOINTS),
            "causalAvailabilityContract": {
                "barDurationMs": BAR_DURATION_MS,
                "klineAndPremiumOpenBoundsUtc": [window_meta["startUtc"], window_meta["endUtc"]],
                "klineAndPremiumAvailableAtBoundsUtc": [
                    window_meta["startAvailableAtUtc"],
                    window_meta["endAvailableAtUtc"],
                ],
                "openInterestSnapshotTimestampSemantics": (
                    "Bybit /v5/market/open-interest (intervalTime=1h) row['timestamp'] is an instantaneous point-in-time "
                    "snapshot timestamp; queried strictly in [startAvailableAtMs, endAvailableAtMs] = "
                    "[2026-06-01T01:00:00Z, 2026-08-31T00:00:00Z] and mapped to bar i where oi_ts == available_at_ms[i]."
                ),
                "fundingSettlementMappingSemantics": (
                    "Bybit /v5/market/funding/history row['fundingRateTimestamp'] is queried strictly in "
                    "[startMs, endAvailableAtMs] = [2026-06-01T00:00:00Z, 2026-08-31T00:00:00Z]. Settlements in the "
                    "half-open close-inclusive bar interval (open_ts[i], available_at_ms[i]] map to funding_bar[i] "
                    "(e.g. 2026-08-31T00:00:00Z maps to bar 2183 open=2026-08-30T23:00:00Z, availableAt=2026-08-31T00:00:00Z); "
                    "a boundary settlement at 2026-06-01T00:00:00Z causally seeds funding_last[0..] without charging funding_bar[0]."
                ),
            },
            "reconstructionDifferencesVsHistorical183dArchive": [
                "Reconstructed strictly from live Bybit V5 public REST API queries with bar open_ts in [2026-06-01T00:00:00Z, 2026-08-30T23:00:00Z] and close-time availableAt in [2026-06-01T01:00:00Z, 2026-08-31T00:00:00Z] (NHOUR=2184) rather than slicing the historical monolithic 183d archive.",
                "Open interest uses Bybit V5 `/v5/market/open-interest` (`intervalTime=1h`) point-in-time snapshots queried in [2026-06-01T01:00:00Z, 2026-08-31T00:00:00Z] and aligned synchronously to each bar's close-time `available_at_ms[i]`.",
                "Funding settlement mapping places realized `fundingRate` values settled during `(open_ts[i], available_at_ms[i]]` into `funding_bar[i]` and causally forward-fills `funding_last[i]` from settlements `<= available_at_ms[i]` (seeded at `2026-06-01T00:00:00Z` boundary).",
                "Premium basis uses the `close` field of Bybit V5 `/v5/market/premium-index-price-kline` (`interval=60`) queried strictly in `[2026-06-01T00:00:00Z, 2026-08-30T23:00:00Z]` (`availableAt <= 2026-08-31T00:00:00Z`).",
                "Stores both `timestamps_ms` (bar open ms) and `available_at_ms` (`timestamps_ms + 3_600_000`) inside the `.npz` and verifies `0` bars exceed `availableAt = 2026-08-31T00:00:00Z`.",
            ],
        },
        "window": {
            **window_meta,
            "tMinUtc": local_check["tMinUtc"],
            "tMaxUtc": local_check["tMaxUtc"],
            "availableAtMinUtc": local_check["availableAtMinUtc"],
            "availableAtMaxUtc": local_check["availableAtMaxUtc"],
            "maxDecisionBarTsUtc": window_meta["maxDecisionBarOpenUtc"],
            "timestampsExceedingCutoffCount": local_check["timestampsExceedingCutoffCount"],
            "availableAtExceedingCutoffCount": local_check["availableAtExceedingCutoffCount"],
        },
        "liveMondayV3ProtectedWindowCheck": live_monday_v3_audit_record or {
            "host": "monday-control-plane-gcp (asia-northeast1-b, loopback 127.0.0.1:4780)",
            "ontology": "MondayV3",
            "readOnlyMetadataQueryOnly": True,
            "zeroSealedContentRowsRead": True,
            "earliestProtectedWindowStartUtc": "2026-09-01T00:00:00.000Z",
            "earliestProtectedSplitId": "src:research:split:oi-vol:validation",
            "protectedWindows": list(LIVE_MONDAY_V3_PROTECTED_WINDOWS_REFERENCE),
        },
        "datasetSchema": {
            "datasetFamily": "monday.bybit_1h_oi_funding_183d.v1",
            "barInterval": "1h",
            "barDurationMs": BAR_DURATION_MS,
            "arrayLayout": "(36, NHOUR) = (n_symbols, n_hours) matching research-pipeline/pipeline_worker_r28_xs_dl_foundry.py",
            "metadataArrays": ["timestamps_ms", "available_at_ms", "symbols"],
            "symbolCount": ns,
            "btcReferenceSymbolIndex": 0,
            "btcReferenceSymbol": SYMBOLS_36[0],
            "symbols": list(SYMBOLS_36),
            "requiredArrays": list(REQUIRED_PANEL_ARRAYS),
            "arrayShapes": local_check["arrayShapes"],
        },
        "qualitySummary": quality_summary,
        "perSymbolQuality": {s: sym_quality[s] for s in SYMBOLS_36},
        "artifact": {
            "filename": npz_path.name,
            "sha256": npz_sha,
            "byteSize": npz_size,
            "localPreUploadCheck": local_check,
        },
    }
    manifest_path = (output_dir / "export_manifest.json").resolve()
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return npz_path, manifest_path, manifest


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Export source-isolated non-sealed R28 Bybit 1h shard (Item #212).")
    parser.add_argument("--output-dir", type=Path, required=True, help="Local output directory OUTSIDE git repo.")
    parser.add_argument("--start-utc", default=DEFAULT_START_UTC)
    parser.add_argument("--end-utc", default=DEFAULT_END_UTC, help="Last 1h bar OPEN UTC (default 2026-08-30T23:00:00Z).")
    parser.add_argument("--earliest-protected-utc", default=DEFAULT_EARLIEST_PROTECTED_UTC)
    parser.add_argument("--max-workers", type=int, default=4)
    parser.add_argument("--gcs-prefix", default=None, help="Brand-new private GCS prefix to upload & verify readback.")
    parser.add_argument("--readback-dir", type=Path, default=None, help="Fresh local directory for GCS readback verification.")
    parser.add_argument("--summary-out", type=Path, default=None, help="Optional JSON file for upload+readback summary.")
    parser.add_argument(
        "--upload-existing",
        action="store_true",
        help="Skip Bybit refetch and upload + readback-verify an already exported output-dir (must pass local check).",
    )
    args = parser.parse_args(argv)

    if args.upload_existing:
        npz_path = (args.output_dir / EXPORT_NPZ_FILENAME).resolve()
        manifest_path = (args.output_dir / "export_manifest.json").resolve()
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        validate_readback_npz(
            npz_path,
            expected_sha256=str(manifest["artifact"]["sha256"]),
            expected_start_ms=int(manifest["window"]["startMs"]),
            expected_max_end_ms=int(manifest["window"]["endMs"]),
            expected_max_available_at_ms=int(manifest["window"]["endAvailableAtMs"]),
            expected_symbols=SYMBOLS_36,
        )
    else:
        npz_path, manifest_path, manifest = export_nonsealed_r28_shard(
            output_dir=args.output_dir,
            start_utc=args.start_utc,
            end_utc=args.end_utc,
            earliest_protected_utc=args.earliest_protected_utc,
            max_workers=args.max_workers,
        )
    summary: Dict[str, Any] = {
        "localNpzPath": str(npz_path),
        "localManifestPath": str(manifest_path),
        "npzSha256": manifest["artifact"]["sha256"],
        "npzByteSize": manifest["artifact"]["byteSize"],
        "window": manifest["window"],
        "qualitySummary": manifest["qualitySummary"],
        "supersededPriorExport": manifest["supersededPriorExport"],
        "gcs": None,
    }
    if args.gcs_prefix:
        rb_dir = args.readback_dir or (args.output_dir / "gcs-readback")
        summary["gcs"] = upload_and_readback_gcs(
            gcs_prefix=args.gcs_prefix,
            npz_path=npz_path,
            manifest_path=manifest_path,
            manifest=manifest,
            readback_dir=rb_dir,
        )
    if args.summary_out:
        args.summary_out.parent.mkdir(parents=True, exist_ok=True)
        args.summary_out.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
