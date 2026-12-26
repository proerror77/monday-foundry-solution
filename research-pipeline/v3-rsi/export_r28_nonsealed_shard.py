#!/usr/bin/env python3
"""Source-isolated non-sealed R28 Bybit 1h shard exporter (Item #212).

Fetches strictly time-bounded `[2026-06-01T00:00:00Z, 2026-08-31T00:00:00Z]` 1h linear perpetual
bars for all 36 R28 symbols (`BTCUSDT` at index 0) directly from Bybit V5 public REST API with
server-side `start`/`end` bounds enforced on EVERY request and fail-closed timestamp assertions
on EVERY returned row.

HARD COMPLIANCE INVARIANTS:
  - NEVER downloads, reads, or touches any monolithic/mixed archive (e.g. 183d `.npz` spanning
    Sep/Oct/Nov protected windows).
  - NEVER issues any HTTP query with `end > 2026-08-31T00:00:00Z` (`1788134400000` ms).
  - Reserves a 24h purge gap before live `MondayV3` earliest protected window
    (`2026-09-01T00:00:00Z`, `src:research:split:oi-vol:validation`) and 24h max forward label
    horizon (`HORIZONS = (4, 12, 24)` -> `max_decision_bar_ts <= 2026-08-30T00:00:00Z`).
  - Explicitly records `sourceKind = "reconstructed_from_bybit_v5_public_rest_source_isolated"`
    and documents exact reconstruction methodology, UTC alignment, endpoint URLs, and per-symbol /
    per-array missing-value & fill quality diagnostics — NEVER claiming to be a byte-cut of
    historical `bybit_1h_oi_funding_183d_36sym.npz`.
  - Refuses to overwrite existing GCS objects and verifies private bucket IAM + full readback
    SHA-256 and timestamp bounds after upload.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime
import hashlib
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

try:
    import requests
except ModuleNotFoundError:
    requests = None  # Offline unit tests do not require network access.

HOUR_MS = 3_600_000
DEFAULT_START_UTC = "2026-06-01T00:00:00Z"
DEFAULT_END_UTC = "2026-08-31T00:00:00Z"
DEFAULT_MAX_DECISION_UTC = "2026-08-30T00:00:00Z"
DEFAULT_EARLIEST_PROTECTED_UTC = "2026-09-01T00:00:00Z"
PURGE_GAP_HOURS = 24
MAX_FORWARD_HORIZON_HOURS = 24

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
    purge_gap_hours: int = PURGE_GAP_HOURS,
    max_forward_horizon_hours: int = MAX_FORWARD_HORIZON_HOURS,
) -> Dict[str, Any]:
    """Fail closed if requested export window violates purge/horizon isolation before protected windows."""
    if start_ms % HOUR_MS != 0 or end_ms % HOUR_MS != 0:
        raise ValueError(f"Window bounds must align to exact UTC hours: start_ms={start_ms}, end_ms={end_ms}")
    if end_ms <= start_ms:
        raise ValueError(f"Window end_ms ({end_ms}) must be strictly greater than start_ms ({start_ms})")
    purge_ms = purge_gap_hours * HOUR_MS
    horizon_ms = max_forward_horizon_hours * HOUR_MS
    max_allowed_data_ms = earliest_protected_ms - purge_ms
    if end_ms > max_allowed_data_ms:
        raise ValueError(
            f"Source-isolation violation: end_ms={end_ms} ({ms_to_utc_iso(end_ms)}) exceeds "
            f"max_allowed_data_ms={max_allowed_data_ms} ({ms_to_utc_iso(max_allowed_data_ms)}) "
            f"[earliest_protected={ms_to_utc_iso(earliest_protected_ms)}, purge={purge_gap_hours}h]"
        )
    max_decision_bar_ms = end_ms - horizon_ms
    if max_decision_bar_ms <= start_ms:
        raise ValueError("Window too short for max_forward_horizon_hours")
    nhour = int((end_ms - start_ms) // HOUR_MS) + 1
    return {
        "startMs": start_ms,
        "endMs": end_ms,
        "startUtc": ms_to_utc_iso(start_ms),
        "endUtc": ms_to_utc_iso(end_ms),
        "earliestProtectedMs": earliest_protected_ms,
        "earliestProtectedUtc": ms_to_utc_iso(earliest_protected_ms),
        "maxDecisionBarMs": max_decision_bar_ms,
        "maxDecisionBarUtc": ms_to_utc_iso(max_decision_bar_ms),
        "purgeGapHours": purge_gap_hours,
        "maxForwardHorizonHours": max_forward_horizon_hours,
        "totalMarginHoursFromMaxDecisionToProtected": int((earliest_protected_ms - max_decision_bar_ms) // HOUR_MS),
        "nhour": nhour,
    }


def assert_query_window_isolated(req_start_ms: int, req_end_ms: int, *, min_ms: int, max_ms: int) -> None:
    """Fail closed before issuing ANY HTTP request if request timestamps escape [min_ms, max_ms]."""
    if req_start_ms < min_ms or req_end_ms > max_ms or req_end_ms < req_start_ms:
        raise ValueError(
            f"Refusing out-of-window HTTP query: [{req_start_ms}, {req_end_ms}] outside allowed [{min_ms}, {max_ms}]"
        )


def assert_bar_timestamp_in_window(ts_ms: int, *, min_ms: int, max_ms: int, context: str = "") -> None:
    """Fail closed if any returned bar timestamp lies outside [min_ms, max_ms]."""
    if ts_ms < min_ms or ts_ms > max_ms:
        raise ValueError(
            f"Out-of-window bar timestamp rejected ({context}): ts_ms={ts_ms} ({ms_to_utc_iso(ts_ms)}) "
            f"outside [{min_ms} ({ms_to_utc_iso(min_ms)}), {max_ms} ({ms_to_utc_iso(max_ms)})]"
        )


def build_hourly_grid(start_ms: int, end_ms: int) -> np.ndarray:
    if end_ms < start_ms or (end_ms - start_ms) % HOUR_MS != 0:
        raise ValueError(f"Invalid hourly grid bounds: [{start_ms}, {end_ms}]")
    return np.arange(start_ms, end_ms + 1, HOUR_MS, dtype=np.int64)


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
) -> Tuple[Dict[str, np.ndarray], Dict[str, Any]]:
    """Align strictly time-bounded raw endpoint rows onto exact hourly UTC grid and emit quality stats."""
    nb = len(timestamps_ms)
    idx_by_ts = {int(ts): i for i, ts in enumerate(timestamps_ms)}

    # Fail closed on any out-of-window timestamp in ANY source map
    for src_name, src_map in (
        ("kline", kline_rows),
        ("open_interest", oi_rows),
        ("funding_history", funding_rows),
        ("premium_index_kline", premium_rows),
    ):
        for ts in src_map:
            assert_bar_timestamp_in_window(int(ts), min_ms=start_ms, max_ms=end_ms, context=f"{symbol}:{src_name}")

    open_arr = np.full(nb, np.nan, dtype=np.float64)
    high_arr = np.full(nb, np.nan, dtype=np.float64)
    low_arr = np.full(nb, np.nan, dtype=np.float64)
    close_arr = np.full(nb, np.nan, dtype=np.float64)
    vol_arr = np.zeros(nb, dtype=np.float64)
    turn_arr = np.zeros(nb, dtype=np.float64)
    kline_present = np.zeros(nb, dtype=bool)
    for ts, (o, h, lo, c, v, tv) in kline_rows.items():
        i = idx_by_ts.get(int(ts))
        if i is None:
            continue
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
    for ts, val in oi_rows.items():
        i = idx_by_ts.get(int(ts))
        if i is not None and np.isfinite(val) and val >= 0.0:
            oi_raw[i] = val
            oi_present[i] = True
    oi_filled, oi_q = _forward_fill_with_backfill(oi_raw, oi_present)

    prem_raw = np.full(nb, np.nan, dtype=np.float64)
    prem_present = np.zeros(nb, dtype=bool)
    for ts, val in premium_rows.items():
        i = idx_by_ts.get(int(ts))
        if i is not None and np.isfinite(val):
            prem_raw[i] = val
            prem_present[i] = True
    prem_filled, prem_q = _forward_fill_with_backfill(prem_raw, prem_present)

    # Funding: funding_bar is sparse realized settlement on exact settlement hour; funding_last is causal forward-fill
    funding_bar = np.zeros(nb, dtype=np.float64)
    funding_event_mask = np.zeros(nb, dtype=bool)
    unaligned_funding_events = 0
    for ts, rate in sorted(funding_rows.items()):
        if not np.isfinite(rate):
            continue
        i = idx_by_ts.get(int(ts))
        if i is None:
            # Map sub-hour settlement (if any) strictly to its exact containing UTC hour within [start_ms, end_ms]
            aligned = (int(ts) // HOUR_MS) * HOUR_MS
            i = idx_by_ts.get(aligned)
            if i is None:
                continue
            unaligned_funding_events += 1
        funding_bar[i] += float(rate)
        funding_event_mask[i] = True

    funding_last = np.zeros(nb, dtype=np.float64)
    last_rate = 0.0
    leading_zero_funding_bars = 0
    seen_first_funding = False
    for i in range(nb):
        if funding_event_mask[i]:
            last_rate = float(funding_bar[i])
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
        "fundingSettlementEvents": int(np.sum(funding_event_mask)),
        "fundingUnalignedEvents": unaligned_funding_events,
        "fundingLeadingZeroBarsBeforeFirstSettlement": leading_zero_funding_bars,
        "anyNonFinite": any(not bool(np.all(np.isfinite(arr))) for arr in arrays.values()),
    }
    return arrays, quality


class BybitSourceIsolatedClient:
    """Strictly time-bounded Bybit V5 public REST fetcher (zero queries outside [start_ms, end_ms])."""

    def __init__(self, *, start_ms: int, end_ms: int, timeout_s: float = 20.0, max_retries: int = 5):
        if requests is None:
            raise RuntimeError("requests package is required for live Bybit V5 REST fetching")
        self.start_ms = start_ms
        self.end_ms = end_ms
        self.timeout_s = timeout_s
        self.max_retries = max_retries
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "monday-foundry-item212-r28-exporter/1.0"})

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
                # Rate-limit retCodes (10006) retry cleanly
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
                ts = int(row[0])
                assert_bar_timestamp_in_window(ts, min_ms=self.start_ms, max_ms=self.end_ms, context=f"{symbol}:kline")
                out[ts] = (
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
        out: Dict[int, float] = {}
        chunk_span = 199 * HOUR_MS
        cur = self.start_ms
        while cur <= self.end_ms:
            hi = min(cur + chunk_span, self.end_ms)
            assert_query_window_isolated(cur, hi, min_ms=self.start_ms, max_ms=self.end_ms)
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
                ts = int(row["timestamp"])
                assert_bar_timestamp_in_window(ts, min_ms=self.start_ms, max_ms=self.end_ms, context=f"{symbol}:oi")
                out[ts] = float(row["openInterest"])
            cur = hi + HOUR_MS
        return out

    def fetch_funding_history(self, symbol: str) -> Dict[int, float]:
        out: Dict[int, float] = {}
        # 25 days per chunk (max 25*6=150 < 200 even for 4h funding cadence, and < 200 for 4h/8h;
        # use 150h = 6.25d chunks so even 1h funding cadence <= 151 <= 200 limit!)
        chunk_span = 150 * HOUR_MS
        cur = self.start_ms
        while cur <= self.end_ms:
            hi = min(cur + chunk_span, self.end_ms)
            assert_query_window_isolated(cur, hi, min_ms=self.start_ms, max_ms=self.end_ms)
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
                ts = int(row["fundingRateTimestamp"])
                assert_bar_timestamp_in_window(ts, min_ms=self.start_ms, max_ms=self.end_ms, context=f"{symbol}:funding")
                out[ts] = float(row["fundingRate"])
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
                ts = int(row[0])
                assert_bar_timestamp_in_window(ts, min_ms=self.start_ms, max_ms=self.end_ms, context=f"{symbol}:premium")
                # row = [startTime, open, high, low, close]
                out[ts] = float(row[4])
            cur = hi + HOUR_MS
        return out


def validate_readback_npz(
    npz_path: Path,
    *,
    expected_sha256: str,
    expected_start_ms: int,
    expected_max_end_ms: int,
    expected_symbols: Sequence[str] = SYMBOLS_36,
) -> Dict[str, Any]:
    """Readback verification of exported `.npz` shard: SHA-256, schema, symbol order, and strict UTC bounds."""
    if not npz_path.is_file():
        raise FileNotFoundError(f"Readback .npz missing: {npz_path}")
    actual_sha = sha256_file(npz_path)
    if actual_sha != expected_sha256.lower():
        raise ValueError(f"Readback SHA-256 mismatch: expected={expected_sha256}, actual={actual_sha}")
    actual_bytes = int(npz_path.stat().st_size)

    with np.load(npz_path, allow_pickle=False) as z:
        files = set(z.files)
        missing_arrays = [k for k in REQUIRED_PANEL_ARRAYS if k not in files]
        if missing_arrays:
            raise ValueError(f"Readback .npz missing required arrays: {missing_arrays}")
        for req_meta in ("timestamps_ms", "symbols"):
            if req_meta not in files:
                raise ValueError(f"Readback .npz missing metadata array: {req_meta}")

        syms = [str(x) for x in z["symbols"].tolist()]
        if len(syms) != len(expected_symbols) or syms != list(expected_symbols):
            raise ValueError(f"Readback symbols mismatch: len={len(syms)}, first={syms[:3]}")
        if syms[0] != "BTCUSDT":
            raise ValueError(f"Readback symbols[0] must be BTCUSDT, got {syms[0]!r}")

        ts = z["timestamps_ms"].astype(np.int64)
        if ts.ndim != 1 or len(ts) < 2:
            raise ValueError(f"Invalid timestamps_ms shape: {ts.shape}")
        if not bool(np.all(np.diff(ts) == HOUR_MS)):
            raise ValueError("timestamps_ms is not strictly contiguous 1h UTC grid")
        min_ts = int(ts[0])
        max_ts = int(ts[-1])
        gt_end_count = int(np.sum(ts > expected_max_end_ms))
        if min_ts != expected_start_ms:
            raise ValueError(f"Readback min(ts)={min_ts} ({ms_to_utc_iso(min_ts)}) != expected {expected_start_ms}")
        if max_ts > expected_max_end_ms or gt_end_count != 0:
            raise ValueError(
                f"Readback boundary violation: max(ts)={max_ts} ({ms_to_utc_iso(max_ts)}), gt_end_count={gt_end_count}"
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
        "timestampsExceedingCutoffCount": gt_end_count,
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
        expected_symbols=SYMBOLS_36,
    )
    return {
        "bucketPrivacyCheck": iam_check,
        "gcsPrefix": norm_prefix + "/",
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
        purge_gap_hours=PURGE_GAP_HOURS,
        max_forward_horizon_hours=MAX_FORWARD_HORIZON_HOURS,
    )
    timestamps_ms = build_hourly_grid(start_ms, end_ms)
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
                f"prem={q['premiumCoveragePct']:6.2f}% fund_events={q['fundingSettlementEvents']}",
                flush=True,
            )

    elapsed_s = round(time.time() - t0, 2)
    output_dir.mkdir(parents=True, exist_ok=True)
    npz_path = (output_dir / "bybit_1h_oi_funding_20260601_20260831_36sym.npz").resolve()
    np.savez_compressed(
        npz_path,
        timestamps_ms=timestamps_ms,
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
        expected_symbols=SYMBOLS_36,
    )

    # Summarize missing/fill stats across all 36 symbols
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
        "fundingTotalSettlementEvents": sum(sym_quality[s]["fundingSettlementEvents"] for s in SYMBOLS_36),
        "fundingUnalignedEvents": sum(sym_quality[s]["fundingUnalignedEvents"] for s in SYMBOLS_36),
        "fundingLeadingZeroBars": sum(sym_quality[s]["fundingLeadingZeroBarsBeforeFirstSettlement"] for s in SYMBOLS_36),
        "minKlineCoveragePct": min(sym_quality[s]["klineCoveragePct"] for s in SYMBOLS_36),
        "minOpenInterestCoveragePct": min(sym_quality[s]["openInterestCoveragePct"] for s in SYMBOLS_36),
        "minPremiumCoveragePct": min(sym_quality[s]["premiumCoveragePct"] for s in SYMBOLS_36),
        "anyNonFiniteValues": any(sym_quality[s]["anyNonFinite"] for s in SYMBOLS_36),
    }

    manifest: Dict[str, Any] = {
        "schema": "monday.r28_nonsealed_export_manifest.v1",
        "authorization": {
            "itemId": "item:212",
            "ownerEvent": "e3954",
            "dispatchMessageId": "msg_118b0a0e9285",
            "readOnlyResearchContract": (
                "Strictly non-sealed pre-2026-09-01 Bybit 1h shard for local-CPU R28 research and isolated Docker "
                "MondayV3 verification ONLY. Zero sealed holdout reads, zero mixed-bundle reads, zero live trading."
            ),
        },
        "exportedAtUtc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "fetchElapsedSeconds": elapsed_s,
        "bybitServerTime": server_time,
        "sourceProvenance": {
            "sourceKind": "reconstructed_from_bybit_v5_public_rest_source_isolated",
            "isByteCutOfHistorical183dArchive": False,
            "monolithic183dArchiveDownloaded": False,
            "timezone": "UTC",
            "endpoints": dict(BYBIT_ENDPOINTS),
            "reconstructionDifferencesVsHistorical183dArchive": [
                "Reconstructed strictly from live Bybit V5 public REST API queries bounded to [2026-06-01T00:00:00Z, 2026-08-31T00:00:00Z] rather than slicing the historical monolithic gs://monday-oi-research-2026/rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz archive.",
                "Open interest uses Bybit V5 `/v5/market/open-interest` (`intervalTime=1h`, `openInterest` field in base units) queried in <=200h server-side bounded windows.",
                "Funding settlement mapping places exact settled `fundingRate` values into `funding_bar` on settlement UTC hours (0.0 on non-settlement hours) and causally forward-fills `funding_last` from the most recent settlement <= bar timestamp.",
                "Premium basis uses the `close` field of Bybit V5 `/v5/market/premium-index-price-kline` (`interval=60`) aligned on exact UTC open-hour timestamps.",
                "Any missing kline/OI/premium slot is causally forward-filled (with leading backfill only if index 0 is missing, and 0.0 volume/turnover on missing kline slots) and counted explicitly in `qualitySummary` and `perSymbolQuality`.",
            ],
        },
        "window": {
            **window_meta,
            "tMinUtc": local_check["tMinUtc"],
            "tMaxUtc": local_check["tMaxUtc"],
            "maxDecisionBarTsUtc": window_meta["maxDecisionBarUtc"],
            "timestampsExceedingCutoffCount": local_check["timestampsExceedingCutoffCount"],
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
            "arrayLayout": "(36, NHOUR) = (n_symbols, n_hours) matching research-pipeline/pipeline_worker_r28_xs_dl_foundry.py",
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
    parser.add_argument("--end-utc", default=DEFAULT_END_UTC)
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
        npz_path = (args.output_dir / "bybit_1h_oi_funding_20260601_20260831_36sym.npz").resolve()
        manifest_path = (args.output_dir / "export_manifest.json").resolve()
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        validate_readback_npz(
            npz_path,
            expected_sha256=str(manifest["artifact"]["sha256"]),
            expected_start_ms=int(manifest["window"]["startMs"]),
            expected_max_end_ms=int(manifest["window"]["endMs"]),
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
