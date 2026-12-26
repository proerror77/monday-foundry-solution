#!/usr/bin/env python3
"""Governed on-demand AlphaPilot historical gap detection, partition-level safety gate,
strict OHLCV/funding integrity validation, and idempotent non-overwriting backfill.

Hard Redlines Enforced:
1. ZERO cross-market substitution for missing venues (AlphaPilot has NO Bybit; requesting
   venue='bybit' fails closed with 0 HTTP requests and NEVER substitutes Binance,
   Hyperliquid, or aggregated 'crypto' series).
2. Partition-level ProtectedWindowBoundary gate BEFORE ANY HTTP request: validates the
   ENTIRE candidate partition [partitionStartUtc, partitionEndUtc] against active unexpired
   ProtectedWindowBoundary projections (plus purge margin) and historical protected windows.
   Mixed yearly/unpartitioned bundles touching protected windows or unknown/expired/corrupted
   boundaries fail closed with 0 HTTP requests.
3. NEVER overwrite authoritative values: fills ONLY genuinely missing slots; any value
   conflict at an overlapping authoritative timestamp is preserved untouched and recorded
   explicitly in conflictsPreservedAuthoritative.
4. NEVER stage or write raw downloaded data inside the git repository: all downloads and
   staging files are strictly confined to system temp directories (/tmp).
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import io
import json
import math
import os
import re
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import pyarrow as pa
import pyarrow.parquet as pq

from quarantine import HISTORICAL_PROTECTED_WINDOWS

REPO_ROOT = Path(__file__).resolve().parents[2]
BOUNDARY_PROJECTION_VERSION = "monday.protected_window_boundary.v1"
AUTHORITATIVE_BOUNDARY_PRODUCERS = frozenset({"proerror77/monday", "independent-evaluator", "operator"})
ALLOWED_PROTECTED_WINDOW_ROLES = frozenset({"holdout", "sealed_holdout", "validation", "contaminated_overlap"})
ALLOWED_WINDOW_KEYS = frozenset({"windowId", "role", "rangeFrom", "rangeTo", "purgeGapSeconds"})
SHA256_RE = re.compile(r"^[a-f0-9]{64}$")
STRICT_ISO_UTC_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$")
ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS = 86400
DEFAULT_PURGE_GAP_SECONDS = ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS
MAX_BOUNDARY_CLOCK_SKEW_MS = 300_000
_UNSET = object()

GRANULARITY_SECONDS: Dict[str, int] = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "1h": 3600,
    "4h": 14400,
    "1d": 86400,
}


class BackfillGateError(RuntimeError):
    """Fail-closed governance/safety gate rejection (guaranteed 0 unsafe writes)."""

    def __init__(self, code: str, message: str, details: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.reason_message = message
        self.details = details or {}


def canonical_json(value: Any) -> str:
    def _norm(item: Any) -> Any:
        if isinstance(item, list):
            return [_norm(x) for x in item]
        if isinstance(item, dict):
            return {
                k: _norm(item[k])
                for k in sorted(item.keys())
                if item[k] is not None or True
            }
        return item

    def _norm_skip_undef(item: Any) -> Any:
        if isinstance(item, list):
            return [_norm_skip_undef(x) for x in item]
        if isinstance(item, dict):
            return {k: _norm_skip_undef(item[k]) for k in sorted(item.keys())}
        return item

    return json.dumps(_norm_skip_undef(value), separators=(",", ":"), ensure_ascii=False)


def sha256_hex_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_hex_str(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def parse_strict_iso_utc_ms(raw: Any, field_name: str = "timestamp") -> int:
    if not isinstance(raw, str) or not STRICT_ISO_UTC_RE.match(raw.strip()):
        raise BackfillGateError(
            "invalid_utc_timestamp",
            f"{field_name} must be a strict ISO-8601 UTC timestamp, got {raw!r}",
        )
    s = raw.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        parsed = dt.datetime.fromisoformat(s)
    except ValueError as exc:
        raise BackfillGateError("invalid_utc_timestamp", f"Malformed {field_name}: {raw!r}") from exc
    if parsed.tzinfo is None:
        raise BackfillGateError("invalid_utc_timestamp", f"{field_name} lacks explicit UTC offset: {raw!r}")
    utc_dt = parsed.astimezone(dt.timezone.utc)
    return int(round(utc_dt.timestamp() * 1000))


def ms_to_iso_utc(ms: int) -> str:
    sec, rem_ms = divmod(int(ms), 1000)
    d = dt.datetime.fromtimestamp(sec, tz=dt.timezone.utc)
    return f"{d.strftime('%Y-%m-%dT%H:%M:%S')}.{rem_ms:03d}Z"


def assert_temp_staging_dir_outside_repo(staging_dir: Path) -> Path:
    resolved = staging_dir.expanduser().resolve()
    repo_resolved = REPO_ROOT.resolve()
    if resolved == repo_resolved or repo_resolved in resolved.parents:
        raise BackfillGateError(
            "staging_dir_inside_git_repo_forbidden",
            f"Refusing staging directory inside git repository ({resolved}); use /tmp strictly",
        )
    allowed_roots = {
        Path("/tmp").resolve(),
        Path(tempfile.gettempdir()).resolve(),
    }
    if not any(resolved == root or root in resolved.parents for root in allowed_roots):
        raise BackfillGateError(
            "staging_dir_must_use_system_temp",
            f"Staging directory ({resolved}) must reside under system temp ({sorted(str(r) for r in allowed_roots)})",
        )
    resolved.mkdir(parents=True, exist_ok=True)
    return resolved


_CONCAT_QUOTE_SUFFIXES: Tuple[str, ...] = (
    "FDUSD", "PYUSD", "USDT", "USDC", "BUSD", "TUSD", "USDP", "USDE", "EURC", "DAI", "USD",
)
_STANDALONE_USD_COINS = frozenset({
    "USDT", "USDC", "FDUSD", "FEUSD", "PYUSD", "BUSD", "TUSD", "USDP", "USDE", "DAI", "USD",
    "SUSD", "LUSD", "GUSD", "FRAX", "CRVUSD", "AUSD", "USDD", "USD0", "USD1", "USDY",
})
_NON_MEASURE_BAR_KEYS = frozenset({
    "datetime", "timestampUtc", "coin", "symbol", "venue", "granularity",
    "seriesKind", "seriesPath", "provenance", "sourceUri", "partitionSha256",
})


def normalize_symbol_to_coin(
    symbol: str,
    quote: Optional[str] = None,
    declared_symbols: Optional[Sequence[str]] = None,
) -> str:
    raw = str(symbol or "").strip().upper()
    if not raw:
        raise BackfillGateError("invalid_symbol", "Symbol must be non-empty")
    series_quote = str(quote).strip().upper() if (quote and str(quote).strip()) else None
    declared_set = {str(x).strip().upper() for x in (declared_symbols or []) if str(x).strip()}

    # 1. Exact bare canonical coin in declared_symbols with NO composite separator (preserves FEUSD, USDC, USDE, 1000PEPE, BTC)
    if not re.search(r"[-_/:]", raw) and raw in declared_set:
        return raw

    # 2. Strip optional trailing contract-type marker (-PERP, _PERP, /PERP, :PERP, -PERPETUAL, -SWAP)
    cleaned = re.sub(r"[-_/:](?:PERP|PERPETUAL|SWAP)$", "", raw)
    if not cleaned:
        raise BackfillGateError("invalid_symbol", f"Invalid composite symbol: {symbol!r}")

    # 3. Explicit separator form (e.g., BTC/USDC, BTC-USDC, BTC_USDC, BTC:USDC, BTC-USD-PERP, FEUSD/USDC)
    if re.search(r"[-_/:]", cleaned):
        sep_parts = [p for p in re.split(r"[-_/:]+", cleaned) if p]
        valid_two_part = len(sep_parts) == 2
        valid_three_part = len(sep_parts) == 3 and sep_parts[1] == sep_parts[2]
        if not valid_two_part and not valid_three_part:
            raise BackfillGateError("invalid_symbol", f"Malformed separated symbol: {symbol!r}")
        base, explicit_quote = sep_parts[0], sep_parts[1]
        if series_quote and explicit_quote != series_quote:
            raise BackfillGateError(
                "symbol_quote_mismatch",
                f"Symbol {symbol!r} explicitly specifies quote {explicit_quote!r}, which differs from series quote {series_quote!r}",
                {
                    "requestedSymbol": symbol,
                    "explicitQuote": explicit_quote,
                    "expectedQuote": series_quote,
                },
            )
        return base

    # 4. Unseparated coin (or coin after stripping trailing -PERP): preserve exact declared or standalone USD-named coin tickers
    if cleaned in declared_set or cleaned in _STANDALONE_USD_COINS:
        return cleaned

    # 5. Concatenated quote suffix detection (ordered longest-first so FDUSD/USDT/USDC match before USD)
    suffix_pool = set(_CONCAT_QUOTE_SUFFIXES)
    if series_quote:
        suffix_pool.add(series_quote)
    ordered_suffixes = sorted(suffix_pool, key=lambda s: (-len(s), s))
    for q in ordered_suffixes:
        if q and cleaned.endswith(q) and len(cleaned) > len(q):
            if series_quote and q != series_quote:
                raise BackfillGateError(
                    "symbol_quote_mismatch",
                    f"Symbol {symbol!r} carries quote suffix {q!r}, which differs from series quote {series_quote!r}",
                    {
                        "requestedSymbol": symbol,
                        "explicitQuote": q,
                        "expectedQuote": series_quote,
                    },
                )
            return cleaned[: -len(q)]

    return cleaned


def granularity_to_ms(granularity: str) -> int:
    key = str(granularity or "").strip().lower()
    if key not in GRANULARITY_SECONDS:
        raise BackfillGateError("unsupported_granularity", f"Unsupported granularity: {granularity!r}")
    return GRANULARITY_SECONDS[key] * 1000


def detect_gaps(
    authoritative_rows: Sequence[Dict[str, Any]],
    granularity: str,
    range_start_utc: str,
    range_end_utc: str,
    expected_step_hours: Optional[int] = None,
    settlement_interval_hours: Optional[int] = None,
) -> Dict[str, Any]:
    """Identify exact missing aligned bar/settlement intervals inside [range_start_utc, range_end_utc)."""
    base_step_ms = granularity_to_ms(granularity)
    eff_hours = expected_step_hours if expected_step_hours is not None else settlement_interval_hours
    if eff_hours is not None:
        if not isinstance(eff_hours, int) or isinstance(eff_hours, bool) or eff_hours < 1 or eff_hours > 24:
            raise BackfillGateError("invalid_expected_step_hours", f"expected_step_hours must be an integer in [1, 24], got {eff_hours!r}")
        step_ms = eff_hours * 3_600_000
        if step_ms < base_step_ms or step_ms % base_step_ms != 0:
            raise BackfillGateError("misaligned_expected_step_hours", f"expected_step_hours={eff_hours}h incompatible with granularity {granularity!r}")
    else:
        step_ms = base_step_ms
    start_ms = parse_strict_iso_utc_ms(range_start_utc, "rangeStartUtc")
    end_ms = parse_strict_iso_utc_ms(range_end_utc, "rangeEndUtc")
    if start_ms >= end_ms:
        raise BackfillGateError("invalid_requested_range", f"rangeStartUtc ({range_start_utc}) >= rangeEndUtc ({range_end_utc})")
    if start_ms % step_ms != 0 or end_ms % step_ms != 0:
        raise BackfillGateError(
            "misaligned_requested_range",
            f"Requested range [{range_start_utc}, {range_end_utc}) is not aligned to granularity {granularity}",
        )

    present_ms = set()
    for row in authoritative_rows:
        ts_raw = row.get("timestampUtc") or row.get("datetime")
        ts_ms = parse_strict_iso_utc_ms(ts_raw, "authoritative.timestampUtc")
        if ts_ms % step_ms != 0:
            raise BackfillGateError(
                "misaligned_authoritative_timestamp",
                f"Authoritative bar timestamp {ts_raw!r} is not aligned to {granularity}",
            )
        if start_ms <= ts_ms < end_ms:
            present_ms.add(ts_ms)

    expected_slots: List[int] = list(range(start_ms, end_ms, step_ms))
    missing_slots: List[int] = [t for t in expected_slots if t not in present_ms]

    gaps: List[Dict[str, Any]] = []
    if missing_slots:
        run_start = missing_slots[0]
        run_prev = missing_slots[0]
        run_list = [missing_slots[0]]
        for t in missing_slots[1:]:
            if t == run_prev + step_ms:
                run_prev = t
                run_list.append(t)
            else:
                gaps.append({
                    "startUtc": ms_to_iso_utc(run_start),
                    "endUtc": ms_to_iso_utc(run_prev + step_ms),
                    "missingSlots": len(run_list),
                    "slotTimestamps": [ms_to_iso_utc(x) for x in run_list],
                })
                run_start = t
                run_prev = t
                run_list = [t]
        gaps.append({
            "startUtc": ms_to_iso_utc(run_start),
            "endUtc": ms_to_iso_utc(run_prev + step_ms),
            "missingSlots": len(run_list),
            "slotTimestamps": [ms_to_iso_utc(x) for x in run_list],
        })

    return {
        "rangeStartUtc": ms_to_iso_utc(start_ms),
        "rangeEndUtc": ms_to_iso_utc(end_ms),
        "granularity": granularity.strip().lower(),
        "expectedSlots": len(expected_slots),
        "presentAuthoritativeSlots": len(present_ms),
        "missingSlotCount": len(missing_slots),
        "gaps": gaps,
    }


def compute_partition_time_bounds(partition_unit: str, period: str) -> Tuple[str, str]:
    """Compute exact whole-partition [partitionStartUtc, partitionEndUtc) bounds; fail closed on unknown format."""
    unit = str(partition_unit or "").strip().lower()
    p = str(period or "").strip()
    if unit == "month":
        m = re.match(r"^(\d{4})-(\d{2})$", p)
        if not m:
            raise BackfillGateError("unknown_or_invalid_partition_period", f"Invalid monthly partition period: {period!r}")
        yr, mo = int(m.group(1)), int(m.group(2))
        if yr < 1990 or yr > 2100 or mo < 1 or mo > 12:
            raise BackfillGateError("unknown_or_invalid_partition_period", f"Out-of-range monthly partition period: {period!r}")
        start_dt = dt.datetime(yr, mo, 1, 0, 0, 0, tzinfo=dt.timezone.utc)
        next_yr, next_mo = (yr + 1, 1) if mo == 12 else (yr, mo + 1)
        end_dt = dt.datetime(next_yr, next_mo, 1, 0, 0, 0, tzinfo=dt.timezone.utc)
        return (
            start_dt.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
            end_dt.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
        )
    if unit == "year":
        m = re.match(r"^(\d{4})$", p)
        if not m:
            raise BackfillGateError("unknown_or_invalid_partition_period", f"Invalid yearly partition period: {period!r}")
        yr = int(m.group(1))
        if yr < 1990 or yr > 2100:
            raise BackfillGateError("unknown_or_invalid_partition_period", f"Out-of-range yearly partition period: {period!r}")
        start_dt = dt.datetime(yr, 1, 1, 0, 0, 0, tzinfo=dt.timezone.utc)
        end_dt = dt.datetime(yr + 1, 1, 1, 0, 0, 0, tzinfo=dt.timezone.utc)
        return (
            start_dt.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
            end_dt.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
        )
    raise BackfillGateError(
        "mixed_or_unpartitioned_bundle_forbidden",
        f"Refusing unpartitioned or unknown partitionUnit={partition_unit!r} (cannot verify disjoint pre-holdout partition)",
    )


def validate_protected_window_boundary_projection(
    boundary_props: Any,
    expected_dataset_family: str,
    now_ms: Optional[int] = None,
    allow_expired: bool = False,
) -> Dict[str, Any]:
    """Cryptographically and structurally verify ProtectedWindowBoundary projection (fail-closed)."""
    if now_ms is None:
        now_ms = int(round(dt.datetime.now(dt.timezone.utc).timestamp() * 1000))
    if not isinstance(boundary_props, dict):
        raise BackfillGateError("missing_boundary_projection", "ProtectedWindowBoundary projection is missing")
    props = boundary_props.get("properties", boundary_props)
    if not isinstance(props, dict):
        raise BackfillGateError("missing_boundary_projection", "ProtectedWindowBoundary properties missing")

    if props.get("role") != "boundary_projection":
        raise BackfillGateError("invalid_boundary_projection_role", f"Expected role='boundary_projection', got {props.get('role')!r}")

    markings = props.get("markings") or []
    cls = props.get("dataClassification") or {}
    compartments = cls.get("compartments") or []
    sensitivity = cls.get("sensitivity", "INTERNAL")
    if markings or compartments or sensitivity not in ("INTERNAL", "PUBLIC"):
        raise BackfillGateError("boundary_projection_must_be_unmarked", "Boundary projection must be unmarked INTERNAL/PUBLIC")

    fam = str(props.get("datasetFamily") or "").strip()
    if not fam or fam != expected_dataset_family.strip():
        raise BackfillGateError(
            "boundary_dataset_family_mismatch",
            f"Boundary datasetFamily {fam!r} does not match expected {expected_dataset_family!r}",
        )
    if props.get("boundaryProjectionVersion") != BOUNDARY_PROJECTION_VERSION:
        raise BackfillGateError("invalid_boundary_projection_version", "Unexpected boundaryProjectionVersion")
    producer = str(props.get("boundaryAuthorityProducer") or "").strip()
    if producer not in AUTHORITATIVE_BOUNDARY_PRODUCERS:
        raise BackfillGateError("unauthorized_boundary_producer", f"Unauthorized boundary producer: {producer!r}")
    if props.get("boundaryCompleteness") != "complete":
        raise BackfillGateError("incomplete_boundary_projection", f"Boundary completeness={props.get('boundaryCompleteness')!r}")

    gen_ms = parse_strict_iso_utc_ms(props.get("boundaryGeneratedAt"), "boundaryGeneratedAt")
    exp_ms = parse_strict_iso_utc_ms(props.get("boundaryExpiresAt"), "boundaryExpiresAt")
    if gen_ms >= exp_ms:
        raise BackfillGateError("invalid_boundary_timestamps", "boundaryGeneratedAt >= boundaryExpiresAt")
    if gen_ms > now_ms + MAX_BOUNDARY_CLOCK_SKEW_MS:
        raise BackfillGateError("future_boundary_generated_timestamp", "boundaryGeneratedAt is in the future")
    is_expired = now_ms >= exp_ms
    if is_expired and not allow_expired:
        raise BackfillGateError("expired_boundary_projection", f"Boundary projection expired at {props.get('boundaryExpiresAt')}")

    raw_win_json = props.get("protectedWindowsJson")
    if not isinstance(raw_win_json, str) or len(raw_win_json) < 2:
        raise BackfillGateError("missing_protected_windows_json", "protectedWindowsJson missing")
    try:
        parsed_windows = json.loads(raw_win_json)
    except Exception as exc:
        raise BackfillGateError("malformed_protected_windows_json", "Malformed protectedWindowsJson") from exc
    if not isinstance(parsed_windows, list) or props.get("protectedWindowCount") != len(parsed_windows):
        raise BackfillGateError("protected_window_count_mismatch", "protectedWindowCount mismatch")

    norm_windows: List[Dict[str, Any]] = []
    for w in parsed_windows:
        if not isinstance(w, dict) or any(k not in ALLOWED_WINDOW_KEYS for k in w.keys()):
            raise BackfillGateError("invalid_boundary_window_entry", f"Invalid window entry: {w!r}")
        wid = str(w.get("windowId") or "").strip()
        role = w.get("role")
        if not wid or role not in ALLOWED_PROTECTED_WINDOW_ROLES:
            raise BackfillGateError("invalid_boundary_window_role", f"Invalid windowId/role in {w!r}")
        f_ms = parse_strict_iso_utc_ms(w.get("rangeFrom"), "window.rangeFrom")
        t_ms = parse_strict_iso_utc_ms(w.get("rangeTo"), "window.rangeTo")
        if f_ms >= t_ms:
            raise BackfillGateError("invalid_boundary_window_range", f"window rangeFrom >= rangeTo in {w!r}")
        purge_sec = w.get("purgeGapSeconds")
        if not isinstance(purge_sec, int) or isinstance(purge_sec, bool) or purge_sec < 0:
            raise BackfillGateError("invalid_boundary_purge_gap_seconds", f"Invalid purgeGapSeconds in {w!r}")
        norm_windows.append({
            "windowId": wid,
            "role": role,
            "rangeFrom": w["rangeFrom"],
            "rangeTo": w["rangeTo"],
            "purgeGapSeconds": purge_sec,
        })

    raw_digests_json = props.get("restrictedRefDigestsJson", "[]")
    try:
        parsed_digests = json.loads(raw_digests_json) if raw_digests_json is not None else []
    except Exception as exc:
        raise BackfillGateError("malformed_restricted_ref_digests_json", "Malformed restrictedRefDigestsJson") from exc
    if not isinstance(parsed_digests, list) or any(not isinstance(d, str) or not SHA256_RE.match(d) for d in parsed_digests):
        raise BackfillGateError("invalid_restricted_ref_digest_entry", "Invalid restrictedRefDigestsJson entry")

    expected_digest = sha256_hex_str(canonical_json({
        "boundaryAuthorityProducer": producer,
        "boundaryCompleteness": props["boundaryCompleteness"],
        "boundaryExpiresAt": props["boundaryExpiresAt"],
        "boundaryGeneratedAt": props["boundaryGeneratedAt"],
        "boundaryProjectionVersion": props["boundaryProjectionVersion"],
        "datasetFamily": fam,
        "protectedWindowCount": props["protectedWindowCount"],
        "protectedWindows": norm_windows,
        "restrictedRefDigests": parsed_digests,
    }))
    actual_digest = props.get("boundaryIntegrityDigest")
    if not isinstance(actual_digest, str) or actual_digest != expected_digest:
        raise BackfillGateError(
            "boundary_integrity_digest_mismatch",
            f"Boundary digest mismatch: expected {expected_digest}, got {actual_digest!r}",
        )

    return {
        "datasetFamily": fam,
        "boundaryAuthorityProducer": producer,
        "generatedMs": gen_ms,
        "expiresMs": exp_ms,
        "expired": is_expired,
        "windows": norm_windows,
    }


def resolve_protected_window_boundary_projections(
    boundary_input: Any,
    expected_dataset_family: str,
    now_ms: Optional[int] = None,
) -> Dict[str, Any]:
    """Verify every ProtectedWindowBoundary row for expected_dataset_family (single dict or list of projections),
    support clean rotation (newer active projection superseding older expired projection), block stale-projection
    shadowing or corrupted rows fail-closed, and return the complete UNION of all active protected windows."""
    if now_ms is None:
        now_ms = int(round(dt.datetime.now(dt.timezone.utc).timestamp() * 1000))
    if boundary_input is None:
        raise BackfillGateError("missing_boundary_projection", "ProtectedWindowBoundary projection is missing")
    rows: List[Any]
    if isinstance(boundary_input, dict):
        rows = [boundary_input]
    elif isinstance(boundary_input, (list, tuple)):
        rows = list(boundary_input)
    else:
        raise BackfillGateError("missing_boundary_projection", "ProtectedWindowBoundary projection must be a dict or list")
    if not rows:
        raise BackfillGateError("missing_boundary_projection", "ProtectedWindowBoundary projection list is empty")

    active_valid: List[Dict[str, Any]] = []
    expired_valid: List[Dict[str, Any]] = []
    for item in rows:
        # Structural/digest check runs FIRST on every row (even expired ones) so corrupted rows never pass!
        verdict = validate_protected_window_boundary_projection(
            item,
            expected_dataset_family=expected_dataset_family,
            now_ms=now_ms,
            allow_expired=True,
        )
        if verdict["expired"]:
            expired_valid.append(verdict)
        else:
            active_valid.append(verdict)

    if not active_valid:
        raise BackfillGateError("expired_boundary_projection", "All ProtectedWindowBoundary projections for datasetFamily are expired")

    max_active_gen_ms = max(v["generatedMs"] for v in active_valid)
    if any(ev["generatedMs"] >= max_active_gen_ms for ev in expired_valid):
        raise BackfillGateError(
            "expired_boundary_projection",
            "Newer ProtectedWindowBoundary projection expired while stale older projection remains active",
        )

    seen_win_keys: set[str] = set()
    unioned_windows: List[Dict[str, Any]] = []
    for v in active_valid:
        for w in v["windows"]:
            w_key = f"{w['windowId']}|{w['role']}|{w['rangeFrom']}|{w['rangeTo']}|{w['purgeGapSeconds']}"
            if w_key not in seen_win_keys:
                seen_win_keys.add(w_key)
                unioned_windows.append(w)

    return {
        "datasetFamily": expected_dataset_family.strip(),
        "activeProjectionCount": len(active_valid),
        "windows": unioned_windows,
    }


def _validate_min_purge_seconds(
    purge_gap_seconds: Any = ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
    purge_margin_seconds: Any = _UNSET,
) -> int:
    """Enforce non-downgradeable 24h (86,400s) purge isolation floor fail-closed."""
    candidates = [purge_gap_seconds]
    if purge_margin_seconds is not _UNSET:
        candidates.append(purge_margin_seconds)
    resolved_vals: List[int] = []
    for raw_val in candidates:
        if (
            raw_val is None
            or isinstance(raw_val, bool)
            or not isinstance(raw_val, (int, float))
            or not math.isfinite(float(raw_val))
            or float(raw_val) != int(raw_val)
        ):
            raise BackfillGateError(
                "purge_margin_below_minimum_floor",
                f"Invalid purge margin {raw_val!r}: must be a finite integer >= {ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS}s",
                {
                    "requestedPurgeSeconds": raw_val,
                    "minimumRequiredPurgeSeconds": ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
                },
            )
        int_val = int(raw_val)
        if int_val < ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS:
            raise BackfillGateError(
                "purge_margin_below_minimum_floor",
                f"Purge margin {int_val}s is below non-downgradeable 24h floor ({ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS}s)",
                {
                    "requestedPurgeSeconds": int_val,
                    "minimumRequiredPurgeSeconds": ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
                },
            )
        resolved_vals.append(int_val)
    return max(resolved_vals)


def assert_whole_partition_clear_of_protected_windows(
    partition_period: str,
    partition_start_utc: str,
    partition_end_utc: str,
    dynamic_windows: Sequence[Dict[str, Any]],
    purge_gap_seconds: Any = ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
    purge_margin_seconds: Any = _UNSET,
) -> None:
    """Fail closed if ANY millisecond of [partitionStartUtc, partitionEndUtc] overlaps or violates
    the non-downgradeable >=24h purge margin of ANY ProtectedWindowBoundary or historical protected window."""
    base_purge_sec = _validate_min_purge_seconds(purge_gap_seconds, purge_margin_seconds)
    p_start_ms = parse_strict_iso_utc_ms(partition_start_utc, "partitionStartUtc")
    p_end_ms = parse_strict_iso_utc_ms(partition_end_utc, "partitionEndUtc")
    if p_start_ms >= p_end_ms:
        raise BackfillGateError("invalid_partition_bounds", "partitionStartUtc >= partitionEndUtc")

    all_check_windows: List[Dict[str, Any]] = [dict(w, _from_boundary=True) for w in dynamic_windows]
    for hw in HISTORICAL_PROTECTED_WINDOWS:
        all_check_windows.append({
            "windowId": hw["splitId"],
            "role": hw["role"],
            "rangeFrom": hw["rangeFrom"],
            "rangeTo": hw["rangeTo"],
            "purgeGapSeconds": base_purge_sec if hw["role"] in ("holdout", "sealed_holdout", "validation") else 0,
            "_from_boundary": False,
        })

    if not dynamic_windows:
        raise BackfillGateError(
            "empty_protected_windows_in_boundary",
            "Refusing download against a boundary projection declaring 0 protected windows",
        )

    for w in all_check_windows:
        w_from_ms = parse_strict_iso_utc_ms(w["rangeFrom"], "protectedWindow.rangeFrom")
        w_to_ms = parse_strict_iso_utc_ms(w["rangeTo"], "protectedWindow.rangeTo")
        direct_overlap = w_from_ms <= p_end_ms and w_to_ms >= p_start_ms
        if direct_overlap:
            raise BackfillGateError(
                "partition_overlaps_protected_window",
                f"Partition {partition_period} [{partition_start_utc}, {partition_end_utc}] overlaps protected window {w['windowId']} [{w['rangeFrom']}, {w['rangeTo']}]",
                {"partitionPeriod": partition_period, "violatedWindow": w},
            )
        raw_win_purge = w.get("purgeGapSeconds", 0)
        if isinstance(raw_win_purge, bool) or not isinstance(raw_win_purge, (int, float)) or not math.isfinite(float(raw_win_purge)):
            raise BackfillGateError("invalid_window_purge_gap", f"Invalid window purgeGapSeconds {raw_win_purge!r}")
        if w.get("_from_boundary") or w.get("role") in ("holdout", "sealed_holdout", "validation"):
            effective_window_purge = max(ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS, base_purge_sec, int(raw_win_purge))
        else:
            effective_window_purge = max(0, int(raw_win_purge))
        eff_purge_ms = effective_window_purge * 1000
        if eff_purge_ms > 0:
            gap_ms = (p_start_ms - w_to_ms) if p_start_ms > w_to_ms else (w_from_ms - p_end_ms)
            if gap_ms < eff_purge_ms:
                raise BackfillGateError(
                    "partition_overlaps_protected_window",
                    f"Partition {partition_period} [{partition_start_utc}, {partition_end_utc}] violates >=24h purge margin ({gap_ms // 1000}s < {effective_window_purge}s) against {w['windowId']}",
                    {
                        "partitionPeriod": partition_period,
                        "violatedWindow": w,
                        "gapSeconds": gap_ms // 1000,
                        "requiredPurgeSeconds": effective_window_purge,
                        "violationKind": "purge_margin_violation",
                    },
                )


def select_safe_partitions(
    catalog_source: Dict[str, Any],
    gaps: Sequence[Dict[str, Any]],
    venue: str,
    symbol: str,
    granularity: str,
    series_kind: str,
    boundary_projection: Any = None,
    purge_gap_seconds: Any = ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
    now_ms: Optional[int] = None,
    boundary_projections: Optional[Sequence[Dict[str, Any]]] = None,
    purge_margin_seconds: Any = _UNSET,
) -> Dict[str, Any]:
    """Resolve venue/symbol/granularity strictly against registered catalog metadata and gate every
    candidate whole partition against ProtectedWindowBoundary union BEFORE any HTTP request."""
    eff_purge_sec = _validate_min_purge_seconds(purge_gap_seconds, purge_margin_seconds)
    if not isinstance(catalog_source, dict):
        raise BackfillGateError("missing_registered_catalog_source", "No registered HistoricalDataSource metadata provided")
    src_status = str(catalog_source.get("status", "active") or "").strip().lower()
    if src_status != "active":
        raise BackfillGateError("inactive_historical_data_source", f"HistoricalDataSource status is {src_status!r}, expected 'active'")

    venue_norm = str(venue or "").strip().lower()
    gran_norm = str(granularity or "").strip().lower()
    kind_norm = str(series_kind or "kline").strip().lower()
    slug = str(catalog_source.get("sourceSlug") or "").strip().lower()

    supported_venues = {str(v).strip().lower() for v in (catalog_source.get("supportedVenues") or [])}
    excluded_venues = {str(v).strip().lower() for v in (catalog_source.get("excludedVenues") or [])}

    # HARD REDLINE #1: Zero cross-market substitution (e.g. Bybit is absent from AlphaPilot -> fail closed!)
    if (
        not venue_norm
        or venue_norm in excluded_venues
        or venue_norm not in supported_venues
        or (slug == "alphapilot" and venue_norm == "bybit")
    ):
        raise BackfillGateError(
            "unsupported_venue_no_cross_market_substitution",
            f"Venue {venue_norm!r} is NOT present in {slug or 'registered source'} official index; cross-market substitution (Binance/Hyperliquid/composite) is strictly forbidden",
            {
                "requestedVenue": venue_norm,
                "supportedVenues": sorted(supported_venues),
                "excludedVenues": sorted(excluded_venues),
                "crossMarketSubstitutionAllowed": False,
            },
        )

    dataset_family = str(catalog_source.get("datasetFamily") or "").strip()
    eff_boundary_input = boundary_projections if boundary_projections is not None else boundary_projection
    verified_boundary = resolve_protected_window_boundary_projections(
        eff_boundary_input,
        expected_dataset_family=dataset_family,
        now_ms=now_ms,
    )

    candidate_series_list = catalog_source.get("matchingSeries") or []
    matched_series = None
    for s in candidate_series_list:
        s_venue = str(s.get("venue") or "").strip().lower()
        s_gran = str(s.get("granularity") or "").strip().lower()
        s_path = str(s.get("seriesPath") or "").strip()
        s_kind = str(s.get("seriesKind") or s_path.split("/")[0]).strip().lower()
        if s_venue == venue_norm and s_gran == gran_norm and s_kind == kind_norm:
            matched_series = s
            break
    if not matched_series:
        raise BackfillGateError(
            "unsupported_series_capability",
            f"No registered series for venue={venue_norm!r}, granularity={gran_norm!r}, seriesKind={kind_norm!r}",
        )

    exhaustive_symbols = matched_series.get("symbols") if isinstance(matched_series.get("symbols"), list) and len(matched_series.get("symbols")) > 0 else None
    coin = normalize_symbol_to_coin(symbol, matched_series.get("quote"), exhaustive_symbols)
    if exhaustive_symbols and coin not in {str(x).strip().upper() for x in exhaustive_symbols}:
        raise BackfillGateError(
            "unsupported_symbol_in_series",
            f"Coin {coin!r} (from {symbol!r}) is not listed in official {matched_series['seriesPath']} index",
        )

    if not gaps:
        return {
            "coin": coin,
            "series": matched_series,
            "verifiedBoundary": verified_boundary,
            "partitions": [],
        }

    partition_unit = str(matched_series.get("partitionUnit") or "").strip().lower()
    if partition_unit not in ("month", "year"):
        raise BackfillGateError(
            "mixed_or_unpartitioned_bundle_forbidden",
            f"Series {matched_series['seriesPath']} uses partitionUnit={partition_unit!r}, which cannot be partition-gated safely",
        )

    available_periods = set(str(p).strip() for p in (matched_series.get("periods") or []))
    needed_periods: List[str] = []
    seen_periods = set()

    for gap in gaps:
        g_start_ms = parse_strict_iso_utc_ms(gap["startUtc"], "gap.startUtc")
        g_end_ms = parse_strict_iso_utc_ms(gap["endUtc"], "gap.endUtc")
        cur_dt = dt.datetime.fromtimestamp(g_start_ms / 1000.0, tz=dt.timezone.utc)
        last_dt = dt.datetime.fromtimestamp((g_end_ms - 1) / 1000.0, tz=dt.timezone.utc)
        if partition_unit == "month":
            yr, mo = cur_dt.year, cur_dt.month
            while (yr, mo) <= (last_dt.year, last_dt.month):
                p_str = f"{yr:04d}-{mo:02d}"
                if p_str not in seen_periods:
                    seen_periods.add(p_str)
                    needed_periods.append(p_str)
                yr, mo = (yr + 1, 1) if mo == 12 else (yr, mo + 1)
        else:
            for yr in range(cur_dt.year, last_dt.year + 1):
                p_str = f"{yr:04d}"
                if p_str not in seen_periods:
                    seen_periods.add(p_str)
                    needed_periods.append(p_str)

    url_template = str(matched_series.get("urlTemplate") or "")
    index_origin = urllib.parse.urlsplit(str(catalog_source.get("indexUrl") or ""))
    expected_origin = f"{index_origin.scheme}://{index_origin.netloc}".lower()

    safe_partitions: List[Dict[str, Any]] = []
    for period in needed_periods:
        # Compute & validate whole-partition bounds FIRST; also fail closed if period is absent from official index!
        part_start_utc, part_end_utc = compute_partition_time_bounds(partition_unit, period)
        assert_whole_partition_clear_of_protected_windows(
            partition_period=period,
            partition_start_utc=part_start_utc,
            partition_end_utc=part_end_utc,
            dynamic_windows=verified_boundary["windows"],
            purge_gap_seconds=eff_purge_sec,
        )
        if available_periods and period not in available_periods:
            raise BackfillGateError(
                "partition_period_absent_from_official_index",
                f"Partition period {period!r} is not present in official {matched_series['seriesPath']} periods",
            )
        source_uri = url_template.replace("{period}", period).replace("{seriesPath}", matched_series["seriesPath"])
        parsed_uri = urllib.parse.urlsplit(source_uri)
        actual_origin = f"{parsed_uri.scheme}://{parsed_uri.netloc}".lower()
        if parsed_uri.scheme != "https" or actual_origin != expected_origin or not source_uri.endswith(".parquet"):
            raise BackfillGateError("untrusted_partition_uri", f"Untrusted partition URI: {source_uri!r}")
        safe_partitions.append({
            "period": period,
            "partitionUnit": partition_unit,
            "partitionStartUtc": part_start_utc,
            "partitionEndUtc": part_end_utc,
            "sourceUri": source_uri,
        })

    return {
        "coin": coin,
        "series": matched_series,
        "verifiedBoundary": verified_boundary,
        "partitions": safe_partitions,
    }


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Fail-closed redirect handler: refuses ALL 301/302/303/307/308 redirects BEFORE issuing
    any request to the Location target and BEFORE reading any response body."""

    def _refuse_redirect(
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        headers: Any,
        newurl: Optional[str] = None,
    ) -> None:
        if fp is not None:
            try:
                fp.close()
            except Exception:
                pass
        location = newurl
        if location is None and headers is not None:
            location = headers.get("Location") or headers.get("location") or headers.get("URI") or headers.get("uri")
        req_url = getattr(req, "full_url", None) or str(req)
        raise BackfillGateError(
            "http_redirect_refused",
            f"Refusing HTTP {int(code)} redirect from {req_url!r} to {location!r}",
            {
                "status": int(code),
                "requestUrl": req_url,
                "location": location,
            },
        )

    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> Any:
        self._refuse_redirect(req, fp, code, headers, newurl=newurl)

    def http_error_301(self, req: Any, fp: Any, code: int, msg: str, headers: Any) -> Any:
        self._refuse_redirect(req, fp, code, headers)

    http_error_302 = http_error_301
    http_error_303 = http_error_301
    http_error_307 = http_error_301
    http_error_308 = http_error_301


def default_https_fetcher(
    url: str,
    timeout_sec: int = 45,
    *,
    _allow_loopback_http_for_testing: bool = False,
) -> bytes:
    parsed = urllib.parse.urlsplit(url)
    is_allowed_loopback = (
        _allow_loopback_http_for_testing
        and parsed.scheme == "http"
        and parsed.hostname in ("127.0.0.1", "::1")
    )
    if parsed.scheme != "https" and not is_allowed_loopback:
        raise BackfillGateError("https_required", f"Refusing non-HTTPS download URL: {url!r}")
    opener = urllib.request.build_opener(_NoRedirectHandler())
    req = urllib.request.Request(url, headers={"User-Agent": "monday-v3-alphapilot-backfill/1.0"})
    try:
        with opener.open(req, timeout=timeout_sec) as resp:
            status = getattr(resp, "status", None) or resp.getcode()
            final_url = resp.geturl()
            if final_url != url or (isinstance(status, int) and 300 <= status < 400):
                raise BackfillGateError(
                    "http_redirect_refused",
                    f"Refusing redirected HTTP response for {url!r} (status={status!r}, finalUrl={final_url!r})",
                    {"status": status, "requestUrl": url, "location": final_url},
                )
            if not isinstance(status, int) or not (200 <= status < 300):
                raise BackfillGateError(
                    "unexpected_http_status",
                    f"Refusing non-2xx HTTP status {status!r} for {url!r}",
                    {"status": status, "requestUrl": url},
                )
            return resp.read()
    except urllib.error.HTTPError as http_err:
        try:
            http_err.close()
        except Exception:
            pass
        if 300 <= int(http_err.code) < 400:
            loc = http_err.headers.get("Location") if http_err.headers is not None else None
            raise BackfillGateError(
                "http_redirect_refused",
                f"Refusing HTTP {int(http_err.code)} redirect from {url!r} to {loc!r}",
                {"status": int(http_err.code), "requestUrl": url, "location": loc},
            ) from http_err
        raise


def _arrow_ts_to_epoch_ms(val: Any) -> int:
    if isinstance(val, dt.datetime):
        if val.tzinfo is None:
            val = val.replace(tzinfo=dt.timezone.utc)
        else:
            val = val.astimezone(dt.timezone.utc)
        return int(round(val.timestamp() * 1000))
    raise BackfillGateError("invalid_parquet_datetime", f"Unexpected datetime value in parquet: {val!r}")


def _is_finite_number(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val))


def parse_and_validate_partition_bytes(
    raw_bytes: bytes,
    expected_coin: str,
    granularity: str,
    series_kind: str,
    partition_start_utc: str,
    partition_end_utc: str,
    dynamic_windows: Sequence[Dict[str, Any]],
    purge_gap_seconds: Any = ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
    expected_sha256: Optional[str] = None,
    purge_margin_seconds: Any = _UNSET,
) -> Dict[str, Any]:
    """Verify SHA-256, verify zero row in the downloaded file leaks past protected boundaries,
    deduplicate/quarantine duplicate timestamps, and quarantine OHLCV/funding value anomalies."""
    eff_purge_sec = _validate_min_purge_seconds(purge_gap_seconds, purge_margin_seconds)
    partition_sha256 = sha256_hex_bytes(raw_bytes)
    if expected_sha256 and partition_sha256 != expected_sha256:
        raise BackfillGateError(
            "partition_sha256_mismatch",
            f"Downloaded partition SHA-256 {partition_sha256} != expected {expected_sha256}",
        )

    p_start_ms = parse_strict_iso_utc_ms(partition_start_utc, "partitionStartUtc")
    p_end_ms = parse_strict_iso_utc_ms(partition_end_utc, "partitionEndUtc")
    step_ms = granularity_to_ms(granularity)

    try:
        table = pq.read_table(io.BytesIO(raw_bytes), use_threads=False)
    except Exception as exc:
        raise BackfillGateError("corrupt_parquet_bytes", f"Failed to parse Parquet partition: {exc}") from exc

    col_names = set(table.column_names)
    if "datetime" not in col_names or "coin" not in col_names:
        raise BackfillGateError("missing_required_parquet_columns", f"Parquet columns {table.column_names} missing datetime/coin")

    # Whole-file row timestamp safety scan: fail closed if all datetimes are null or ANY row in the
    # downloaded file falls outside [partitionStartUtc, partitionEndUtc) or violates any protected window!
    dt_col = table.column("datetime").to_pylist()
    if dt_col:
        non_null_ms = [_arrow_ts_to_epoch_ms(x) for x in dt_col if x is not None]
        if not non_null_ms:
            raise BackfillGateError(
                "all_null_parquet_datetimes",
                "Parquet partition contains rows but all datetime values are null",
            )
        min_ms = min(non_null_ms)
        max_ms = max(non_null_ms)
        if min_ms < p_start_ms or max_ms >= p_end_ms:
            raise BackfillGateError(
                "downloaded_row_outside_declared_partition_bounds",
                f"Parquet row timestamps [{ms_to_iso_utc(min_ms)}, {ms_to_iso_utc(max_ms)}] leak outside partition [{partition_start_utc}, {partition_end_utc})",
            )
        assert_whole_partition_clear_of_protected_windows(
            partition_period="downloaded-rows",
            partition_start_utc=ms_to_iso_utc(min_ms),
            partition_end_utc=ms_to_iso_utc(max_ms + step_ms),
            dynamic_windows=dynamic_windows,
            purge_gap_seconds=eff_purge_sec,
        )

    rows_as_dicts = table.to_pylist()
    coin_upper = expected_coin.strip().upper()
    kind_norm = series_kind.strip().lower()

    seen_by_ts: Dict[int, Dict[str, Any]] = {}
    raw_sig_by_ts: Dict[int, str] = {}
    conflicting_duplicate_ts: set[int] = set()
    duplicate_identical_count = 0
    quarantined_anomalies: List[Dict[str, Any]] = []

    for raw_row in rows_as_dicts:
        if str(raw_row.get("coin") or "").strip().upper() != coin_upper:
            continue
        dt_val = raw_row.get("datetime")
        if dt_val is None:
            quarantined_anomalies.append({"timestampUtc": None, "reason": "null_datetime"})
            continue
        ts_ms = _arrow_ts_to_epoch_ms(dt_val)
        ts_iso = ms_to_iso_utc(ts_ms)

        if ts_ms < p_start_ms or ts_ms >= p_end_ms:
            raise BackfillGateError("row_timestamp_out_of_partition_bounds", f"Row timestamp {ts_iso} outside partition")
        if ts_ms % step_ms != 0:
            quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": "misaligned_timestamp"})
            continue

        # Check duplicate timestamps BEFORE value filtering so an anomalous second duplicate
        # still quarantines the ambiguous timestamp rather than leaving the first row unchallenged!
        raw_comparable = {
            k: ("NaN" if isinstance(v, float) and math.isnan(v) else ("Inf" if isinstance(v, float) and math.isinf(v) else v))
            for k, v in raw_row.items()
            if k != "datetime"
        }
        raw_sig = canonical_json(raw_comparable)
        if ts_ms in conflicting_duplicate_ts:
            continue
        if ts_ms in raw_sig_by_ts:
            if raw_sig_by_ts[ts_ms] == raw_sig:
                duplicate_identical_count += 1
                continue
            raw_sig_by_ts.pop(ts_ms, None)
            seen_by_ts.pop(ts_ms, None)
            conflicting_duplicate_ts.add(ts_ms)
            quarantined_anomalies.append({
                "timestampUtc": ts_iso,
                "reason": "duplicate_conflicting_timestamp_quarantined",
            })
            continue
        raw_sig_by_ts[ts_ms] = raw_sig

        normalized_bar: Dict[str, Any] = {"timestampUtc": ts_iso, "coin": coin_upper}

        if kind_norm == "kline":
            o = raw_row.get("open")
            h = raw_row.get("high")
            l = raw_row.get("low")
            c = raw_row.get("close")
            v = raw_row.get("volume")
            if not all(_is_finite_number(x) for x in (o, h, l, c, v)):
                quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": "nan_or_inf_ohlcv"})
                continue
            o_f, h_f, l_f, c_f, v_f = float(o), float(h), float(l), float(c), float(v)
            if o_f <= 0 or h_f <= 0 or l_f <= 0 or c_f <= 0 or v_f < 0:
                quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": "non_positive_price_or_negative_volume"})
                continue
            if h_f < max(o_f, c_f) - 1e-9 or l_f > min(o_f, c_f) + 1e-9 or h_f < l_f - 1e-9:
                quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": "ohlc_envelope_violation"})
                continue
            normalized_bar.update({
                "open": o_f,
                "high": h_f,
                "low": l_f,
                "close": c_f,
                "volume": v_f,
            })
            if "trade_count" in raw_row and raw_row["trade_count"] is not None:
                tc = raw_row["trade_count"]
                if not isinstance(tc, int) or tc < 0:
                    quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": "negative_trade_count"})
                    continue
                normalized_bar["trade_count"] = int(tc)
            if "vwap" in raw_row and raw_row["vwap"] is not None:
                vw = raw_row["vwap"]
                if not _is_finite_number(vw) or float(vw) <= 0:
                    quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": "invalid_vwap"})
                    continue
                normalized_bar["vwap"] = float(vw)
            if "taker_buy_volume" in raw_row and raw_row["taker_buy_volume"] is not None:
                tbv = raw_row["taker_buy_volume"]
                if not _is_finite_number(tbv) or float(tbv) < 0 or float(tbv) > v_f + 1e-6:
                    quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": "invalid_taker_buy_volume"})
                    continue
                normalized_bar["taker_buy_volume"] = float(tbv)
        elif kind_norm == "funding":
            fr = raw_row.get("funding_rate")
            if not _is_finite_number(fr):
                quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": "nan_or_inf_funding_rate"})
                continue
            normalized_bar["funding_rate"] = float(fr)
            if "interval_hours" in raw_row and raw_row["interval_hours"] is not None:
                ih = raw_row["interval_hours"]
                if not _is_finite_number(ih) or float(ih) <= 0 or float(ih) > 24:
                    quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": "invalid_interval_hours"})
                    continue
                normalized_bar["interval_hours"] = int(ih)
            if "premium" in raw_row and raw_row["premium"] is not None:
                pr = raw_row["premium"]
                if not _is_finite_number(pr):
                    quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": "nan_or_inf_premium"})
                    continue
                normalized_bar["premium"] = float(pr)
        elif kind_norm == "oi":
            oi_val = raw_row.get("open_interest")
            if not _is_finite_number(oi_val) or float(oi_val) < 0:
                quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": "invalid_open_interest"})
                continue
            normalized_bar["open_interest"] = float(oi_val)
            bad_oi_ratio = False
            for r_col in ("top_account_ratio", "top_position_ratio", "account_ratio"):
                if r_col in raw_row and raw_row[r_col] is not None:
                    rv = raw_row[r_col]
                    if not _is_finite_number(rv) or float(rv) < 0:
                        quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": f"invalid_{r_col}"})
                        bad_oi_ratio = True
                        break
                    normalized_bar[r_col] = float(rv)
            if bad_oi_ratio:
                continue
            extra_bad = False
            for k, val in raw_row.items():
                if k in ("datetime", "coin") or k in normalized_bar or val is None:
                    continue
                if isinstance(val, float) and not math.isfinite(val):
                    quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": f"nan_or_inf_{k}"})
                    extra_bad = True
                    break
                normalized_bar[k] = val
            if extra_bad:
                continue
        else:
            for k, val in raw_row.items():
                if k in ("datetime", "coin"):
                    continue
                if val is not None and isinstance(val, float) and not math.isfinite(val):
                    quarantined_anomalies.append({"timestampUtc": ts_iso, "reason": f"nan_or_inf_{k}"})
                    normalized_bar = {}
                    break
                normalized_bar[k] = val
            if not normalized_bar:
                continue

        seen_by_ts[ts_ms] = normalized_bar

    return {
        "partitionSha256": partition_sha256,
        "byteLength": len(raw_bytes),
        "totalPartitionRows": len(rows_as_dicts),
        "validBarsByMs": seen_by_ts,
        "duplicateIdenticalDedupedCount": duplicate_identical_count,
        "quarantinedAnomalies": quarantined_anomalies,
    }


def _bars_conflict(
    auth_bar: Dict[str, Any],
    cand_bar: Dict[str, Any],
    declared_columns: Optional[Sequence[str]] = None,
    tol: float = 1e-9,
) -> Dict[str, Dict[str, Any]]:
    diffs: Dict[str, Dict[str, Any]] = {}
    compare_keys: List[str] = []
    seen_keys = set()
    for col in (declared_columns or ()):
        if isinstance(col, str) and col and col not in _NON_MEASURE_BAR_KEYS and col not in seen_keys:
            seen_keys.add(col)
            compare_keys.append(col)
    for k in cand_bar.keys():
        if isinstance(k, str) and k and k not in _NON_MEASURE_BAR_KEYS and k in auth_bar and k not in seen_keys:
            seen_keys.add(k)
            compare_keys.append(k)

    for k in compare_keys:
        if k not in auth_bar or k not in cand_bar:
            continue
        a_raw = auth_bar[k]
        c_raw = cand_bar[k]
        if a_raw is None or c_raw is None:
            continue
        if _is_finite_number(a_raw) and _is_finite_number(c_raw):
            is_exact_int = (
                k in ("trade_count", "interval_hours")
                and isinstance(a_raw, int)
                and isinstance(c_raw, int)
                and not isinstance(a_raw, bool)
                and not isinstance(c_raw, bool)
            )
            if is_exact_int:
                if int(a_raw) != int(c_raw):
                    diffs[k] = {"authoritative": int(a_raw), "candidateSource": int(c_raw)}
            else:
                a_val = float(a_raw)
                c_val = float(c_raw)
                eff_tol = max(tol, tol * max(abs(a_val), abs(c_val)))
                if abs(a_val - c_val) > eff_tol:
                    diffs[k] = {"authoritative": a_val, "candidateSource": c_val}
        elif a_raw != c_raw:
            diffs[k] = {"authoritative": a_raw, "candidateSource": c_raw}
    return diffs


def _infer_default_expected_step_hours(
    catalog_source: Optional[Dict[str, Any]],
    venue: str,
    granularity: str,
    series_kind: str,
    explicit_step_hours: Optional[int],
) -> Optional[int]:
    if explicit_step_hours is not None:
        return explicit_step_hours
    if str(series_kind or "").strip().lower() != "funding" or str(granularity or "").strip().lower() != "1h":
        return None
    venue_norm = str(venue or "").strip().lower()
    if isinstance(catalog_source, dict):
        for s in (catalog_source.get("matchingSeries") or []):
            s_v = str(s.get("venue") or "").strip().lower()
            s_g = str(s.get("granularity") or "").strip().lower()
            s_p = str(s.get("seriesPath") or "").strip()
            s_k = str(s.get("seriesKind") or s_p.split("/")[0]).strip().lower()
            if s_v == venue_norm and s_g == "1h" and s_k == "funding":
                s_ih = s.get("settlementIntervalHours")
                if isinstance(s_ih, int) and not isinstance(s_ih, bool) and 1 <= s_ih <= 24:
                    return s_ih
    # Per APILOT-FUNDING-SETTLEMENT-SPARSE-TIMESTAMPS: Binance/crypto funding/1h settles every 8h by default, Hyperliquid every 1h
    if venue_norm in ("binance", "crypto"):
        return 8
    return 1


def run_on_demand_backfill(
    authoritative_rows: Sequence[Dict[str, Any]],
    catalog_source: Dict[str, Any],
    boundary_projection: Any = None,
    venue: str = "",
    symbol: str = "",
    granularity: str = "1h",
    range_start_utc: str = "",
    range_end_utc: str = "",
    staging_dir: Path = Path("/tmp"),
    series_kind: str = "kline",
    purge_gap_seconds: Any = ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
    simulated_gap: bool = False,
    http_fetcher: Optional[Callable[[str], bytes]] = None,
    use_disk_partition_cache: bool = False,
    now_ms: Optional[int] = None,
    boundary_projections: Optional[Sequence[Dict[str, Any]]] = None,
    expected_step_hours: Optional[int] = None,
    settlement_interval_hours: Optional[int] = None,
    purge_margin_seconds: Any = _UNSET,
) -> Dict[str, Any]:
    """End-to-end governed on-demand gap detection, partition boundary gate, download, validation,
    conflict-preserving merge, and idempotent /tmp staging."""
    fetcher = http_fetcher or default_https_fetcher
    http_requests_sent = 0
    requested_urls: List[str] = []

    def tracked_fetch(url: str) -> bytes:
        nonlocal http_requests_sent
        http_requests_sent += 1
        requested_urls.append(url)
        return fetcher(url)

    try:
        eff_purge_sec = _validate_min_purge_seconds(purge_gap_seconds, purge_margin_seconds)
        safe_staging_dir = assert_temp_staging_dir_outside_repo(Path(staging_dir))
        eff_step_hours = _infer_default_expected_step_hours(
            catalog_source=catalog_source,
            venue=venue,
            granularity=granularity,
            series_kind=series_kind,
            explicit_step_hours=expected_step_hours if expected_step_hours is not None else settlement_interval_hours,
        )
        # Step 1: Detect gaps in authoritative series
        gap_report_before = detect_gaps(
            authoritative_rows=authoritative_rows,
            granularity=granularity,
            range_start_utc=range_start_utc,
            range_end_utc=range_end_utc,
            expected_step_hours=eff_step_hours,
        )

        # Normalize authoritative rows inside requested window (preserving authoritative values verbatim!)
        req_start_ms = parse_strict_iso_utc_ms(gap_report_before["rangeStartUtc"], "rangeStartUtc")
        req_end_ms = parse_strict_iso_utc_ms(gap_report_before["rangeEndUtc"], "rangeEndUtc")

        auth_by_ms: Dict[int, Dict[str, Any]] = {}
        for row in authoritative_rows:
            ts_raw = row.get("timestampUtc") or row.get("datetime")
            ts_ms = parse_strict_iso_utc_ms(ts_raw, "authoritative.timestampUtc")
            if req_start_ms <= ts_ms < req_end_ms:
                normalized_auth = dict(row)
                normalized_auth["timestampUtc"] = ms_to_iso_utc(ts_ms)
                normalized_auth.setdefault("provenance", "authoritative")
                if ts_ms in auth_by_ms and canonical_json(auth_by_ms[ts_ms]) != canonical_json(normalized_auth):
                    raise BackfillGateError("conflicting_duplicate_in_authoritative_input", f"Duplicate authoritative timestamp {ms_to_iso_utc(ts_ms)}")
                auth_by_ms[ts_ms] = normalized_auth

        # If 0 missing slots -> perform 0 HTTP downloads!
        if gap_report_before["missingSlotCount"] == 0:
            merged_rows = [auth_by_ms[k] for k in sorted(auth_by_ms.keys())]
            staged_jsonl = "\n".join(canonical_json(r) for r in merged_rows) + ("\n" if merged_rows else "")
            staged_sha = sha256_hex_str(staged_jsonl)
            return {
                "ok": True,
                "noopNoGaps": True,
                "simulatedGap": bool(simulated_gap),
                "httpRequestsSent": 0,
                "requestedUrls": [],
                "gapReportBefore": gap_report_before,
                "gapReportAfter": gap_report_before,
                "filledSlotCount": 0,
                "conflictCount": 0,
                "preservedAuthoritativeCount": 0,
                "conflictsPreservedAuthoritative": [],
                "quarantinedAnomalyCount": 0,
                "quarantinedAnomalies": [],
                "remainingGaps": [],
                "partitionsFetched": [],
                "stagedOutputSha256": staged_sha,
                "mergedRows": merged_rows,
                "ontologyReceiptInputs": [],
            }

        # Step 2: Strict Source Eligibility & Pre-Download Whole-Partition Protected-Window Gate
        plan = select_safe_partitions(
            catalog_source=catalog_source,
            gaps=gap_report_before["gaps"],
            venue=venue,
            symbol=symbol,
            granularity=granularity,
            series_kind=series_kind,
            boundary_projection=boundary_projection,
            boundary_projections=boundary_projections,
            purge_gap_seconds=eff_purge_sec,
            now_ms=now_ms,
        )

        coin = plan["coin"]
        matched_series = plan["series"]
        verified_boundary = plan["verifiedBoundary"]

        # Step 3: Download ONLY verified safe partitions (staging raw parquet strictly in /tmp)
        all_candidate_bars: Dict[int, Tuple[Dict[str, Any], Dict[str, Any]]] = {}
        all_quarantined: List[Dict[str, Any]] = []
        partitions_fetched: List[Dict[str, Any]] = []

        cache_dir = safe_staging_dir / "raw_partitions"
        cache_dir.mkdir(parents=True, exist_ok=True)

        for part in plan["partitions"]:
            safe_part_filename = f"{matched_series['seriesPath'].replace('/', '_')}_{part['period']}.parquet"
            part_cache_path = cache_dir / safe_part_filename
            if use_disk_partition_cache and part_cache_path.is_file():
                raw_bytes = part_cache_path.read_bytes()
                from_cache = True
            else:
                raw_bytes = tracked_fetch(part["sourceUri"])
                part_cache_path.write_bytes(raw_bytes)
                from_cache = False

            validated = parse_and_validate_partition_bytes(
                raw_bytes=raw_bytes,
                expected_coin=coin,
                granularity=granularity,
                series_kind=series_kind,
                partition_start_utc=part["partitionStartUtc"],
                partition_end_utc=part["partitionEndUtc"],
                dynamic_windows=verified_boundary["windows"],
                purge_gap_seconds=eff_purge_sec,
            )
            part_meta = {
                **part,
                "partitionSha256": validated["partitionSha256"],
                "byteLength": validated["byteLength"],
                "totalPartitionRows": validated["totalPartitionRows"],
                "validCoinBarCount": len(validated["validBarsByMs"]),
                "duplicateIdenticalDedupedCount": validated["duplicateIdenticalDedupedCount"],
                "quarantinedAnomalyCount": len(validated["quarantinedAnomalies"]),
                "cachePath": str(part_cache_path),
                "fromDiskCache": from_cache,
            }
            partitions_fetched.append(part_meta)
            all_quarantined.extend(validated["quarantinedAnomalies"])
            for ts_ms, bar in validated["validBarsByMs"].items():
                all_candidate_bars[ts_ms] = (bar, part_meta)

        # Step 4: Non-Overwriting Conflict Detection & Gap Fill
        merged_by_ms: Dict[int, Dict[str, Any]] = dict(auth_by_ms)
        conflicts_preserved: List[Dict[str, Any]] = []
        filled_slots: List[str] = []
        filled_by_period: Dict[str, int] = {p["period"]: 0 for p in partitions_fetched}

        for ts_ms in sorted(all_candidate_bars.keys()):
            if ts_ms < req_start_ms or ts_ms >= req_end_ms:
                continue
            cand_bar, part_meta = all_candidate_bars[ts_ms]
            if ts_ms in auth_by_ms:
                # NEVER overwrite authoritative values; record any conflict across ALL declared market measures explicitly!
                diffs = _bars_conflict(
                    auth_by_ms[ts_ms],
                    cand_bar,
                    declared_columns=matched_series.get("columns"),
                )
                if diffs:
                    conflicts_preserved.append({
                        "timestampUtc": ms_to_iso_utc(ts_ms),
                        "partitionPeriod": part_meta["period"],
                        "sourceUri": part_meta["sourceUri"],
                        "resolution": "preserved_authoritative",
                        "fieldDiffs": diffs,
                    })
            else:
                backfilled_bar = dict(cand_bar)
                backfilled_bar["provenance"] = f"{catalog_source.get('sourceSlug', 'alphapilot')}:{part_meta['period']}"
                backfilled_bar["sourceUri"] = part_meta["sourceUri"]
                backfilled_bar["partitionSha256"] = part_meta["partitionSha256"]
                merged_by_ms[ts_ms] = backfilled_bar
                filled_slots.append(ms_to_iso_utc(ts_ms))
                filled_by_period[part_meta["period"]] = filled_by_period.get(part_meta["period"], 0) + 1

        merged_rows = [merged_by_ms[k] for k in sorted(merged_by_ms.keys())]
        gap_report_after = detect_gaps(
            authoritative_rows=merged_rows,
            granularity=granularity,
            range_start_utc=range_start_utc,
            range_end_utc=range_end_utc,
            expected_step_hours=eff_step_hours,
        )
        remaining_gaps = [
            {
                "startUtc": g["startUtc"],
                "endUtc": g["endUtc"],
                "missingSlots": g["missingSlots"],
            }
            for g in gap_report_after["gaps"]
        ]

        # Step 5: Deterministic Atomic Staging to /tmp
        staged_jsonl = "\n".join(canonical_json(r) for r in merged_rows) + ("\n" if merged_rows else "")
        staged_sha = sha256_hex_str(staged_jsonl)
        series_slug = f"{venue.strip().lower()}_{coin.lower()}_{granularity.strip().lower()}_{series_kind.strip().lower()}"
        staged_series_path = safe_staging_dir / f"staged_{series_slug}.jsonl"
        tmp_write = staged_series_path.with_suffix(".jsonl.tmp")
        tmp_write.write_text(staged_jsonl, encoding="utf-8")
        tmp_write.replace(staged_series_path)

        # Build deterministic MondayV3 RecordHistoricalBackfillReceipt payload(s) (metadata ONLY, zero raw market rows!)
        eff_step_ms = (
            int(eff_step_hours * 3_600_000)
            if eff_step_hours is not None
            else granularity_to_ms(granularity)
        )
        overall_gap_start_ms = parse_strict_iso_utc_ms(gap_report_before["gaps"][0]["startUtc"])
        overall_gap_end_ms = parse_strict_iso_utc_ms(gap_report_before["gaps"][-1]["endUtc"])
        ontology_receipt_inputs: List[Dict[str, Any]] = []
        for part_meta in partitions_fetched:
            p_start_ms = parse_strict_iso_utc_ms(part_meta["partitionStartUtc"])
            p_end_ms = parse_strict_iso_utc_ms(part_meta["partitionEndUtc"])
            overlapping_before_bounds: List[Tuple[int, int]] = []
            for bg in gap_report_before["gaps"]:
                bg_s = max(parse_strict_iso_utc_ms(bg["startUtc"]), p_start_ms)
                bg_e = min(parse_strict_iso_utc_ms(bg["endUtc"]), p_end_ms)
                if bg_s < bg_e:
                    overlapping_before_bounds.append((bg_s, bg_e))
            if overlapping_before_bounds:
                sub_gap_start_ms = min(b[0] for b in overlapping_before_bounds)
                sub_gap_end_ms = max(b[1] for b in overlapping_before_bounds)
            else:
                sub_gap_start_ms = max(overall_gap_start_ms, p_start_ms)
                sub_gap_end_ms = min(overall_gap_end_ms, p_end_ms)
            sub_gap_start = ms_to_iso_utc(sub_gap_start_ms)
            sub_gap_end = ms_to_iso_utc(sub_gap_end_ms)
            part_conflicts = [c["timestampUtc"] for c in conflicts_preserved if c["partitionPeriod"] == part_meta["period"]]
            part_remaining: List[Dict[str, Any]] = []
            for rg in remaining_gaps:
                rg_start_ms = parse_strict_iso_utc_ms(rg["startUtc"])
                rg_end_ms = parse_strict_iso_utc_ms(rg["endUtc"])
                clip_start_ms = max(rg_start_ms, sub_gap_start_ms, p_start_ms)
                clip_end_ms = min(rg_end_ms, sub_gap_end_ms, p_end_ms)
                if clip_start_ms < clip_end_ms:
                    clipped_slots = max(1, (clip_end_ms - clip_start_ms + eff_step_ms - 1) // eff_step_ms)
                    part_remaining.append({
                        "startUtc": ms_to_iso_utc(clip_start_ms),
                        "endUtc": ms_to_iso_utc(clip_end_ms),
                        "missingSlots": int(clipped_slots),
                    })
            rcpt_seed = canonical_json({
                "sourceId": catalog_source["sourceId"],
                "seriesPath": matched_series["seriesPath"],
                "venue": venue.strip().lower(),
                "symbol": coin,
                "granularity": granularity.strip().lower(),
                "partitionPeriod": part_meta["period"],
                "partitionSha256": part_meta["partitionSha256"],
                "gapStartUtc": sub_gap_start,
                "gapEndUtc": sub_gap_end,
                "stagedOutputSha256": staged_sha,
            })
            rcpt_hash12 = sha256_hex_str(rcpt_seed)[:12]
            receipt_id = f"gov:bf-rcpt:{catalog_source.get('sourceSlug', 'alphapilot')}:{venue.strip().lower()}:{coin.lower()}:{granularity.strip().lower()}:{part_meta['period']}:{rcpt_hash12}"
            ontology_receipt_inputs.append({
                "source": {"type": "HistoricalDataSource", "id": catalog_source["sourceId"]},
                "receiptId": receipt_id,
                "seriesPath": matched_series["seriesPath"],
                "venue": venue.strip().lower(),
                "symbol": coin,
                "granularity": granularity.strip().lower(),
                "partitionPeriod": part_meta["period"],
                "partitionStartUtc": part_meta["partitionStartUtc"],
                "partitionEndUtc": part_meta["partitionEndUtc"],
                "purgeGapSeconds": int(eff_purge_sec),
                "sourceUri": part_meta["sourceUri"],
                "partitionSha256": part_meta["partitionSha256"],
                "indexSha256": catalog_source["indexSha256"],
                "changelogRevision": catalog_source["changelogRevision"],
                "gapStartUtc": sub_gap_start,
                "gapEndUtc": sub_gap_end,
                "filledSlotCount": int(filled_by_period.get(part_meta["period"], 0)),
                "conflictCount": len(part_conflicts),
                "preservedAuthoritativeCount": len(part_conflicts),
                "quarantinedAnomalyCount": int(part_meta["quarantinedAnomalyCount"]),
                "conflictTimestampsJson": json.dumps(part_conflicts[:32]),
                "remainingGapsJson": json.dumps(part_remaining),
                "stagedOutputSha256": staged_sha,
                "simulatedGap": bool(simulated_gap),
            })

        receipt_summary_path = safe_staging_dir / f"receipt_{series_slug}.json"
        receipt_summary_path.write_text(
            json.dumps({
                "stagedSeriesPath": str(staged_series_path),
                "stagedOutputSha256": staged_sha,
                "partitionsFetched": partitions_fetched,
                "filledSlotCount": len(filled_slots),
                "conflictCount": len(conflicts_preserved),
                "remainingGaps": remaining_gaps,
                "ontologyReceiptInputs": ontology_receipt_inputs,
            }, indent=2) + "\n",
            encoding="utf-8",
        )

        return {
            "ok": True,
            "noopNoGaps": False,
            "simulatedGap": bool(simulated_gap),
            "httpRequestsSent": http_requests_sent,
            "requestedUrls": requested_urls,
            "coin": coin,
            "seriesPath": matched_series["seriesPath"],
            "gapReportBefore": gap_report_before,
            "gapReportAfter": gap_report_after,
            "filledSlotCount": len(filled_slots),
            "filledSlotTimestamps": filled_slots,
            "conflictCount": len(conflicts_preserved),
            "preservedAuthoritativeCount": len(conflicts_preserved),
            "conflictsPreservedAuthoritative": conflicts_preserved,
            "quarantinedAnomalyCount": len(all_quarantined),
            "quarantinedAnomalies": all_quarantined,
            "remainingGaps": remaining_gaps,
            "partitionsFetched": partitions_fetched,
            "stagedSeriesPath": str(staged_series_path),
            "stagedReceiptPath": str(receipt_summary_path),
            "stagedOutputSha256": staged_sha,
            "mergedRows": merged_rows,
            "ontologyReceiptInputs": ontology_receipt_inputs,
        }
    except BackfillGateError as gate_err:
        return {
            "ok": False,
            "errorCode": gate_err.code,
            "errorMessage": gate_err.reason_message,
            "errorDetails": gate_err.details,
            "httpRequestsSent": http_requests_sent,
            "requestedUrls": requested_urls,
        }


def _cli_main() -> int:
    parser = argparse.ArgumentParser(description="Governed AlphaPilot On-Demand Historical Backfill CLI")
    parser.add_argument("--request-json", required=True, help="Path to JSON request file in /tmp")
    parser.add_argument("--boundary-projections-json", required=False, help="Optional path to JSON array of all ProtectedWindowBoundary rows")
    parser.add_argument("--output-json", required=True, help="Path to JSON result file in /tmp")
    args = parser.parse_args()

    req = json.loads(Path(args.request_json).read_text(encoding="utf-8"))
    local_fixture_map: Dict[str, str] = req.get("localFixtureUriMap") or {}
    cli_boundaries = None
    if args.boundary_projections_json:
        cli_boundaries = json.loads(Path(args.boundary_projections_json).read_text(encoding="utf-8"))
    elif req.get("boundaryProjections") is not None:
        cli_boundaries = req.get("boundaryProjections")

    def cli_fetcher(url: str) -> bytes:
        if url in local_fixture_map:
            return Path(local_fixture_map[url]).read_bytes()
        if req.get("offlineOnly"):
            raise BackfillGateError("offline_mode_network_disabled", f"Network disabled in offlineOnly mode for {url}")
        return default_https_fetcher(url)

    res = run_on_demand_backfill(
        authoritative_rows=req["authoritativeRows"],
        catalog_source=req["catalogSource"],
        boundary_projection=req.get("boundaryProjection"),
        boundary_projections=cli_boundaries,
        venue=req["venue"],
        symbol=req["symbol"],
        granularity=req["granularity"],
        range_start_utc=req["rangeStartUtc"],
        range_end_utc=req["rangeEndUtc"],
        staging_dir=Path(req["stagingDir"]),
        series_kind=req.get("seriesKind", "kline"),
        purge_gap_seconds=req["purgeGapSeconds"] if "purgeGapSeconds" in req else ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS,
        purge_margin_seconds=req["purgeMarginSeconds"] if "purgeMarginSeconds" in req else _UNSET,
        expected_step_hours=req.get("expectedStepHours"),
        settlement_interval_hours=req.get("settlementIntervalHours"),
        simulated_gap=bool(req.get("simulatedGap", False)),
        http_fetcher=cli_fetcher,
        use_disk_partition_cache=bool(req.get("useDiskPartitionCache", False)),
    )
    out_path = Path(args.output_json)
    assert_temp_staging_dir_outside_repo(out_path.parent)
    out_path.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
    return 0 if res.get("ok") else 2


if __name__ == "__main__":
    _exit_code = _cli_main()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(_exit_code)
