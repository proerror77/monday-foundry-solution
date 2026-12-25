#!/usr/bin/env python3
"""Python quarantine & anti-leakage filter mirroring research-pipeline/v3-rsi/quarantine.mjs.

Strictly excludes:
  - Marked directives (SEALED_HOLDOUT / FOLD_VALIDATION)
  - Historically leaked unmarked directives (gov:dir:funding-outerloop-20261223t063011z, gov:dir:funding-outerloop-20261225t014602z)
  - Directives referencing contaminated R3/R4/r31-oos-30d-nov studies or splits
  - Any log or directive payload embedding independentHoldoutSummary / sealed-holdout / deltaVsControlBps
  - Any split window overlapping historical holdout, sealed_holdout, FOLD_VALIDATION, or contaminated windows
"""
from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Tuple

QUARANTINED_DIRECTIVE_IDS = frozenset({
    "gov:dir:funding-outerloop-20261223t063011z",
    "gov:dir:funding-outerloop-20261225t014602z",
})

CONTAMINATED_REF_RE = re.compile(
    r"(?:funding-outerloop-20261224t014550z|funding-outerloop-20261225t014602z|"
    r"funding-carry-outerloop-20261224t014550z|funding-carry-outerloop-20261225t014602z|"
    r"r31-oos-30d-nov)",
    re.IGNORECASE,
)

SEALED_LEAKAGE_RE = re.compile(
    r"(?:independentHoldoutSummary|sealed-holdout|SEALED_HOLDOUT|deltaVsControlBps|"
    r"独立盲测[\s\S]{0,80}(?:差值=|bps)|较无引导对照组差值)",
    re.IGNORECASE,
)

HISTORICAL_PROTECTED_WINDOWS: Tuple[Dict[str, Optional[str]], ...] = (
    {"splitId": "src:split:r31-val-30d-oct", "role": "validation", "marking": "FOLD_VALIDATION", "datasetFamily": "monday.bybit_1m_183d.v1", "rangeFrom": "2026-09-30T00:00:00.000Z", "rangeTo": "2026-10-31T00:00:00.000Z"},
    {"splitId": "src:split:r31-oos-30d-nov", "role": "contaminated_inner_dev", "marking": "FOLD_VALIDATION", "datasetFamily": "monday.bybit_1m_183d.v1", "rangeFrom": "2026-11-01T00:00:00.000Z", "rangeTo": "2026-11-30T22:55:00.000Z"},
    {"splitId": "src:split:r31-inner-dev-dec1-7", "role": "inner_dev", "marking": "FOLD_VALIDATION", "datasetFamily": "monday.bybit_1m_dec1_7.v1", "rangeFrom": "2026-12-01T00:00:00.000Z", "rangeTo": "2026-12-07T14:00:00.000Z"},
    {"splitId": "src:research:split:oi-vol:holdout", "role": "holdout", "marking": None, "datasetFamily": "monday.binance_5m_oi_vol.v1", "rangeFrom": "2026-11-01T00:00:00.000Z", "rangeTo": "2026-11-30T23:59:59.000Z"},
    {"splitId": "gov:split:dec-2026-sealed-holdout", "role": "holdout", "marking": "SEALED_HOLDOUT", "datasetFamily": None, "rangeFrom": "2026-12-08T00:00:00.000Z", "rangeTo": "2026-12-15T23:59:59.000Z"},
    {"splitId": "src:research:split:r30-l2:holdout", "role": "holdout", "marking": None, "datasetFamily": "monday.bybit_l2_ofp.v1", "rangeFrom": "2026-12-08T00:00:00.000Z", "rangeTo": "2026-12-31T23:59:59.000Z"},
    {"splitId": "src:research:split:r30-ofp:holdout", "role": "holdout", "marking": None, "datasetFamily": "monday.bybit_l2_ofp.v1", "rangeFrom": "2026-12-08T00:00:00.000Z", "rangeTo": "2026-12-31T23:59:59.000Z"},
    {"splitId": "src:split:r31-sealed-holdout-dec08-15", "role": "holdout", "marking": "SEALED_HOLDOUT", "datasetFamily": "monday.bybit_1m_183d.v1", "rangeFrom": "2026-12-08T00:00:00.000Z", "rangeTo": "2026-12-15T04:00:00.000Z"},
    {"splitId": "src:split:funding-outerloop-20261224t014550z:inner-dev", "role": "contaminated_inner_dev", "marking": None, "datasetFamily": "monday.funding_lake.v1", "rangeFrom": "2026-12-20T21:43:56.103Z", "rangeTo": "2026-12-22T07:43:56.103Z"},
    {"splitId": "src:split:funding-outerloop-20261225t014602z:inner-dev", "role": "contaminated_inner_dev", "marking": None, "datasetFamily": "monday.funding_lake.v1", "rangeFrom": "2026-12-21T09:43:49.109Z", "rangeTo": "2026-12-23T01:43:49.109Z"},
    {"splitId": "src:split:funding-outerloop-20261223t063011z:sealed-holdout", "role": "sealed_holdout", "marking": "SEALED_HOLDOUT", "datasetFamily": "monday.funding_lake.v1", "rangeFrom": "2026-12-22T02:28:47.439Z", "rangeTo": "2026-12-23T06:28:47.439Z"},
    {"splitId": "src:split:funding-outerloop-20261223t104617z:sealed-holdout", "role": "sealed_holdout", "marking": "SEALED_HOLDOUT", "datasetFamily": "monday.funding_lake.v1", "rangeFrom": "2026-12-22T04:44:48.708Z", "rangeTo": "2026-12-23T10:44:48.708Z"},
    {"splitId": "src:split:funding-outerloop-20261224t014550z:sealed-holdout", "role": "sealed_holdout", "marking": "SEALED_HOLDOUT", "datasetFamily": "monday.funding_lake.v1", "rangeFrom": "2026-12-22T15:43:56.103Z", "rangeTo": "2026-12-24T01:43:56.103Z"},
    {"splitId": "src:split:funding-outerloop-20261225t014602z:sealed-holdout", "role": "sealed_holdout", "marking": "SEALED_HOLDOUT", "datasetFamily": "monday.funding_lake.v1", "rangeFrom": "2026-12-23T09:43:49.109Z", "rangeTo": "2026-12-25T01:43:49.109Z"},
)


def _parse_iso(ts: str) -> float:
    s = str(ts or "").strip()
    if not s:
        raise ValueError("Empty ISO timestamp")
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    return datetime.fromisoformat(s).timestamp()


def filter_eligible_directives(directives: Iterable[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[Dict[str, str]]]:
    eligible: List[Dict[str, Any]] = []
    quarantined: List[Dict[str, str]] = []
    for raw in directives or []:
        props = raw.get("properties", raw) if isinstance(raw, dict) else {}
        did = str((raw.get("ref") or {}).get("id") or props.get("directiveId") or raw.get("id") or "")
        status = props.get("status", "active")
        marks = props.get("markings") or []
        comps = (props.get("dataClassification") or {}).get("compartments") or []
        blob = "\n".join(
            str(x) for x in [
                did,
                props.get("title", ""),
                props.get("scope", ""),
                props.get("summary", ""),
                props.get("falsifiedClaim", ""),
                json.dumps(props.get("metadata", ""), ensure_ascii=False),
            ]
            if x
        )
        if status != "active":
            quarantined.append({"directiveId": did, "reason": f"inactive_status:{status}"})
            continue
        if marks or comps:
            quarantined.append({"directiveId": did, "reason": "marked_compartment_directive"})
            continue
        if did in QUARANTINED_DIRECTIVE_IDS:
            quarantined.append({"directiveId": did, "reason": "historical_unmarked_sealed_holdout_leak"})
            continue
        if CONTAMINATED_REF_RE.search(blob):
            quarantined.append({"directiveId": did, "reason": "references_contaminated_study_or_split"})
            continue
        if SEALED_LEAKAGE_RE.search(blob):
            quarantined.append({"directiveId": did, "reason": "contains_sealed_holdout_leakage_payload"})
            continue
        eligible.append({
            "directiveId": did,
            "title": str(props.get("title", "")),
            "scope": str(props.get("scope", "")),
            "summary": str(props.get("summary", "")),
            "falsifiedClaim": str(props.get("falsifiedClaim", "")),
        })
    return eligible, quarantined


def assert_no_contaminated_split_window(
    range_from: str,
    range_to: str,
    *,
    dataset_family: Optional[str] = None,
    purge_gap_seconds: int = 28800,
    check_all_families_global: bool = True,
) -> None:
    req_start = _parse_iso(range_from)
    req_end = _parse_iso(range_to)
    if req_start >= req_end:
        raise ValueError(f"Invalid split window [{range_from} .. {range_to}]")
    violations: List[str] = []
    for w in HISTORICAL_PROTECTED_WINDOWS:
        if not check_all_families_global and dataset_family and w["datasetFamily"] and dataset_family != w["datasetFamily"]:
            continue
        f_ts = _parse_iso(str(w["rangeFrom"]))
        t_ts = _parse_iso(str(w["rangeTo"]))
        direct = f_ts <= req_end and t_ts >= req_start
        gap = 0.0 if direct else (req_start - t_ts if req_start > t_ts else f_ts - req_end)
        enforce_purge = w["role"] in ("holdout", "sealed_holdout")
        if direct or (enforce_purge and purge_gap_seconds > 0 and gap < purge_gap_seconds):
            kind = "temporal_overlap" if direct else "purge_gap_violation"
            violations.append(f"{w['splitId']}({kind})")
    if violations:
        raise ValueError(f"Split window [{range_from} .. {range_to}] violates protected/contaminated window(s): {', '.join(violations)}")


FORBIDDEN_LEAKAGE_LOG_KEYS = frozenset({
    "independentHoldoutSummary",
    "deltaVsControlBps",
    "sealedHoldoutDetail",
    "holdoutWinnerMetrics",
})


def strip_sealed_leakage_from_log(obj: Any, *, max_depth: int = 64) -> Any:
    """Recursively strip forbidden sealed/holdout leakage keys across nested dicts/lists/tuples."""
    seen: Dict[int, Any] = {}

    def _walk(value: Any, depth: int) -> Any:
        if not isinstance(value, (dict, list, tuple)):
            return value
        obj_id = id(value)
        if obj_id in seen:
            return seen[obj_id]
        if depth > max_depth:
            return "[max_depth_exceeded]"
        if isinstance(value, list):
            out_list: List[Any] = []
            seen[obj_id] = out_list
            for item in value:
                out_list.append(_walk(item, depth + 1))
            return out_list
        if isinstance(value, tuple):
            # Tuples are immutable; guard recursion via placeholder then replace.
            placeholder: List[Any] = []
            seen[obj_id] = placeholder
            for item in value:
                placeholder.append(_walk(item, depth + 1))
            out_tuple = tuple(placeholder)
            seen[obj_id] = out_tuple
            return out_tuple
        out_dict: Dict[Any, Any] = {}
        seen[obj_id] = out_dict
        for k, v in value.items():
            if k in FORBIDDEN_LEAKAGE_LOG_KEYS:
                continue
            out_dict[k] = _walk(v, depth + 1)
        return out_dict

    return _walk(obj, 0)


def assert_no_contaminated_log_payload(payload: Any) -> None:
    serialized = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False)
    if SEALED_LEAKAGE_RE.search(serialized) or CONTAMINATED_REF_RE.search(serialized):
        raise ValueError("Contaminated or sealed-holdout log payload rejected (independentHoldoutSummary / deltaVsControlBps / contaminated ref)")
