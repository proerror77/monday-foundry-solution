#!/usr/bin/env python3
"""Authoritative Monday EvaluationReport consumer & pre_all_costs verifier (v3.6).

Authority boundary (`AGENTS.md`):
  - `proerror77/monday` owns holdout enforcement, raw shard reading, trade reconstruction,
    and holdout verdict computation.
  - This repository NEVER opens raw holdout shards (`*.ndjson.gz`), NEVER reconstructs
    holdout trades locally, and NEVER computes local holdout release verdicts.
  - Instead, this module strictly consumes and verifies authoritative evaluation reports
    emitted by the `proerror77/monday` service:
      1. Rejects any raw shard / lake-dir / local model evaluation request fail-closed.
      2. Requires authoritative `producer == "proerror77/monday"` provenance.
      3. Verifies canonical SHA-256 `evidenceDigest` integrity.
      4. Verifies `grossAccountingBasis == "pre_all_costs"` & complete cost accounting
         identity via shared `funding_cost_accounting.py`.
      5. Emits normalized Ontology-ready `EvaluationReport` projection payloads with
         forbidden sealed-leakage keys stripped via `quarantine.py`.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
from typing import Any, Dict, List, Optional

from funding_cost_accounting import verify_summary_accounting_identity
from quarantine import strip_sealed_leakage_from_log

AUTHORITATIVE_PRODUCER = "proerror77/monday"
VALID_CONCLUSIONS = frozenset({"meets_objectives", "does_not_meet", "inconclusive"})
SHA256_RE = re.compile(r"^[a-f0-9]{64}$")
FORBIDDEN_RAW_EVAL_KEYS = frozenset({
    "lakeDir",
    "lake_dir",
    "holdoutShards",
    "holdout_shards",
    "rawHoldoutRows",
    "raw_holdout_rows",
    "modelJsonPath",
    "model_json_path",
})


def compute_authoritative_report_digest(report: Dict[str, Any]) -> str:
    """Compute canonical SHA-256 over the authoritative Monday report payload (excluding evidenceDigest)."""
    if not isinstance(report, dict):
        raise ValueError("Authoritative report must be a JSON object")
    body = {k: v for k, v in report.items() if k != "evidenceDigest"}
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _is_finite_number(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val)


def verify_authoritative_monday_report(report: Dict[str, Any], *, eps_bps: float = 0.01) -> Dict[str, Any]:
    """Fail-closed verifier for an authoritative evaluation report emitted by `proerror77/monday`."""
    if not isinstance(report, dict):
        raise ValueError("Authoritative report must be a JSON object")

    forbidden_present = sorted(k for k in FORBIDDEN_RAW_EVAL_KEYS if k in report)
    if forbidden_present:
        raise ValueError(
            "Raw holdout shard/lake evaluation is forbidden in monday-foundry-solution "
            f"(AGENTS.md Authority rule); rejected keys: {', '.join(forbidden_present)}"
        )

    producer = report.get("producer")
    if producer != AUTHORITATIVE_PRODUCER:
        raise ValueError(
            f"Refusing non-authoritative evaluation report: expected producer='{AUTHORITATIVE_PRODUCER}', "
            f"got {producer!r}"
        )

    for req_str in ("reportId", "studyRef", "splitRef", "protocolVersion"):
        val = report.get(req_str)
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"Authoritative report missing required non-empty field '{req_str}'")

    conclusion = report.get("conclusion")
    if conclusion not in VALID_CONCLUSIONS:
        raise ValueError(
            f"Authoritative report has invalid conclusion={conclusion!r}; "
            f"expected one of {sorted(VALID_CONCLUSIONS)}"
        )

    evidence_digest = report.get("evidenceDigest")
    if not isinstance(evidence_digest, str) or not SHA256_RE.match(evidence_digest):
        raise ValueError("Authoritative report missing valid 64-hex SHA-256 'evidenceDigest'")

    expected_digest = compute_authoritative_report_digest(report)
    if evidence_digest != expected_digest:
        raise ValueError(
            f"Authoritative report evidenceDigest mismatch: expected {expected_digest}, got {evidence_digest}"
        )

    metrics = report.get("metrics")
    cost_breakdown = report.get("costBreakdown")
    if not isinstance(metrics, dict):
        raise ValueError("Authoritative report missing 'metrics' object")
    if not isinstance(cost_breakdown, dict):
        raise ValueError("Authoritative report missing 'costBreakdown' object")
    if metrics.get("grossAccountingBasis") != "pre_all_costs":
        raise ValueError(
            f"Authoritative report must declare grossAccountingBasis='pre_all_costs', "
            f"got {metrics.get('grossAccountingBasis')!r}"
        )
    if cost_breakdown.get("coverage") != "complete":
        raise ValueError(
            f"Authoritative report costBreakdown.coverage must be 'complete', "
            f"got {cost_breakdown.get('coverage')!r}"
        )

    gross = metrics.get("grossReturnBps", metrics.get("preCostGrossBps"))
    net = metrics.get("netReturnBps", metrics.get("meanNetBps"))
    slip = metrics.get("realizedSlippageBps", cost_breakdown.get("slippageBps"))
    fee = cost_breakdown.get("venueFeeBps")
    total_cost = cost_breakdown.get("totalCostBps")

    for name, val in (
        ("grossReturnBps", gross),
        ("netReturnBps", net),
        ("realizedSlippageBps", slip),
        ("venueFeeBps", fee),
        ("totalCostBps", total_cost),
    ):
        if not _is_finite_number(val):
            raise ValueError(f"Authoritative report missing finite numeric field '{name}'")

    for non_neg_name in ("venueFeeBps", "slippageBps", "networkFeeBps", "rebalanceAmortizedBps"):
        if non_neg_name in cost_breakdown and cost_breakdown[non_neg_name] is not None:
            v = cost_breakdown[non_neg_name]
            if not _is_finite_number(v) or float(v) < 0.0:
                raise ValueError(f"costBreakdown.{non_neg_name} must be finite and >= 0, got {v!r}")
    if float(slip) < 0.0:
        raise ValueError(f"realizedSlippageBps must be >= 0, got {slip!r}")

    # Reconcile component sum and pre_all_costs identity using shared funding_cost_accounting
    cb_slip = cost_breakdown.get("slippageBps", slip)
    if not _is_finite_number(cb_slip) or abs(float(cb_slip) - float(slip)) > eps_bps:
        raise ValueError(
            f"realizedSlippageBps ({slip}) != costBreakdown.slippageBps ({cb_slip})"
        )

    component_sum = 0.0
    for key in ("venueFeeBps", "slippageBps", "networkFeeBps", "rebalanceAmortizedBps", "financingBps"):
        if key in cost_breakdown and cost_breakdown[key] is not None:
            val = cost_breakdown[key]
            if not _is_finite_number(val):
                raise ValueError(f"costBreakdown.{key} must be finite, got {val!r}")
            component_sum += float(val)
    if abs(component_sum - float(total_cost)) > eps_bps:
        raise ValueError(
            f"costBreakdown component sum ({component_sum:.4f}) != totalCostBps ({float(total_cost):.4f})"
        )
    if abs((float(gross) - float(total_cost)) - float(net)) > eps_bps:
        raise ValueError(
            f"pre_all_costs identity violation: gross({float(gross):.4f}) - totalCost({float(total_cost):.4f}) "
            f"!= net({float(net):.4f})"
        )

    # Also verify optional armSummaries if provided by the authoritative Monday service
    arm_summaries = report.get("armSummaries")
    if arm_summaries is not None:
        if not isinstance(arm_summaries, dict):
            raise ValueError("armSummaries must be a mapping when provided")
        for arm_name, summary in arm_summaries.items():
            if not isinstance(summary, dict):
                raise ValueError(f"armSummaries[{arm_name!r}] must be a dict")
            try:
                verify_summary_accounting_identity(summary, tol_bps=eps_bps)
            except (AssertionError, KeyError, TypeError, ValueError) as exc:
                raise ValueError(
                    f"armSummaries[{arm_name!r}] failed pre_all_costs identity verification: {exc}"
                ) from exc

    return {
        "ok": True,
        "producer": producer,
        "reportId": report["reportId"],
        "studyRef": report["studyRef"],
        "splitRef": report["splitRef"],
        "protocolVersion": report["protocolVersion"],
        "conclusion": conclusion,
        "evidenceDigest": evidence_digest,
        "grossAccountingBasis": "pre_all_costs",
    }


def consume_authoritative_monday_report(report: Dict[str, Any]) -> Dict[str, Any]:
    """Verify an authoritative Monday report and return a sanitized Ontology projection payload."""
    verified = verify_authoritative_monday_report(report)
    sanitized_metrics = strip_sealed_leakage_from_log(dict(report["metrics"]))
    sanitized_cost = strip_sealed_leakage_from_log(dict(report["costBreakdown"]))
    markings = list(report.get("markings") or [])
    data_classification = report.get("dataClassification") or {
        "sensitivity": "RESTRICTED" if markings else "INTERNAL",
        "compartments": list(markings),
    }

    projection = {
        "key": verified["reportId"],
        "reportId": verified["reportId"],
        "title": str(report.get("title") or f"Authoritative Monday Report ({verified['reportId']})"),
        "producer": verified["producer"],
        "studyRef": verified["studyRef"],
        "splitRef": verified["splitRef"],
        "protocolVersion": verified["protocolVersion"],
        "evaluatorRole": str(report.get("evaluatorRole") or "independent-evaluator"),
        "metrics": sanitized_metrics,
        "costBreakdown": sanitized_cost,
        "conclusion": verified["conclusion"],
        "evidenceDigest": verified["evidenceDigest"],
        "dataClassification": data_classification,
        "markings": markings,
    }
    if report.get("programRef"):
        projection["programRef"] = str(report["programRef"])
    if report.get("restatesReportId"):
        projection["restatesReportId"] = str(report["restatesReportId"])
    return strip_sealed_leakage_from_log(projection)


def main(argv: Optional[List[str]] = None) -> int:
    raw_args = list(sys.argv[1:] if argv is None else argv)
    for forbidden_flag in ("--lake-dir", "--model-json", "--holdout-shards"):
        if any(a == forbidden_flag or a.startswith(f"{forbidden_flag}=") for a in raw_args):
            print(
                f"ERROR: {forbidden_flag} is forbidden; raw holdout evaluation belongs exclusively in proerror77/monday (AGENTS.md Authority).",
                file=sys.stderr,
            )
            return 2

    parser = argparse.ArgumentParser(
        description="Consume and verify an authoritative proerror77/monday EvaluationReport JSON (zero raw holdout shard reads).",
    )
    parser.add_argument(
        "--authoritative-report",
        default="-",
        help="Path to authoritative proerror77/monday report JSON, or '-' to read from stdin.",
    )
    args = parser.parse_args(raw_args)

    try:
        if args.authoritative_report == "-":
            raw_text = sys.stdin.read()
        else:
            with open(args.authoritative_report, "r", encoding="utf-8") as fh:
                raw_text = fh.read()
        if not raw_text.strip():
            raise ValueError("Missing authoritative Monday report JSON input")
        report = json.loads(raw_text)
        projection = consume_authoritative_monday_report(report)
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    print(json.dumps(projection, sort_keys=True, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
