#!/usr/bin/env python3
"""
MondayV3 P4 Gate-1 Pure-Code & Synthetic Equal-Budget Researcher Self-Improvement Runner.

HARD REDLINES:
- GATE 1 ONLY: Strictly deterministic IN-MEMORY synthetic task generator.
- ZERO real market data reads, ZERO external network downloads, ZERO local workstation paths.
- Next-round execution resolves the active ResearcherVersion dynamically over live HTTP
  (`ResolveActiveResearcherVersion` + `QueryResearcherImprovementStatus`) with NO hardcoded
  version flag, verifies `configDigest`, runs strictly under the resolved `policySpecJson`,
  and records the resulting `ResearchTrajectory` back to MondayV3.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
from pathlib import Path
import sys
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional, Sequence, Tuple

PROTOCOL_PATH = Path(__file__).resolve().parent / "p4-equal-budget-protocol.v1.json"
SHA256_HEX_CHARS = frozenset("0123456789abcdef")
MIN_PURGE_HOURS = 24.0


def _normalize_canonical_value(obj: Any) -> Any:
    """Normalize JSON structures recursively without corrupting IEEE-754 float formatting (e.g., 1e21)."""
    if isinstance(obj, bool) or obj is None:
        return obj
    if isinstance(obj, float):
        if not math.isfinite(obj):
            raise ValueError(f"non_finite_canonical_json_number:{obj!r}")
        return obj
    if isinstance(obj, int):
        if abs(obj) >= 10**21:
            return float(obj)
        return obj
    if isinstance(obj, list):
        return [_normalize_canonical_value(v) for v in obj]
    if isinstance(obj, dict):
        return {k: _normalize_canonical_value(obj[k]) for k in sorted(obj.keys())}
    return obj


def _format_canonical_float(val: float) -> str:
    """
    Exact ECMA-262 Number::toString(x, 10) for finite IEEE-754 doubles,
    matching V8 / Node JSON.stringify bit-for-bit across all ranges (subnormals, 1e-7,
    1e-6, 1e16, 1e20, 1e21, -0.0, etc.) without zero-padded exponents.
    """
    if not math.isfinite(val):
        raise ValueError(f"non_finite_canonical_json_number:{val!r}")
    if val == 0.0:
        return "0"
    sign = "-" if val < 0 else ""
    abs_v = abs(val)
    raw = repr(abs_v).lower()
    if "e" in raw:
        mant, exp_str = raw.split("e", 1)
        exp = int(exp_str)
    else:
        mant = raw
        exp = 0
    if "." in mant:
        int_part, frac_part = mant.split(".", 1)
        raw_digits = int_part + frac_part
        exp -= len(frac_part)
    else:
        raw_digits = mant
    stripped_leading = raw_digits.lstrip("0")
    if not stripped_leading:
        return "0"
    stripped_trailing = stripped_leading.rstrip("0")
    exp += len(stripped_leading) - len(stripped_trailing)
    digits = stripped_trailing
    k = len(digits)
    n = exp + k  # abs_v == 0.<digits> * 10^n

    if k <= n <= 21:
        return sign + digits + ("0" * (n - k))
    if 0 < n <= 21:
        return sign + digits[:n] + "." + digits[n:]
    if -6 < n <= 0:
        return sign + "0." + ("0" * (-n)) + digits
    e = n - 1
    exp_sign = "+" if e >= 0 else "-"
    if k == 1:
        return f"{sign}{digits}e{exp_sign}{abs(e)}"
    return f"{sign}{digits[0]}.{digits[1:]}e{exp_sign}{abs(e)}"


def canonical_json(obj: Any) -> str:
    """RFC-style deterministic canonical JSON matching MondayV3 canonicalJsonBoundary bit-for-bit."""
    norm = _normalize_canonical_value(obj)

    def _encode(v: Any) -> str:
        if v is None or isinstance(v, (bool, str)):
            return json.dumps(v, ensure_ascii=False)
        if isinstance(v, float):
            return _format_canonical_float(v)
        if isinstance(v, int):
            return str(v)
        if isinstance(v, list):
            return "[" + ",".join(_encode(item) for item in v) + "]"
        if isinstance(v, dict):
            return "{" + ",".join(
                json.dumps(k, ensure_ascii=False) + ":" + _encode(v[k])
                for k in sorted(v.keys())
            ) + "}"
        return json.dumps(v, ensure_ascii=False)

    return _encode(norm)


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def is_sha256_hex(val: Any) -> bool:
    return isinstance(val, str) and len(val) == 64 and all(ch in SHA256_HEX_CHARS for ch in val)


def parse_iso_utc(raw: Any) -> datetime:
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"invalid_iso_timestamp:{raw!r}")
    s = raw.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        raise ValueError(f"timestamp_missing_timezone:{raw!r}")
    return dt.astimezone(timezone.utc)


def format_iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def round6(val: float) -> float:
    r = round(float(val), 6)
    return 0.0 if r == 0.0 else r


def load_frozen_protocol(path: Path = PROTOCOL_PATH) -> Tuple[Dict[str, Any], str]:
    raw_text = path.read_text(encoding="utf-8")
    protocol = json.loads(raw_text)
    if protocol.get("schema") != "monday.v3.p4_equal_budget_protocol.v1":
        raise ValueError("unexpected_protocol_schema")
    if protocol.get("realDataExecutionAuthorized") is not False:
        raise ValueError("gate1_forbids_real_data_execution")
    digest = sha256_hex(canonical_json(protocol))
    return protocol, digest


def verify_frozen_protocol_digest(protocol: Dict[str, Any], expected_digest: str) -> bool:
    if not is_sha256_hex(expected_digest):
        return False
    return sha256_hex(canonical_json(protocol)) == expected_digest


def verify_cost_accounting_identity(cost: Dict[str, Any], expected_net_bps: Optional[float] = None) -> Tuple[bool, Optional[str]]:
    if not isinstance(cost, dict):
        return False, "cost_accounting_not_object"
    if cost.get("grossAccountingBasis") != "pre_all_costs":
        return False, "must_be_pre_all_costs"
    required = ("grossReturnBps", "feeBps", "slippageBps", "totalCostBps", "netReturnBps", "residualBps")
    nums: Dict[str, float] = {}
    for k in required:
        v = cost.get(k)
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return False, f"non_numeric_{k}"
        nums[k] = float(v)
    if nums["feeBps"] < 0 or nums["slippageBps"] < 0 or nums["totalCostBps"] < 0:
        return False, "negative_friction_cost"
    if abs((nums["feeBps"] + nums["slippageBps"]) - nums["totalCostBps"]) > 1e-6:
        return False, "total_cost_sum_mismatch"
    computed_residual = (nums["grossReturnBps"] - nums["feeBps"] - nums["slippageBps"]) - nums["netReturnBps"]
    if abs(computed_residual) > 1e-6 or nums["residualBps"] != 0:
        return False, "pre_all_costs_identity_residual_nonzero"
    if expected_net_bps is not None and abs(nums["netReturnBps"] - float(expected_net_bps)) > 1e-6:
        return False, "net_return_bps_mismatch"
    return True, None


def compute_config_digest(policy_spec: Dict[str, Any]) -> str:
    return sha256_hex(canonical_json(policy_spec))


def generate_synthetic_candidate_queue(
    *,
    benchmark_id: str,
    seed: str,
    max_candidates: int = 12,
) -> List[Dict[str, Any]]:
    """
    Deterministic, purely synthetic in-memory candidate queue for Gate-1 contract tests.
    ZERO real market data; every candidate attribute is derived from SHA-256(benchmark_id|seed|idx).
    """
    queue: List[Dict[str, Any]] = []
    for idx in range(max_candidates):
        h = hashlib.sha256(f"{benchmark_id}|{seed}|cand-{idx}".encode("utf-8")).digest()
        # Deterministic archetypes:
        # - known_repeated_failure: mimics previously falsified patterns (e.g., high-turnover fee-eaten or duplicated rank)
        # - duplicate_expr: syntactic/semantic duplicate that a pre-eval dedup filter can eliminate cheaply
        # - weak_noise: fails full-cost hurdle
        # - genuine_signal: positive net return after fees & slippage with orthogonal incremental lift
        bucket = idx % 6
        if bucket in (0, 3):
            archetype = "known_repeated_failure"
            gross_bps = round6(3.5 + (h[0] % 20) * 0.1)
            fee_bps = 6.0
            slippage_bps = 2.0
            ortho_bps = round6(-1.5 - (h[1] % 10) * 0.1)
            cpu_sec = 2.8
            wall_sec = 3.4
        elif bucket == 1:
            archetype = "duplicate_expr"
            gross_bps = round6(5.0 + (h[0] % 15) * 0.1)
            fee_bps = 6.0
            slippage_bps = 2.0
            ortho_bps = round6(-0.4)
            cpu_sec = 2.5
            wall_sec = 3.0
        elif bucket == 4:
            archetype = "weak_noise"
            gross_bps = round6(7.0 + (h[0] % 10) * 0.1)
            fee_bps = 6.0
            slippage_bps = 2.0
            ortho_bps = round6(-0.2)
            cpu_sec = 2.6
            wall_sec = 3.1
        else:
            archetype = "genuine_signal"
            gross_bps = round6(14.0 + (h[0] % 30) * 0.2)
            fee_bps = 6.0
            slippage_bps = 2.0
            ortho_bps = round6(4.0 + (h[1] % 20) * 0.15)
            cpu_sec = 2.7
            wall_sec = 3.2
        queue.append({
            "candidateId": f"synth-cand-{seed}-{idx:02d}",
            "archetype": archetype,
            "grossReturnBps": gross_bps,
            "feeBps": fee_bps,
            "slippageBps": slippage_bps,
            "orthoIncrementalNetBps": ortho_bps,
            "cpuSeconds": cpu_sec,
            "wallSeconds": wall_sec,
        })
    return queue


def execute_synthetic_seed_round(
    *,
    policy_spec: Dict[str, Any],
    protocol: Dict[str, Any],
    benchmark_id: str,
    seed: str,
    prior_cumulative_trials: int,
    researcher_version_ref: str,
    study_ref: str,
    dataset_family: str,
    dataset_source_digest: str,
    dataset_source_uri: str,
    eval_split_ref: str,
    eval_label_range_from: str,
    eval_label_range_to: str,
    eval_label_horizon_hours: float,
    eval_purge_hours: float,
    trajectory_id: str,
    started_at: str,
    completed_at: str,
    known_at: str,
    factory_run_ref: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Executes one deterministic synthetic seed round strictly under `policy_spec` and `protocol.equalBudgetCaps`.
    Returns a complete `RecordResearchTrajectory`-compatible payload.
    """
    caps = protocol["equalBudgetCaps"]
    max_candidates = int(caps["maxCandidatesPerSeed"])
    trials_planned = int(caps["trialsPlannedPerSeed"])
    cpu_cap = float(caps["cpuSecondsCapPerSeed"])
    wall_cap = float(caps["wallClockSecondsCapPerSeed"])

    prune_known_failures = bool(policy_spec.get("pruneKnownFailurePatterns", False))
    pre_eval_dedup = bool(policy_spec.get("preEvalExpressionDedup", False))
    signal_priority_boost = bool(policy_spec.get("prioritizeOrthogonalHypotheses", False))
    penalize_good_signals = bool(policy_spec.get("regressionSabotageBadPolicy", False))

    queue = generate_synthetic_candidate_queue(
        benchmark_id=benchmark_id,
        seed=seed,
        max_candidates=max_candidates,
    )
    if signal_priority_boost:
        queue.sort(key=lambda c: (0 if c["archetype"] == "genuine_signal" else 1, c["candidateId"]))
    elif penalize_good_signals:
        queue.sort(key=lambda c: (0 if c["archetype"] in ("known_repeated_failure", "weak_noise") else 1, c["candidateId"]))

    trials_executed = 0
    valid_count = 0
    falsified_count = 0
    pre_eval_eliminated = 0
    repeated_failure_count = 0
    cpu_used = 0.0
    wall_used = 0.0
    stop_reason = "completed_queue"

    gross_samples: List[float] = []
    fee_samples: List[float] = []
    slip_samples: List[float] = []
    net_samples: List[float] = []
    ortho_samples: List[float] = []

    for cand in queue:
        arch = cand["archetype"]
        # Pre-eval cheap filters driven by researcher policy (check caps BEFORE charging overhead!)
        if (pre_eval_dedup and arch == "duplicate_expr") or (prune_known_failures and arch == "known_repeated_failure"):
            if (cpu_used + 0.15) > cpu_cap:
                stop_reason = "budget_exhausted"
                break
            if (wall_used + 0.2) > wall_cap:
                stop_reason = "wall_timeout"
                break
            pre_eval_eliminated += 1
            cpu_used = round6(cpu_used + 0.15)
            wall_used = round6(wall_used + 0.2)
            continue

        if trials_executed >= trials_planned:
            stop_reason = "budget_exhausted"
            break
        if (cpu_used + cand["cpuSeconds"]) > cpu_cap:
            stop_reason = "budget_exhausted"
            break
        if (wall_used + cand["wallSeconds"]) > wall_cap:
            stop_reason = "wall_timeout"
            break

        trials_executed += 1
        cpu_used = round6(cpu_used + cand["cpuSeconds"])
        wall_used = round6(wall_used + cand["wallSeconds"])

        gross = float(cand["grossReturnBps"])
        fee = float(cand["feeBps"])
        slip = float(cand["slippageBps"])
        ortho = float(cand["orthoIncrementalNetBps"])
        if penalize_good_signals:
            gross = round6(gross - 8.5)
            ortho = round6(ortho - 6.0)
        net = round6(gross - fee - slip)

        gross_samples.append(gross)
        fee_samples.append(fee)
        slip_samples.append(slip)
        net_samples.append(net)
        ortho_samples.append(ortho)

        if net > 0.0 and ortho > 0.0:
            valid_count += 1
        else:
            falsified_count += 1
            if arch == "known_repeated_failure":
                repeated_failure_count += 1

    if trials_executed > 0:
        mean_gross = round6(sum(gross_samples) / trials_executed)
        mean_fee = round6(sum(fee_samples) / trials_executed)
        mean_slip = round6(sum(slip_samples) / trials_executed)
        total_cost = round6(mean_fee + mean_slip)
        mean_net = round6(mean_gross - total_cost)
        mean_ortho = round6(sum(ortho_samples) / trials_executed)
    else:
        mean_gross = 0.0
        mean_fee = 0.0
        mean_slip = 0.0
        total_cost = 0.0
        mean_net = 0.0
        mean_ortho = 0.0

    cost_accounting = {
        "grossAccountingBasis": "pre_all_costs",
        "grossReturnBps": mean_gross,
        "feeBps": mean_fee,
        "slippageBps": mean_slip,
        "totalCostBps": total_cost,
        "netReturnBps": mean_net,
        "residualBps": 0,
    }
    ok_cost, cost_err = verify_cost_accounting_identity(cost_accounting, mean_net)
    if not ok_cost:
        raise ValueError(f"internal_cost_identity_error:{cost_err}")

    protocol_digest = sha256_hex(canonical_json(protocol))
    candidates_evaluated = trials_executed + pre_eval_eliminated

    return {
        "trajectoryId": trajectory_id,
        "title": f"P4 Synthetic Trajectory {researcher_version_ref} ({seed})",
        "studyRef": study_ref,
        "researcherVersionRef": researcher_version_ref,
        **({"factoryRunRef": factory_run_ref} if factory_run_ref else {}),
        "datasetFamily": dataset_family,
        "frozenProtocolDigest": protocol_digest,
        "datasetSourceDigest": dataset_source_digest,
        "datasetSourceUri": dataset_source_uri,
        "evalSplitRef": eval_split_ref,
        "evalLabelRangeFrom": eval_label_range_from,
        "evalLabelRangeTo": eval_label_range_to,
        "evalLabelHorizonHours": float(eval_label_horizon_hours),
        "evalPurgeHours": float(eval_purge_hours),
        "seed": seed,
        "maxCandidates": max_candidates,
        "candidatesEvaluated": candidates_evaluated,
        "trialsPlanned": trials_planned,
        "trialsExecuted": trials_executed,
        "validCount": valid_count,
        "falsifiedCount": falsified_count,
        "preEvalEliminatedCount": pre_eval_eliminated,
        "repeatedFailureCount": repeated_failure_count,
        "cpuSecondsUsed": cpu_used,
        "cpuSecondsCap": cpu_cap,
        "wallClockSecondsUsed": wall_used,
        "wallClockSecondsCap": wall_cap,
        "stopReason": stop_reason,
        "costAccountingJson": canonical_json(cost_accounting),
        "netReturnBps": mean_net,
        "orthogonalizedIncrementalNetBps": mean_ortho,
        "cumulativeTrialsDenominator": int(prior_cumulative_trials) + trials_executed,
        "startedAt": started_at,
        "completedAt": completed_at,
        "knownAt": known_at,
    }


def execute_synthetic_cohort(
    *,
    policy_spec: Dict[str, Any],
    protocol: Dict[str, Any],
    benchmark_id: str,
    prior_cumulative_trials: int = 0,
    researcher_version_ref: str,
    study_ref: str,
    dataset_family: str,
    dataset_source_digest: str,
    dataset_source_uri: str,
    eval_split_ref: str,
    eval_label_range_from: str,
    eval_label_range_to: str,
    eval_label_horizon_hours: float,
    eval_purge_hours: float,
    trajectory_id_prefix: str,
    started_at: str,
    completed_at: str,
    known_at: str,
    seeds: Optional[Sequence[str]] = None,
    factory_run_ref: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """
    Executes a multi-seed synthetic cohort strictly under `policy_spec` and `protocol`,
    threading `cumulativeTrialsDenominator` monotonically across seeds from `prior_cumulative_trials`.
    """
    if isinstance(prior_cumulative_trials, bool) or not isinstance(prior_cumulative_trials, int) or prior_cumulative_trials < 0:
        raise ValueError(f"invalid_prior_cumulative_trials:{prior_cumulative_trials!r}")
    seed_list = list(seeds) if seeds is not None else list(protocol["equalBudgetCaps"]["seeds"])
    out: List[Dict[str, Any]] = []
    running_cum = prior_cumulative_trials
    for idx, seed in enumerate(seed_list):
        traj = execute_synthetic_seed_round(
            policy_spec=policy_spec,
            protocol=protocol,
            benchmark_id=benchmark_id,
            seed=seed,
            prior_cumulative_trials=running_cum,
            researcher_version_ref=researcher_version_ref,
            study_ref=study_ref,
            dataset_family=dataset_family,
            dataset_source_digest=dataset_source_digest,
            dataset_source_uri=dataset_source_uri,
            eval_split_ref=eval_split_ref,
            eval_label_range_from=eval_label_range_from,
            eval_label_range_to=eval_label_range_to,
            eval_label_horizon_hours=eval_label_horizon_hours,
            eval_purge_hours=eval_purge_hours,
            trajectory_id=f"{trajectory_id_prefix}-s{idx + 1}",
            started_at=started_at,
            completed_at=completed_at,
            known_at=known_at,
            factory_run_ref=factory_run_ref,
        )
        running_cum = int(traj["cumulativeTrialsDenominator"])
        out.append(traj)
    return out


def validate_trajectory_stop_reason_and_budget(
    traj: Dict[str, Any],
    protocol: Dict[str, Any],
) -> Tuple[bool, Optional[str]]:
    caps = protocol["equalBudgetCaps"]
    task = protocol["taskBinding"]
    stop_contract = caps["stopReasonCompletenessContract"]
    cap_tol = float(stop_contract.get("capToleranceSeconds", 0.25))

    expected_digest = sha256_hex(canonical_json(protocol))
    if str(traj.get("frozenProtocolDigest", "")).strip().lower() != expected_digest:
        return False, "unregistered_or_mismatched_protocol_digest"
    if traj.get("seed") not in caps["seeds"]:
        return False, f"unregistered_seed:{traj.get('seed')}"
    if traj.get("datasetFamily") not in task["allowedDatasetFamilies"]:
        return False, f"unregistered_dataset_family:{traj.get('datasetFamily')}"
    if float(traj.get("evalLabelHorizonHours", -1)) != float(task["evalLabelHorizonHours"]):
        return False, "eval_label_horizon_mismatch_protocol"
    if float(traj.get("evalPurgeHours", -1)) < float(task["minEvalPurgeHours"]):
        return False, "eval_purge_hours_below_protocol_floor"

    max_cand = int(traj.get("maxCandidates", -1))
    cand_eval = int(traj.get("candidatesEvaluated", -1))
    trials_plan = int(traj.get("trialsPlanned", -1))
    trials_exec = int(traj.get("trialsExecuted", -1))
    valid_cnt = int(traj.get("validCount", -1))
    fals_cnt = int(traj.get("falsifiedCount", -1))
    pre_eval = int(traj.get("preEvalEliminatedCount", -1))
    rep_fail = int(traj.get("repeatedFailureCount", -1))
    cpu_used = float(traj.get("cpuSecondsUsed", -1.0))
    cpu_cap = float(traj.get("cpuSecondsCap", -1.0))
    wall_used = float(traj.get("wallClockSecondsUsed", -1.0))
    wall_cap = float(traj.get("wallClockSecondsCap", -1.0))
    stop_reason = str(traj.get("stopReason", ""))

    if max_cand != int(caps["maxCandidatesPerSeed"]):
        return False, "max_candidates_mismatch_protocol"
    if trials_plan != int(caps["trialsPlannedPerSeed"]):
        return False, "trials_planned_mismatch_protocol"
    if abs(cpu_cap - float(caps["cpuSecondsCapPerSeed"])) > 1e-9:
        return False, "cpu_cap_mismatch_protocol"
    if abs(wall_cap - float(caps["wallClockSecondsCapPerSeed"])) > 1e-9:
        return False, "wall_cap_mismatch_protocol"
    if cpu_used < 0 or cpu_used > cpu_cap + 1e-9:
        return False, "cpu_used_exceeds_cap"
    if wall_used < 0 or wall_used > wall_cap + 1e-9:
        return False, "wall_used_exceeds_cap"
    if valid_cnt + fals_cnt != trials_exec:
        return False, "funnel_conservation_violation"
    if trials_exec > trials_plan:
        return False, "trials_executed_exceeds_planned"
    if cand_eval != trials_exec + pre_eval or cand_eval < trials_exec or cand_eval > max_cand:
        return False, "candidates_evaluated_out_of_bounds"
    if rep_fail > (fals_cnt + pre_eval):
        return False, "repeated_failure_exceeds_eliminations"
    if stop_reason not in caps["allowedStopReasons"]:
        return False, f"invalid_stop_reason:{stop_reason}"

    if stop_reason == "completed_queue":
        if trials_exec < 1 or (trials_exec != trials_plan and cand_eval != max_cand):
            return False, "partial_completion_forged_completed_queue"
    elif stop_reason == "budget_exhausted":
        if trials_exec < 1 or (trials_exec != trials_plan and cpu_used < (cpu_cap - cap_tol - 1e-9)):
            return False, "unsubstantiated_budget_exhausted"
    elif stop_reason == "wall_timeout":
        if trials_exec < 1 or wall_used < (wall_cap - cap_tol - 1e-9):
            return False, "unsubstantiated_wall_timeout"
    return True, None


def recompute_efficiency_metrics(
    trajectories: Sequence[Dict[str, Any]],
    protocol: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    if not trajectories:
        raise ValueError("empty_trajectories")
    seen_seeds = set()
    total_trials = 0
    total_valid = 0
    total_falsified = 0
    total_pre_eval = 0
    total_repeated = 0
    total_cpu = 0.0
    total_wall = 0.0
    sum_net = 0.0
    sum_ortho = 0.0
    max_cum = 0
    incomplete_or_failed = 0
    min_from: Optional[datetime] = None
    max_to: Optional[datetime] = None
    common_split: Optional[str] = None
    common_proto: Optional[str] = None
    common_max_cand: Optional[int] = None
    common_trials_plan: Optional[int] = None
    common_cpu_cap: Optional[float] = None
    common_wall_cap: Optional[float] = None
    cum_entries: List[Dict[str, Any]] = []

    for t in trajectories:
        seed = str(t["seed"]).strip()
        if not seed or seed in seen_seeds:
            raise ValueError(f"duplicate_or_missing_seed:{seed}")
        seen_seeds.add(seed)
        trials_exec = t["trialsExecuted"]
        cum_trials = t["cumulativeTrialsDenominator"]
        if (
            isinstance(trials_exec, bool)
            or not isinstance(trials_exec, int)
            or trials_exec < 0
            or isinstance(cum_trials, bool)
            or not isinstance(cum_trials, int)
            or cum_trials < trials_exec
        ):
            raise ValueError("invalid_cumulative_trials_denominator")
        if int(t["validCount"]) + int(t["falsifiedCount"]) != trials_exec:
            raise ValueError("funnel_conservation_violation")
        cost = json.loads(t["costAccountingJson"])
        ok_cost, cost_err = verify_cost_accounting_identity(cost, t["netReturnBps"])
        if not ok_cost:
            raise ValueError(f"cost_identity_violation:{cost_err}")
        split_ref = str(t.get("evalSplitRef", "")).strip()
        proto_dig = str(t.get("frozenProtocolDigest", "")).strip().lower()
        max_c = int(t.get("maxCandidates", 0))
        tp = int(t.get("trialsPlanned", 0))
        cc = float(t.get("cpuSecondsCap", 0.0))
        wc = float(t.get("wallClockSecondsCap", 0.0))
        if common_split is None:
            common_split = split_ref
            common_proto = proto_dig
            common_max_cand = max_c
            common_trials_plan = tp
            common_cpu_cap = cc
            common_wall_cap = wc
        else:
            if common_split != split_ref:
                raise ValueError("mismatched_eval_split_ref")
            if common_proto != proto_dig:
                raise ValueError("mismatched_protocol_digest")
            if (common_max_cand != max_c or common_trials_plan != tp
                    or abs(common_cpu_cap - cc) > 1e-9 or abs(common_wall_cap - wc) > 1e-9):
                raise ValueError("mismatched_budget_caps")

        is_failed = t.get("stopReason") == "fail_closed_gate_error" or trials_exec < 1
        if protocol is not None:
            ok_bs, _ = validate_trajectory_stop_reason_and_budget(t, protocol)
            if not ok_bs:
                is_failed = True
        if is_failed:
            incomplete_or_failed += 1

        total_trials += trials_exec
        total_valid += int(t["validCount"])
        total_falsified += int(t["falsifiedCount"])
        total_pre_eval += int(t["preEvalEliminatedCount"])
        total_repeated += int(t["repeatedFailureCount"])
        total_cpu += float(t["cpuSecondsUsed"])
        total_wall += float(t["wallClockSecondsUsed"])
        sum_net += float(t["netReturnBps"])
        sum_ortho += float(t["orthogonalizedIncrementalNetBps"])
        max_cum = max(max_cum, cum_trials)
        f_dt = parse_iso_utc(t["evalLabelRangeFrom"])
        t_dt = parse_iso_utc(t["evalLabelRangeTo"])
        s_dt = parse_iso_utc(t["startedAt"])
        c_dt = parse_iso_utc(t["completedAt"])
        k_dt = parse_iso_utc(t["knownAt"])
        if c_dt < s_dt or k_dt < c_dt:
            raise ValueError("invalid_trajectory_timestamps")
        cum_entries.append({
            "seed": seed,
            "trialsExec": trials_exec,
            "priorTrials": cum_trials - trials_exec,
            "cumTrials": cum_trials,
            "startedDt": s_dt,
            "completedDt": c_dt,
        })
        if min_from is None or f_dt < min_from:
            min_from = f_dt
        if max_to is None or t_dt > max_to:
            max_to = t_dt

    # Mirror MondayV3 cross-seed cumulative trials accounting: disjoint intervals, chronological monotonicity, lower bound.
    by_interval = sorted(cum_entries, key=lambda e: (e["priorTrials"], e["cumTrials"], e["startedDt"]))
    for i in range(1, len(by_interval)):
        if by_interval[i]["priorTrials"] < by_interval[i - 1]["cumTrials"]:
            raise ValueError("cumulative_trials_overlap_or_reset")
    for i, a in enumerate(cum_entries):
        for j, b in enumerate(cum_entries):
            if i == j:
                continue
            if b["startedDt"] >= a["completedDt"]:
                if b["priorTrials"] < a["cumTrials"] or b["cumTrials"] < a["cumTrials"]:
                    raise ValueError("cumulative_trials_chronological_regression")
            elif b["startedDt"] > a["startedDt"] and b["completedDt"] > a["completedDt"]:
                if b["cumTrials"] < a["cumTrials"]:
                    raise ValueError("cumulative_trials_chronological_regression")
    min_prior = by_interval[0]["priorTrials"]
    if max_cum < min_prior + total_trials or max_cum < total_trials:
        raise ValueError("cumulative_trials_below_total_executed")

    n_seeds = len(trajectories)
    total_elims = total_falsified + total_pre_eval
    total_seen = total_trials + total_pre_eval
    return {
        "seedCount": n_seeds,
        "evalSplitRef": common_split,
        "frozenProtocolDigest": common_proto,
        "maxCandidatesPerSeed": common_max_cand,
        "trialsPlannedPerSeed": common_trials_plan,
        "cpuSecondsCapPerSeed": common_cpu_cap,
        "wallClockSecondsCapPerSeed": common_wall_cap,
        "incompleteOrFailedSeedCount": incomplete_or_failed,
        "totalTrialsExecuted": total_trials,
        "validYieldPerTrial": round6(total_valid / total_trials) if total_trials > 0 else 0.0,
        "validYieldPerCpuSec": round6(total_valid / total_cpu) if total_cpu > 0 else 0.0,
        "repeatedFailureRate": round6(total_repeated / total_elims) if total_elims > 0 else 0.0,
        "preEvalWasteRate": round6(total_pre_eval / total_seen) if total_seen > 0 else 0.0,
        "meanNetReturnBps": round6(sum_net / n_seeds),
        "meanOrthogonalizedIncrementalNetBps": round6(sum_ortho / n_seeds),
        "totalCpuSeconds": round6(total_cpu),
        "totalWallClockSeconds": round6(total_wall),
        "cumulativeTrialsDenominator": max_cum,
        "evalCoverageFrom": format_iso_utc(min_from),  # type: ignore[arg-type]
        "evalCoverageTo": format_iso_utc(max_to),  # type: ignore[arg-type]
    }


def verify_equal_budget_parity(
    baseline_trajectories: Sequence[Dict[str, Any]],
    candidate_trajectories: Sequence[Dict[str, Any]],
    protocol: Optional[Dict[str, Any]] = None,
) -> Tuple[bool, Optional[str]]:
    if not baseline_trajectories or len(baseline_trajectories) != len(candidate_trajectories):
        return False, "trajectory_count_mismatch"
    base_by_seed = {t["seed"]: t for t in baseline_trajectories}
    cand_by_seed = {t["seed"]: t for t in candidate_trajectories}
    if len(base_by_seed) != len(baseline_trajectories) or len(cand_by_seed) != len(candidate_trajectories):
        return False, "duplicate_seed_detected"
    if set(base_by_seed.keys()) != set(cand_by_seed.keys()):
        return False, "seed_set_mismatch"
    if protocol is not None:
        required_seeds = set(protocol["equalBudgetCaps"]["seeds"])
        if set(base_by_seed.keys()) != required_seeds:
            return False, "incomplete_or_unregistered_seed_set"
        for t in (*baseline_trajectories, *candidate_trajectories):
            ok_bs, err_bs = validate_trajectory_stop_reason_and_budget(t, protocol)
            if not ok_bs:
                return False, f"protocol_binding_violation:{t.get('seed')}:{err_bs}"
    for seed, b in base_by_seed.items():
        c = cand_by_seed[seed]
        for k in (
            "frozenProtocolDigest",
            "maxCandidates",
            "trialsPlanned",
            "cpuSecondsCap",
            "wallClockSecondsCap",
            "datasetSourceDigest",
            "evalSplitRef",
            "evalLabelRangeFrom",
            "evalLabelRangeTo",
            "evalLabelHorizonHours",
            "evalPurgeHours",
        ):
            if b.get(k) != c.get(k):
                return False, f"unequal_budget_or_window:{seed}:{k}"
        if b["trialsExecuted"] > b["trialsPlanned"] or c["trialsExecuted"] > c["trialsPlanned"]:
            return False, f"trials_cap_exceeded:{seed}"
        if b["cpuSecondsUsed"] > b["cpuSecondsCap"] or c["cpuSecondsUsed"] > c["cpuSecondsCap"]:
            return False, f"cpu_cap_exceeded:{seed}"
        if b["wallClockSecondsUsed"] > b["wallClockSecondsCap"] or c["wallClockSecondsUsed"] > c["wallClockSecondsCap"]:
            return False, f"wall_cap_exceeded:{seed}"
    return True, None


def audit_overlap_and_causality(
    *,
    candidate_feedback_lineage: Optional[Dict[str, Any]],
    eval_coverage_from: str,
    eval_coverage_to: str,
    eval_label_horizon_hours: float,
    eval_purge_hours: float,
    dataset_source_digest: str,
    decided_at: str,
    protected_windows: Sequence[Dict[str, Any]] = (),
    prior_same_source_intervals: Sequence[Dict[str, Any]] = (),
    referenced_items_known_at: Sequence[Tuple[str, str]] = (),
    forbidden_monolithic_digests: Sequence[str] = (),
) -> Dict[str, Any]:
    """
    Mirrors MondayV3 `evaluateP4OverlapAndCausality` fail-closed semantics in Python.
    """
    if not isinstance(candidate_feedback_lineage, dict):
        return {"ok": False, "reason": "missing_independence_evidence", "overlaps": [], "futureKnowledgeLeaks": []}
    if not is_sha256_hex(dataset_source_digest) or dataset_source_digest in set(forbidden_monolithic_digests):
        return {"ok": False, "reason": "missing_independence_evidence", "overlaps": [], "futureKnowledgeLeaks": []}
    if not candidate_feedback_lineage.get("datasetFamily"):
        return {"ok": False, "reason": "missing_independence_evidence", "overlaps": [], "futureKnowledgeLeaks": []}
    if eval_label_horizon_hours <= 0 or eval_purge_hours < MIN_PURGE_HOURS:
        return {"ok": False, "reason": "missing_independence_evidence", "overlaps": [], "futureKnowledgeLeaks": []}

    has_lineage = any(
        bool(candidate_feedback_lineage.get(k))
        for k in ("studyRefs", "factoryRunRefs", "evaluationReportRefs", "directiveRefs", "consumedIntervals")
    )
    if not candidate_feedback_lineage.get("isBaselineZeroPriorFeedback") and not has_lineage:
        return {"ok": False, "reason": "missing_independence_evidence", "overlaps": [], "futureKnowledgeLeaks": []}
    if has_lineage and not candidate_feedback_lineage.get("latestFeedbackKnownAt"):
        return {"ok": False, "reason": "missing_independence_evidence", "overlaps": [], "futureKnowledgeLeaks": []}

    eval_from = parse_iso_utc(eval_coverage_from)
    eval_to = parse_iso_utc(eval_coverage_to)
    decided = parse_iso_utc(decided_at)
    if eval_from >= eval_to:
        return {"ok": False, "reason": "missing_independence_evidence", "overlaps": [], "futureKnowledgeLeaks": []}

    eval_eff_end = eval_to + timedelta(hours=float(eval_label_horizon_hours))
    eval_purge = timedelta(hours=max(MIN_PURGE_HOURS, float(eval_purge_hours)))

    overlaps: List[Dict[str, Any]] = []
    future_leaks: List[Dict[str, Any]] = []

    def check_overlap(a_start: datetime, a_end: datetime, b_start: datetime, b_end: datetime, purge: timedelta) -> bool:
        return a_start < (b_end + purge) and b_start < (a_end + purge)

    # 1. Protected windows
    for w in protected_windows:
        w_start = parse_iso_utc(w["rangeFrom"])
        w_end = parse_iso_utc(w["rangeTo"])
        w_purge = timedelta(seconds=max(int(eval_purge.total_seconds()), int(w.get("purgeGapSeconds", 0))))
        if check_overlap(eval_from, eval_eff_end, w_start, w_end, w_purge):
            overlaps.append({"source": "protected_window_boundary", "windowId": w.get("windowId", "unknown")})

    # 2. Latest feedback knownAt causality
    lfk = candidate_feedback_lineage.get("latestFeedbackKnownAt")
    if lfk:
        lfk_dt = parse_iso_utc(lfk)
        if lfk_dt > eval_from or lfk_dt > decided:
            future_leaks.append({"refId": "latestFeedbackKnownAt", "knownAt": lfk, "evalCoverageFrom": eval_coverage_from})

    # 3. Consumed intervals in feedback lineage
    for idx, iv in enumerate(candidate_feedback_lineage.get("consumedIntervals", [])):
        iv_from = parse_iso_utc(iv["rangeFrom"])
        iv_to = parse_iso_utc(iv["rangeTo"])
        iv_known = parse_iso_utc(iv["knownAt"])
        if iv_known > eval_from or iv_known > decided:
            future_leaks.append({"refId": f"consumedIntervals[{idx}]", "knownAt": iv["knownAt"], "evalCoverageFrom": eval_coverage_from})
        if iv.get("datasetSourceDigest") == dataset_source_digest:
            iv_eff_end = iv_to + timedelta(hours=float(iv["labelHorizonHours"]))
            iv_purge = timedelta(hours=max(MIN_PURGE_HOURS, float(iv.get("purgeHours", MIN_PURGE_HOURS))))
            if check_overlap(eval_from, eval_eff_end, iv_from, iv_eff_end, max(eval_purge, iv_purge)):
                overlaps.append({"source": "feedback_lineage_consumed_interval", "index": idx, "rangeFrom": iv["rangeFrom"], "rangeTo": iv["rangeTo"]})

    # 4. Prior same-source intervals (e.g., prior FactorFactoryRuns / EvaluationReports)
    for idx, piv in enumerate(prior_same_source_intervals):
        if piv.get("datasetSourceDigest") != dataset_source_digest:
            continue
        p_from = parse_iso_utc(piv["rangeFrom"])
        p_to = parse_iso_utc(piv["rangeTo"])
        p_eff_end = p_to + timedelta(hours=float(piv.get("labelHorizonHours", 0.0)))
        p_purge = timedelta(hours=max(MIN_PURGE_HOURS, float(piv.get("purgeHours", MIN_PURGE_HOURS))))
        if check_overlap(eval_from, eval_eff_end, p_from, p_eff_end, max(eval_purge, p_purge)):
            overlaps.append({"source": "prior_same_source_interval", "refId": piv.get("refId", f"prior[{idx}]")})

    # 5. Referenced directives / studies / runs / reports causality
    for ref_id, k_iso in referenced_items_known_at:
        k_dt = parse_iso_utc(k_iso)
        if k_dt > eval_from or k_dt > decided:
            future_leaks.append({"refId": ref_id, "knownAt": k_iso, "evalCoverageFrom": eval_coverage_from})

    if overlaps:
        return {"ok": False, "reason": "eval_window_overlaps_prior_or_feedback_lineage", "overlaps": overlaps, "futureKnowledgeLeaks": future_leaks}
    if future_leaks:
        return {"ok": False, "reason": "future_knowledge_leak_in_candidate_lineage", "overlaps": overlaps, "futureKnowledgeLeaks": future_leaks}
    return {"ok": True, "reason": None, "overlaps": [], "futureKnowledgeLeaks": []}


def evaluate_adoption_thresholds(
    baseline_eff: Dict[str, Any],
    candidate_eff: Dict[str, Any],
    protocol: Dict[str, Any],
) -> Tuple[bool, List[str]]:
    th = protocol["independentEvaluatorThresholds"]
    required_seeds = len(protocol["equalBudgetCaps"]["seeds"])
    failures: List[str] = []
    base_seeds = int(baseline_eff.get("seedCount", 0))
    cand_seeds = int(candidate_eff.get("seedCount", 0))
    base_trials = int(baseline_eff.get("totalTrialsExecuted", 0))
    cand_trials = int(candidate_eff.get("totalTrialsExecuted", 0))
    base_inc = int(baseline_eff.get("incompleteOrFailedSeedCount", 0))
    cand_inc = int(candidate_eff.get("incompleteOrFailedSeedCount", 0))
    base_net = float(baseline_eff["meanNetReturnBps"])
    cand_net = float(candidate_eff["meanNetReturnBps"])
    base_ortho = float(baseline_eff["meanOrthogonalizedIncrementalNetBps"])
    cand_ortho = float(candidate_eff["meanOrthogonalizedIncrementalNetBps"])
    base_rep = float(baseline_eff["repeatedFailureRate"])
    cand_rep = float(candidate_eff["repeatedFailureRate"])
    cand_yield = float(candidate_eff["validYieldPerTrial"])
    base_wall = float(baseline_eff["totalWallClockSeconds"])
    cand_wall = float(candidate_eff["totalWallClockSeconds"])

    if base_seeds != required_seeds or cand_seeds != required_seeds:
        failures.append(f"incomplete_seed_count:base={base_seeds},cand={cand_seeds},required={required_seeds}")
    if base_inc > 0 or cand_inc > 0:
        failures.append(f"incomplete_or_failed_seeds_forbidden_on_adopt:base={base_inc},cand={cand_inc}")
    if base_trials < base_seeds or cand_trials < cand_seeds:
        failures.append(f"insufficient_executed_trials:base={base_trials}/{base_seeds},cand={cand_trials}/{cand_seeds}")
    if not (cand_yield > 0.0):
        failures.append(f"candidate_valid_yield_non_positive:{cand_yield}")
    if not (cand_net > float(th["minAbsoluteNetReturnBps"])):
        failures.append(f"candidate_net_return_not_strictly_positive:{cand_net}")
    if (cand_net - base_net) < (float(th["minNetLiftBps"]) - 1e-9):
        failures.append(f"insufficient_net_lift_bps:{round6(cand_net - base_net)}<{th['minNetLiftBps']}")
    if cand_ortho < (base_ortho - 1e-9):
        failures.append(f"orthogonalized_incremental_net_regressed:{cand_ortho}<{base_ortho}")
    max_rep_by_ratio = float(th["maxRepeatedFailureRateRatioVsBaseline"]) * base_rep
    if cand_rep > (max_rep_by_ratio + 1e-9):
        failures.append(f"repeated_failure_rate_not_halved:{cand_rep}>{round6(max_rep_by_ratio)}")
    if cand_rep > (float(th["maxRepeatedFailureRateAbs"]) + 1e-9):
        failures.append(f"repeated_failure_rate_exceeds_abs_cap:{cand_rep}>{th['maxRepeatedFailureRateAbs']}")
    if not (base_wall > 0.0):
        failures.append(f"baseline_wall_clock_non_positive:{base_wall}")
    elif (cand_wall / base_wall) > (float(th["maxWallClockRatio"]) + 1e-9):
        failures.append(f"wall_clock_ratio_exceeded:{round6(cand_wall / base_wall)}>{th['maxWallClockRatio']}")
    return (len(failures) == 0), failures


def _http_json(
    url: str,
    payload: Dict[str, Any],
    token: str,
) -> Dict[str, Any]:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
        },
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8"))


def run_live_next_round(
    *,
    foundry_url: str,
    token: str,
    organization: str,
    ontology: str,
    family: str,
    as_of: str,
    study_ref: str,
    dataset_family: str,
    benchmark_id: str,
    dataset_source_digest: str,
    dataset_source_uri: str,
    eval_split_ref: str,
    eval_label_range_from: str,
    eval_label_range_to: str,
    eval_label_horizon_hours: float,
    eval_purge_hours: float,
    seed: str,
    prior_cumulative_trials: int,
    trajectory_id: str,
    started_at: str,
    completed_at: str,
    known_at: str,
) -> Dict[str, Any]:
    """
    Live next-round execution entrypoint with ZERO hardcoded version flag!
    Queries `ResolveActiveResearcherVersion` & `QueryResearcherImprovementStatus` over live HTTP,
    verifies `configDigest`, executes under the resolved `policySpecJson`, and records
    `ResearchTrajectory` back to MondayV3.
    """
    protocol, protocol_digest = load_frozen_protocol()
    base = foundry_url.rstrip("/")

    # 1. Resolve active ResearcherVersion dynamically from live MondayV3
    resolved = _http_json(
        f"{base}/ontology/functions",
        {
            "function": "ResolveActiveResearcherVersion",
            "input": {"family": family, "asOf": as_of, "datasetFamily": dataset_family},
            "ontology": ontology,
        },
        token=token,
    )
    active = resolved.get("value", resolved)
    version_id = active["versionId"]
    policy_spec = json.loads(active["policySpecJson"])
    expected_digest = compute_config_digest(policy_spec)
    if expected_digest != active["configDigest"]:
        raise ValueError(f"config_digest_mismatch:{expected_digest}!={active['configDigest']}")

    # 2. Query improvement status for next-round audit parity
    status_resp = _http_json(
        f"{base}/ontology/functions",
        {
            "function": "QueryResearcherImprovementStatus",
            "input": {"family": family, "asOf": as_of, "studyId": study_ref, "datasetFamily": dataset_family},
            "ontology": ontology,
        },
        token=token,
    )
    status = status_resp.get("value", status_resp)
    if status.get("nextRoundPolicyDigest") != active["configDigest"]:
        raise ValueError("status_and_resolver_policy_digest_mismatch")
    status_active_id = (status.get("activeVersion") or {}).get("versionId")
    if status_active_id != version_id:
        raise ValueError(f"status_and_resolver_version_id_mismatch:{status_active_id}!={version_id}")

    # Carry forward prior cumulative trials monotonically from live QueryResearcherImprovementStatus
    # so subsequent live rounds never reset the cumulativeTrialsDenominator below recorded history.
    observed_prior_cum = 0
    for rec in status.get("trajectories") or ():
        val = rec.get("cumulativeTrialsDenominator")
        if isinstance(val, int) and not isinstance(val, bool) and val > observed_prior_cum:
            observed_prior_cum = val
    for rec in status.get("efficiencies") or ():
        val = rec.get("cumulativeTrialsDenominator")
        if isinstance(val, int) and not isinstance(val, bool) and val > observed_prior_cum:
            observed_prior_cum = val
    effective_prior_cum = max(int(prior_cumulative_trials), observed_prior_cum)

    # 3. Execute synthetic seed round strictly under resolved policy_spec
    trajectory = execute_synthetic_seed_round(
        policy_spec=policy_spec,
        protocol=protocol,
        benchmark_id=benchmark_id,
        seed=seed,
        prior_cumulative_trials=effective_prior_cum,
        researcher_version_ref=version_id,
        study_ref=study_ref,
        dataset_family=dataset_family,
        dataset_source_digest=dataset_source_digest,
        dataset_source_uri=dataset_source_uri,
        eval_split_ref=eval_split_ref,
        eval_label_range_from=eval_label_range_from,
        eval_label_range_to=eval_label_range_to,
        eval_label_horizon_hours=eval_label_horizon_hours,
        eval_purge_hours=eval_purge_hours,
        trajectory_id=trajectory_id,
        started_at=started_at,
        completed_at=completed_at,
        known_at=known_at,
    )

    # 4. Record ResearchTrajectory back to live MondayV3
    action_resp = _http_json(
        f"{base}/ontology/actions",
        {
            "action": "RecordResearchTrajectory",
            "requestId": f"req-{trajectory_id}",
            "organization": organization,
            "ontology": ontology,
            "input": trajectory,
        },
        token=token,
    )
    return {
        "schema": "monday.v3.p4_next_round_result.v1",
        "frozenProtocolDigest": protocol_digest,
        "resolvedVersionId": version_id,
        "resolvedConfigDigest": active["configDigest"],
        "policyStrategyMode": policy_spec.get("strategyMode", "unknown"),
        "trajectory": trajectory,
        "actionResponse": action_resp,
    }


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="MondayV3 P4 Gate-1 Synthetic Researcher Loop")
    parser.add_argument("--mode", choices=["protocol-digest", "run-seed-stdin", "run-live-next-round"], required=True)
    parser.add_argument("--foundry-url")
    parser.add_argument("--token")
    parser.add_argument("--organization", default="monday")
    parser.add_argument("--ontology", default="MondayV3")
    parser.add_argument("--family")
    parser.add_argument("--as-of")
    parser.add_argument("--study-ref")
    parser.add_argument("--dataset-family")
    parser.add_argument("--benchmark-id", default="p4-synth-benchmark-v1")
    parser.add_argument("--dataset-source-digest")
    parser.add_argument("--dataset-source-uri")
    parser.add_argument("--eval-split-ref")
    parser.add_argument("--eval-label-range-from")
    parser.add_argument("--eval-label-range-to")
    parser.add_argument("--eval-label-horizon-hours", type=float, default=24.0)
    parser.add_argument("--eval-purge-hours", type=float, default=24.0)
    parser.add_argument("--seed", default="p4-synth-seed-101")
    parser.add_argument("--prior-cumulative-trials", type=int, default=0)
    parser.add_argument("--trajectory-id")
    parser.add_argument("--started-at")
    parser.add_argument("--completed-at")
    parser.add_argument("--known-at")
    args = parser.parse_args(argv)

    if args.mode == "protocol-digest":
        protocol, digest = load_frozen_protocol()
        print(json.dumps({"schema": protocol["schema"], "frozenProtocolDigest": digest}))
        return 0

    if args.mode == "run-seed-stdin":
        protocol, digest = load_frozen_protocol()
        req = json.loads(sys.stdin.read())
        traj = execute_synthetic_seed_round(
            policy_spec=req["policySpec"],
            protocol=protocol,
            benchmark_id=req["benchmarkId"],
            seed=req["seed"],
            prior_cumulative_trials=int(req.get("priorCumulativeTrials", 0)),
            researcher_version_ref=req["researcherVersionRef"],
            study_ref=req["studyRef"],
            dataset_family=req["datasetFamily"],
            dataset_source_digest=req["datasetSourceDigest"],
            dataset_source_uri=req["datasetSourceUri"],
            eval_split_ref=req["evalSplitRef"],
            eval_label_range_from=req["evalLabelRangeFrom"],
            eval_label_range_to=req["evalLabelRangeTo"],
            eval_label_horizon_hours=float(req["evalLabelHorizonHours"]),
            eval_purge_hours=float(req["evalPurgeHours"]),
            trajectory_id=req["trajectoryId"],
            started_at=req["startedAt"],
            completed_at=req["completedAt"],
            known_at=req["knownAt"],
            factory_run_ref=req.get("factoryRunRef"),
        )
        print(json.dumps({"frozenProtocolDigest": digest, "trajectory": traj}))
        return 0

    if args.mode == "run-live-next-round":
        res = run_live_next_round(
            foundry_url=args.foundry_url,
            token=args.token,
            organization=args.organization,
            ontology=args.ontology,
            family=args.family,
            as_of=args.as_of,
            study_ref=args.study_ref,
            dataset_family=args.dataset_family,
            benchmark_id=args.benchmark_id,
            dataset_source_digest=args.dataset_source_digest,
            dataset_source_uri=args.dataset_source_uri,
            eval_split_ref=args.eval_split_ref,
            eval_label_range_from=args.eval_label_range_from,
            eval_label_range_to=args.eval_label_range_to,
            eval_label_horizon_hours=args.eval_label_horizon_hours,
            eval_purge_hours=args.eval_purge_hours,
            seed=args.seed,
            prior_cumulative_trials=args.prior_cumulative_trials,
            trajectory_id=args.trajectory_id,
            started_at=args.started_at,
            completed_at=args.completed_at,
            known_at=args.known_at,
        )
        print(json.dumps(res))
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
