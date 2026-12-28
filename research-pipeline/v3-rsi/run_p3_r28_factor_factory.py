#!/usr/bin/env python3
"""MondayV3 P3 Budgeted Local-CPU R28 Automated Factor Factory Runner.

Strictly obeys pre-registered frozen rules (`p3-r28-factory-rules.v1.json`) and consumes ONLY
the authorized Item #212 `availableAt`-compliant non-sealed Bybit 1h shard (`ab8290ad...`,
`NHOUR = 2184`, `open_ts <= 2026-08-30T23:00:00Z`, `availableAt <= 2026-08-31T00:00:00Z`,
exact 24.0h post-label-close purge before `2026-09-01T00:00:00Z`).

Executes the governed 7-stage funnel on local CPU (zero GPU, zero paid cloud resources):
  1. Bounded candidate generation (`<= maxCandidatesGenerated`),
  2. Causal PIT prefix-invariance (`f(X[:t]) == f(X)[:t]`, `max_abs_diff == 0.0`) & finite coverage (`>= 99.5%`),
  3. Stage 1 canonical logical-definition & immutability SHA-256 deduplication against all 26 R28 factors + prior queue,
  4. Stage 2 `train`-ONLY cross-sectional Spearman rank-correlation deduplication (`max |rho| < 0.85`, zero `inner_dev` peeking),
  5. `pre_all_costs` 6bp net backtest + `train`-fitted orthogonalized incremental value vs 26-factor R28 baseline on `inner_dev`
     (bounded by `maxInnerDevEvaluations` and `maxCpuSeconds`),
  6. Cumulative multiple-testing adjustment (`N_cumulative = prior + evaluated`, never omitting failed evaluations,
     Bailey & Lopez de Prado 2014 skew/kurtosis-adjusted DSR + conservative Benjamini-Hochberg FDR q-value),
  7. Governed admission classification (`pending_independent_review` or `falsified_retained` ONLY — NEVER auto-promoted;
     honestly accepting `0` passing candidates when none clear all gates) + preserved Item #212 negative model baselines.
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import math
import re
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

HERE = Path(__file__).resolve().parent
RESEARCH_PIPELINE_DIR = HERE.parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
if str(RESEARCH_PIPELINE_DIR) not in sys.path:
    sys.path.insert(0, str(RESEARCH_PIPELINE_DIR))

from export_r28_nonsealed_shard import (
    BAR_DURATION_MS,
    DEFAULT_EARLIEST_PROTECTED_UTC,
    HOUR_MS,
    MAX_BAR_AVAILABLE_AT_UTC,
    REQUIRED_PANEL_ARRAYS,
    SYMBOLS_36,
    ms_to_utc_iso,
    parse_utc_iso_to_ms,
    validate_readback_npz,
)
from pipeline_worker_r28_xs_dl_foundry import (
    BTC_IDX,
    HORIZONS,
    _average_ranks,
    _log_ret,
    _rolling_max_2d,
    _rolling_mean_2d,
    _rolling_min_2d,
    _rolling_std_2d,
    _rolling_sum_2d,
    build_causal_xs_features_and_targets,
    build_dollar_neutral_target_weights,
    compute_xs_ic_metrics,
    cross_sectional_robust_z,
)
from r28_factor_lineage import (
    DEFAULT_WORKER_PATH,
    canonical_json,
    compute_ndarray_digest,
    load_r28_factor_inventory,
    resolve_code_provenance,
    sha256_file_hex,
    sha256_hex_json,
)
from run_r28_local_cpu_real_proof import (
    DEFAULT_SPLIT_SPEC,
    compute_pre_all_costs_backtest_accounting,
    validate_available_at_split_isolation,
)

DEFAULT_RULES_PATH = HERE / "p3-r28-factory-rules.v1.json"
EULER_GAMMA = 0.5772156649015329
_STD_NORM = statistics.NormalDist(0.0, 1.0)
_COMMIT_SHA40_RE = re.compile(r"^[0-9a-f]{40}$")


def _resolve_runner_code_provenance(
    runner_file: Path,
    *,
    declared_code_commit_sha: Optional[str] = None,
) -> Dict[str, Any]:
    """Resolve and cryptographically verify runner code provenance.

    Supports `--declared-code-commit-sha <40-hex>`:
      - When omitted or equal to clean `HEAD`, delegates directly to `resolve_code_provenance`.
      - When a clean proof-only commit sits above `<declared_code_commit_sha>`, verifies that:
          (a) the working tree and runner file are 100% clean at `HEAD`,
          (b) `<declared_code_commit_sha>` is a real git commit and an ancestor of `HEAD`, and
          (c) `git cat-file -p <declared_code_commit_sha>:research-pipeline/v3-rsi/run_p3_r28_factor_factory.py`
              has the exact same SHA-256 as the on-disk runner file.
        Fails closed (`codeProvenanceStatus = "unverified"`) on any mismatch!
    """
    expected_rel = "research-pipeline/v3-rsi/run_p3_r28_factor_factory.py"
    decl_norm = (
        str(declared_code_commit_sha).strip().lower()
        if (declared_code_commit_sha is not None and str(declared_code_commit_sha).strip())
        else None
    )
    prov = resolve_code_provenance(
        runner_file,
        declared_code_commit_sha=decl_norm,
        expected_tracked_rel_path=expected_rel,
    )
    prov.pop("resolvedCodePath", None)
    if decl_norm is None or prov.get("codeProvenanceStatus") == "verified":
        return prov

    # Allow verified clean ancestor execution commit ONLY if the ONLY mismatch reason was
    # `declared_commit_mismatch_head` and `<decl_norm>` is a verified ancestor with byte-identical blob.
    if (
        _COMMIT_SHA40_RE.match(decl_norm)
        and prov.get("unverifiedReasons") == ["declared_commit_mismatch_head"]
        and prov.get("gitDirty") is False
        and prov.get("sourceDirty") is False
        and prov.get("codeDigest")
        and prov.get("gitHeadSha")
    ):
        repo_root = RESEARCH_PIPELINE_DIR.parent.resolve()
        anc = subprocess.run(
            ["git", "merge-base", "--is-ancestor", decl_norm, str(prov["gitHeadSha"])],
            cwd=str(repo_root),
            capture_output=True,
            check=False,
        )
        cat = subprocess.run(
            ["git", "cat-file", "-p", f"{decl_norm}:{expected_rel}"],
            cwd=str(repo_root),
            capture_output=True,
            check=False,
        )
        if anc.returncode == 0 and cat.returncode == 0:
            decl_blob_sha = hashlib.sha256(cat.stdout).hexdigest()
            if decl_blob_sha == str(prov["codeDigest"]).lower():
                prov["codeCommitSha"] = decl_norm
                prov["declaredCodeCommitSha"] = decl_norm
                prov["verifiedCommitBlobSha256"] = decl_blob_sha
                prov["codeProvenanceStatus"] = "verified"
                prov["unverifiedReasons"] = []
    return prov


def load_and_verify_frozen_rules(rules_path: Path = DEFAULT_RULES_PATH) -> Dict[str, Any]:
    """Load pre-registered P3 evaluation rules and cryptographically verify canonical frozenRulesDigest."""
    raw = json.loads(rules_path.read_text(encoding="utf-8"))
    if raw.get("schema") != "monday.v3.p3_r28_factor_factory_rules.v1":
        raise ValueError(f"Unsupported P3 rules schema: {raw.get('schema')}")
    claimed_digest = str(raw.get("frozenRulesDigest", "")).strip().lower()
    if len(claimed_digest) != 64:
        raise ValueError("Missing or malformed frozenRulesDigest in P3 rules file")
    without_digest = {k: v for k, v in raw.items() if k != "frozenRulesDigest"}
    computed_digest = sha256_hex_json(without_digest)
    if computed_digest != claimed_digest or computed_digest != "e22037f158cd6fde1741b22c7b72088dd342d18d70988cb991d3b9481181c892":
        raise ValueError(
            f"Frozen P3 evaluation rules digest mismatch: expected={claimed_digest}, computed={computed_digest}"
        )
    return raw


def compute_canonical_factor_definition_digest(
    *,
    family: str,
    factor_category: str,
    definition_spec: Mapping[str, Any],
) -> str:
    """Exact Python mirror of JS `computeCanonicalFactorDefinitionDigest`."""
    return sha256_hex_json({
        "family": str(family).strip(),
        "factorCategory": str(factor_category).strip(),
        "definitionSpec": dict(definition_spec),
    })


def compute_factor_version_immutability_digest(
    *,
    factor_ref: str,
    expression_kind: str,
    expression_ast: Optional[Mapping[str, Any]],
    transform_config: Mapping[str, Any],
    horizon_mapping: Mapping[str, Any],
    dataset_family: str,
    split_ref: str,
    code_repo: str,
    code_commit_sha: str,
    code_path: str,
    code_digest: str,
    params_digest: str,
    feature_matrix_ref: str,
    feature_matrix_digest: str,
) -> str:
    """Exact Python mirror of JS `computeFactorVersionImmutabilityDigest`."""
    return sha256_hex_json({
        "factorRef": str(factor_ref).strip(),
        "expressionKind": str(expression_kind).strip(),
        "expressionAst": dict(expression_ast) if expression_ast is not None else None,
        "transformConfig": dict(transform_config),
        "horizonMapping": dict(horizon_mapping),
        "datasetFamily": str(dataset_family).strip(),
        "splitRef": str(split_ref).strip(),
        "codeRepo": str(code_repo).strip(),
        "codeCommitSha": str(code_commit_sha).strip().lower(),
        "codePath": str(code_path).strip(),
        "codeDigest": str(code_digest).strip().lower(),
        "paramsDigest": str(params_digest).strip().lower(),
        "featureMatrixRef": str(feature_matrix_ref).strip(),
        "featureMatrixDigest": str(feature_matrix_digest).strip().lower(),
    })


def _clip_ast(expr: Dict[str, Any], lo: int | float, hi: int | float) -> Dict[str, Any]:
    hi_c = {"Terminal": {"Constant": str(hi)}}
    lo_c = {"Terminal": {"Constant": str(lo)}}
    upper = {
        "Call": {
            "operator": "IfElse",
            "args": [
                {"Call": {"operator": "GreaterThan", "args": [expr, hi_c]}},
                hi_c,
                expr,
            ],
        }
    }
    return {
        "Call": {
            "operator": "IfElse",
            "args": [
                {"Call": {"operator": "LessThan", "args": [upper, lo_c]}},
                lo_c,
                upper,
            ],
        }
    }


def _prem_bps_ast() -> Dict[str, Any]:
    return _clip_ast(
        {
            "Call": {
                "operator": "Mul",
                "args": [
                    {"Terminal": {"Field": "premium"}},
                    {"Terminal": {"Constant": "10000"}},
                ],
            }
        },
        -150,
        150,
    )


def _fb_bps_ast() -> Dict[str, Any]:
    return {
        "Call": {
            "operator": "Mul",
            "args": [
                {"Terminal": {"Field": "funding_bar"}},
                {"Terminal": {"Constant": "10000"}},
            ],
        }
    }


def _build_default_candidate_queue() -> List[Dict[str, Any]]:
    """Pre-defined deterministic R28 candidate queue combining 3 governance stress probes + 7 causal novel hypotheses."""

    def _compute_probe_noncausal(panel: Mapping[str, np.ndarray]) -> np.ndarray:
        # Intentional +1h future close lookahead probe: MUST fail Stage 2 PIT causal prefix-invariance!
        c = panel["close"]
        ns, nb = c.shape
        out = np.zeros((ns, nb), dtype=np.float64)
        if nb > 4:
            out[:, 3:-1] = np.clip(
                1e4 * np.log(np.maximum(c[:, 4:], 1e-12) / np.maximum(c[:, :-4], 1e-12)),
                -1500.0,
                1500.0,
            )
            if nb >= 4:
                out[:, -1] = _log_ret(c, 4, 1500.0)[:, -1]
        return out

    def _compute_probe_exact_dup_prem_diff24(panel: Mapping[str, np.ndarray]) -> np.ndarray:
        prem_bps = np.clip(panel["premium"] * 1e4, -150.0, 150.0)
        return prem_bps - _rolling_mean_2d(prem_bps, 24)

    def _compute_probe_collinear_ret_23h(panel: Mapping[str, np.ndarray]) -> np.ndarray:
        return _log_ret(panel["close"], 23, 2500.0)

    def _compute_fund_vel_24h_vs_72h(panel: Mapping[str, np.ndarray]) -> np.ndarray:
        fb_bps = panel["funding_bar"] * 1e4
        return np.clip(_rolling_mean_2d(fb_bps, 24) - _rolling_mean_2d(fb_bps, 72), -50.0, 50.0)

    def _compute_prem_zscore_72h(panel: Mapping[str, np.ndarray]) -> np.ndarray:
        prem_bps = np.clip(panel["premium"] * 1e4, -150.0, 150.0)
        m72 = _rolling_mean_2d(prem_bps, 72)
        s72 = _rolling_std_2d(prem_bps, 72)
        return np.clip((prem_bps - m72) / np.maximum(s72, 1e-2), -6.0, 6.0)

    def _compute_oi_accel_12h_72h(panel: Mapping[str, np.ndarray]) -> np.ndarray:
        oi = np.maximum(panel["open_interest"], 0.0)
        oi_r12 = _log_ret(oi, 12, 2000.0)
        oi_r72 = _log_ret(oi, 72, 3500.0)
        return np.clip(oi_r12 - (oi_r72 / 6.0), -2000.0, 2000.0)

    def _compute_prem_minus_fund_carry_24h(panel: Mapping[str, np.ndarray]) -> np.ndarray:
        prem_bps = np.clip(panel["premium"] * 1e4, -150.0, 150.0)
        fb_bps = panel["funding_bar"] * 1e4
        return np.clip(_rolling_mean_2d(prem_bps, 24) - 8.0 * _rolling_mean_2d(fb_bps, 24), -150.0, 150.0)

    def _compute_vol_scaled_oi_x_ret_12h(panel: Mapping[str, np.ndarray]) -> np.ndarray:
        c = panel["close"]
        oi = np.maximum(panel["open_interest"], 0.0)
        r1 = _log_ret(c, 1, 1000.0)
        r12 = _log_ret(c, 12, 2000.0)
        oi_r12 = _log_ret(oi, 12, 2000.0)
        rv72_sq = _rolling_mean_2d(r1 * r1, 72) + 100.0
        interaction = np.sign(oi_r12) * np.log1p(np.abs(oi_r12)) * np.sign(r12) * np.log1p(np.abs(r12))
        return interaction / np.sqrt(rv72_sq)

    def _compute_tv_weighted_ret_asym_24h(panel: Mapping[str, np.ndarray]) -> np.ndarray:
        c = panel["close"]
        tv = np.maximum(panel["turnover"], 0.0)
        r1 = _log_ret(c, 1, 1000.0)
        rv72 = np.sqrt(_rolling_mean_2d(r1 * r1, 72) + 1e-6)
        num = _rolling_sum_2d(tv * r1, 24)
        den = _rolling_sum_2d(tv, 24) * np.maximum(rv72, 10.0) + 1.0
        return np.clip(num / den, -6.0, 6.0)

    def _compute_range_compression_oi_build_24h(panel: Mapping[str, np.ndarray]) -> np.ndarray:
        c = panel["close"]
        h = panel["high"]
        lo = panel["low"]
        oi = np.maximum(panel["open_interest"], 0.0)
        r1 = _log_ret(c, 1, 1000.0)
        rv72 = np.sqrt(_rolling_mean_2d(r1 * r1, 72) + 1e-6)
        hl_1h = np.clip(1e4 * (h - lo) / np.maximum(c, 1e-12), 0.0, 2000.0)
        hl_24_ratio = np.maximum(_rolling_mean_2d(hl_1h, 24) / np.maximum(rv72, 10.0), 0.25)
        oi_r24_pos = np.maximum(_log_ret(oi, 24, 2500.0), 0.0)
        return np.log1p(oi_r24_pos) / hl_24_ratio

    prem_ast = _prem_bps_ast()
    fb_ast = _fb_bps_ast()

    return [
        {
            "candidateId": "cand_01_probe_noncausal_fwd_ret_4h",
            "candidateRole": "governance_stress_probe",
            "canonicalSlug": "r28_p3_probe_noncausal_fwd_ret_4h",
            "category": "price_momentum",
            "expressionKind": "python_panel_transform",
            "hypothesis": "Governance stress probe containing +1h forward close lookahead; must be deterministically eliminated by Stage 2 PIT causal prefix-invariance gate.",
            "definitionSpec": {
                "inputs": ["close"],
                "formula": "clip(1e4 * log(close[t+1] / close[t-3]), -1500, 1500)",
                "lookbackHours": 4,
                "variable": "probe_fwd_r4",
                "unit": "bps",
            },
            "expressionAst": {
                "descriptorKind": "python_panel_transform",
                "operator": "probe_noncausal_forward_log_ret",
                "inputs": ["close"],
                "lookbackHours": 4,
            },
            "lookbackHours": 4,
            "computeRawFn": _compute_probe_noncausal,
        },
        {
            "candidateId": "cand_02_probe_exact_dup_prem_diff_24h",
            "candidateRole": "governance_stress_probe",
            "canonicalSlug": "r28_p3_probe_dup_prem_diff_24h",
            "category": "basis_premium",
            "expressionKind": "rust_factor_ast",
            "hypothesis": "Governance stress probe with identical logical definition to audited R28 baseline r28_prem_diff_24h; must be eliminated at Stage 1 exact canonical digest deduplication.",
            # Exact match to buildR28FactorPayload(rawBySlug['r28_prem_diff_24h'])!
            "definitionSpec": {
                "inputs": ["premium"],
                "formula": "prem_bps - rolling_mean(prem_bps, 24)",
                "lookbackHours": 24,
                "variable": "prem_diff24",
                "unit": "dimensionless",
            },
            "expressionAst": {
                "Call": {
                    "operator": "Sub",
                    "args": [
                        prem_ast,
                        {"Call": {"operator": "Mean", "args": [prem_ast, {"Terminal": {"Constant": "24"}}]}},
                    ],
                }
            },
            "lookbackHours": 24,
            "computeRawFn": _compute_probe_exact_dup_prem_diff24,
        },
        {
            "candidateId": "cand_03_probe_collinear_ret_23h",
            "candidateRole": "governance_stress_probe",
            "canonicalSlug": "r28_p3_probe_collinear_ret_23h",
            "category": "price_momentum",
            "expressionKind": "rust_factor_ast",
            "hypothesis": "Governance stress probe measuring 23h clipped log return; distinct AST digest from 24h return but near-collinear on train (|rho| >= 0.85), must be eliminated at Stage 2 train-only correlation dedup.",
            "definitionSpec": {
                "inputs": ["close"],
                "formula": "clip(1e4 * log(close[t] / close[t-23]), -2500, 2500)",
                "lookbackHours": 23,
                "variable": "r23_probe",
                "unit": "bps",
            },
            "expressionAst": _clip_ast(
                {
                    "Call": {
                        "operator": "Mul",
                        "args": [
                            {"Terminal": {"Constant": "10000"}},
                            {
                                "Call": {
                                    "operator": "Delta",
                                    "args": [
                                        {"Call": {"operator": "Log", "args": [{"Terminal": {"Field": "close"}}]}},
                                        {"Terminal": {"Constant": "23"}},
                                    ],
                                }
                            },
                        ],
                    }
                },
                -2500,
                2500,
            ),
            "lookbackHours": 23,
            "computeRawFn": _compute_probe_collinear_ret_23h,
        },
        {
            "candidateId": "cand_04_fund_vel_24h_vs_72h",
            "candidateRole": "novel_economic_hypothesis",
            "canonicalSlug": "r28_p3_fund_vel_24h_vs_72h",
            "category": "funding_carry",
            "expressionKind": "rust_factor_ast",
            "hypothesis": "24h minus 72h mean realized funding rate velocity captures short-horizon funding crowding acceleration and carry mean-reversion across perpetuals.",
            "definitionSpec": {
                "inputs": ["funding_bar"],
                "formula": "clip(rolling_mean(funding_bar * 1e4, 24) - rolling_mean(funding_bar * 1e4, 72), -50.0, 50.0)",
                "lookbackHours": 72,
                "variable": "fund_vel_24_72",
                "unit": "bps",
            },
            "expressionAst": _clip_ast(
                {
                    "Call": {
                        "operator": "Sub",
                        "args": [
                            {"Call": {"operator": "Mean", "args": [fb_ast, {"Terminal": {"Constant": "24"}}]}},
                            {"Call": {"operator": "Mean", "args": [fb_ast, {"Terminal": {"Constant": "72"}}]}},
                        ],
                    }
                },
                -50,
                50,
            ),
            "lookbackHours": 72,
            "computeRawFn": _compute_fund_vel_24h_vs_72h,
        },
        {
            "candidateId": "cand_05_prem_zscore_72h",
            "candidateRole": "novel_economic_hypothesis",
            "canonicalSlug": "r28_p3_prem_zscore_72h",
            "category": "basis_premium",
            "expressionKind": "rust_factor_ast",
            "hypothesis": "72h self-normalized perpetual mark-index premium z-score isolates local basis dislocations adjusted for contract-specific basis volatility.",
            "definitionSpec": {
                "inputs": ["premium"],
                "formula": "clip((prem_bps - rolling_mean(prem_bps, 72)) / max(rolling_std(prem_bps, 72), 1e-2), -6.0, 6.0)",
                "lookbackHours": 72,
                "variable": "prem_z72",
                "unit": "dimensionless",
            },
            "expressionAst": _clip_ast(
                {
                    "Call": {
                        "operator": "ZScore",
                        "args": [prem_ast, {"Terminal": {"Constant": "72"}}],
                    }
                },
                -6,
                6,
            ),
            "lookbackHours": 72,
            "computeRawFn": _compute_prem_zscore_72h,
        },
        {
            "candidateId": "cand_06_oi_accel_12h_72h",
            "candidateRole": "novel_economic_hypothesis",
            "canonicalSlug": "r28_p3_oi_accel_12h_72h",
            "category": "open_interest",
            "expressionKind": "rust_factor_ast",
            "hypothesis": "12h open-interest growth minus 1/6th of 72h open-interest growth isolates sudden speculative leverage surges above baseline 3-day positioning drift.",
            "definitionSpec": {
                "inputs": ["open_interest"],
                "formula": "clip(oi_ret_12h - oi_ret_72h / 6.0, -2000.0, 2000.0)",
                "lookbackHours": 72,
                "variable": "oi_accel_12_72",
                "unit": "bps",
            },
            "expressionAst": _clip_ast(
                {
                    "Call": {
                        "operator": "Sub",
                        "args": [
                            {
                                "Call": {
                                    "operator": "Mul",
                                    "args": [
                                        {"Terminal": {"Constant": "10000"}},
                                        {
                                            "Call": {
                                                "operator": "Delta",
                                                "args": [
                                                    {"Call": {"operator": "Log", "args": [{"Terminal": {"Field": "open_interest"}}]}},
                                                    {"Terminal": {"Constant": "12"}},
                                                ],
                                            }
                                        },
                                    ],
                                }
                            },
                            {
                                "Call": {
                                    "operator": "Div",
                                    "args": [
                                        {
                                            "Call": {
                                                "operator": "Mul",
                                                "args": [
                                                    {"Terminal": {"Constant": "10000"}},
                                                    {
                                                        "Call": {
                                                            "operator": "Delta",
                                                            "args": [
                                                                {"Call": {"operator": "Log", "args": [{"Terminal": {"Field": "open_interest"}}]}},
                                                                {"Terminal": {"Constant": "72"}},
                                                            ],
                                                        }
                                                    },
                                                ],
                                            }
                                        },
                                        {"Terminal": {"Constant": "6"}},
                                    ],
                                }
                            },
                        ],
                    }
                },
                -2000,
                2000,
            ),
            "lookbackHours": 72,
            "computeRawFn": _compute_oi_accel_12h_72h,
        },
        {
            "candidateId": "cand_07_prem_minus_fund_carry_24h",
            "candidateRole": "novel_economic_hypothesis",
            "canonicalSlug": "r28_p3_prem_minus_fund_carry_24h",
            "category": "basis_premium",
            "expressionKind": "rust_factor_ast",
            "hypothesis": "24h mean mark-index premium minus 8x hourly realized funding measures persistent unarbitraged basis wedge ahead of next settlement convergence.",
            "definitionSpec": {
                "inputs": ["premium", "funding_bar"],
                "formula": "clip(rolling_mean(prem_bps, 24) - 8.0 * rolling_mean(funding_bar * 1e4, 24), -150.0, 150.0)",
                "lookbackHours": 24,
                "variable": "prem_fund_wedge24",
                "unit": "bps",
            },
            "expressionAst": _clip_ast(
                {
                    "Call": {
                        "operator": "Sub",
                        "args": [
                            {"Call": {"operator": "Mean", "args": [prem_ast, {"Terminal": {"Constant": "24"}}]}},
                            {
                                "Call": {
                                    "operator": "Mul",
                                    "args": [
                                        {"Terminal": {"Constant": "8"}},
                                        {"Call": {"operator": "Mean", "args": [fb_ast, {"Terminal": {"Constant": "24"}}]}},
                                    ],
                                }
                            },
                        ],
                    }
                },
                -150,
                150,
            ),
            "lookbackHours": 24,
            "computeRawFn": _compute_prem_minus_fund_carry_24h,
        },
        {
            "candidateId": "cand_08_vol_scaled_oi_x_ret_12h",
            "candidateRole": "novel_economic_hypothesis",
            "canonicalSlug": "r28_p3_vol_scaled_oi_x_ret_12h",
            "category": "open_interest",
            "expressionKind": "python_panel_transform",
            "hypothesis": "12h signed log-OI x log-price interaction scaled inversely by 72h realized volatility isolates steady leverage-backed trend continuation from noisy liquidation spikes.",
            "definitionSpec": {
                "inputs": ["open_interest", "close"],
                "formula": "sign(oi_r12) * log1p(|oi_r12|) * sign(r12) * log1p(|r12|) / sqrt(rolling_mean(r1^2, 72) + 100.0)",
                "lookbackHours": 72,
                "variable": "vol_oi_x_ret12",
                "unit": "dimensionless",
            },
            "expressionAst": {
                "descriptorKind": "python_panel_transform",
                "operator": "vol_scaled_signed_log_oi_ret_interaction",
                "inputs": ["open_interest", "close"],
                "lookbackHours": [12, 72],
            },
            "lookbackHours": 72,
            "computeRawFn": _compute_vol_scaled_oi_x_ret_12h,
        },
        {
            "candidateId": "cand_09_tv_weighted_ret_asym_24h",
            "candidateRole": "novel_economic_hypothesis",
            "canonicalSlug": "r28_p3_tv_weighted_ret_asym_24h",
            "category": "liquidity_microstructure",
            "expressionKind": "python_panel_transform",
            "hypothesis": "24h turnover-weighted hourly return normalized by 24h total turnover and 72h realized volatility captures volume-confirmed directional orderflow conviction.",
            "definitionSpec": {
                "inputs": ["turnover", "close"],
                "formula": "clip(rolling_sum(turnover * r1, 24) / (rolling_sum(turnover, 24) * max(rv72, 10.0) + 1.0), -6.0, 6.0)",
                "lookbackHours": 72,
                "variable": "tv_wt_ret_asym24",
                "unit": "dimensionless",
            },
            "expressionAst": {
                "descriptorKind": "python_panel_transform",
                "operator": "turnover_weighted_return_asymmetry",
                "inputs": ["turnover", "close"],
                "lookbackHours": [24, 72],
            },
            "lookbackHours": 72,
            "computeRawFn": _compute_tv_weighted_ret_asym_24h,
        },
        {
            "candidateId": "cand_10_range_compression_oi_build_24h",
            "candidateRole": "novel_economic_hypothesis",
            "canonicalSlug": "r28_p3_range_compression_oi_build_24h",
            "category": "volatility",
            "expressionKind": "python_panel_transform",
            "hypothesis": "Positive 24h open-interest buildup divided by normalized 24h intrabar high-low range ratio detects coiled leverage accumulation under compressed price ranges.",
            "definitionSpec": {
                "inputs": ["open_interest", "high", "low", "close"],
                "formula": "log1p(max(oi_r24, 0.0)) / max(rolling_mean(hl_range_1h, 24) / max(rv72, 10.0), 0.25)",
                "lookbackHours": 72,
                "variable": "coiled_oi_range24",
                "unit": "dimensionless",
            },
            "expressionAst": {
                "descriptorKind": "python_panel_transform",
                "operator": "range_compression_oi_accumulation",
                "inputs": ["open_interest", "high", "low", "close"],
                "lookbackHours": [24, 72],
            },
            "lookbackHours": 72,
            "computeRawFn": _compute_range_compression_oi_build_24h,
        },
    ]


def compute_mean_xs_spearman_corr(
    cand_slice: np.ndarray,
    ref_slice: np.ndarray,
    *,
    step: int = 4,
) -> float:
    """Compute mean cross-sectional tie-aware Spearman rank correlation STRICTLY on the supplied slice."""
    ns, length = cand_slice.shape
    corrs: List[float] = []
    for t in range(0, length, step):
        x = cand_slice[:, t].astype(np.float64)
        y = ref_slice[:, t].astype(np.float64)
        m = np.isfinite(x) & np.isfinite(y)
        if int(m.sum()) < 10:
            continue
        rx = _average_ranks(x[m])
        ry = _average_ranks(y[m])
        rx -= rx.mean()
        ry -= ry.mean()
        den = math.sqrt(float((rx @ rx) * (ry @ ry)))
        corrs.append(float((rx @ ry) / den) if den > 1e-12 else 0.0)
    return float(np.mean(corrs)) if corrs else 0.0


def extract_rebalance_period_returns(
    alpha_slice: np.ndarray,
    rv72_slice: np.ndarray,
    close_slice: np.ndarray,
    funding_bar_slice: np.ndarray,
    *,
    rebal_hours: int = 8,
    smooth: float = 0.35,
    fee_rt_bps: float = 6.0,
    deadband: float = 0.005,
    max_weight: float = 0.12,
) -> np.ndarray:
    """Extract non-overlapping 8h rebalance-period net returns matching `simulate_xs_portfolio` identically."""
    ns, L = alpha_slice.shape
    if L < 2:
        return np.zeros(0, dtype=np.float64)
    fee_one_way = 0.5 * fee_rt_bps * 1e-4
    qty = np.zeros(ns, dtype=np.float64)
    equity = 1.0
    hourly_rets = np.zeros(L - 1, dtype=np.float64)

    for t in range(L - 1):
        prev_eq = max(equity, 1e-6)
        c0 = close_slice[:, t]
        c1 = close_slice[:, t + 1]
        valid_c0 = (c0 > 0.0) & np.isfinite(c0)
        notional = np.where(valid_c0, qty * c0, 0.0)
        w_cur = notional / prev_eq
        fee_usd = 0.0

        if t % rebal_hours == 0:
            w_tgt = build_dollar_neutral_target_weights(alpha_slice[:, t], rv72_slice[:, t], max_weight=max_weight)
            w_prop = (1.0 - smooth) * w_cur + smooth * w_tgt
            delta = w_prop - w_cur
            w_new = np.where(np.abs(delta) < deadband, w_cur, w_prop)
            net_imb = float(np.sum(w_new))
            if abs(net_imb) > 1e-9:
                active = np.abs(w_new) > 1e-9
                if np.any(active):
                    w_new[active] -= net_imb / float(np.sum(active))
            w_new = np.clip(w_new, -max_weight, max_weight)
            pos = w_new > 0.0
            neg = w_new < 0.0
            if np.any(pos) and np.any(neg):
                sp, sn = float(w_new[pos].sum()), float(-w_new[neg].sum())
                leg = min(sp, sn, 0.5)
                if leg > 1e-9:
                    w_new[pos] *= leg / sp
                    w_new[neg] *= leg / sn
                else:
                    w_new[:] = 0.0
            else:
                w_new[:] = 0.0
            tgt_notional = np.where(valid_c0, w_new * prev_eq, 0.0)
            trade_usd = float(np.sum(np.abs(tgt_notional - notional)))
            fee_usd += fee_one_way * trade_usd
            qty = np.where(valid_c0, tgt_notional / np.maximum(c0, 1e-12), 0.0)

        valid_px = valid_c0 & (c1 > 0.0) & np.isfinite(c1)
        px_diff = np.where(valid_px, c1 - c0, 0.0)
        end_notional = np.where(valid_px, qty * c1, np.where(valid_c0, qty * c0, 0.0))
        fb_next = np.nan_to_num(funding_bar_slice[:, t + 1], nan=0.0)
        price_pnl_usd = float(np.dot(qty, px_diff))
        fund_pnl_usd = float(-np.dot(end_notional, fb_next))
        if t == L - 2:
            close_usd = float(np.sum(np.abs(end_notional)))
            fee_usd += fee_one_way * close_usd

        bar_pnl_usd = price_pnl_usd + fund_pnl_usd - fee_usd
        hourly_rets[t] = bar_pnl_usd / prev_eq
        equity = max(1e-6, equity + bar_pnl_usd)

    period_rets: List[float] = []
    for start in range(0, L - 1, rebal_hours):
        chunk = hourly_rets[start:min(start + rebal_hours, L - 1)]
        comp = float(np.prod(1.0 + chunk) - 1.0)
        period_rets.append(comp)
    return np.asarray(period_rets, dtype=np.float64)


def compute_deflated_sharpe_and_p_value(
    period_rets: np.ndarray,
    *,
    cumulative_trials: int,
    periods_per_year: float = 1095.0,
) -> Dict[str, float]:
    """Compute Bailey & Lopez de Prado (2014) skew/kurtosis-adjusted DSR and 1-sided p-value."""
    n = int(len(period_rets))
    if n < 4:
        return {
            "nPeriods": n,
            "perPeriodSharpe": 0.0,
            "annualizedRebalanceSharpe": 0.0,
            "tStat": 0.0,
            "skewness": 0.0,
            "kurtosis": 3.0,
            "luckBarTStat": 0.0,
            "expectedMaxPerPeriodSharpeNull": 0.0,
            "expectedMaxAnnualSharpeNull": 0.0,
            "deflatedSharpeRatio": 0.0,
            "oneSidedPValue": 1.0,
        }

    mean_r = float(np.mean(period_rets))
    std_r = float(np.std(period_rets, ddof=1))
    if std_r <= 1e-12:
        return {
            "nPeriods": n,
            "perPeriodSharpe": 0.0,
            "annualizedRebalanceSharpe": 0.0,
            "tStat": 0.0,
            "skewness": 0.0,
            "kurtosis": 3.0,
            "luckBarTStat": 0.0,
            "expectedMaxPerPeriodSharpeNull": 0.0,
            "expectedMaxAnnualSharpeNull": 0.0,
            "deflatedSharpeRatio": 0.0,
            "oneSidedPValue": 1.0,
        }

    z_scores = (period_rets - mean_r) / std_r
    skew = float(np.mean(z_scores ** 3))
    kurt = float(np.mean(z_scores ** 4))
    sr_hat = mean_r / std_r
    t_stat = sr_hat * math.sqrt(float(n))

    n_trials = max(1, int(cumulative_trials))
    if n_trials <= 1:
        z_max = 0.0
    else:
        p1 = min(1.0 - 1e-12, max(1e-12, 1.0 - 1.0 / float(n_trials)))
        p2 = min(1.0 - 1e-12, max(1e-12, 1.0 - 1.0 / (float(n_trials) * math.e)))
        z_max = (1.0 - EULER_GAMMA) * _STD_NORM.inv_cdf(p1) + EULER_GAMMA * _STD_NORM.inv_cdf(p2)

    sr_0 = z_max / math.sqrt(float(n))
    radicand = max(1e-12, 1.0 - skew * sr_hat + ((kurt - 1.0) / 4.0) * (sr_hat ** 2))
    se_sr = math.sqrt(radicand / float(max(n - 1, 1)))
    dsr_z = (sr_hat - sr_0) / max(se_sr, 1e-12)
    dsr = float(_STD_NORM.cdf(dsr_z))
    p_val = float(1.0 - _STD_NORM.cdf(t_stat))

    return {
        "nPeriods": n,
        "perPeriodSharpe": round(sr_hat, 6),
        "annualizedRebalanceSharpe": round(sr_hat * math.sqrt(periods_per_year), 4),
        "tStat": round(t_stat, 6),
        "skewness": round(skew, 6),
        "kurtosis": round(kurt, 6),
        "luckBarTStat": round(z_max, 6),
        "expectedMaxPerPeriodSharpeNull": round(sr_0, 6),
        "expectedMaxAnnualSharpeNull": round(sr_0 * math.sqrt(periods_per_year), 4),
        "deflatedSharpeRatio": round(min(1.0, max(0.0, dsr)), 6),
        "oneSidedPValue": round(min(1.0, max(0.0, p_val)), 8),
    }


def compute_conservative_bh_fdr_q_values(
    p_values: Sequence[float],
    *,
    cumulative_trials: int,
) -> List[float]:
    """Compute conservative Benjamini-Hochberg FDR q-values scaled by full cumulative_trials denominator."""
    m = len(p_values)
    if m == 0:
        return []
    n_cum = max(m, int(cumulative_trials))
    indexed = sorted(enumerate(p_values), key=lambda kv: (float(kv[1]), kv[0]))
    raw_q = [0.0] * m
    running_min = 1.0
    for rank_rev in range(m - 1, -1, -1):
        orig_idx, p_val = indexed[rank_rev]
        rank_1based = rank_rev + 1
        adj = min(1.0, float(p_val) * float(n_cum) / float(rank_1based))
        running_min = min(running_min, adj)
        raw_q[orig_idx] = round(max(0.0, running_min), 6)
    return raw_q


def run_p3_r28_factor_factory(
    *,
    readback_npz_path: Path,
    output_dir: Path,
    rules_path: Path = DEFAULT_RULES_PATH,
    readback_manifest_path: Optional[Path] = None,
    gcs_npz_uri: Optional[str] = None,
    factory_run_id: str = "gov:factor-factory-run:p3-r28-item212-local-cpu-v1",
    study_id: str = "gov:study:p3-r28-automated-factor-factory",
    inner_dev_split_id: str = "gov:split:p3-r28-item212-inner-dev-2026-08-01",
    train_split_id: str = "gov:split:p3-r28-item212-train-2026-06-08",
    prior_cumulative_trials_override: Optional[int] = None,
    budget_overrides: Optional[Mapping[str, Any]] = None,
    candidate_queue_override: Optional[Sequence[Mapping[str, Any]]] = None,
    allow_synthetic_test_shard: bool = False,
    require_verified_code_commit: bool = False,
    declared_code_commit_sha: Optional[str] = None,
) -> Dict[str, Any]:
    """Execute the pre-registered 7-stage P3 R28 Automated Factor Factory on local CPU."""
    wall_t0 = time.perf_counter()
    cpu_t0 = time.process_time()
    started_at_utc = datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")

    rules = load_and_verify_frozen_rules(rules_path)
    ds_cfg = rules["datasetContract"]
    budgets = dict(rules["resourceAndSearchBudgets"])
    if budget_overrides is not None:
        if not isinstance(budget_overrides, Mapping):
            raise ValueError("Invalid budget overrides")
        for key, value in budget_overrides.items():
            if key in ("maxCandidatesGenerated", "maxInnerDevEvaluations"):
                valid = type(value) is int
            elif key in ("maxCpuSeconds", "maxWallSeconds"):
                valid = type(value) in (int, float)
            else:
                raise ValueError(f"Unknown or immutable budget key: {key}")
            if not valid or not 0 < value <= budgets[key]:
                raise ValueError(f"Invalid budget for {key}: require a positive cap <= {budgets[key]}")
            budgets[key] = value

    max_cand_gen = int(budgets["maxCandidatesGenerated"])
    max_inner_evals = int(budgets["maxInnerDevEvaluations"])
    max_cpu_sec = float(budgets["maxCpuSeconds"])
    max_wall_sec = float(budgets["maxWallSeconds"])

    eff_gcs_uri = gcs_npz_uri or ds_cfg["authorizedShardGcsUri"]
    if str(eff_gcs_uri).startswith(ds_cfg["forbiddenSupersededPrefix"]):
        raise ValueError(f"Refusing superseded GCS prefix: {eff_gcs_uri}")
    if str(eff_gcs_uri) in set(ds_cfg.get("forbiddenMonolithicBundleUris", [])):
        raise ValueError(f"Refusing forbidden monolithic mixed bundle URI: {eff_gcs_uri}")

    npz_sha = sha256_file_hex(readback_npz_path)
    npz_size = int(readback_npz_path.stat().st_size)

    if not allow_synthetic_test_shard:
        if npz_sha != ds_cfg["authorizedShardSha256"]:
            raise ValueError(
                f"Unauthorized shard SHA-256: expected {ds_cfg['authorizedShardSha256']}, got {npz_sha}"
            )
        if npz_size != int(ds_cfg["authorizedShardByteSize"]):
            raise ValueError(
                f"Unauthorized shard byte size: expected {ds_cfg['authorizedShardByteSize']}, got {npz_size}"
            )
        if readback_manifest_path is not None:
            man_sha = sha256_file_hex(readback_manifest_path)
            if man_sha != ds_cfg["authorizedManifestSha256"]:
                raise ValueError(
                    f"Unauthorized export manifest SHA-256: expected {ds_cfg['authorizedManifestSha256']}, got {man_sha}"
                )
        validate_readback_npz(
            readback_npz_path,
            expected_sha256=ds_cfg["authorizedShardSha256"],
            expected_start_ms=parse_utc_iso_to_ms("2026-06-01T00:00:00Z"),
            expected_max_end_ms=parse_utc_iso_to_ms(ds_cfg["maxOpenUtc"]),
            expected_max_available_at_ms=parse_utc_iso_to_ms(ds_cfg["maxAvailableAtUtc"]),
            expected_symbols=SYMBOLS_36,
        )

    with np.load(readback_npz_path, allow_pickle=False) as z:
        timestamps_ms = z["timestamps_ms"].astype(np.int64)
        available_at_ms = (
            z["available_at_ms"].astype(np.int64)
            if "available_at_ms" in z.files
            else (timestamps_ms + np.int64(BAR_DURATION_MS))
        )
        panel = {k: z[k].astype(np.float64) for k in REQUIRED_PANEL_ARRAYS}

    if int(available_at_ms[-1]) > parse_utc_iso_to_ms(MAX_BAR_AVAILABLE_AT_UTC):
        raise ValueError(
            f"Shard bar availableAt violation: {ms_to_utc_iso(int(available_at_ms[-1]))} > {MAX_BAR_AVAILABLE_AT_UTC}"
        )

    nhour = int(len(timestamps_ms))
    if nhour == int(ds_cfg["nhour"]):
        split_spec = dict(DEFAULT_SPLIT_SPEC)
    elif allow_synthetic_test_shard:
        # Proportional split preserving exact 24h post-label purges for fast synthetic unit tests
        w_hi = 168
        tr_hi = max(w_hi + 120, int(nhour * 0.62))
        tr_lbl = tr_hi - 1 + 24
        dev_lo = tr_lbl + 1 + 24
        dev_hi = nhour - 24
        tcn_tr_hi = w_hi + int((tr_hi - w_hi) * 0.72)
        tcn_tr_lbl = tcn_tr_hi - 1 + 24
        tcn_es_lo = tcn_tr_lbl + 1 + 24
        split_spec = {
            "warmup_lo": 0,
            "warmup_hi": w_hi,
            "train_decision_lo": w_hi,
            "train_decision_hi": tr_hi,
            "train_label_end_idx": tr_lbl,
            "tcn_inner_tr_lo": w_hi,
            "tcn_inner_tr_hi": tcn_tr_hi,
            "tcn_inner_tr_label_end_idx": tcn_tr_lbl,
            "tcn_inner_es_lo": tcn_es_lo,
            "tcn_inner_es_hi": tr_hi,
            "inner_dev_decision_lo": dev_lo,
            "inner_dev_decision_hi": dev_hi,
            "inner_dev_label_end_idx": dev_hi - 1 + 24,
            "purge_gap_hours": 24,
            "max_forward_horizon_hours": 24,
            "arm0b_inner_cv_index_gap_hours": 48,
            "arm0b_inner_cv_splits": 2,
        }
    else:
        raise ValueError(f"Expected NHOUR={ds_cfg['nhour']}, got {nhour}")

    split_meta = validate_available_at_split_isolation(
        timestamps_ms,
        split_spec,
        available_at_ms=available_at_ms,
        earliest_protected_ms=parse_utc_iso_to_ms(DEFAULT_EARLIEST_PROTECTED_UTC),
    )

    tr_lo = int(split_spec["train_decision_lo"])
    tr_hi = int(split_spec["train_decision_hi"])
    dev_lo = int(split_spec["inner_dev_decision_lo"])
    dev_hi = int(split_spec["inner_dev_decision_hi"])

    # Compute 26 baseline R28 factors & targets
    feats = build_causal_xs_features_and_targets(panel)
    cs_z_26 = feats["cs_z_26"]  # (36, NHOUR, 26)

    # Code provenance for runner & baseline worker (strip local /Users/ resolvedCodePath from public output!)
    runner_prov = _resolve_runner_code_provenance(
        Path(__file__).resolve(),
        declared_code_commit_sha=declared_code_commit_sha,
    )
    if declared_code_commit_sha is not None and runner_prov.get("codeProvenanceStatus") != "verified":
        raise ValueError(
            f"Declared code commit SHA failed cryptographic verification: {runner_prov}"
        )
    if require_verified_code_commit and runner_prov.get("codeProvenanceStatus") != "verified":
        raise ValueError(f"Runner code provenance is not verified clean git HEAD: {runner_prov}")

    eff_code_commit = runner_prov.get("codeCommitSha") or "0000000000000000000000000000000000000000"
    eff_code_digest = str(runner_prov["codeDigest"])
    eff_code_path = "research-pipeline/v3-rsi/run_p3_r28_factor_factory.py"
    eff_code_repo = "proerror77/monday-foundry-solution"

    # The declaration participates in both paramsDigest and the immutable version identity.
    profile = json.loads((HERE / "r28-production-contract.v1.json").read_text(encoding="utf-8"))
    # Build baseline digest & train correlation pool from all 26 audited R28 raw factors
    inv = load_r28_factor_inventory()
    dataset_family = ds_cfg["datasetFamily"]
    factor_family = ds_cfg["factorFamily"]
    paradigm = ds_cfg["paradigm"]

    baseline_def_digest_to_slug: Dict[str, str] = {}
    baseline_train_signals: List[Tuple[str, np.ndarray]] = []
    for rf in inv["rawFactors"]:
        b_def_spec = {
            "inputs": rf["inputs"],
            "formula": rf["formula"],
            "lookbackHours": rf["lookbackHours"],
            "variable": rf["variable"],
            "unit": "bps" if rf.get("clipBps") else "dimensionless",
        }
        b_digest = compute_canonical_factor_definition_digest(
            family=factor_family,
            factor_category=rf["category"],
            definition_spec=b_def_spec,
        )
        baseline_def_digest_to_slug[b_digest] = rf["canonicalSlug"]
        baseline_train_signals.append((rf["canonicalSlug"], cs_z_26[:, tr_lo:tr_hi, int(rf["index"])]))

    # Precompute train baseline design matrix for causal orthogonalization (`fitSplit == 'train'`)
    X_base_tr = cs_z_26[:, tr_lo:tr_hi, :].reshape(-1, 26).astype(np.float64)
    n_obs_tr = int(X_base_tr.shape[0])
    inc_cfg = rules["innerDevFullCostAndIncrementalGates"]["incrementalOrthogonalization"]
    ridge_pen = float(inc_cfg["ridgeL2PenaltyPerObs"]) * float(max(n_obs_tr, 1))
    XtX_base_tr = (X_base_tr.T @ X_base_tr) + ridge_pen * np.eye(26, dtype=np.float64)

    output_dir = output_dir.resolve()
    cand_artifacts_dir = output_dir / "candidate_matrices"
    cand_artifacts_dir.mkdir(parents=True, exist_ok=True)

    full_queue = list(candidate_queue_override) if candidate_queue_override is not None else _build_default_candidate_queue()
    admitted_queue = full_queue[:max_cand_gen]
    queue_truncated_by_gen_cap = len(full_queue) > max_cand_gen

    pit_cfg = rules["pitCausalityAndCoverageGates"]
    prefix_indices = [
        idx for idx in pit_cfg["prefixCheckIndices"]
        if int(split_spec["warmup_hi"]) + 8 < int(idx) < nhour
    ]
    if not prefix_indices:
        prefix_indices = [min(nhour - 4, tr_hi)]

    corr_cfg = rules["deduplicationGates"]["stage2TrainRankCorrelation"]
    max_abs_corr_limit = float(corr_cfg["maxAbsSpearmanRankCorr"])
    corr_step = int(corr_cfg["evalStepHours"])

    cost_cfg = rules["innerDevFullCostAndIncrementalGates"]
    min_net_bps = float(cost_cfg["minNetReturnBps6bp"])
    min_sharpe_6bp = float(cost_cfg["minSharpeNet6bp"])
    min_inc_ric24 = float(inc_cfg["minIncrementalRankIc24h"])
    min_inc_net_bps = float(inc_cfg["minIncrementalNetReturnBps6bp"])

    mt_cfg = rules["cumulativeMultipleTestingGates"]
    prior_floor = int(mt_cfg["priorHistoricalTrialsFloor"])
    if prior_cumulative_trials_override is not None:
        override_trials = int(prior_cumulative_trials_override)
        if override_trials < prior_floor:
            raise ValueError(
                f"Refusing prior_cumulative_trials_override={override_trials} below pre-registered historical floor {prior_floor}"
            )
        prior_trials = override_trials
    else:
        prior_trials = prior_floor
    min_dsr = float(mt_cfg["minDeflatedSharpeRatioProb"])
    max_bh_q = float(mt_cfg["maxBhFdrQValue"])
    periods_per_yr = float(mt_cfg["annualizationRebalancePeriodsPerYear"])

    seen_def_digests = dict(baseline_def_digest_to_slug)
    seen_immut_digests: Dict[str, str] = {}
    reference_train_signals = list(baseline_train_signals)

    pit_rejected_count = 0
    expr_dedup_rejected_count = 0
    corr_dedup_rejected_count = 0
    budget_skipped_count = 0
    evaluated_records: List[Dict[str, Any]] = []
    candidate_records: List[Dict[str, Any]] = []
    stop_reason = "completed_queue"

    run_slug = factory_run_id.split(":")[-1]

    for cand in admitted_queue:
        cid = str(cand["candidateId"])
        slug = str(cand["canonicalSlug"])
        category = str(cand["category"])
        expr_kind = str(cand["expressionKind"])
        def_spec = dict(cand["definitionSpec"])
        expr_ast = dict(cand["expressionAst"]) if cand.get("expressionAst") is not None else None
        compute_fn: Callable[[Mapping[str, np.ndarray]], np.ndarray] = cand["computeRawFn"]

        def_digest = compute_canonical_factor_definition_digest(
            family=factor_family,
            factor_category=category,
            definition_spec=def_spec,
        )

        # Stage 2: Causal PIT prefix-invariance & finite coverage check
        raw_full_uncleaned = np.asarray(compute_fn(panel), dtype=np.float64)
        active_slice = raw_full_uncleaned[:, tr_lo:dev_hi]
        finite_mask = np.isfinite(active_slice)
        finite_coverage_pct = round(100.0 * float(np.mean(finite_mask)), 4)

        raw_full = np.nan_to_num(raw_full_uncleaned, nan=0.0, posinf=0.0, neginf=0.0)
        cs_z_full = cross_sectional_robust_z(raw_full[:, :, None])[:, :, 0]  # (36, NHOUR)

        max_prefix_diff = 0.0
        for p_idx in prefix_indices:
            panel_prefix = {k: v[:, :p_idx] for k, v in panel.items()}
            raw_pref = np.nan_to_num(np.asarray(compute_fn(panel_prefix), dtype=np.float64), nan=0.0, posinf=0.0, neginf=0.0)
            cs_z_pref = cross_sectional_robust_z(raw_pref[:, :, None])[:, :, 0]
            diff = float(np.max(np.abs(cs_z_pref.astype(np.float64) - cs_z_full[:, :p_idx].astype(np.float64))))
            if diff > max_prefix_diff:
                max_prefix_diff = diff

        cs_stds = np.std(raw_full[:, tr_lo:dev_hi], axis=0)
        non_degen_ratio = round(float(np.mean(cs_stds > float(pit_cfg["minActiveCrossSectionStd"]))), 4)

        if (
            max_prefix_diff > float(pit_cfg["causalPrefixInvarianceMaxAbsDiff"])
            or finite_coverage_pct < float(pit_cfg["minFiniteCoveragePct"])
            or non_degen_ratio < float(pit_cfg["minNonDegenerateCrossSectionRatio"])
        ):
            pit_rejected_count += 1
            reasons = []
            if max_prefix_diff > float(pit_cfg["causalPrefixInvarianceMaxAbsDiff"]):
                reasons.append(f"causal_prefix_invariance_violation(max_abs_diff={max_prefix_diff:.6f}>0)")
            if finite_coverage_pct < float(pit_cfg["minFiniteCoveragePct"]):
                reasons.append(f"insufficient_finite_coverage({finite_coverage_pct:.2f}%<{pit_cfg['minFiniteCoveragePct']}%)")
            if non_degen_ratio < float(pit_cfg["minNonDegenerateCrossSectionRatio"]):
                reasons.append(f"degenerate_cross_section(non_degen_ratio={non_degen_ratio:.4f})")
            candidate_records.append({
                "candidateId": cid,
                "candidateRole": cand.get("candidateRole", "novel_economic_hypothesis"),
                "canonicalSlug": slug,
                "factorCategory": category,
                "expressionKind": expr_kind,
                "canonicalDefinitionDigest": def_digest,
                "immutabilityDigest": None,
                "causalPrefixMaxAbsDiff": round(max_prefix_diff, 8),
                "finiteCoveragePct": finite_coverage_pct,
                "nonDegenerateCrossSectionRatio": non_degen_ratio,
                "innerDevEvaluated": False,
                "eliminationStage": "pit_causality_or_coverage",
                "outcome": "eliminated_pre_eval",
                "eliminationReason": "; ".join(reasons),
            })
            continue

        # Build canonical transform, horizon mapping & materialized feature matrix digest (for exact immutabilityDigest)
        m_168 = _rolling_mean_2d(raw_full, 168)
        s_168 = _rolling_std_2d(raw_full, 168)
        ts_z_full = np.clip((raw_full - m_168) / np.maximum(s_168, 1e-4), -4.0, 4.0).astype(np.float32)
        cand_panel_2 = np.stack([cs_z_full, ts_z_full], axis=-1).astype(np.float32)
        cand_npz_path = cand_artifacts_dir / f"{slug}_cs_ts_z.npz"
        np.savez_compressed(cand_npz_path, cs_ts_z=cand_panel_2)
        feat_mat_sha = sha256_file_hex(cand_npz_path)
        feat_mat_uri = f"foundry://artifacts/r28/p3/{run_slug}/{slug}_cs_ts_z.npz"

        transform_config = {
            "featureVersion": "r28_p3_factory_causal_v1",
            "sourceShardSha256": npz_sha,
            "sourceShardMaxOpenUtc": ms_to_utc_iso(int(timestamps_ms[-1])),
            "sourceShardMaxAvailableAtUtc": ms_to_utc_iso(int(available_at_ms[-1])),
            "derivedFeatureNames": [f"cs_{slug}", f"ts_{slug}"],
            "tensorDigestFloat32": compute_ndarray_digest(cand_panel_2)["sha256"],
            "transforms": [
                {"transformId": "cs_robust_z", "kind": "cross_sectional_robust_z", "clipRange": [-4, 4], "scaleFactorMad": 1.4826},
                {"transformId": "ts_rolling_z_168h", "kind": "time_series_rolling_z", "lookbackHours": 168, "stdFloor": 0.0001, "clipRange": [-4, 4]},
            ],
        }
        horizon_mapping = {
            "barInterval": "1h",
            "lookbackHours": int(cand["lookbackHours"]),
            "targetHorizons": [f"{h}h" for h in HORIZONS],
            "productionContract": {
                **profile["contract"],
                "availability": "bar_close",
                "inputs": [
                    {"name": name, "dtype": "float64", "unit": profile["columns"][name]}
                    for name in def_spec["inputs"]
                ],
            },
            "purgeGapHours": 24,
        }
        params_digest = sha256_hex_json({
            "transformConfig": transform_config,
            "horizonMapping": horizon_mapping,
        })
        factor_id = f"gov:factor:{factor_family}:{slug}"
        factor_version_id = f"gov:factor-version:{slug}:1.0.0-{run_slug}"
        immut_digest = compute_factor_version_immutability_digest(
            factor_ref=factor_id,
            expression_kind=expr_kind,
            expression_ast=expr_ast,
            transform_config=transform_config,
            horizon_mapping=horizon_mapping,
            dataset_family=dataset_family,
            split_ref=inner_dev_split_id,
            code_repo=eff_code_repo,
            code_commit_sha=eff_code_commit,
            code_path=eff_code_path,
            code_digest=eff_code_digest,
            params_digest=params_digest,
            feature_matrix_ref=feat_mat_uri,
            feature_matrix_digest=feat_mat_sha,
        )

        # Stage 3: Stage 1 Exact canonical expression / logical definition digest deduplication
        if def_digest in seen_def_digests or immut_digest in seen_immut_digests:
            expr_dedup_rejected_count += 1
            collided_slug = seen_def_digests.get(def_digest) or seen_immut_digests.get(immut_digest)
            cand_npz_path.unlink(missing_ok=True)
            candidate_records.append({
                "candidateId": cid,
                "candidateRole": cand.get("candidateRole", "novel_economic_hypothesis"),
                "canonicalSlug": slug,
                "factorCategory": category,
                "expressionKind": expr_kind,
                "canonicalDefinitionDigest": def_digest,
                "immutabilityDigest": immut_digest,
                "collidedWithSlug": collided_slug,
                "causalPrefixMaxAbsDiff": 0.0,
                "finiteCoveragePct": finite_coverage_pct,
                "nonDegenerateCrossSectionRatio": non_degen_ratio,
                "innerDevEvaluated": False,
                "eliminationStage": "stage1_expression_dedup",
                "outcome": "eliminated_pre_eval",
                "eliminationReason": f"Exact canonical definition/expression digest collision with existing factor {collided_slug} ({def_digest[:16]}...)",
            })
            continue

        # Stage 4: Stage 2 Train-ONLY rank-correlation deduplication (ZERO inner_dev peeking!)
        cand_tr_cs = cs_z_full[:, tr_lo:tr_hi]
        best_corr_slug = ""
        max_abs_corr = -1.0
        signed_best_corr = 0.0
        for ref_slug, ref_tr_cs in reference_train_signals:
            rho = compute_mean_xs_spearman_corr(cand_tr_cs, ref_tr_cs, step=corr_step)
            if abs(rho) > max_abs_corr:
                max_abs_corr = abs(rho)
                signed_best_corr = rho
                best_corr_slug = ref_slug

        if max_abs_corr >= max_abs_corr_limit:
            corr_dedup_rejected_count += 1
            cand_npz_path.unlink(missing_ok=True)
            candidate_records.append({
                "candidateId": cid,
                "candidateRole": cand.get("candidateRole", "novel_economic_hypothesis"),
                "canonicalSlug": slug,
                "factorCategory": category,
                "expressionKind": expr_kind,
                "canonicalDefinitionDigest": def_digest,
                "immutabilityDigest": immut_digest,
                "correlatedWithSlug": best_corr_slug,
                "maxAbsTrainSpearmanCorr": round(max_abs_corr, 6),
                "signedTrainSpearmanCorr": round(signed_best_corr, 6),
                "causalPrefixMaxAbsDiff": 0.0,
                "finiteCoveragePct": finite_coverage_pct,
                "nonDegenerateCrossSectionRatio": non_degen_ratio,
                "innerDevEvaluated": False,
                "eliminationStage": "stage2_train_rank_corr_dedup",
                "outcome": "eliminated_pre_eval",
                "eliminationReason": (
                    f"Train-only Spearman rank correlation |rho|={max_abs_corr:.4f} >= {max_abs_corr_limit:.2f} "
                    f"against {best_corr_slug} (zero inner_dev peeking)"
                ),
            })
            continue

        # Check hard evaluation & CPU/wall-clock budgets BEFORE inner_dev evaluation!
        elapsed_cpu = time.process_time() - cpu_t0
        elapsed_wall = time.perf_counter() - wall_t0
        if (
            len(evaluated_records) >= max_inner_evals
            or elapsed_cpu >= max_cpu_sec * 0.95
            or elapsed_wall >= max_wall_sec * 0.95
        ):
            budget_skipped_count += 1
            stop_reason = "budget_exhausted"
            cand_npz_path.unlink(missing_ok=True)
            candidate_records.append({
                "candidateId": cid,
                "candidateRole": cand.get("candidateRole", "novel_economic_hypothesis"),
                "canonicalSlug": slug,
                "factorCategory": category,
                "expressionKind": expr_kind,
                "canonicalDefinitionDigest": def_digest,
                "immutabilityDigest": immut_digest,
                "correlatedWithSlug": best_corr_slug,
                "maxAbsTrainSpearmanCorr": round(max_abs_corr, 6),
                "causalPrefixMaxAbsDiff": 0.0,
                "finiteCoveragePct": finite_coverage_pct,
                "nonDegenerateCrossSectionRatio": non_degen_ratio,
                "innerDevEvaluated": False,
                "eliminationStage": "budget_exhausted",
                "outcome": "skipped_budget_exhausted",
                "eliminationReason": (
                    f"Halted before inner_dev evaluation due to hard budget cap "
                    f"(evaluated={len(evaluated_records)}/{max_inner_evals}, cpu={elapsed_cpu:.2f}s/{max_cpu_sec:.1f}s)"
                ),
            })
            continue

        # Register in dedup pools for subsequent candidates in this run
        seen_def_digests[def_digest] = slug
        seen_immut_digests[immut_digest] = slug
        reference_train_signals.append((slug, cand_tr_cs))

        # Stage 5: Causal sign selection on train ONLY, then full-cost pre_all_costs + orthogonalized incremental value on inner_dev!
        train_ic_24h_raw = compute_xs_ic_metrics(cs_z_full[:, tr_lo:tr_hi], feats["y_cs"][:, tr_lo:tr_hi, 2], step=4)
        selected_sign = 1.0 if float(train_ic_24h_raw["mean_ic"]) >= 0.0 else -1.0
        oriented = cs_z_full * selected_sign

        train_ic_by_h = {
            f"{h_val}h": compute_xs_ic_metrics(oriented[:, tr_lo:tr_hi], feats["y_cs"][:, tr_lo:tr_hi, hi_i], step=4)
            for hi_i, h_val in enumerate(HORIZONS)
        }
        dev_ic_by_h = {
            f"{h_val}h": compute_xs_ic_metrics(oriented[:, dev_lo:dev_hi], feats["y_cs"][:, dev_lo:dev_hi, hi_i], step=4)
            for hi_i, h_val in enumerate(HORIZONS)
        }
        dev_bt = compute_pre_all_costs_backtest_accounting(
            oriented[:, dev_lo:dev_hi],
            feats["rv72_bps"][:, dev_lo:dev_hi],
            feats["close"][:, dev_lo:dev_hi],
            feats["funding_bar"][:, dev_lo:dev_hi],
            rebal_hours=int(cost_cfg["rebalHours"]),
            smooth=float(cost_cfg["smooth"]),
            vip0_maker_rt_bps=float(cost_cfg["vip0MakerRtBps"]),
            vip0_maker_slip_rt_bps=float(cost_cfg["allInCostRtBps"]),
        )
        period_rets_6bp = extract_rebalance_period_returns(
            oriented[:, dev_lo:dev_hi],
            feats["rv72_bps"][:, dev_lo:dev_hi],
            feats["close"][:, dev_lo:dev_hi],
            feats["funding_bar"][:, dev_lo:dev_hi],
            rebal_hours=int(cost_cfg["rebalHours"]),
            smooth=float(cost_cfg["smooth"]),
            fee_rt_bps=float(cost_cfg["allInCostRtBps"]),
        )

        # Orthogonalize candidate against 26 baseline R28 factors STRICTLY on `train` (ZERO inner_dev fit!)
        y_cand_tr = oriented[:, tr_lo:tr_hi].reshape(-1).astype(np.float64)
        beta_orth = np.linalg.solve(XtX_base_tr, X_base_tr.T @ y_cand_tr)
        proj_tr = (cs_z_26[:, tr_lo:tr_hi, :].astype(np.float64) @ beta_orth)
        proj_dev = (cs_z_26[:, dev_lo:dev_hi, :].astype(np.float64) @ beta_orth)
        resid_tr = cross_sectional_robust_z((oriented[:, tr_lo:tr_hi].astype(np.float64) - proj_tr)[:, :, None])[:, :, 0]
        resid_dev = cross_sectional_robust_z((oriented[:, dev_lo:dev_hi].astype(np.float64) - proj_dev)[:, :, None])[:, :, 0]

        resid_tr_ic24 = compute_xs_ic_metrics(resid_tr, feats["y_cs"][:, tr_lo:tr_hi, 2], step=4)
        resid_sign = 1.0 if float(resid_tr_ic24["mean_ic"]) >= 0.0 else -1.0
        resid_dev_oriented = resid_dev * resid_sign
        inc_dev_ic24 = compute_xs_ic_metrics(resid_dev_oriented, feats["y_cs"][:, dev_lo:dev_hi, 2], step=4)
        inc_dev_bt = compute_pre_all_costs_backtest_accounting(
            resid_dev_oriented,
            feats["rv72_bps"][:, dev_lo:dev_hi],
            feats["close"][:, dev_lo:dev_hi],
            feats["funding_bar"][:, dev_lo:dev_hi],
            rebal_hours=int(cost_cfg["rebalHours"]),
            smooth=float(cost_cfg["smooth"]),
            vip0_maker_rt_bps=float(cost_cfg["vip0MakerRtBps"]),
            vip0_maker_slip_rt_bps=float(cost_cfg["allInCostRtBps"]),
        )
        r2_explained_on_train = float(
            1.0 - np.var(oriented[:, tr_lo:tr_hi] - proj_tr) / max(float(np.var(oriented[:, tr_lo:tr_hi])), 1e-12)
        )

        rec = {
            "candidateId": cid,
            "candidateRole": cand.get("candidateRole", "novel_economic_hypothesis"),
            "canonicalSlug": slug,
            "factorId": factor_id,
            "factorVersionId": factor_version_id,
            "factorCategory": category,
            "paradigm": paradigm,
            "hypothesis": str(cand["hypothesis"]),
            "definitionSpec": def_spec,
            "canonicalDefinitionDigest": def_digest,
            "expressionKind": expr_kind,
            "expressionAst": expr_ast,
            "transformConfig": transform_config,
            "horizonMapping": horizon_mapping,
            "paramsDigest": params_digest,
            "featureMatrixRef": feat_mat_uri,
            "featureMatrixDigest": feat_mat_sha,
            "immutabilityDigest": immut_digest,
            "correlatedWithSlug": best_corr_slug,
            "maxAbsTrainSpearmanCorr": round(max_abs_corr, 6),
            "signedTrainSpearmanCorr": round(signed_best_corr, 6),
            "causalPrefixMaxAbsDiff": 0.0,
            "finiteCoveragePct": finite_coverage_pct,
            "nonDegenerateCrossSectionRatio": non_degen_ratio,
            "trainSelectedSign": int(selected_sign),
            "trainOrientedIcByHorizon": train_ic_by_h,
            "innerDevOrientedIcByHorizon": dev_ic_by_h,
            "innerDevBacktestPreAllCosts": {
                k: v for k, v in dev_bt.items() if k not in ("sim0bp", "sim4bp", "sim6bp")
            },
            "incrementalValue": {
                "fitSplit": "train",
                "evaluateSplit": "inner_dev",
                "baselineFactorCount": 26,
                "trainR2ExplainedByBaseline26": round(max(0.0, r2_explained_on_train), 6),
                "residualTrainSelectedSign": int(resid_sign),
                "incrementalRankIc24h": float(inc_dev_ic24["mean_rank_ic"]),
                "incrementalPearsonIc24h": float(inc_dev_ic24["mean_ic"]),
                "incrementalGrossReturnBps": float(inc_dev_bt["grossReturnBps"]),
                "incrementalTotalCostBps": float(inc_dev_bt["totalCostBps"]),
                "incrementalNetReturnBps6bp": float(inc_dev_bt["netReturnBps"]),
                "incrementalSharpeNet6bp": float(inc_dev_bt["sharpeNet6bp"]),
            },
            "innerDevEvaluated": True,
            "_periodRets6bp": period_rets_6bp,
        }
        evaluated_records.append(rec)
        candidate_records.append(rec)

    if queue_truncated_by_gen_cap and stop_reason == "completed_queue":
        stop_reason = "budget_exhausted"

    new_eval_trials = len(evaluated_records)
    cumulative_denom = prior_trials + new_eval_trials
    if new_eval_trials == 0 and budget_skipped_count == 0:
        stop_reason = "zero_candidates_after_filters"

    # Stage 6 & Stage 7: Cumulative Multiple-Testing (DSR + BH-FDR over exact N_cumulative) & Governed Classification!
    p_vals_for_bh: List[float] = []
    for rec in evaluated_records:
        dsr_stats = compute_deflated_sharpe_and_p_value(
            rec.pop("_periodRets6bp"),
            cumulative_trials=cumulative_denom,
            periods_per_year=periods_per_yr,
        )
        rec["multipleTesting"] = {
            "cumulativeTrialsDenominator": cumulative_denom,
            **dsr_stats,
        }
        p_vals_for_bh.append(dsr_stats["oneSidedPValue"])

    bh_q_vals = compute_conservative_bh_fdr_q_values(p_vals_for_bh, cumulative_trials=cumulative_denom)

    pending_review_count = 0
    falsified_retained_count = 0
    for idx, rec in enumerate(evaluated_records):
        q_val = bh_q_vals[idx]
        rec["multipleTesting"]["bhFdrQValue"] = q_val

        bt = rec["innerDevBacktestPreAllCosts"]
        inc = rec["incrementalValue"]
        mt = rec["multipleTesting"]

        net_bps = float(bt["netReturnBps"])
        sh_6bp = float(bt["sharpeNet6bp"])
        inc_ric = float(inc["incrementalRankIc24h"])
        inc_net = float(inc["incrementalNetReturnBps6bp"])
        dsr_val = float(mt["deflatedSharpeRatio"])

        full_cost_ok = (net_bps > min_net_bps) and (sh_6bp >= min_sharpe_6bp) and (abs(float(bt["identityResidualBps"])) <= 1e-6)
        inc_ok = (inc_ric > min_inc_ric24) and (inc_net > min_inc_net_bps)
        mt_ok = (dsr_val >= min_dsr) and (q_val <= max_bh_q)

        if not full_cost_ok:
            rec["eliminationStage"] = "inner_dev_full_cost_gate"
            rec["outcome"] = "falsified_retained"
            rec["eliminationReason"] = (
                f"Failed pre_all_costs 6bp full-cost gate on inner_dev: net={net_bps:.2f}bps (req > {min_net_bps:.1f}), "
                f"sharpe6bp={sh_6bp:.3f} (req >= {min_sharpe_6bp:.2f}), fee={bt['venueFeeBps']:.2f}bps, slip={bt['slippageBps']:.2f}bps."
            )
            falsified_retained_count += 1
        elif not inc_ok:
            rec["eliminationStage"] = "inner_dev_incremental_value_gate"
            rec["outcome"] = "falsified_retained"
            rec["eliminationReason"] = (
                f"Cleared standalone 6bp cost (net={net_bps:.2f}bps, sharpe={sh_6bp:.3f}) but failed orthogonalized incremental gate vs "
                f"26 R28 baseline factors: incRankIC24h={inc_ric:.5f} (req > {min_inc_ric24}), incNet6bp={inc_net:.2f}bps (req > {min_inc_net_bps:.1f})."
            )
            falsified_retained_count += 1
        elif not mt_ok:
            rec["eliminationStage"] = "cumulative_multiple_testing_gate"
            rec["outcome"] = "falsified_retained"
            rec["eliminationReason"] = (
                f"Cleared standalone 6bp cost (net={net_bps:.2f}bps, sharpe={sh_6bp:.3f}) and incremental value "
                f"(incRankIC24h={inc_ric:.5f}, incNet6bp={inc_net:.2f}bps) but failed cumulative multiple-testing gate at "
                f"N_cumulative={cumulative_denom}: DSR={dsr_val:.4f} (req >= {min_dsr:.2f}), BH-FDR q={q_val:.4f} (req <= {max_bh_q:.2f}), "
                f"tStat={mt['tStat']:.3f} vs luckBar={mt['luckBarTStat']:.3f}."
            )
            falsified_retained_count += 1
        else:
            # NEVER auto-promoted! Maximum non-holdout status is pending_independent_review!
            rec["eliminationStage"] = "none"
            rec["outcome"] = "pending_independent_review"
            rec["eliminationReason"] = None
            rec["autoPromoted"] = False
            rec["requiresIndependentHoldoutValidation"] = True
            pending_review_count += 1

    consumed_cpu_sec = round(max(0.001, time.process_time() - cpu_t0), 4)
    consumed_wall_sec = round(max(0.001, time.perf_counter() - wall_t0), 4)
    completed_at_utc = datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")

    # Compact candidate ledger for MondayV3 FactorFactoryRun.candidateLedgerJson (zero raw blobs, <= 65KB)
    compact_ledger = []
    for c in candidate_records:
        entry: Dict[str, Any] = {
            "candidateId": c["candidateId"],
            "candidateRole": c["candidateRole"],
            "canonicalSlug": c["canonicalSlug"],
            "factorCategory": c["factorCategory"],
            "expressionKind": c["expressionKind"],
            "canonicalDefinitionDigest": c["canonicalDefinitionDigest"],
            "immutabilityDigest": c.get("immutabilityDigest"),
            "innerDevEvaluated": bool(c["innerDevEvaluated"]),
            "eliminationStage": c["eliminationStage"],
            "outcome": c["outcome"],
            "autoPromoted": False,
        }
        if c.get("collidedWithSlug"):
            entry["collidedWithSlug"] = c["collidedWithSlug"]
        if c.get("correlatedWithSlug"):
            entry["correlatedWithSlug"] = c["correlatedWithSlug"]
            entry["maxAbsTrainSpearmanCorr"] = c["maxAbsTrainSpearmanCorr"]
        if c.get("eliminationReason"):
            entry["eliminationReason"] = c["eliminationReason"]
        if c["innerDevEvaluated"]:
            bt = c["innerDevBacktestPreAllCosts"]
            inc = c["incrementalValue"]
            mt = c["multipleTesting"]
            entry["factorId"] = c["factorId"]
            entry["factorVersionId"] = c["factorVersionId"]
            entry["netReturnBps6bp"] = bt["netReturnBps"]
            entry["sharpeNet6bp"] = bt["sharpeNet6bp"]
            entry["incrementalRankIc24h"] = round(float(inc["incrementalRankIc24h"]), 6)
            entry["incrementalNetReturnBps6bp"] = inc["incrementalNetReturnBps6bp"]
            entry["deflatedSharpeRatio"] = mt["deflatedSharpeRatio"]
            entry["bhFdrQValue"] = mt["bhFdrQValue"]
            entry["cumulativeTrialsDenominator"] = mt["cumulativeTrialsDenominator"]
        compact_ledger.append(entry)

    baseline_context = {
        "existingR28FactorCount": 26,
        "derivedTabularFeatureCount": 52,
        "priorHistoricalTrialsFloor": prior_floor,
        "priorHistoricalTrialsBreakdown": mt_cfg["priorHistoricalTrialsBreakdown"],
        "preservedNegativeModelBaselines": rules["preservedItem212NegativeModelBaselines"],
    }

    summary = {
        "schema": "monday.v3.p3_r28_factor_factory_run_output.v1",
        "factoryRunId": factory_run_id,
        "studyId": study_id,
        "trainSplitId": train_split_id,
        "innerDevSplitId": inner_dev_split_id,
        "datasetFamily": dataset_family,
        "factorFamily": factor_family,
        "paradigm": paradigm,
        "frozenRulesDigest": rules["frozenRulesDigest"],
        "frozenRulesVersion": rules["rulesVersion"],
        "startedAtUtc": started_at_utc,
        "completedAtUtc": completed_at_utc,
        "generatedAtUtc": completed_at_utc,
        "computeEnvironment": {
            "device": "cpu",
            "gpuUsed": False,
            "paidCloudResourcesUsed": False,
            "pythonVersion": sys.version.split()[0],
            "numpyVersion": np.__version__,
        },
        "codeProvenance": runner_prov,
        "inputShard": {
            "gcsNpzUri": eff_gcs_uri,
            "npzSha256": npz_sha,
            "npzByteSize": npz_size,
            "allowSyntheticTestShard": bool(allow_synthetic_test_shard),
            "window": {
                "nhour": nhour,
                "startUtc": split_meta["shardGrid"]["openUtc"][0],
                "endUtc": split_meta["shardGrid"]["openUtc"][1],
                "startAvailableAtUtc": split_meta["shardGrid"]["availableAtUtc"][0],
                "endAvailableAtUtc": split_meta["shardGrid"]["availableAtUtc"][1],
                "availableAtExceedingCutoffCount": 0,
            },
        },
        "timeSplit": split_meta,
        "stopReason": stop_reason,
        "budget": {
            "maxCandidatesGenerated": max_cand_gen,
            "maxInnerDevEvaluations": max_inner_evals,
            "maxCpuSeconds": max_cpu_sec,
            "maxWallSeconds": max_wall_sec,
            "consumedCpuSeconds": consumed_cpu_sec,
            "consumedWallSeconds": consumed_wall_sec,
        },
        "funnelCounts": {
            "queueAvailableCount": len(full_queue),
            "generatedCount": len(admitted_queue),
            "pitCoverageRejectedCount": pit_rejected_count,
            "exprDedupRejectedCount": expr_dedup_rejected_count,
            "corrDedupRejectedCount": corr_dedup_rejected_count,
            "budgetSkippedCount": budget_skipped_count,
            "innerDevEvaluatedCount": new_eval_trials,
            "pendingIndependentReviewCount": pending_review_count,
            "falsifiedRetainedCount": falsified_retained_count,
            "autoPromotedCount": 0,
        },
        "multipleTestingLedger": {
            "priorCumulativeTrials": prior_trials,
            "newEvaluatedTrials": new_eval_trials,
            "cumulativeTrialsDenominator": cumulative_denom,
            "failedEvaluationsIncludedInDenominator": True,
            "minDeflatedSharpeRatioProb": min_dsr,
            "maxBhFdrQValue": max_bh_q,
        },
        "preservedNegativeModelBaselines": rules["preservedItem212NegativeModelBaselines"],
        "baselineContext": baseline_context,
        "compactCandidateLedger": compact_ledger,
        "evaluatedCandidatesDetail": evaluated_records,
        "allCandidatesDetail": candidate_records,
    }

    summary_path = output_dir / "p3_r28_factor_factory_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return summary


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Run MondayV3 P3 R28 Local-CPU Automated Factor Factory")
    ap.add_argument("--readback-npz", required=True, type=Path)
    ap.add_argument("--readback-manifest", default=None, type=Path)
    ap.add_argument("--output-dir", required=True, type=Path)
    ap.add_argument("--rules", default=DEFAULT_RULES_PATH, type=Path)
    ap.add_argument("--gcs-npz-uri", default=None, type=str)
    ap.add_argument("--factory-run-id", default="gov:factor-factory-run:p3-r28-item212-local-cpu-v1", type=str)
    ap.add_argument("--study-id", default="gov:study:p3-r28-automated-factor-factory", type=str)
    ap.add_argument("--prior-cumulative-trials", default=None, type=int)
    ap.add_argument("--max-candidates-generated", default=None, type=int)
    ap.add_argument("--max-inner-dev-evaluations", default=None, type=int)
    ap.add_argument("--declared-code-commit-sha", default=None, type=str)
    ap.add_argument("--require-verified-code-commit", action="store_true")
    args = ap.parse_args(argv)

    budget_overrides: Dict[str, Any] = {}
    if args.max_candidates_generated is not None:
        budget_overrides["maxCandidatesGenerated"] = int(args.max_candidates_generated)
    if args.max_inner_dev_evaluations is not None:
        budget_overrides["maxInnerDevEvaluations"] = int(args.max_inner_dev_evaluations)

    res = run_p3_r28_factor_factory(
        readback_npz_path=args.readback_npz,
        readback_manifest_path=args.readback_manifest,
        output_dir=args.output_dir,
        rules_path=args.rules,
        gcs_npz_uri=args.gcs_npz_uri,
        factory_run_id=args.factory_run_id,
        study_id=args.study_id,
        prior_cumulative_trials_override=args.prior_cumulative_trials,
        budget_overrides=budget_overrides if budget_overrides else None,
        require_verified_code_commit=args.require_verified_code_commit,
        declared_code_commit_sha=args.declared_code_commit_sha,
    )
    fc = res["funnelCounts"]
    mt = res["multipleTestingLedger"]
    print(
        f"[p3-r28-factory] stop={res['stopReason']} gen={fc['generatedCount']} "
        f"pit_rej={fc['pitCoverageRejectedCount']} expr_rej={fc['exprDedupRejectedCount']} "
        f"corr_rej={fc['corrDedupRejectedCount']} eval={fc['innerDevEvaluatedCount']} "
        f"pending_review={fc['pendingIndependentReviewCount']} falsified={fc['falsifiedRetainedCount']} "
        f"N_cum={mt['priorCumulativeTrials']}+{mt['newEvaluatedTrials']}={mt['cumulativeTrialsDenominator']} "
        f"cpu={res['budget']['consumedCpuSeconds']:.3f}s",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
