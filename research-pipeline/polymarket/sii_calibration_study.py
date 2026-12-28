#!/usr/bin/env python3
"""Offline Polymarket Favorite-Longshot Bias (Page & Clemen, 2013) Calibration Study.

Runs deterministically against SII-WANGZJ/Polymarket_data `markets.parquet` + `quant.parquet`
(or local DuckDB / Parquet / CSV / JSONL sample paths via CLI) to test:
  1. Page & Clemen (2013) Duke favorite-longshot bias calibration curve:
       pi(p; delta, gamma) = 1 / ((delta * (1 - p) / p) ** (1 / gamma) + 1)
     with Intrade baseline defaults delta=0.94, gamma=0.80, plus empirical MLE refit
     by market category and time-to-expiry bucket T.
  2. Capital-time-weighted annualized excess return over configurable risk-free rate r_f
     after Polymarket V2 fee `f * p * (1 - p)`.
  3. Multi-outcome NegRisk simplex probability coherence (`sum(pi_YES)` vs `1.0`),
     quantifying simplex distortion under independent univariate calibration and
     evaluating simplex-renormalized probabilities.
  4. Emits a MondayV3-compatible `Study` / `EvaluationReport` JSON artifact with
     canonical SHA-256 digest (`executable: false`, zero raw rows embedded).

FAIL-CLOSED INVARIANTS:
  - Missing or unreadable input files ALWAYS raise CalibrationInputError (non-zero CLI exit).
  - NEVER substitutes synthetic data for missing real datasets.
  - When `--boundary-json` is provided, verifies `monday.protected_window_boundary.v1`
    integrity digest, expiry, and temporal purge gap BEFORE emitting results.
"""
from __future__ import annotations

import argparse
import csv
import dataclasses
import datetime as dt
import hashlib
import json
import math
import os
import sys
from pathlib import Path
from typing import Any, Iterable, Sequence

# Optional acceleration engines (DuckDB preferred for multi-GB SII Parquet; PyArrow/stdlib fallback)
try:
    import duckdb as _duckdb  # type: ignore
except ImportError:
    _duckdb = None

try:
    import pyarrow.parquet as _pq  # type: ignore
except ImportError:
    _pq = None


ARTIFACT_SCHEMA_VERSION = "monday.polymarket_flb_calibration_study.v1"
SII_SOURCE_ID = "gov:hist-src:sii-polymarket-data"
SII_DATASET_FAMILY = "monday.polymarket_onchain.v1"
BOUNDARY_PROJECTION_VERSION = "monday.protected_window_boundary.v1"
MIN_PURGE_GAP_SECONDS = 86_400

DEFAULT_DELTA = 0.94
DEFAULT_GAMMA = 0.80
DEFAULT_V2_FEE_RATE = 0.02
DEFAULT_RISK_FREE_RATE = 0.045
DEFAULT_MIN_EXPIRY_DAYS = 1.0 / 24.0  # 1 hour floor to prevent zero-horizon division blowup
DEFAULT_COHERENCE_TOL = 0.02
DEFAULT_MIN_TRADES_FOR_CONCLUSION = 30
PROB_EPS = 1e-6

EXPIRY_BUCKETS: tuple[tuple[str, float, float | None], ...] = (
    ("lt_1d", 0.0, 1.0),
    ("1d_to_7d", 1.0, 7.0),
    ("7d_to_30d", 7.0, 30.0),
    ("30d_to_90d", 30.0, 90.0),
    ("90d_to_180d", 90.0, 180.0),
    ("gt_180d", 180.0, None),
)


class CalibrationStudyError(RuntimeError):
    """Base error with machine-readable fail-closed error code."""

    def __init__(self, error_code: str, message: str):
        super().__init__(message)
        self.error_code = error_code


class CalibrationInputError(CalibrationStudyError):
    """Raised when required real input files, tables, or columns are missing or invalid."""


class BoundaryViolationError(CalibrationStudyError):
    """Raised when input trades or metadata violate an active ProtectedWindowBoundary."""


@dataclasses.dataclass(frozen=True)
class TradeObservation:
    """Normalized resolved Polymarket observation joined from markets + quant."""

    market_id: str
    event_id: str
    category: str
    neg_risk: bool
    timestamp_utc: str
    timestamp_s: float
    end_date_utc: str
    days_to_expiry: float
    price: float  # token1 (YES) implied probability in (0, 1)
    outcome: int  # 1 if token1/YES resolved true, 0 otherwise
    usd_amount: float


def canonical_json(obj: Any) -> str:
    """Deterministic UTF-8 canonical JSON matching MondayV3 SHA-256 hashing."""

    def _norm(val: Any) -> Any:
        if isinstance(val, dict):
            return {k: _norm(val[k]) for k in sorted(val.keys()) if val[k] is not None}
        if isinstance(val, (list, tuple)):
            return [_norm(v) for v in val]
        if isinstance(val, float):
            if not math.isfinite(val):
                raise CalibrationInputError("non_finite_float", f"Non-finite float encountered: {val}")
            return 0.0 if val == 0.0 else round(val, 10)
        return val

    return json.dumps(_norm(obj), separators=(",", ":"), ensure_ascii=False)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def parse_utc_timestamp(raw: Any) -> tuple[float, str]:
    """Parses epoch seconds/ms/ns, datetime objects, or ISO-8601 UTC strings."""
    if raw is None:
        raise CalibrationInputError("invalid_timestamp", "Timestamp value is null")
    if isinstance(raw, dt.datetime):
        aware = raw.replace(tzinfo=dt.timezone.utc) if raw.tzinfo is None else raw.astimezone(dt.timezone.utc)
        ts = aware.timestamp()
        return ts, aware.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        val = float(raw)
        if not math.isfinite(val):
            raise CalibrationInputError("invalid_timestamp", f"Non-finite numeric timestamp: {raw}")
        if abs(val) > 1e15:  # nanoseconds
            val /= 1e9
        elif abs(val) > 1e12:  # milliseconds
            val /= 1e3
        aware = dt.datetime.fromtimestamp(val, tz=dt.timezone.utc)
        return val, aware.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    s = str(raw).strip()
    if not s:
        raise CalibrationInputError("invalid_timestamp", "Empty timestamp string")
    if s.isdigit():
        return parse_utc_timestamp(int(s))
    iso = s[:-1] + "+00:00" if s.endswith("Z") else s
    try:
        parsed = dt.datetime.fromisoformat(iso)
    except ValueError as exc:
        raise CalibrationInputError("invalid_timestamp", f"Unparseable UTC timestamp '{raw}'") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    else:
        parsed = parsed.astimezone(dt.timezone.utc)
    return parsed.timestamp(), parsed.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def clamp_prob(p: float, eps: float = PROB_EPS) -> float:
    if not math.isfinite(p):
        raise ValueError(f"Probability must be finite, got {p}")
    return min(max(float(p), eps), 1.0 - eps)


def page_clemen_pi(p: float, delta: float = DEFAULT_DELTA, gamma: float = DEFAULT_GAMMA) -> float:
    """Page & Clemen (2013) favorite-longshot bias calibration curve.

    pi(p; delta, gamma) = 1 / ((delta * (1 - p) / p) ** (1 / gamma) + 1)
    """
    if not math.isfinite(delta) or delta <= 0.0:
        raise ValueError(f"delta must be finite and > 0, got {delta}")
    if not math.isfinite(gamma) or gamma <= 0.0:
        raise ValueError(f"gamma must be finite and > 0, got {gamma}")
    pc = clamp_prob(p)
    odds_ratio = delta * (1.0 - pc) / pc
    # Compute in log-domain for overflow immunity at extreme probabilities
    log_term = (1.0 / gamma) * math.log(odds_ratio)
    if log_term > 700.0:
        return 0.0
    if log_term < -700.0:
        return 1.0
    return 1.0 / (math.exp(log_term) + 1.0)


def polymarket_v2_fee(p: float, fee_rate: float = DEFAULT_V2_FEE_RATE) -> float:
    """Polymarket V2 fee per outcome share: f * p * (1 - p)."""
    if not math.isfinite(fee_rate) or fee_rate < 0.0:
        raise ValueError(f"fee_rate must be finite and >= 0, got {fee_rate}")
    pc = min(max(float(p), 0.0), 1.0)
    return fee_rate * pc * (1.0 - pc)


def expected_annualized_excess_return(
    p: float,
    pi: float,
    days_to_expiry: float,
    *,
    side: str = "yes",
    fee_rate: float = DEFAULT_V2_FEE_RATE,
    risk_free_rate: float = DEFAULT_RISK_FREE_RATE,
    min_expiry_days: float = DEFAULT_MIN_EXPIRY_DAYS,
) -> dict[str, float]:
    """Computes holding net return, annualized net return, and annualized excess return over r_f.

    For side='yes': buy YES at p + fee(p), expected payoff pi.
    For side='no': buy NO at (1 - p) + fee(p), expected payoff 1 - pi.
    """
    pc = clamp_prob(p)
    pic = clamp_prob(pi)
    fee = polymarket_v2_fee(pc, fee_rate)
    t_days = max(float(days_to_expiry), float(min_expiry_days))
    t_years = t_days / 365.0
    if side == "yes":
        cost = pc + fee
        exp_pnl = pic - cost
    elif side == "no":
        cost = (1.0 - pc) + fee
        exp_pnl = (1.0 - pic) - cost
    else:
        raise ValueError(f"Unsupported side '{side}'; expected 'yes' or 'no'")
    holding_return = exp_pnl / cost
    annualized_net_return = holding_return / t_years
    annualized_excess_return = annualized_net_return - risk_free_rate
    return {
        "fee_per_share": fee,
        "capital_cost_per_share": cost,
        "expected_holding_pnl": exp_pnl,
        "expected_holding_return": holding_return,
        "annualized_net_return": annualized_net_return,
        "annualized_excess_return": annualized_excess_return,
        "annualized_excess_return_bps": annualized_excess_return * 10_000.0,
    }


def classify_expiry_bucket(days_to_expiry: float) -> str:
    d = max(0.0, float(days_to_expiry))
    for name, lo, hi in EXPIRY_BUCKETS:
        if hi is None:
            if d >= lo:
                return name
        elif lo <= d < hi:
            return name
    return EXPIRY_BUCKETS[-1][0]


def fit_page_clemen_mle(
    prices: Sequence[float],
    outcomes: Sequence[int],
    *,
    l2_reg: float = 1e-6,
    max_iter: int = 80,
    tol: float = 1e-9,
) -> dict[str, Any]:
    """Deterministic damped Newton-Raphson MLE fit of (delta, gamma) in logit space.

    Since logit(pi(p)) = alpha + beta * logit(p) with:
      beta = 1 / gamma > 0
      alpha = -ln(delta) / gamma   =>   delta = exp(-alpha / beta)
    the negative log-likelihood is strictly convex in (alpha, beta).
    """
    n = len(prices)
    if n == 0 or n != len(outcomes):
        return {
            "delta": None,
            "gamma": None,
            "alpha": None,
            "beta": None,
            "converged": False,
            "iterations": 0,
            "sample_count": n,
            "reason": "insufficient_samples",
        }

    xs = [math.log(clamp_prob(p) / (1.0 - clamp_prob(p))) for p in prices]
    ys = [1.0 if int(y) == 1 else 0.0 for y in outcomes]
    y_sum = sum(ys)
    if y_sum == 0.0 or y_sum == float(n):
        return {
            "delta": None,
            "gamma": None,
            "alpha": None,
            "beta": None,
            "converged": False,
            "iterations": 0,
            "sample_count": n,
            "reason": "degenerate_single_class_outcomes",
        }

    # Initialize at neutral calibration (alpha=0, beta=1 -> delta=1, gamma=1)
    alpha = 0.0
    beta = 1.0
    converged = False
    iters = 0

    def _loss(a: float, b: float) -> float:
        total = 0.5 * l2_reg * (a * a + (b - 1.0) * (b - 1.0))
        for x, y in zip(xs, ys):
            z = a + b * x
            if z >= 0.0:
                total += z + math.log1p(math.exp(-z)) - y * z
            else:
                total += math.log1p(math.exp(z)) - y * z
        return total

    cur_loss = _loss(alpha, beta)
    for it in range(1, max_iter + 1):
        iters = it
        g0 = l2_reg * alpha
        g1 = l2_reg * (beta - 1.0)
        h00 = l2_reg
        h01 = 0.0
        h11 = l2_reg

        for x, y in zip(xs, ys):
            z = alpha + beta * x
            if z >= 0.0:
                ez = math.exp(-z)
                q = 1.0 / (1.0 + ez)
            else:
                ez = math.exp(z)
                q = ez / (1.0 + ez)
            diff = q - y
            w = max(q * (1.0 - q), 1e-12)
            g0 += diff
            g1 += diff * x
            h00 += w
            h01 += w * x
            h11 += w * x * x

        det = h00 * h11 - h01 * h01
        if det <= 1e-18:
            break
        step_a = -(h11 * g0 - h01 * g1) / det
        step_b = -(-h01 * g0 + h00 * g1) / det

        # Backtracking line search ensuring beta > 0.05 (gamma < 20) and strict descent
        lam = 1.0
        accepted = False
        while lam >= 1e-6:
            cand_a = alpha + lam * step_a
            cand_b = beta + lam * step_b
            if cand_b > 0.05:
                cand_loss = _loss(cand_a, cand_b)
                if cand_loss <= cur_loss + 1e-12:
                    alpha, beta, cur_loss = cand_a, cand_b, cand_loss
                    accepted = True
                    break
            lam *= 0.5

        if not accepted:
            break
        if max(abs(lam * step_a), abs(lam * step_b)) < tol:
            converged = True
            break

    gamma_hat = 1.0 / beta
    delta_hat = math.exp(max(min(-alpha * gamma_hat, 50.0), -50.0))
    return {
        "delta": delta_hat,
        "gamma": gamma_hat,
        "alpha": alpha,
        "beta": beta,
        "converged": converged,
        "iterations": iters,
        "sample_count": n,
    }


def compute_calibration_metrics(
    observations: Sequence[TradeObservation],
    *,
    delta: float = DEFAULT_DELTA,
    gamma: float = DEFAULT_GAMMA,
    fee_rate: float = DEFAULT_V2_FEE_RATE,
    risk_free_rate: float = DEFAULT_RISK_FREE_RATE,
    min_expiry_days: float = DEFAULT_MIN_EXPIRY_DAYS,
    ece_bins: int = 10,
) -> dict[str, Any]:
    """Computes Brier, Log-Loss, ECE, MLE refit, and capital-time-weighted annualized excess return."""
    n = len(observations)
    if n == 0:
        return {
            "tradeCount": 0,
            "uniqueMarketCount": 0,
            "meanMarketPrice": 0.0,
            "empiricalWinRate": 0.0,
            "brierScoreMarket": 0.0,
            "brierScorePageClemen": 0.0,
            "brierAdvantagePageClemen": 0.0,
            "logLossMarket": 0.0,
            "logLossPageClemen": 0.0,
            "eceMarket": 0.0,
            "ecePageClemen": 0.0,
            "meanDaysToExpiry": 0.0,
            "meanV2FeeBps": 0.0,
            "grossReturnBps": 0.0,
            "netReturnBps": 0.0,
            "annualizedNetReturnBps": 0.0,
            "annualizedExcessReturnBps": 0.0,
            "strategyActionableTrades": 0,
            "fitted": fit_page_clemen_mle([], []),
        }

    prices = [obs.price for obs in observations]
    outcomes = [obs.outcome for obs in observations]
    pc_probs = [page_clemen_pi(p, delta=delta, gamma=gamma) for p in prices]

    brier_mkt = sum((p - y) ** 2 for p, y in zip(prices, outcomes)) / n
    brier_pc = sum((pi - y) ** 2 for pi, y in zip(pc_probs, outcomes)) / n

    def _ll(probs: Sequence[float]) -> float:
        acc = 0.0
        for pr, y in zip(probs, outcomes):
            prc = clamp_prob(pr)
            acc += -(y * math.log(prc) + (1 - y) * math.log(1.0 - prc))
        return acc / n

    def _ece(probs: Sequence[float]) -> float:
        buckets: list[list[tuple[float, int]]] = [[] for _ in range(ece_bins)]
        for pr, y in zip(probs, outcomes):
            idx = min(int(clamp_prob(pr) * ece_bins), ece_bins - 1)
            buckets[idx].append((pr, y))
        err = 0.0
        for b in buckets:
            if not b:
                continue
            avg_p = sum(x[0] for x in b) / len(b)
            avg_y = sum(x[1] for x in b) / len(b)
            err += (len(b) / n) * abs(avg_p - avg_y)
        return err

    ll_mkt = _ll(prices)
    ll_pc = _ll(pc_probs)
    ece_mkt = _ece(prices)
    ece_pc = _ece(pc_probs)

    # Evaluate calibration-directed FLB trading rule (buy YES when pi(p) > p + fee(p);
    # buy NO when (1 - pi(p)) > (1 - p) + fee(p), i.e. pi(p) < p - fee(p)).
    # Also compute unconditional favorite-tilt return across all observations so even when
    # fee filters out trades, capital-time return is transparent and auditable.
    total_gross_pnl = 0.0
    total_net_pnl = 0.0
    total_capital = 0.0
    total_capital_years = 0.0
    total_fee_bps_acc = 0.0
    actionable_trades = 0
    actionable_wins = 0

    for obs, pi in zip(observations, pc_probs):
        p = clamp_prob(obs.price)
        y = obs.outcome
        fee = polymarket_v2_fee(p, fee_rate)
        t_years = max(obs.days_to_expiry, min_expiry_days) / 365.0
        w = max(obs.usd_amount, 1.0)

        if pi > p + fee:
            # Buy YES (underpriced favorite)
            shares = w / (p + fee)
            gross_pnl = shares * (y - p)
            net_pnl = shares * (y - p - fee)
            cap = w
            fee_bps = (fee / (p + fee)) * 10_000.0
            won = y == 1
        elif pi < p - fee:
            # Buy NO (overpriced longshot YES)
            shares = w / ((1.0 - p) + fee)
            gross_pnl = shares * ((1 - y) - (1.0 - p))
            net_pnl = shares * ((1 - y) - (1.0 - p) - fee)
            cap = w
            fee_bps = (fee / ((1.0 - p) + fee)) * 10_000.0
            won = y == 0
        else:
            continue

        actionable_trades += 1
        if won:
            actionable_wins += 1
        total_gross_pnl += gross_pnl
        total_net_pnl += net_pnl
        total_capital += cap
        total_capital_years += cap * t_years
        total_fee_bps_acc += fee_bps

    if actionable_trades > 0 and total_capital > 0.0 and total_capital_years > 0.0:
        gross_ret_bps = (total_gross_pnl / total_capital) * 10_000.0
        net_ret_bps = (total_net_pnl / total_capital) * 10_000.0
        ann_net_ret = total_net_pnl / total_capital_years
        ann_net_bps = ann_net_ret * 10_000.0
        ann_excess_bps = (ann_net_ret - risk_free_rate) * 10_000.0
        mean_fee_bps = total_fee_bps_acc / actionable_trades
        strategy_win_rate = actionable_wins / actionable_trades
    else:
        gross_ret_bps = 0.0
        net_ret_bps = 0.0
        ann_net_bps = 0.0
        ann_excess_bps = -risk_free_rate * 10_000.0 if actionable_trades == 0 else 0.0
        mean_fee_bps = (sum(polymarket_v2_fee(p, fee_rate) / max(p, PROB_EPS) for p in prices) / n) * 10_000.0
        strategy_win_rate = 0.0

    fitted = fit_page_clemen_mle(prices, outcomes)
    brier_fitted: float | None = None
    brier_adv_fitted: float | None = None
    if fitted["delta"] is not None and fitted["gamma"] is not None:
        fit_probs = [page_clemen_pi(p, delta=fitted["delta"], gamma=fitted["gamma"]) for p in prices]
        brier_fitted = sum((fp - y) ** 2 for fp, y in zip(fit_probs, outcomes)) / n
        brier_adv_fitted = brier_mkt - brier_fitted

    return {
        "tradeCount": n,
        "uniqueMarketCount": len({o.market_id for o in observations}),
        "meanMarketPrice": sum(prices) / n,
        "empiricalWinRate": sum(outcomes) / n,
        "strategyActionableTrades": actionable_trades,
        "strategyWinRate": strategy_win_rate,
        "brierScoreMarket": brier_mkt,
        "brierScorePageClemen": brier_pc,
        "brierAdvantagePageClemen": brier_mkt - brier_pc,
        "brierScoreFitted": brier_fitted,
        "brierAdvantageFitted": brier_adv_fitted,
        "logLossMarket": ll_mkt,
        "logLossPageClemen": ll_pc,
        "logLossAdvantagePageClemen": ll_mkt - ll_pc,
        "eceMarket": ece_mkt,
        "ecePageClemen": ece_pc,
        "meanDaysToExpiry": sum(o.days_to_expiry for o in observations) / n,
        "meanV2FeeBps": mean_fee_bps,
        "grossReturnBps": gross_ret_bps,
        "netReturnBps": net_ret_bps,
        "annualizedNetReturnBps": ann_net_bps,
        "annualizedExcessReturnBps": ann_excess_bps,
        "fitted": fitted,
    }


def evaluate_negrisk_simplex_coherence(
    observations: Sequence[TradeObservation],
    *,
    delta: float = DEFAULT_DELTA,
    gamma: float = DEFAULT_GAMMA,
    coherence_tol: float = DEFAULT_COHERENCE_TOL,
    max_event_summaries: int = 64,
) -> dict[str, Any]:
    """Checks multi-outcome NegRisk simplex probability coherence (`sum(pi_YES)` vs `1.0`).

    Groups NegRisk (or multi-child `event_id` with >= 2 distinct markets) by `event_id`,
    takes each child market's latest observed YES price in the sample window, and measures:
      - Market simplex sum `sum(p_YES)` and absolute drift `|sum(p_YES) - 1.0|`
      - Unnormalized Page & Clemen sum `sum(pi_YES)` and absolute drift `|sum(pi_YES) - 1.0|`
      - Simplex-renormalized probabilities `pi_YES_norm = pi_YES / sum(pi_YES)` verifying sum == 1.0.
    """
    latest_by_event_market: dict[str, dict[str, TradeObservation]] = {}
    for obs in observations:
        if not obs.event_id:
            continue
        ev_map = latest_by_event_market.setdefault(obs.event_id, {})
        prev = ev_map.get(obs.market_id)
        if prev is None or obs.timestamp_s >= prev.timestamp_s:
            ev_map[obs.market_id] = obs

    event_results: list[dict[str, Any]] = []
    for event_id in sorted(latest_by_event_market.keys()):
        leg_map = latest_by_event_market[event_id]
        legs = list(leg_map.values())
        if len(legs) < 2:
            continue
        if not any(leg.neg_risk for leg in legs):
            continue

        mkt_sum = sum(clamp_prob(leg.price) for leg in legs)
        raw_pis = [page_clemen_pi(leg.price, delta=delta, gamma=gamma) for leg in legs]
        pc_sum = sum(raw_pis)
        if pc_sum > 0.0:
            renorm_sum = sum(pi / pc_sum for pi in raw_pis)
        else:
            renorm_sum = 0.0

        mkt_drift = abs(mkt_sum - 1.0)
        pc_drift = abs(pc_sum - 1.0)
        renorm_err = abs(renorm_sum - 1.0)
        event_results.append({
            "eventId": event_id,
            "outcomeLegCount": len(legs),
            "marketProbSum": mkt_sum,
            "marketAbsDrift": mkt_drift,
            "pageClemenProbSum": pc_sum,
            "pageClemenAbsDrift": pc_drift,
            "pageClemenCoherent": pc_drift <= coherence_tol,
            "renormalizedProbSum": renorm_sum,
            "renormalizedAbsError": renorm_err,
        })

    if not event_results:
        return {
            "checkedEventCount": 0,
            "coherenceTolerance": coherence_tol,
            "violationCount": 0,
            "violationRate": 0.0,
            "meanMarketSum": None,
            "meanPageClemenSum": None,
            "maxAbsMarketDrift": 0.0,
            "maxAbsPageClemenDrift": 0.0,
            "maxRenormalizedSimplexError": 0.0,
            "requiresSimplexRenormalization": False,
            "eventSummaries": [],
        }

    violations = [e for e in event_results if not e["pageClemenCoherent"]]
    n_ev = len(event_results)
    # Sort largest drift first for concise bounded audit visibility (zero raw rows)
    top_events = sorted(
        event_results,
        key=lambda e: (-e["pageClemenAbsDrift"], e["eventId"]),
    )[:max_event_summaries]

    return {
        "checkedEventCount": n_ev,
        "coherenceTolerance": coherence_tol,
        "violationCount": len(violations),
        "violationRate": len(violations) / n_ev,
        "meanMarketSum": sum(e["marketProbSum"] for e in event_results) / n_ev,
        "meanPageClemenSum": sum(e["pageClemenProbSum"] for e in event_results) / n_ev,
        "maxAbsMarketDrift": max(e["marketAbsDrift"] for e in event_results),
        "maxAbsPageClemenDrift": max(e["pageClemenAbsDrift"] for e in event_results),
        "maxRenormalizedSimplexError": max(e["renormalizedAbsError"] for e in event_results),
        "requiresSimplexRenormalization": len(violations) > 0,
        "eventSummaries": top_events,
    }


def _parse_outcome_binary(raw_outcome: Any, outcome1_label: str = "YES") -> int | None:
    if raw_outcome is None:
        return None
    if isinstance(raw_outcome, bool):
        return 1 if raw_outcome else 0
    if isinstance(raw_outcome, (int, float)):
        if raw_outcome == 1 or raw_outcome == 1.0:
            return 1
        if raw_outcome == 0 or raw_outcome == 0.0:
            return 0
        return None
    s = str(raw_outcome).strip().lower()
    if not s or s in ("none", "null", "unresolved", "open", "void", "canceled", "cancelled", "n/a"):
        return None
    if s in ("1", "1.0", "true", "yes", "token1", outcome1_label.strip().lower()):
        return 1
    if s in ("0", "0.0", "false", "no", "token2"):
        return 0
    return None


def _parse_bool(raw: Any) -> bool:
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, (int, float)):
        return bool(raw)
    return str(raw or "").strip().lower() in ("true", "1", "yes", "t")


def _read_table_rows(path: Path, table_hint: str) -> tuple[list[dict[str, Any]], str]:
    """Reads Parquet, CSV, or JSONL cleanly with fail-closed missing-file checks."""
    if not path.exists() or not path.is_file():
        raise CalibrationInputError(
            "missing_input_file",
            f"Fail-closed: required {table_hint} input file does not exist: {path}",
        )
    suffix = path.suffix.lower()
    if suffix == ".parquet":
        if _duckdb is not None:
            con = _duckdb.connect(":memory:")
            try:
                rel = con.sql(f"SELECT * FROM read_parquet('{path.as_posix().replace(chr(39), chr(39)*2)}')")
                cols = [d[0] for d in rel.description]
                rows = [dict(zip(cols, rec)) for rec in rel.fetchall()]
                return rows, "duckdb"
            finally:
                con.close()
        if _pq is not None:
            table = _pq.read_table(path)
            return table.to_pylist(), "pyarrow"
        raise CalibrationInputError(
            "parquet_engine_unavailable",
            "Fail-closed: neither duckdb nor pyarrow is installed to read Parquet files",
        )
    if suffix == ".csv":
        with path.open("r", encoding="utf-8", newline="") as fh:
            return list(csv.DictReader(fh)), "stdlib_csv"
    if suffix in (".jsonl", ".ndjson"):
        rows = []
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))
        return rows, "stdlib_jsonl"
    if suffix == ".json":
        with path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, list):
            raise CalibrationInputError("invalid_json_table", f"Expected JSON array in {path}")
        return data, "stdlib_json"
    raise CalibrationInputError("unsupported_input_format", f"Unsupported file format '{suffix}' for {path}")


def _assert_timestamp_outside_protected_windows(
    ts_s: float,
    protected_windows: Sequence[dict[str, Any]],
) -> None:
    """Fail-closed check that a single UTC timestamp neither overlaps nor breaches purge gap of any protected window."""
    for w in protected_windows:
        w_from_s = w["from_s"]
        w_to_s = w["to_s"]
        purge_s = w["purge_s"]
        if w_from_s <= ts_s <= w_to_s:
            raise BoundaryViolationError(
                "protected_window_temporal_overlap",
                f"Input slice contains timestamp overlapping protected window '{w.get('windowId')}' [{w['rangeFrom']} .. {w['rangeTo']}]",
            )
        gap_s = (ts_s - w_to_s) if ts_s > w_to_s else (w_from_s - ts_s)
        if gap_s < purge_s:
            raise BoundaryViolationError(
                "protected_window_purge_gap_violation",
                f"Input slice violates {purge_s}s purge gap around protected window '{w.get('windowId')}' (actual gap {int(gap_s)}s)",
            )


def _preflight_quant_timestamps_against_windows(
    raw_timestamps: Sequence[Any],
    protected_windows: Sequence[dict[str, Any]],
) -> None:
    """Rejects un-prefiltered input slices containing protected-window or purge-gap timestamps before joining."""
    if not protected_windows:
        return
    for raw_ts in raw_timestamps:
        if raw_ts is None:
            continue
        ts_s, _ = parse_utc_timestamp(raw_ts)
        _assert_timestamp_outside_protected_windows(ts_s, protected_windows)


def _load_via_duckdb_join(
    markets_path: Path | None,
    quant_path: Path | None,
    duckdb_path: Path | None,
    as_of_s: float | None,
    protected_windows: Sequence[dict[str, Any]] | None = None,
) -> tuple[list[TradeObservation], dict[str, Any]]:
    """Executes streaming DuckDB SQL join when duckdb is installed."""
    if _duckdb is None:
        raise CalibrationInputError(
            "duckdb_not_installed",
            "Fail-closed: duckdb Python package is required to query .duckdb databases directly",
        )

    if duckdb_path is not None:
        if not duckdb_path.exists() or not duckdb_path.is_file():
            raise CalibrationInputError(
                "missing_input_file",
                f"Fail-closed: required DuckDB database file does not exist: {duckdb_path}",
            )
        con = _duckdb.connect(str(duckdb_path), read_only=True)
        markets_expr = "markets"
        quant_expr = "quant"
        provenance = {
            "engineUsed": "duckdb",
            "duckdbPath": str(duckdb_path),
            "duckdbSha256": sha256_file(duckdb_path),
            "duckdbBytes": duckdb_path.stat().st_size,
        }
    else:
        assert markets_path is not None and quant_path is not None
        for label, p in (("markets", markets_path), ("quant", quant_path)):
            if not p.exists() or not p.is_file():
                raise CalibrationInputError(
                    "missing_input_file",
                    f"Fail-closed: required {label} file does not exist: {p}",
                )
        con = _duckdb.connect(":memory:")
        m_esc = markets_path.as_posix().replace("'", "''")
        q_esc = quant_path.as_posix().replace("'", "''")
        markets_expr = f"read_parquet('{m_esc}')"
        quant_expr = f"read_parquet('{q_esc}')"
        provenance = {
            "engineUsed": "duckdb",
            "marketsPath": str(markets_path),
            "marketsSha256": sha256_file(markets_path),
            "marketsBytes": markets_path.stat().st_size,
            "quantPath": str(quant_path),
            "quantSha256": sha256_file(quant_path),
            "quantBytes": quant_path.stat().st_size,
        }

    try:
        m_cols = {d[0].lower(): d[0] for d in con.sql(f"SELECT * FROM {markets_expr} LIMIT 0").description}
        q_cols = {d[0].lower(): d[0] for d in con.sql(f"SELECT * FROM {quant_expr} LIMIT 0").description}

        m_id_col = m_cols.get("id") or m_cols.get("market_id")
        m_end_col = m_cols.get("end_date") or m_cols.get("end_date_utc") or m_cols.get("closes_at")
        m_win_col = m_cols.get("winning_outcome") or m_cols.get("resolved_outcome") or m_cols.get("outcome")
        q_mid_col = q_cols.get("market_id") or q_cols.get("id")
        q_ts_col = q_cols.get("timestamp") or q_cols.get("timestamp_utc") or q_cols.get("ts")
        q_px_col = q_cols.get("price_token1") or q_cols.get("price")

        if not (m_id_col and m_end_col and m_win_col):
            raise CalibrationInputError(
                "missing_required_columns",
                f"Fail-closed: markets table missing required columns (found: {sorted(m_cols.keys())})",
            )
        if not (q_mid_col and q_ts_col and q_px_col):
            raise CalibrationInputError(
                "missing_required_columns",
                f"Fail-closed: quant table missing required columns (found: {sorted(q_cols.keys())})",
            )

        # Pre-materialization boundary enforcement: verify quant input slice is strictly prefiltered
        # outside all Monday-authorized protected windows + purge margins BEFORE joining markets.
        if protected_windows:
            bounds_row = con.sql(
                f'SELECT MIN(q."{q_ts_col}"), MAX(q."{q_ts_col}") FROM {quant_expr} AS q'
            ).fetchone()
            if bounds_row and bounds_row[0] is not None and bounds_row[1] is not None:
                min_s, _ = parse_utc_timestamp(bounds_row[0])
                max_s, _ = parse_utc_timestamp(bounds_row[1])
                needs_row_scan = False
                for w in protected_windows:
                    if min_s <= (w["to_s"] + w["purge_s"]) and max_s >= (w["from_s"] - w["purge_s"]):
                        needs_row_scan = True
                        break
                if needs_row_scan:
                    ts_rows = con.sql(f'SELECT DISTINCT q."{q_ts_col}" FROM {quant_expr} AS q').fetchall()
                    _preflight_quant_timestamps_against_windows([r[0] for r in ts_rows], protected_windows)

        m_event_sel = f'm."{m_cols["event_id"]}"' if "event_id" in m_cols else "''"
        m_cat_sel = f'm."{m_cols["category"]}"' if "category" in m_cols else "'uncategorized'"
        m_neg_sel = f'm."{m_cols["neg_risk"]}"' if "neg_risk" in m_cols else "FALSE"
        m_out1_sel = f'm."{m_cols["outcome1"]}"' if "outcome1" in m_cols else "'YES'"
        q_usd_sel = f'q."{q_cols["usd_amount"]}"' if "usd_amount" in q_cols else "1.0"

        sql = f"""
            SELECT
                CAST(q."{q_mid_col}" AS VARCHAR) AS market_id,
                CAST({m_event_sel} AS VARCHAR) AS event_id,
                CAST({m_cat_sel} AS VARCHAR) AS category,
                {m_neg_sel} AS neg_risk,
                q."{q_ts_col}" AS ts_raw,
                m."{m_end_col}" AS end_raw,
                CAST(q."{q_px_col}" AS DOUBLE) AS price_val,
                m."{m_win_col}" AS win_raw,
                CAST({m_out1_sel} AS VARCHAR) AS outcome1_label,
                CAST({q_usd_sel} AS DOUBLE) AS usd_amount
            FROM {quant_expr} AS q
            INNER JOIN {markets_expr} AS m
                ON CAST(q."{q_mid_col}" AS VARCHAR) = CAST(m."{m_id_col}" AS VARCHAR)
        """
        raw_rows = con.sql(sql).fetchall()
    finally:
        con.close()

    observations: list[TradeObservation] = []
    skipped_unresolved = 0
    skipped_bad_price = 0
    skipped_post_as_of = 0
    skipped_unresolved_as_of = 0
    for rec in raw_rows:
        market_id, event_id, category, neg_risk, ts_raw, end_raw, price_val, win_raw, out1_label, usd_amt = rec
        outcome_bin = _parse_outcome_binary(win_raw, out1_label or "YES")
        if outcome_bin is None:
            skipped_unresolved += 1
            continue
        if price_val is None or not math.isfinite(float(price_val)) or not (0.0 < float(price_val) < 1.0):
            skipped_bad_price += 1
            continue
        ts_s, ts_iso = parse_utc_timestamp(ts_raw)
        if as_of_s is not None and ts_s > as_of_s:
            skipped_post_as_of += 1
            continue
        end_s, end_iso = parse_utc_timestamp(end_raw)
        if as_of_s is not None and end_s > as_of_s:
            skipped_unresolved_as_of += 1
            continue
        days_to_exp = max(0.0, (end_s - ts_s) / 86_400.0)
        cat_clean = (str(category or "").strip().lower() or "uncategorized")
        observations.append(TradeObservation(
            market_id=str(market_id),
            event_id=str(event_id or ""),
            category=cat_clean,
            neg_risk=_parse_bool(neg_risk),
            timestamp_utc=ts_iso,
            timestamp_s=ts_s,
            end_date_utc=end_iso,
            days_to_expiry=days_to_exp,
            price=float(price_val),
            outcome=outcome_bin,
            usd_amount=float(usd_amt) if (usd_amt is not None and math.isfinite(float(usd_amt)) and float(usd_amt) > 0.0) else 1.0,
        ))

    provenance["skippedUnresolvedCount"] = skipped_unresolved
    provenance["skippedZeroOrOutOfRangePriceCount"] = skipped_bad_price
    provenance["skippedPostAsOfCount"] = skipped_post_as_of
    provenance["skippedUnresolvedAsOfCount"] = skipped_unresolved_as_of
    return observations, provenance


def load_joined_observations(
    *,
    markets_path: Path | None = None,
    quant_path: Path | None = None,
    duckdb_path: Path | None = None,
    as_of_utc: str | None = None,
    protected_windows: Sequence[dict[str, Any]] | None = None,
) -> tuple[list[TradeObservation], dict[str, Any]]:
    """Loads & joins markets + quant strictly from real files on disk (never synthetic fallback)."""
    as_of_s: float | None = None
    if as_of_utc is not None:
        as_of_s, _ = parse_utc_timestamp(as_of_utc)

    if duckdb_path is not None:
        return _load_via_duckdb_join(None, None, duckdb_path, as_of_s, protected_windows=protected_windows)

    if markets_path is None or quant_path is None:
        raise CalibrationInputError(
            "missing_input_arguments",
            "Fail-closed: specify either --duckdb <file> or both --markets <file> and --quant <file>",
        )

    for label, p in (("markets", markets_path), ("quant", quant_path)):
        if not p.exists() or not p.is_file():
            raise CalibrationInputError(
                "missing_input_file",
                f"Fail-closed: required {label} input file does not exist: {p}",
            )

    if _duckdb is not None and markets_path.suffix.lower() == ".parquet" and quant_path.suffix.lower() == ".parquet":
        return _load_via_duckdb_join(markets_path, quant_path, None, as_of_s, protected_windows=protected_windows)

    quant_rows, q_engine = _read_table_rows(quant_path, "quant")
    if not quant_rows:
        raise CalibrationInputError("empty_quant_table", f"Fail-closed: quant table is empty: {quant_path}")

    # Pre-materialization boundary check: verify quant slice timestamps BEFORE reading or joining markets.
    if protected_windows:
        raw_ts_values: list[Any] = []
        for row in quant_rows:
            lower = {k.lower(): v for k, v in row.items()}
            ts_raw = lower.get("timestamp") if lower.get("timestamp") is not None else (lower.get("timestamp_utc") or lower.get("ts"))
            if ts_raw is not None:
                raw_ts_values.append(ts_raw)
        _preflight_quant_timestamps_against_windows(raw_ts_values, protected_windows)

    markets_rows, m_engine = _read_table_rows(markets_path, "markets")
    if not markets_rows:
        raise CalibrationInputError("empty_markets_table", f"Fail-closed: markets table is empty: {markets_path}")

    markets_by_id: dict[str, dict[str, Any]] = {}
    for row in markets_rows:
        lower = {k.lower(): v for k, v in row.items()}
        mid = lower.get("id") if lower.get("id") is not None else lower.get("market_id")
        end_raw = lower.get("end_date") or lower.get("end_date_utc") or lower.get("closes_at")
        win_raw = (
            lower["winning_outcome"] if "winning_outcome" in lower
            else (lower["resolved_outcome"] if "resolved_outcome" in lower else lower.get("outcome"))
        )
        if mid is None or end_raw is None:
            raise CalibrationInputError(
                "missing_required_columns",
                "Fail-closed: markets rows require id/market_id, end_date, and winning_outcome columns",
            )
        markets_by_id[str(mid)] = {
            "event_id": str(lower.get("event_id") or ""),
            "category": str(lower.get("category") or "").strip().lower() or "uncategorized",
            "neg_risk": _parse_bool(lower.get("neg_risk", False)),
            "end_raw": end_raw,
            "win_raw": win_raw,
            "outcome1": str(lower.get("outcome1") or "YES"),
        }

    observations: list[TradeObservation] = []
    skipped_unresolved = 0
    skipped_bad_price = 0
    skipped_unmatched = 0
    skipped_post_as_of = 0
    skipped_unresolved_as_of = 0

    for row in quant_rows:
        lower = {k.lower(): v for k, v in row.items()}
        mid = lower.get("market_id") if lower.get("market_id") is not None else lower.get("id")
        ts_raw = lower.get("timestamp") if lower.get("timestamp") is not None else (lower.get("timestamp_utc") or lower.get("ts"))
        px_raw = lower.get("price_token1") if lower.get("price_token1") is not None else lower.get("price")
        if mid is None or ts_raw is None or px_raw is None:
            raise CalibrationInputError(
                "missing_required_columns",
                "Fail-closed: quant rows require market_id, timestamp, and price_token1/price columns",
            )
        mkt = markets_by_id.get(str(mid))
        if mkt is None:
            skipped_unmatched += 1
            continue
        outcome_bin = _parse_outcome_binary(mkt["win_raw"], mkt["outcome1"])
        if outcome_bin is None:
            skipped_unresolved += 1
            continue
        try:
            price_val = float(px_raw)
        except (TypeError, ValueError):
            skipped_bad_price += 1
            continue
        if not math.isfinite(price_val) or not (0.0 < price_val < 1.0):
            skipped_bad_price += 1
            continue
        ts_s, ts_iso = parse_utc_timestamp(ts_raw)
        if as_of_s is not None and ts_s > as_of_s:
            skipped_post_as_of += 1
            continue
        end_s, end_iso = parse_utc_timestamp(mkt["end_raw"])
        if as_of_s is not None and end_s > as_of_s:
            skipped_unresolved_as_of += 1
            continue
        days_to_exp = max(0.0, (end_s - ts_s) / 86_400.0)
        usd_raw = lower.get("usd_amount", 1.0)
        try:
            usd_val = float(usd_raw)
            if not math.isfinite(usd_val) or usd_val <= 0.0:
                usd_val = 1.0
        except (TypeError, ValueError):
            usd_val = 1.0

        observations.append(TradeObservation(
            market_id=str(mid),
            event_id=mkt["event_id"],
            category=mkt["category"],
            neg_risk=mkt["neg_risk"],
            timestamp_utc=ts_iso,
            timestamp_s=ts_s,
            end_date_utc=end_iso,
            days_to_expiry=days_to_exp,
            price=price_val,
            outcome=outcome_bin,
            usd_amount=usd_val,
        ))

    provenance = {
        "engineUsed": m_engine if m_engine == q_engine else f"{m_engine}+{q_engine}",
        "marketsPath": str(markets_path),
        "marketsSha256": sha256_file(markets_path),
        "marketsBytes": markets_path.stat().st_size,
        "quantPath": str(quant_path),
        "quantSha256": sha256_file(quant_path),
        "quantBytes": quant_path.stat().st_size,
        "skippedUnmatchedMarketCount": skipped_unmatched,
        "skippedUnresolvedCount": skipped_unresolved,
        "skippedZeroOrOutOfRangePriceCount": skipped_bad_price,
        "skippedPostAsOfCount": skipped_post_as_of,
        "skippedUnresolvedAsOfCount": skipped_unresolved_as_of,
    }
    return observations, provenance


def verify_protected_window_boundary_metadata(
    boundary_path: Path,
    *,
    dataset_family: str = SII_DATASET_FAMILY,
    now_s: float | None = None,
) -> dict[str, Any]:
    """Fail-closed metadata & integrity verifier for MondayV3 `monday.protected_window_boundary.v1` BEFORE reading data."""
    if not boundary_path.exists() or not boundary_path.is_file():
        raise BoundaryViolationError("missing_boundary_file", f"Boundary JSON file not found: {boundary_path}")
    try:
        raw = json.loads(boundary_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise BoundaryViolationError("malformed_boundary_json", f"Cannot parse boundary JSON: {exc}") from exc

    props = raw.get("validationSplitProperties") or raw.get("actionInput") or raw.get("properties") or raw
    if not isinstance(props, dict):
        raise BoundaryViolationError("invalid_boundary_structure", "Boundary payload must be a JSON object")

    if props.get("boundaryProjectionVersion") != BOUNDARY_PROJECTION_VERSION:
        raise BoundaryViolationError("invalid_boundary_projection_version", "Unexpected boundaryProjectionVersion")
    if props.get("datasetFamily") != dataset_family:
        raise BoundaryViolationError(
            "boundary_dataset_family_mismatch",
            f"Boundary family '{props.get('datasetFamily')}' != '{dataset_family}'",
        )
    if props.get("boundaryCompleteness") != "complete":
        raise BoundaryViolationError("incomplete_boundary_projection", "Boundary completeness must be 'complete'")
    if props.get("boundaryAuthorityProducer") not in ("proerror77/monday", "independent-evaluator", "operator"):
        raise BoundaryViolationError("unauthorized_boundary_producer", "Unauthorized boundary producer")

    gen_s, _ = parse_utc_timestamp(props.get("boundaryGeneratedAt"))
    exp_s, _ = parse_utc_timestamp(props.get("boundaryExpiresAt"))
    ref_now_s = now_s if now_s is not None else dt.datetime.now(dt.timezone.utc).timestamp()
    if gen_s >= exp_s:
        raise BoundaryViolationError("invalid_boundary_timestamps", "boundaryGeneratedAt >= boundaryExpiresAt")
    if ref_now_s >= exp_s:
        raise BoundaryViolationError("expired_boundary_projection", "ProtectedWindowBoundary has expired")

    try:
        windows = json.loads(props["protectedWindowsJson"])
        digests = json.loads(props.get("restrictedRefDigestsJson", "[]"))
    except Exception as exc:
        raise BoundaryViolationError("malformed_protected_windows_json", f"Invalid protectedWindowsJson: {exc}") from exc

    if not isinstance(windows, list) or len(windows) != props.get("protectedWindowCount"):
        raise BoundaryViolationError("protected_window_count_mismatch", "protectedWindowCount mismatch")

    expected_digest = sha256_text(canonical_json({
        "boundaryProjectionVersion": props["boundaryProjectionVersion"],
        "datasetFamily": props["datasetFamily"],
        "boundaryAuthorityProducer": props["boundaryAuthorityProducer"],
        "boundaryCompleteness": props["boundaryCompleteness"],
        "boundaryGeneratedAt": props["boundaryGeneratedAt"],
        "boundaryExpiresAt": props["boundaryExpiresAt"],
        "protectedWindowCount": props["protectedWindowCount"],
        "protectedWindows": windows,
        "restrictedRefDigests": digests,
    }))
    if props.get("boundaryIntegrityDigest") != expected_digest:
        raise BoundaryViolationError("boundary_integrity_digest_mismatch", "Boundary SHA-256 digest mismatch")

    parsed_windows: list[dict[str, Any]] = []
    for w in windows:
        w_from_s, _ = parse_utc_timestamp(w["rangeFrom"])
        w_to_s, _ = parse_utc_timestamp(w["rangeTo"])
        purge_s = max(int(w.get("purgeGapSeconds", MIN_PURGE_GAP_SECONDS)), MIN_PURGE_GAP_SECONDS)
        parsed_windows.append({
            "windowId": w.get("windowId"),
            "rangeFrom": w["rangeFrom"],
            "rangeTo": w["rangeTo"],
            "from_s": w_from_s,
            "to_s": w_to_s,
            "purge_s": purge_s,
        })

    return {
        "verified": True,
        "checkedWindowCount": len(parsed_windows),
        "boundaryIntegrityDigest": expected_digest,
        "parsedWindows": parsed_windows,
    }


def verify_protected_window_boundary(
    boundary_path: Path,
    observations: Sequence[TradeObservation],
    *,
    dataset_family: str = SII_DATASET_FAMILY,
    now_s: float | None = None,
) -> dict[str, Any]:
    """Fail-closed verifier matching MondayV3 `monday.protected_window_boundary.v1` contract."""
    meta = verify_protected_window_boundary_metadata(
        boundary_path,
        dataset_family=dataset_family,
        now_s=now_s,
    )
    parsed_windows = meta["parsedWindows"]
    if not observations:
        return {
            "verified": True,
            "checkedWindowCount": meta["checkedWindowCount"],
            "boundaryIntegrityDigest": meta["boundaryIntegrityDigest"],
        }

    for obs in observations:
        _assert_timestamp_outside_protected_windows(obs.timestamp_s, parsed_windows)

    return {
        "verified": True,
        "checkedWindowCount": meta["checkedWindowCount"],
        "boundaryIntegrityDigest": meta["boundaryIntegrityDigest"],
    }


def run_calibration_study(
    *,
    markets_path: Path | None = None,
    quant_path: Path | None = None,
    duckdb_path: Path | None = None,
    boundary_path: Path | None = None,
    as_of_utc: str | None = None,
    delta: float = DEFAULT_DELTA,
    gamma: float = DEFAULT_GAMMA,
    fee_rate: float = DEFAULT_V2_FEE_RATE,
    risk_free_rate: float = DEFAULT_RISK_FREE_RATE,
    min_expiry_days: float = DEFAULT_MIN_EXPIRY_DAYS,
    coherence_tol: float = DEFAULT_COHERENCE_TOL,
    study_id: str = "gov:study:pm-flb-calibration-v1",
    split_id: str | None = None,
    report_id: str | None = None,
    known_at_utc: str | None = None,
    min_trades_for_conclusion: int = DEFAULT_MIN_TRADES_FOR_CONCLUSION,
) -> dict[str, Any]:
    """Runs the complete offline Polymarket FLB calibration study and returns a MondayV3 JSON artifact."""
    # Mandatory Monday-authorized boundary verification BEFORE loading or joining any data files.
    if boundary_path is None:
        raise BoundaryViolationError(
            "missing_boundary_projection",
            "Fail-closed: Monday-authorized ProtectedWindowBoundary JSON (--boundary-json) is required before loading study rows",
        )
    boundary_meta = verify_protected_window_boundary_metadata(boundary_path)
    protected_windows = boundary_meta["parsedWindows"]

    observations, provenance = load_joined_observations(
        markets_path=markets_path,
        quant_path=quant_path,
        duckdb_path=duckdb_path,
        as_of_utc=as_of_utc,
        protected_windows=protected_windows,
    )
    if not observations:
        raise CalibrationInputError(
            "no_eligible_resolved_trades",
            "Fail-closed: zero eligible resolved trades found after joining markets and quant",
        )

    # Defense-in-depth post-join verification against the same verified boundary.
    for obs in observations:
        _assert_timestamp_outside_protected_windows(obs.timestamp_s, protected_windows)
    boundary_status: dict[str, Any] = {
        "verified": True,
        "checkedWindowCount": boundary_meta["checkedWindowCount"],
        "boundaryIntegrityDigest": boundary_meta["boundaryIntegrityDigest"],
    }

    # Sort deterministically for canonical reproducibility
    observations = sorted(observations, key=lambda o: (o.timestamp_s, o.market_id, o.price))
    period_from = observations[0].timestamp_utc
    period_to = observations[-1].timestamp_utc
    eff_known_at = known_at_utc or dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

    overall = compute_calibration_metrics(
        observations,
        delta=delta,
        gamma=gamma,
        fee_rate=fee_rate,
        risk_free_rate=risk_free_rate,
        min_expiry_days=min_expiry_days,
    )

    by_bucket_groups: dict[str, list[TradeObservation]] = {}
    by_cat_groups: dict[str, list[TradeObservation]] = {}
    by_cat_bucket_groups: dict[tuple[str, str], list[TradeObservation]] = {}
    for obs in observations:
        b = classify_expiry_bucket(obs.days_to_expiry)
        by_bucket_groups.setdefault(b, []).append(obs)
        by_cat_groups.setdefault(obs.category, []).append(obs)
        by_cat_bucket_groups.setdefault((obs.category, b), []).append(obs)

    bucket_order = [name for name, _, _ in EXPIRY_BUCKETS]
    by_time_to_expiry = [
        {
            "bucket": b,
            **compute_calibration_metrics(
                by_bucket_groups[b],
                delta=delta,
                gamma=gamma,
                fee_rate=fee_rate,
                risk_free_rate=risk_free_rate,
                min_expiry_days=min_expiry_days,
            ),
        }
        for b in bucket_order
        if b in by_bucket_groups
    ]

    by_category = [
        {
            "category": cat,
            **compute_calibration_metrics(
                by_cat_groups[cat],
                delta=delta,
                gamma=gamma,
                fee_rate=fee_rate,
                risk_free_rate=risk_free_rate,
                min_expiry_days=min_expiry_days,
            ),
        }
        for cat in sorted(by_cat_groups.keys())
    ]

    by_category_and_bucket = [
        {
            "category": cat,
            "bucket": b,
            **compute_calibration_metrics(
                by_cat_bucket_groups[(cat, b)],
                delta=delta,
                gamma=gamma,
                fee_rate=fee_rate,
                risk_free_rate=risk_free_rate,
                min_expiry_days=min_expiry_days,
            ),
        }
        for (cat, b) in sorted(by_cat_bucket_groups.keys(), key=lambda k: (k[0], bucket_order.index(k[1])))
    ]

    negrisk_coherence = evaluate_negrisk_simplex_coherence(
        observations,
        delta=delta,
        gamma=gamma,
        coherence_tol=coherence_tol,
    )

    negrisk_coherent = not bool(negrisk_coherence.get("requiresSimplexRenormalization", False))
    if overall["tradeCount"] < min_trades_for_conclusion:
        conclusion = "inconclusive"
    elif (
        overall["brierAdvantagePageClemen"] > 0.0
        and overall["annualizedExcessReturnBps"] > 0.0
        and negrisk_coherent
    ):
        conclusion = "meets_objectives"
    else:
        conclusion = "does_not_meet"

    study_payload = {
        "studyId": study_id,
        "title": "Polymarket Page & Clemen (2013) Favorite-Longshot Calibration & NegRisk Coherence Study",
        "owner": "research-agent",
        "paradigm": "prediction_parity",
        "hypothesisAxis": "calibration",
        "researchAllocationMode": "manual",
        "targetMetric": "annualized_excess_return_bps_and_brier_advantage",
        "targetThreshold": 0.0,
        "problem": (
            "Empirically test whether Page & Clemen (2013) favorite-longshot calibration "
            "(delta=0.94, gamma=0.80) improves Polymarket Brier score and delivers positive "
            "annualized excess return over risk-free rate r_f after V2 fee f*p*(1-p), while "
            "auditing multi-outcome NegRisk simplex probability coherence."
        ),
        "periodFrom": period_from,
        "periodTo": period_to,
        "datasetFamily": SII_DATASET_FAMILY,
        "knownAt": eff_known_at,
    }

    evidence_core = {
        "schemaVersion": ARTIFACT_SCHEMA_VERSION,
        "sourceId": SII_SOURCE_ID,
        "datasetFamily": SII_DATASET_FAMILY,
        "executable": False,
        "inputProvenance": provenance,
        "boundaryVerification": boundary_status,
        "parameters": {
            "baselineDelta": delta,
            "baselineGamma": gamma,
            "v2FeeRate": fee_rate,
            "riskFreeRateAnnual": risk_free_rate,
            "minExpiryDays": min_expiry_days,
            "coherenceTolerance": coherence_tol,
        },
        "overall": overall,
        "byTimeToExpiryBucket": by_time_to_expiry,
        "byCategory": by_category,
        "byCategoryAndBucket": by_category_and_bucket,
        "negRiskSimplexCoherence": negrisk_coherence,
    }
    evidence_digest = sha256_text(canonical_json(evidence_core))
    eff_report_id = report_id or f"gov:eval:pm-flb-calibration:{evidence_digest[:12]}"

    prediction_metrics_spec = {
        "brierScore": round(overall["brierScorePageClemen"], 8),
        "marketBrierScore": round(overall["brierScoreMarket"], 8),
        "cumulativeBrierAdvantage": round(overall["brierAdvantagePageClemen"], 8),
        "logLoss": round(overall["logLossPageClemen"], 8),
        "logLossAdvantage": round(overall["logLossAdvantagePageClemen"], 8),
        "ece": round(overall["ecePageClemen"], 8),
        "annualizedExcessReturnBps": round(overall["annualizedExcessReturnBps"], 4),
        "riskFreeRatePct": round(risk_free_rate * 100.0, 6),
        "negRiskSimplexDrift": round(negrisk_coherence["maxAbsPageClemenDrift"], 8),
        "sampleCount": int(overall["tradeCount"]),
    }

    prediction_metrics_detail = {
        "baselineDelta": delta,
        "baselineGamma": gamma,
        "v2FeeRate": fee_rate,
        "riskFreeRateAnnual": risk_free_rate,
        "annualizedNetReturnBps": round(overall["annualizedNetReturnBps"], 4),
        "brierScoreFitted": None if overall["brierScoreFitted"] is None else round(overall["brierScoreFitted"], 8),
        "brierAdvantageFitted": None if overall["brierAdvantageFitted"] is None else round(overall["brierAdvantageFitted"], 8),
        "logLossMarket": round(overall["logLossMarket"], 8),
        "eceMarket": round(overall["eceMarket"], 8),
        "fittedOverall": overall["fitted"],
        "byTimeToExpiryBucket": [
            {
                "bucket": row["bucket"],
                "tradeCount": row["tradeCount"],
                "brierScore": round(row["brierScorePageClemen"], 8),
                "marketBrierScore": round(row["brierScoreMarket"], 8),
                "brierAdvantage": round(row["brierAdvantagePageClemen"], 8),
                "ece": round(row["ecePageClemen"], 8),
                "annualizedExcessReturnBps": round(row["annualizedExcessReturnBps"], 4),
            }
            for row in by_time_to_expiry
        ],
        "negRiskSimplexCoherence": {
            "checkedEventCount": negrisk_coherence["checkedEventCount"],
            "violationCount": negrisk_coherence["violationCount"],
            "violationRate": round(negrisk_coherence["violationRate"], 6),
            "meanMarketSum": negrisk_coherence["meanMarketSum"],
            "meanPageClemenSum": negrisk_coherence["meanPageClemenSum"],
            "maxAbsMarketDrift": round(negrisk_coherence["maxAbsMarketDrift"], 8),
            "maxAbsPageClemenDrift": round(negrisk_coherence["maxAbsPageClemenDrift"], 8),
            "requiresSimplexRenormalization": negrisk_coherence["requiresSimplexRenormalization"],
        },
    }
    prediction_metrics_json = canonical_json(prediction_metrics_detail)
    if len(prediction_metrics_json) > 32768:
        prediction_metrics_detail["byTimeToExpiryBucket"] = prediction_metrics_detail["byTimeToExpiryBucket"][:16]
        prediction_metrics_json = canonical_json(prediction_metrics_detail)

    evaluation_report_payload = {
        "reportId": eff_report_id,
        "studyRef": study_id,
        **({"splitRef": split_id} if split_id else {}),
        "conclusion": conclusion,
        "evaluatorRole": "offline-calibration-study",
        "protocolVersion": "pm-flb-calibration-v1",
        "metrics": {
            "netReturnBps": round(overall["netReturnBps"], 6),
            "grossReturnBps": round(overall["grossReturnBps"], 6),
            "grossAccountingBasis": "pre_all_costs",
            "tradeCount": int(overall["strategyActionableTrades"]),
            "winRate": round(overall["strategyWinRate"], 6),
            "meanNetBps": round(overall["netReturnBps"], 6),
        },
        "costBreakdown": {
            "venueFeeBps": round(overall["meanV2FeeBps"], 6),
            "networkFeeBps": 0.0,
            "slippageBps": 0.0,
            "financingBps": 0.0,
            "totalCostBps": round(overall["meanV2FeeBps"], 6),
            "coverage": "partial",
            "unverifiedNotes": (
                "SII on-chain fills include Polymarket V2 fee f*p*(1-p) in costBreakdown "
                "(annualized risk-free hurdle r_f is tracked in predictionMetrics), "
                "and exclude CLOB L2 spread/queue slippage (SII-NO-L2-QUOTES)."
            ),
        },
        "predictionMetrics": prediction_metrics_spec,
        "predictionMetricsJson": prediction_metrics_json,
        "evidenceDigest": evidence_digest,
        "knownAt": eff_known_at,
        "dataClassification": {"sensitivity": "INTERNAL", "compartments": []},
        "markings": [],
    }

    artifact_without_sha = {
        "schemaVersion": ARTIFACT_SCHEMA_VERSION,
        "sourceId": SII_SOURCE_ID,
        "datasetFamily": SII_DATASET_FAMILY,
        "executable": False,
        "study": study_payload,
        "evaluationReport": evaluation_report_payload,
        "inputProvenance": provenance,
        "boundaryVerification": boundary_status,
        "calibrationParameters": {
            "baseline": {"delta": delta, "gamma": gamma},
            "fittedOverall": overall["fitted"],
            "v2FeeRate": fee_rate,
            "riskFreeRateAnnual": risk_free_rate,
        },
        "overall": overall,
        "byTimeToExpiryBucket": by_time_to_expiry,
        "byCategory": by_category,
        "byCategoryAndBucket": by_category_and_bucket,
        "negRiskSimplexCoherence": negrisk_coherence,
    }
    artifact_sha256 = sha256_text(canonical_json(artifact_without_sha))
    return {
        **artifact_without_sha,
        "artifactSha256": artifact_sha256,
    }


def _build_cli_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Polymarket Page & Clemen (2013) FLB Calibration & NegRisk Coherence Study (fail-closed offline module)",
    )
    p.add_argument("--markets", type=Path, default=None, help="Path to SII markets.parquet (or CSV/JSONL sample)")
    p.add_argument("--quant", type=Path, default=None, help="Path to SII quant.parquet (or CSV/JSONL sample)")
    p.add_argument("--duckdb", type=Path, default=None, help="Optional DuckDB file containing markets and quant tables")
    p.add_argument("--boundary-json", type=Path, default=None, help="Required Monday-authorized ProtectedWindowBoundary JSON file (fail-closed if omitted)")
    p.add_argument("--as-of", type=str, default=None, help="Optional strict ISO-8601 UTC PIT cutoff")
    p.add_argument("--delta", type=float, default=DEFAULT_DELTA, help="Page & Clemen delta parameter (default: 0.94)")
    p.add_argument("--gamma", type=float, default=DEFAULT_GAMMA, help="Page & Clemen gamma parameter (default: 0.80)")
    p.add_argument("--fee-rate", type=float, default=DEFAULT_V2_FEE_RATE, help="Polymarket V2 fee coefficient f in f*p*(1-p)")
    p.add_argument("--risk-free-rate", type=float, default=DEFAULT_RISK_FREE_RATE, help="Annualized risk-free hurdle rate r_f")
    p.add_argument("--min-expiry-days", type=float, default=DEFAULT_MIN_EXPIRY_DAYS, help="Floor on holding days T for annualization")
    p.add_argument("--coherence-tol", type=float, default=DEFAULT_COHERENCE_TOL, help="NegRisk simplex sum tolerance around 1.0")
    p.add_argument("--study-id", type=str, default="gov:study:pm-flb-calibration-v1", help="MondayV3 Study ID")
    p.add_argument("--split-id", type=str, default=None, help="Optional non-sensitive ValidationSplit ID")
    p.add_argument("--known-at", type=str, default=None, help="Optional deterministic knownAt UTC timestamp")
    p.add_argument("--output", type=Path, default=None, help="Output path for MondayV3 Study/EvaluationReport JSON artifact")
    return p


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_cli_parser()
    args = parser.parse_args(argv)
    try:
        artifact = run_calibration_study(
            markets_path=args.markets,
            quant_path=args.quant,
            duckdb_path=args.duckdb,
            boundary_path=args.boundary_json,
            as_of_utc=args.as_of,
            delta=args.delta,
            gamma=args.gamma,
            fee_rate=args.fee_rate,
            risk_free_rate=args.risk_free_rate,
            min_expiry_days=args.min_expiry_days,
            coherence_tol=args.coherence_tol,
            study_id=args.study_id,
            split_id=args.split_id,
            known_at_utc=args.known_at,
        )
    except CalibrationStudyError as exc:
        err_payload = {"ok": False, "errorCode": exc.error_code, "error": str(exc)}
        sys.stderr.write(json.dumps(err_payload, ensure_ascii=False) + "\n")
        return 2

    rendered = json.dumps(artifact, indent=2, ensure_ascii=False) + "\n"
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered, encoding="utf-8")
    else:
        sys.stdout.write(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
