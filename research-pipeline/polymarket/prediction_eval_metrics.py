#!/usr/bin/env python3
"""Clean-room prediction-market quantitative evaluation metrics for MondayV3 (v3.12.0).

MIT-compatible, zero external LGPL/GPL dependencies, pure Python stdlib core with
optional Parquet loading via DuckDB or PyArrow for offline CLI evaluation.

Implements:
  - Brier score, Market Brier score, Cumulative Brier Advantage (market_brier - model_brier)
  - Log-loss and Log-loss Advantage (market_log_loss - model_log_loss)
  - Expected Calibration Error (ECE), overall and bucketed by time-to-expiry (T days)
  - Annualized excess return (bps) net of Polymarket V2 fee `f * p * (1 - p)`
    and risk-free hurdle `r_f` over holding horizon `T` days
  - NegRisk multi-outcome simplex coherence (`sum(p_YES)` drift vs 1.0)
  - Maker queue fill-probability sensitivity (PnL & Sharpe degradation across haircuts)
  - MondayV3 `EvaluationReport` (`predictionMetrics`) & `DecisionObservation` builders

Governance invariants (ADR-0005 / §7.3):
  - `executable` is always False (read-only research evaluation evidence).
  - Production file loaders / CLI fail closed on missing or empty real inputs
    and never substitute synthetic fixtures.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import math
import statistics
import sys
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

SCHEMA_VERSION = "monday.prediction_eval_metrics.v1"
DAYS_PER_YEAR = 365.0
DEFAULT_LOG_LOSS_EPS = 1e-12
DEFAULT_ECE_BINS = 10
DEFAULT_RISK_FREE_RATE = 0.045
DEFAULT_SIMPLEX_TOLERANCE = 0.02
DEFAULT_QUEUE_HAIRCUTS: Tuple[float, ...] = (1.0, 0.75, 0.50, 0.25, 0.10)
DEFAULT_HORIZON_BUCKETS: Tuple[Tuple[str, float, Optional[float]], ...] = (
    ("<=1d", 0.0, 1.0),
    ("1d-7d", 1.0, 7.0),
    ("7d-30d", 7.0, 30.0),
    ("30d-90d", 30.0, 90.0),
    ("90d-365d", 90.0, 365.0),
    (">365d", 365.0, None),
)
ACCOUNTING_TOL_USD = 1e-8


# ---------------------------------------------------------------------------
# Canonical serialization, formatting, and validation helpers
# ---------------------------------------------------------------------------

def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def canonical_json_bytes(payload: Any) -> bytes:
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def sha256_canonical(payload: Any) -> str:
    return hashlib.sha256(canonical_json_bytes(payload)).hexdigest()


def format_signed_decimal(value: float, places: int = 6) -> str:
    """Format finite float as MondayV3 SignedDecimalString (no scientific notation, no -0)."""
    f = _require_finite("decimal_value", value)
    quant = Decimal(10) ** (-places)
    dec = Decimal(str(f)).quantize(quant, rounding=ROUND_HALF_UP)
    if dec == 0:
        dec = Decimal("0")
    s = format(dec, "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return "0" if s in ("", "-0") else s


def _require_finite(name: str, value: Any) -> float:
    try:
        f = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Expected numeric value for {name}, got {value!r}") from exc
    if not math.isfinite(f):
        raise ValueError(f"Non-finite value for {name}: {value!r}")
    return f


def _require_prob(name: str, value: Any) -> float:
    p = _require_finite(name, value)
    if p < 0.0 or p > 1.0:
        raise ValueError(f"Probability {name} must be in [0, 1], got {p}")
    return p


def _require_binary_outcome(value: Any) -> float:
    y = _require_finite("outcome", value)
    if y not in (0.0, 1.0):
        raise ValueError(f"Binary outcome must be 0 or 1, got {value!r}")
    return y


def _require_positive_weight(value: Any) -> float:
    w = _require_finite("weight", value)
    if w <= 0.0:
        raise ValueError(f"Weight must be strictly positive, got {w}")
    return w


def _get_field(row: Mapping[str, Any], names: Sequence[str], default: Any = None) -> Any:
    for name in names:
        if name in row and row[name] is not None:
            return row[name]
    return default


# ---------------------------------------------------------------------------
# Polymarket V2 fee & core forecasting score functions
# ---------------------------------------------------------------------------

def polymarket_v2_fee_per_share(price: float, fee_coeff: float) -> float:
    """Compute Polymarket V2 parabolic fee per binary share: `f * p * (1 - p)`.

    Args:
        price: Execution price in [0, 1].
        fee_coeff: Non-negative fee coefficient `f` (0.0 for zero-fee Maker).

    Returns:
        Fee per binary share in USDC (symmetric under p <-> 1 - p, peaking at p = 0.5).
    """
    p = _require_prob("price", price)
    f = _require_finite("fee_coeff", fee_coeff)
    if f < 0.0:
        raise ValueError(f"fee_coeff must be >= 0, got {f}")
    return f * p * (1.0 - p)


def compute_brier_metrics(
    predictions: Sequence[Mapping[str, Any]],
) -> Dict[str, Any]:
    """Compute model Brier score, market Brier score, and Cumulative Brier Advantage.

    Convention:
      - brier_score = weighted mean of (model_prob - outcome)^2
      - market_brier_score = weighted mean of (market_prob - outcome)^2
      - cumulative_brier_advantage = market_brier_score - brier_score
        (positive means model outperformed market)
    """
    if not predictions:
        raise ValueError("predictions must be non-empty")

    total_w = 0.0
    model_sq_sum = 0.0
    market_sq_sum = 0.0
    running_advantage_sum = 0.0
    running_curve: List[Dict[str, Any]] = []

    for idx, row in enumerate(predictions):
        p = _require_prob("model_prob", _get_field(row, ("model_prob", "posterior_prob", "predicted_prob")))
        q = _require_prob("market_prob", _get_field(row, ("market_prob", "market_anchor_prob", "market_price")))
        y = _require_binary_outcome(_get_field(row, ("outcome", "realized_outcome", "y")))
        w = _require_positive_weight(_get_field(row, ("weight",), 1.0))

        model_sq = (p - y) ** 2
        market_sq = (q - y) ** 2
        adv = market_sq - model_sq

        total_w += w
        model_sq_sum += w * model_sq
        market_sq_sum += w * market_sq
        running_advantage_sum += w * adv

        running_curve.append({
            "step": idx + 1,
            "cumulative_brier_advantage": (market_sq_sum - model_sq_sum) / total_w,
            "cumulative_brier_advantage_sum": running_advantage_sum,
        })

    brier_score = model_sq_sum / total_w
    market_brier_score = market_sq_sum / total_w
    cumulative_brier_advantage = market_brier_score - brier_score
    brier_skill_score = (
        1.0 - (brier_score / market_brier_score) if market_brier_score > 0.0 else 0.0
    )

    return {
        "sample_count": len(predictions),
        "total_weight": total_w,
        "brier_score": brier_score,
        "market_brier_score": market_brier_score,
        "cumulative_brier_advantage": cumulative_brier_advantage,
        "brier_advantage_sum": running_advantage_sum,
        "brier_skill_score": brier_skill_score,
        "cumulative_curve_tail": running_curve[-min(20, len(running_curve)):],
    }


def compute_log_loss_metrics(
    predictions: Sequence[Mapping[str, Any]],
    *,
    eps: float = DEFAULT_LOG_LOSS_EPS,
) -> Dict[str, Any]:
    """Compute binary cross-entropy log-loss and log-loss advantage vs market.

    Convention:
      - log_loss_advantage = market_log_loss - log_loss (positive means model beat market).
    """
    if not predictions:
        raise ValueError("predictions must be non-empty")
    eps_f = _require_finite("eps", eps)
    if eps_f <= 0.0 or eps_f >= 0.5:
        raise ValueError(f"eps must be in (0, 0.5), got {eps_f}")

    total_w = 0.0
    model_ll_sum = 0.0
    market_ll_sum = 0.0

    for row in predictions:
        p = _require_prob("model_prob", _get_field(row, ("model_prob", "posterior_prob", "predicted_prob")))
        q = _require_prob("market_prob", _get_field(row, ("market_prob", "market_anchor_prob", "market_price")))
        y = _require_binary_outcome(_get_field(row, ("outcome", "realized_outcome", "y")))
        w = _require_positive_weight(_get_field(row, ("weight",), 1.0))

        p_clip = min(max(p, eps_f), 1.0 - eps_f)
        q_clip = min(max(q, eps_f), 1.0 - eps_f)

        model_ll = -(y * math.log(p_clip) + (1.0 - y) * math.log(1.0 - p_clip))
        market_ll = -(y * math.log(q_clip) + (1.0 - y) * math.log(1.0 - q_clip))

        total_w += w
        model_ll_sum += w * model_ll
        market_ll_sum += w * market_ll

    log_loss = model_ll_sum / total_w
    market_log_loss = market_ll_sum / total_w
    log_loss_advantage = market_log_loss - log_loss

    return {
        "sample_count": len(predictions),
        "eps": eps_f,
        "log_loss": log_loss,
        "market_log_loss": market_log_loss,
        "log_loss_advantage": log_loss_advantage,
    }


def _compute_binned_ece(
    pairs: Sequence[Tuple[float, float, float]],
    num_bins: int,
) -> Tuple[float, List[Dict[str, Any]]]:
    """Compute weighted ECE over equal-width bins in [0, 1]."""
    if not pairs:
        return 0.0, []
    if num_bins < 1:
        raise ValueError(f"num_bins must be >= 1, got {num_bins}")

    bins_w = [0.0] * num_bins
    bins_p = [0.0] * num_bins
    bins_y = [0.0] * num_bins
    bins_n = [0] * num_bins

    total_w = 0.0
    for p, y, w in pairs:
        idx = min(int(p * num_bins), num_bins - 1)
        bins_w[idx] += w
        bins_p[idx] += w * p
        bins_y[idx] += w * y
        bins_n[idx] += 1
        total_w += w

    ece = 0.0
    bin_details: List[Dict[str, Any]] = []
    width = 1.0 / num_bins
    for idx in range(num_bins):
        lo = round(idx * width, 6)
        hi = round((idx + 1) * width, 6)
        if bins_n[idx] == 0:
            bin_details.append({
                "bin_index": idx,
                "prob_lower": lo,
                "prob_upper": hi,
                "sample_count": 0,
                "weight": 0.0,
                "mean_prob": None,
                "empirical_rate": None,
                "abs_calibration_gap": None,
            })
            continue
        mean_p = bins_p[idx] / bins_w[idx]
        emp_y = bins_y[idx] / bins_w[idx]
        gap = abs(mean_p - emp_y)
        ece += (bins_w[idx] / total_w) * gap
        bin_details.append({
            "bin_index": idx,
            "prob_lower": lo,
            "prob_upper": hi,
            "sample_count": bins_n[idx],
            "weight": bins_w[idx],
            "mean_prob": mean_p,
            "empirical_rate": emp_y,
            "abs_calibration_gap": gap,
        })
    return ece, bin_details


def _assign_horizon_bucket(
    horizon_days: float,
    buckets: Sequence[Tuple[str, float, Optional[float]]],
) -> str:
    for label, lo, hi in buckets:
        if hi is None:
            if horizon_days > lo:
                return label
        elif lo == 0.0:
            if horizon_days <= hi:
                return label
        else:
            if lo < horizon_days <= hi:
                return label
    return buckets[-1][0]


def compute_ece(
    predictions: Sequence[Mapping[str, Any]],
    *,
    num_bins: int = DEFAULT_ECE_BINS,
    horizon_buckets: Sequence[Tuple[str, float, Optional[float]]] = DEFAULT_HORIZON_BUCKETS,
) -> Dict[str, Any]:
    """Compute overall Expected Calibration Error (ECE) and ECE bucketed by time-to-expiry `T`."""
    if not predictions:
        raise ValueError("predictions must be non-empty")

    model_pairs: List[Tuple[float, float, float]] = []
    market_pairs: List[Tuple[float, float, float]] = []
    bucket_rows: Dict[str, List[Mapping[str, Any]]] = {label: [] for label, _, _ in horizon_buckets}
    unknown_horizon_rows: List[Mapping[str, Any]] = []

    for row in predictions:
        p = _require_prob("model_prob", _get_field(row, ("model_prob", "posterior_prob", "predicted_prob")))
        q = _require_prob("market_prob", _get_field(row, ("market_prob", "market_anchor_prob", "market_price")))
        y = _require_binary_outcome(_get_field(row, ("outcome", "realized_outcome", "y")))
        w = _require_positive_weight(_get_field(row, ("weight",), 1.0))

        model_pairs.append((p, y, w))
        market_pairs.append((q, y, w))

        tte = _get_field(row, ("horizon_days", "time_to_expiry_days", "tte_days"))
        if tte is None:
            tte_sec = _get_field(row, ("time_to_expiry_sec", "tte_sec"))
            if tte_sec is not None:
                tte = _require_finite("time_to_expiry_sec", tte_sec) / 86400.0
        if tte is not None:
            h_days = _require_finite("horizon_days", tte)
            if h_days < 0.0:
                raise ValueError(f"horizon_days must be >= 0, got {h_days}")
            bucket_label = _assign_horizon_bucket(h_days, horizon_buckets)
            bucket_rows[bucket_label].append({
                "model_prob": p,
                "market_prob": q,
                "outcome": y,
                "weight": w,
                "horizon_days": h_days,
            })
        else:
            unknown_horizon_rows.append({"model_prob": p, "market_prob": q, "outcome": y, "weight": w})

    ece, model_bins = _compute_binned_ece(model_pairs, num_bins)
    market_ece, _ = _compute_binned_ece(market_pairs, num_bins)

    by_horizon: Dict[str, Dict[str, Any]] = {}
    for label, _, _ in horizon_buckets:
        rows = bucket_rows[label]
        if not rows:
            continue
        m_pairs = [(r["model_prob"], r["outcome"], r["weight"]) for r in rows]
        k_pairs = [(r["market_prob"], r["outcome"], r["weight"]) for r in rows]
        b_ece, _ = _compute_binned_ece(m_pairs, num_bins)
        b_mkt_ece, _ = _compute_binned_ece(k_pairs, num_bins)
        b_brier = compute_brier_metrics(rows)
        by_horizon[label] = {
            "sample_count": len(rows),
            "mean_horizon_days": statistics.fmean(r["horizon_days"] for r in rows),
            "ece": b_ece,
            "market_ece": b_mkt_ece,
            "ece_advantage": b_mkt_ece - b_ece,
            "brier_score": b_brier["brier_score"],
            "market_brier_score": b_brier["market_brier_score"],
            "cumulative_brier_advantage": b_brier["cumulative_brier_advantage"],
        }

    if unknown_horizon_rows:
        m_pairs = [(r["model_prob"], r["outcome"], r["weight"]) for r in unknown_horizon_rows]
        k_pairs = [(r["market_prob"], r["outcome"], r["weight"]) for r in unknown_horizon_rows]
        b_ece, _ = _compute_binned_ece(m_pairs, num_bins)
        b_mkt_ece, _ = _compute_binned_ece(k_pairs, num_bins)
        by_horizon["unknown_horizon"] = {
            "sample_count": len(unknown_horizon_rows),
            "mean_horizon_days": None,
            "ece": b_ece,
            "market_ece": b_mkt_ece,
            "ece_advantage": b_mkt_ece - b_ece,
        }

    return {
        "sample_count": len(predictions),
        "num_bins": num_bins,
        "ece": ece,
        "market_ece": market_ece,
        "ece_advantage": market_ece - ece,
        "bins": model_bins,
        "by_time_to_expiry": by_horizon,
    }


# ---------------------------------------------------------------------------
# Annualized excess return net of Polymarket V2 fee & risk-free hurdle
# ---------------------------------------------------------------------------

def _evaluate_single_trade(
    trade: Mapping[str, Any],
    *,
    default_fee_coeff: float,
) -> Dict[str, float]:
    """Compute exact pre-all-costs gross PnL, V2 fee, slippage, net PnL, and capital at risk."""
    raw_side = str(_get_field(trade, ("side", "direction", "position_side"), "BUY_YES")).upper()
    entry_price = _require_prob("entry_price", _get_field(trade, ("entry_price", "price", "fill_price")))
    shares = _require_finite("shares", _get_field(trade, ("shares", "size", "quantity"), 1.0))
    if shares <= 0.0:
        raise ValueError(f"Trade shares must be strictly positive, got {shares}")

    horizon_days = _require_finite(
        "horizon_days",
        _get_field(trade, ("horizon_days", "holding_days", "time_to_expiry_days")),
    )
    if horizon_days <= 0.0:
        raise ValueError(f"horizon_days must be > 0, got {horizon_days}")

    # Determine effective binary payoff or exit price
    exit_price_raw = _get_field(trade, ("exit_price",))
    outcome_raw = _get_field(trade, ("outcome", "settlement_price", "realized_outcome"))
    if exit_price_raw is not None:
        exit_price = _require_prob("exit_price", exit_price_raw)
        settled_at_expiry = False
    elif outcome_raw is not None:
        exit_price = _require_prob("outcome", outcome_raw)
        settled_at_expiry = True
    else:
        raise ValueError("Trade requires either exit_price or outcome/settlement_price")

    # Side & price basis semantics:
    # - price_basis == "yes_token" (default, matches SII quant.parquet): entry_price and exit_price/outcome
    #   refer to the YES outcome token. BUY_YES risks entry_price; SELL_YES/BUY_NO risks (1 - entry_price).
    # - price_basis == "traded_token": entry_price and exit_price/outcome refer directly to the traded token.
    price_basis = str(_get_field(trade, ("price_basis",), "yes_token")).lower()
    if price_basis not in ("yes_token", "traded_token"):
        raise ValueError(f"Unsupported price_basis: {price_basis!r}")

    if price_basis == "traded_token" or raw_side in ("BUY", "BUY_YES", "LONG", "LONG_YES", "YES"):
        capital_per_share = entry_price
        gross_pnl_per_share = exit_price - entry_price
    elif raw_side in ("SELL", "SELL_YES", "SHORT", "SHORT_YES", "NO", "BUY_NO"):
        capital_per_share = 1.0 - entry_price
        gross_pnl_per_share = entry_price - exit_price
    else:
        raise ValueError(f"Unsupported trade side: {raw_side!r}")

    if capital_per_share <= 0.0:
        raise ValueError(f"Effective capital_per_share must be > 0, got {capital_per_share} for side={raw_side}, entry_price={entry_price}")

    is_maker = bool(_get_field(trade, ("is_maker",), False))
    fee_coeff_val = _get_field(trade, ("fee_coeff", "fee_rate_coeff"))
    if fee_coeff_val is None:
        fee_coeff = 0.0 if is_maker else _require_finite("default_fee_coeff", default_fee_coeff)
    else:
        fee_coeff = _require_finite("fee_coeff", fee_coeff_val)

    entry_fee_per_share = polymarket_v2_fee_per_share(entry_price, fee_coeff)
    exit_fee_coeff_val = _get_field(trade, ("exit_fee_coeff",))
    if settled_at_expiry:
        exit_fee_per_share = 0.0
    elif exit_fee_coeff_val is not None:
        exit_fee_per_share = polymarket_v2_fee_per_share(exit_price, _require_finite("exit_fee_coeff", exit_fee_coeff_val))
    else:
        exit_is_maker = bool(_get_field(trade, ("exit_is_maker",), is_maker))
        exit_fee_per_share = 0.0 if exit_is_maker else polymarket_v2_fee_per_share(exit_price, fee_coeff)

    slippage_per_share = _require_finite("slippage_per_share", _get_field(trade, ("slippage_per_share",), 0.0))
    if slippage_per_share < 0.0:
        raise ValueError(f"slippage_per_share must be >= 0, got {slippage_per_share}")
    slippage_bps = _get_field(trade, ("slippage_bps",))
    if slippage_bps is not None and slippage_per_share == 0.0:
        slip_bps_f = _require_finite("slippage_bps", slippage_bps)
        if slip_bps_f < 0.0:
            raise ValueError(f"slippage_bps must be >= 0, got {slip_bps_f}")
        slippage_per_share = capital_per_share * (slip_bps_f / 10000.0)

    capital_usd = shares * capital_per_share
    gross_pnl_usd = shares * gross_pnl_per_share
    fee_usd = shares * (entry_fee_per_share + exit_fee_per_share)
    slippage_usd = shares * slippage_per_share
    net_pnl_usd = gross_pnl_usd - fee_usd - slippage_usd

    if abs(gross_pnl_usd - fee_usd - slippage_usd - net_pnl_usd) > ACCOUNTING_TOL_USD:
        raise AssertionError("Pre-all-costs trade accounting identity violated")

    fill_prob_raw = _get_field(trade, ("base_fill_prob", "fill_prob"), 1.0)
    base_fill_prob = _require_prob("base_fill_prob", fill_prob_raw)
    markout_bps = _get_field(trade, ("markout_bps", "adverse_selection_markout_bps"))
    markout_bps_f = _require_finite("markout_bps", markout_bps) if markout_bps is not None else 0.0

    return {
        "capital_usd": capital_usd,
        "gross_pnl_usd": gross_pnl_usd,
        "fee_usd": fee_usd,
        "slippage_usd": slippage_usd,
        "net_pnl_usd": net_pnl_usd,
        "horizon_days": horizon_days,
        "capital_years": capital_usd * (horizon_days / DAYS_PER_YEAR),
        "return_on_capital": net_pnl_usd / capital_usd,
        "gross_return_on_capital": gross_pnl_usd / capital_usd,
        "base_fill_prob": base_fill_prob,
        "markout_bps": markout_bps_f,
        "has_markout": 1.0 if markout_bps is not None else 0.0,
    }


def compute_annualized_excess_return(
    trades: Sequence[Mapping[str, Any]],
    *,
    risk_free_rate: float = DEFAULT_RISK_FREE_RATE,
    default_fee_coeff: float = 0.0,
    compounding: str = "compound",
) -> Dict[str, Any]:
    """Compute annualized excess return (bps) net of Polymarket V2 fee and risk-free hurdle `r_f`.

    Capital-time weighted accounting avoids single-trade binary -100% compounding blowups
    while accurately pricing capital lockup over arbitrary horizons `T` (from 5m to 683d+).
    """
    if not trades:
        raise ValueError("trades must be non-empty")
    rf = _require_finite("risk_free_rate", risk_free_rate)
    if rf < -0.5 or rf > 1.0:
        raise ValueError(f"risk_free_rate out of reasonable bounds [-0.5, 1.0]: {rf}")
    if compounding not in ("compound", "simple"):
        raise ValueError(f"compounding must be 'compound' or 'simple', got {compounding!r}")

    total_capital = 0.0
    total_capital_years = 0.0
    total_gross_pnl = 0.0
    total_fee_usd = 0.0
    total_slippage_usd = 0.0
    total_net_pnl = 0.0
    total_rf_cost_usd = 0.0
    win_count = 0
    horizons: List[float] = []
    returns_on_cap: List[float] = []

    for row in trades:
        ev = _evaluate_single_trade(row, default_fee_coeff=default_fee_coeff)
        cap = ev["capital_usd"]
        t_years = ev["horizon_days"] / DAYS_PER_YEAR
        rf_factor = ((1.0 + rf) ** t_years - 1.0) if compounding == "compound" else (rf * t_years)

        total_capital += cap
        total_capital_years += ev["capital_years"]
        total_gross_pnl += ev["gross_pnl_usd"]
        total_fee_usd += ev["fee_usd"]
        total_slippage_usd += ev["slippage_usd"]
        total_net_pnl += ev["net_pnl_usd"]
        total_rf_cost_usd += cap * rf_factor
        if ev["net_pnl_usd"] > 0.0:
            win_count += 1
        horizons.append(ev["horizon_days"])
        returns_on_cap.append(ev["return_on_capital"])

    if abs(total_gross_pnl - total_fee_usd - total_slippage_usd - total_net_pnl) > ACCOUNTING_TOL_USD * len(trades):
        raise AssertionError("Aggregate pre-all-costs accounting identity violated")

    annualized_gross_return_bps = (total_gross_pnl / total_capital_years) * 10000.0
    annualized_fee_drag_bps = (total_fee_usd / total_capital_years) * 10000.0
    annualized_slippage_drag_bps = (total_slippage_usd / total_capital_years) * 10000.0
    annualized_net_return_bps = (total_net_pnl / total_capital_years) * 10000.0
    effective_rf_hurdle_bps = (total_rf_cost_usd / total_capital_years) * 10000.0
    annualized_excess_return_bps = annualized_net_return_bps - effective_rf_hurdle_bps

    total_gross_return_bps = (total_gross_pnl / total_capital) * 10000.0
    total_fee_bps = (total_fee_usd / total_capital) * 10000.0
    total_slippage_bps = (total_slippage_usd / total_capital) * 10000.0
    total_net_return_bps = (total_net_pnl / total_capital) * 10000.0
    cap_weighted_horizon_days = (total_capital_years / total_capital) * DAYS_PER_YEAR

    # Simple trade-level Sharpe (annualized by mean horizon turnover)
    sharpe = 0.0
    if len(returns_on_cap) >= 2:
        std_r = statistics.stdev(returns_on_cap)
        if std_r > 0.0:
            mean_h = max(cap_weighted_horizon_days, 1e-6)
            rf_per_trade = ((1.0 + rf) ** (mean_h / DAYS_PER_YEAR) - 1.0) if compounding == "compound" else (rf * mean_h / DAYS_PER_YEAR)
            sharpe = ((statistics.fmean(returns_on_cap) - rf_per_trade) / std_r) * math.sqrt(DAYS_PER_YEAR / mean_h)

    return {
        "trade_count": len(trades),
        "win_rate": win_count / len(trades),
        "risk_free_rate": rf,
        "compounding": compounding,
        "mean_horizon_days": statistics.fmean(horizons),
        "capital_weighted_horizon_days": cap_weighted_horizon_days,
        "total_capital_usd": total_capital,
        "total_capital_years": total_capital_years,
        "total_gross_pnl_usd": total_gross_pnl,
        "total_fee_usd": total_fee_usd,
        "total_slippage_usd": total_slippage_usd,
        "total_net_pnl_usd": total_net_pnl,
        "total_rf_opportunity_cost_usd": total_rf_cost_usd,
        "total_gross_return_bps": total_gross_return_bps,
        "total_fee_bps": total_fee_bps,
        "total_slippage_bps": total_slippage_bps,
        "total_net_return_bps": total_net_return_bps,
        "annualized_gross_return_bps": annualized_gross_return_bps,
        "annualized_fee_drag_bps": annualized_fee_drag_bps,
        "annualized_slippage_drag_bps": annualized_slippage_drag_bps,
        "annualized_net_return_bps": annualized_net_return_bps,
        "effective_rf_hurdle_bps": effective_rf_hurdle_bps,
        "annualized_excess_return_bps": annualized_excess_return_bps,
        "beats_rf_hurdle": annualized_excess_return_bps > 0.0,
        "annualized_sharpe": sharpe,
    }


# ---------------------------------------------------------------------------
# NegRisk multi-outcome simplex coherence
# ---------------------------------------------------------------------------

def project_to_probability_simplex(probs: Sequence[float]) -> List[float]:
    """Euclidean projection onto the probability simplex {p >= 0, sum(p) = 1} (Duchi et al.)."""
    if not probs:
        raise ValueError("probs must be non-empty")
    vals = [_require_finite("prob", x) for x in probs]
    u = sorted(vals, reverse=True)
    cssv = 0.0
    rho = -1
    theta = 0.0
    for idx, val in enumerate(u, start=1):
        cssv += val
        t = (cssv - 1.0) / idx
        if val - t > 0.0:
            rho = idx
            theta = t
    if rho < 0:
        # Uniform fallback if all inputs were degenerate
        n = len(vals)
        return [1.0 / n] * n
    return [max(v - theta, 0.0) for v in vals]


def compute_neg_risk_simplex_drift(
    events: Sequence[Mapping[str, Any]],
    *,
    tolerance: float = DEFAULT_SIMPLEX_TOLERANCE,
) -> Dict[str, Any]:
    """Verify `sum(p_YES) == 1.0` probability simplex coherence across NegRisk multi-outcome events.

    Each event record should contain:
      - event_id: str
      - model_probs: Sequence[float] (YES probabilities across all mutually exclusive outcomes)
      - market_probs: Optional[Sequence[float]] (market-implied YES prices)
    Or an `outcomes` list of dicts with `model_prob` and optional `market_prob`.
    """
    tol = _require_finite("tolerance", tolerance)
    if tol < 0.0:
        raise ValueError(f"tolerance must be >= 0, got {tol}")
    if not events:
        raise ValueError("events must be non-empty")

    event_results: List[Dict[str, Any]] = []
    abs_model_drifts: List[float] = []
    signed_model_drifts: List[float] = []
    abs_market_drifts: List[float] = []
    incoherent_count = 0

    for idx, ev in enumerate(events):
        event_id = str(_get_field(ev, ("event_id", "neg_risk_market_id", "id"), f"event_{idx}"))
        outcomes = _get_field(ev, ("outcomes",))
        if outcomes is not None:
            model_probs = [_require_prob("model_prob", _get_field(o, ("model_prob", "posterior_prob", "p_yes"))) for o in outcomes]
            raw_mkt = [_get_field(o, ("market_prob", "market_price", "q_yes")) for o in outcomes]
            market_probs = [_require_prob("market_prob", m) for m in raw_mkt] if all(m is not None for m in raw_mkt) else None
        else:
            raw_mp = _get_field(ev, ("model_probs", "posterior_probs"))
            if raw_mp is None:
                raise ValueError(f"Event {event_id} missing model_probs or outcomes")
            model_probs = [_require_prob("model_prob", p) for p in raw_mp]
            raw_kp = _get_field(ev, ("market_probs", "market_prices"))
            market_probs = [_require_prob("market_prob", q) for q in raw_kp] if raw_kp is not None else None

        if len(model_probs) < 2:
            raise ValueError(f"NegRisk event {event_id} must have >= 2 mutually exclusive outcomes, got {len(model_probs)}")
        if market_probs is not None and len(market_probs) != len(model_probs):
            raise ValueError(f"NegRisk event {event_id} market_probs length mismatch")

        model_sum = sum(model_probs)
        model_drift = model_sum - 1.0
        abs_model_drift = abs(model_drift)
        coherent = abs_model_drift <= tol
        if not coherent:
            incoherent_count += 1

        abs_model_drifts.append(abs_model_drift)
        signed_model_drifts.append(model_drift)

        market_sum = sum(market_probs) if market_probs is not None else None
        market_drift = (market_sum - 1.0) if market_sum is not None else None
        abs_market_drift = abs(market_drift) if market_drift is not None else None
        if abs_market_drift is not None:
            abs_market_drifts.append(abs_market_drift)

        event_results.append({
            "event_id": event_id,
            "outcome_count": len(model_probs),
            "model_prob_sum": model_sum,
            "model_simplex_drift": model_drift,
            "abs_model_simplex_drift": abs_model_drift,
            "market_prob_sum": market_sum,
            "market_simplex_drift": market_drift,
            "abs_market_simplex_drift": abs_market_drift,
            "coherent": coherent,
        })

    return {
        "event_count": len(event_results),
        "tolerance": tol,
        "mean_abs_model_drift": statistics.fmean(abs_model_drifts),
        "max_abs_model_drift": max(abs_model_drifts),
        "mean_signed_model_drift": statistics.fmean(signed_model_drifts),
        "mean_abs_market_drift": statistics.fmean(abs_market_drifts) if abs_market_drifts else None,
        "max_abs_market_drift": max(abs_market_drifts) if abs_market_drifts else None,
        "incoherent_event_count": incoherent_count,
        "coherence_pass_rate": (len(event_results) - incoherent_count) / len(event_results),
        "coherence_gate_passed": incoherent_count == 0,
        "events": event_results,
    }


# ---------------------------------------------------------------------------
# Maker queue fill-probability sensitivity
# ---------------------------------------------------------------------------

def compute_maker_queue_sensitivity(
    trades: Sequence[Mapping[str, Any]],
    *,
    haircuts: Sequence[float] = DEFAULT_QUEUE_HAIRCUTS,
    adverse_retention_factor: float = 0.5,
    risk_free_rate: float = DEFAULT_RISK_FREE_RATE,
    default_fee_coeff: float = 0.0,
    compounding: str = "compound",
) -> Dict[str, Any]:
    """Measure Maker PnL and Sharpe degradation across fill-probability hair-cuts.

    Models asymmetric queue adverse selection:
      - Favorable fills scale by `h` (queue position reduces favorable fill probability).
      - Adverse/toxic fills scale by `h + adverse_retention_factor * (1 - h)` because
        informed takers sweep through the book when the Maker quote is stale/wrong.
      - Setting `adverse_retention_factor = 0.0` yields symmetric uniform thinning.
    """
    if not trades:
        raise ValueError("trades must be non-empty")
    if not haircuts:
        raise ValueError("haircuts must be non-empty")
    alpha = _require_prob("adverse_retention_factor", adverse_retention_factor)
    rf = _require_finite("risk_free_rate", risk_free_rate)

    sorted_haircuts = sorted({_require_finite("haircut", h) for h in haircuts}, reverse=True)
    for h in sorted_haircuts:
        if h <= 0.0 or h > 1.0:
            raise ValueError(f"Fill haircut must be in (0, 1], got {h}")

    evaluated = [_evaluate_single_trade(t, default_fee_coeff=default_fee_coeff) for t in trades]
    scenarios: List[Dict[str, Any]] = []
    baseline_pnl: Optional[float] = None
    baseline_sharpe: Optional[float] = None

    for h in sorted_haircuts:
        w_sum = 0.0
        exp_cap = 0.0
        exp_cap_years = 0.0
        exp_net_pnl = 0.0
        exp_rf_cost = 0.0
        weighted_rets: List[Tuple[float, float]] = []

        for ev in evaluated:
            is_adverse = (ev["net_pnl_usd"] < 0.0) or (ev["has_markout"] > 0.0 and ev["markout_bps"] < 0.0)
            mult = (h + alpha * (1.0 - h)) if is_adverse else h
            p_fill = ev["base_fill_prob"] * mult
            t_years = ev["horizon_days"] / DAYS_PER_YEAR
            rf_factor = ((1.0 + rf) ** t_years - 1.0) if compounding == "compound" else (rf * t_years)

            w_sum += p_fill
            exp_cap += p_fill * ev["capital_usd"]
            exp_cap_years += p_fill * ev["capital_years"]
            exp_net_pnl += p_fill * ev["net_pnl_usd"]
            exp_rf_cost += p_fill * ev["capital_usd"] * rf_factor
            weighted_rets.append((p_fill, ev["return_on_capital"] - rf_factor))

        exp_net_return_bps = (exp_net_pnl / exp_cap) * 10000.0 if exp_cap > 0.0 else 0.0
        exp_ann_net_bps = (exp_net_pnl / exp_cap_years) * 10000.0 if exp_cap_years > 0.0 else 0.0
        exp_ann_rf_bps = (exp_rf_cost / exp_cap_years) * 10000.0 if exp_cap_years > 0.0 else 0.0
        exp_ann_excess_bps = exp_ann_net_bps - exp_ann_rf_bps

        # Weighted excess return mean & std for scenario Sharpe
        exp_sharpe = 0.0
        if w_sum > 0.0 and len(weighted_rets) >= 2 and exp_cap > 0.0:
            mean_xr = sum(w * xr for w, xr in weighted_rets) / w_sum
            var_xr = sum(w * ((xr - mean_xr) ** 2) for w, xr in weighted_rets) / w_sum
            std_xr = math.sqrt(max(var_xr, 0.0))
            if std_xr > 0.0:
                mean_h_days = max((exp_cap_years / exp_cap) * DAYS_PER_YEAR, 1e-6)
                # Scale by square root of effective fill participation rate relative to baseline
                participation_scale = math.sqrt(w_sum / len(evaluated))
                exp_sharpe = (mean_xr / std_xr) * math.sqrt(DAYS_PER_YEAR / mean_h_days) * participation_scale

        if baseline_pnl is None:
            baseline_pnl = exp_net_pnl
            baseline_sharpe = exp_sharpe

        pnl_retention = (exp_net_pnl / baseline_pnl) if baseline_pnl and abs(baseline_pnl) > 1e-12 else None
        sharpe_deg_pct = (
            ((baseline_sharpe - exp_sharpe) / abs(baseline_sharpe)) * 100.0
            if baseline_sharpe is not None and abs(baseline_sharpe) > 1e-12
            else None
        )

        scenarios.append({
            "fill_haircut": h,
            "expected_fill_count": w_sum,
            "effective_fill_rate": w_sum / len(evaluated),
            "expected_net_pnl_usd": exp_net_pnl,
            "expected_net_return_bps": exp_net_return_bps,
            "expected_annualized_excess_return_bps": exp_ann_excess_bps,
            "expected_sharpe": exp_sharpe,
            "pnl_retention_ratio": pnl_retention,
            "sharpe_degradation_pct": sharpe_deg_pct,
            "remains_profitable": exp_net_pnl > 0.0,
        })

    # Analytical linear breakeven haircut h* in [0, 1] where E[net_pnl(h*)] == 0
    fav_pnl = sum(ev["base_fill_prob"] * ev["net_pnl_usd"] for ev in evaluated if not ((ev["net_pnl_usd"] < 0.0) or (ev["has_markout"] > 0.0 and ev["markout_bps"] < 0.0)))
    adv_pnl = sum(ev["base_fill_prob"] * ev["net_pnl_usd"] for ev in evaluated if ((ev["net_pnl_usd"] < 0.0) or (ev["has_markout"] > 0.0 and ev["markout_bps"] < 0.0)))
    # E[pnl(h)] = h * fav_pnl + (h * (1 - alpha) + alpha) * adv_pnl
    #           = h * (fav_pnl + (1 - alpha) * adv_pnl) + alpha * adv_pnl
    slope = fav_pnl + (1.0 - alpha) * adv_pnl
    intercept = alpha * adv_pnl
    breakeven_haircut: Optional[float]
    if slope > 1e-12:
        h_star = -intercept / slope
        if h_star <= 0.0:
            breakeven_haircut = 0.0
        elif h_star <= 1.0:
            breakeven_haircut = h_star
        else:
            breakeven_haircut = None  # Even at h=1.0 not profitable
    else:
        breakeven_haircut = 0.0 if (slope + intercept) > 0.0 else None

    return {
        "trade_count": len(evaluated),
        "adverse_retention_factor": alpha,
        "baseline_net_pnl_usd": baseline_pnl,
        "baseline_sharpe": baseline_sharpe,
        "breakeven_fill_haircut": breakeven_haircut,
        "profitable_at_50pct_haircut": any(
            abs(s["fill_haircut"] - 0.50) < 1e-9 and s["remains_profitable"] for s in scenarios
        ),
        "scenarios": scenarios,
    }


# ---------------------------------------------------------------------------
# Master evaluator & MondayV3 Ontology payload builders
# ---------------------------------------------------------------------------

def evaluate_prediction_strategy(
    *,
    predictions: Sequence[Mapping[str, Any]],
    trades: Optional[Sequence[Mapping[str, Any]]] = None,
    neg_risk_events: Optional[Sequence[Mapping[str, Any]]] = None,
    risk_free_rate: float = DEFAULT_RISK_FREE_RATE,
    default_fee_coeff: float = 0.0,
    ece_bins: int = DEFAULT_ECE_BINS,
    simplex_tolerance: float = DEFAULT_SIMPLEX_TOLERANCE,
    queue_haircuts: Sequence[float] = DEFAULT_QUEUE_HAIRCUTS,
    adverse_retention_factor: float = 0.5,
    compounding: str = "compound",
    evaluated_at: Optional[str] = None,
) -> Dict[str, Any]:
    """Run complete clean-room prediction-market evaluation suite."""
    brier = compute_brier_metrics(predictions)
    log_loss = compute_log_loss_metrics(predictions)
    ece = compute_ece(predictions, num_bins=ece_bins)

    return_metrics = (
        compute_annualized_excess_return(
            trades,
            risk_free_rate=risk_free_rate,
            default_fee_coeff=default_fee_coeff,
            compounding=compounding,
        )
        if trades
        else None
    )
    simplex = (
        compute_neg_risk_simplex_drift(neg_risk_events, tolerance=simplex_tolerance)
        if neg_risk_events
        else None
    )
    queue_sens = (
        compute_maker_queue_sensitivity(
            trades,
            haircuts=queue_haircuts,
            adverse_retention_factor=adverse_retention_factor,
            risk_free_rate=risk_free_rate,
            default_fee_coeff=default_fee_coeff,
            compounding=compounding,
        )
        if trades
        else None
    )

    ts = evaluated_at or utc_now_iso()
    core = {
        "schemaVersion": SCHEMA_VERSION,
        "evaluatedAt": ts,
        "executable": False,
        "brier": brier,
        "logLoss": log_loss,
        "calibration": ece,
        "returns": return_metrics,
        "negRiskSimplex": simplex,
        "makerQueueSensitivity": queue_sens,
    }
    core["evidenceDigest"] = sha256_canonical(core)
    return core


def build_evaluation_report_prediction_metrics(
    eval_result: Mapping[str, Any],
    *,
    study_id: Optional[str] = None,
    report_id: Optional[str] = None,
    split_id: Optional[str] = None,
    evaluator_role: str = "independent-evaluator",
    protocol_version: str = "monday-pm-eval-v3.12.0",
    executable: bool = False,
) -> Dict[str, Any]:
    """Build strict JSON payload ready to attach to MondayV3 `EvaluationReport.predictionMetrics`."""
    if executable:
        raise ValueError("ADR-0005 / §7.3 violation: EvaluationReport artifacts must have executable=False")

    brier = eval_result["brier"]
    ll = eval_result["logLoss"]
    cal = eval_result["calibration"]
    ret = eval_result.get("returns")
    simplex = eval_result.get("negRiskSimplex")
    queue = eval_result.get("makerQueueSensitivity")

    # Strict scalar MondayV3 PredictionMetricsSpec struct (solution-v3/ontology/types.mjs)
    # Only include non-None scalar keys so JSON Schema StructType validation passes strictly.
    prediction_metrics: Dict[str, Any] = {
        "brierScore": float(brier["brier_score"]),
        "marketBrierScore": float(brier["market_brier_score"]),
        "cumulativeBrierAdvantage": float(brier["cumulative_brier_advantage"]),
        "logLoss": float(ll["log_loss"]),
        "logLossAdvantage": float(ll["log_loss_advantage"]),
        "ece": float(cal["ece"]),
        "sampleCount": int(brier["sample_count"]),
    }
    if ret:
        prediction_metrics["annualizedExcessReturnBps"] = float(ret["annualized_excess_return_bps"])
        prediction_metrics["riskFreeRatePct"] = float(ret["risk_free_rate"]) * 100.0
    if simplex:
        prediction_metrics["negRiskSimplexDrift"] = float(simplex["max_abs_model_drift"])
    if queue and queue.get("scenarios"):
        scenarios = queue["scenarios"]
        base_sc = scenarios[0]
        target_sc = min(scenarios, key=lambda s: abs(float(s["fill_haircut"]) - 0.50))
        prediction_metrics["makerQueueSensitivityBps"] = float(
            target_sc["expected_net_return_bps"] - base_sc["expected_net_return_bps"]
        )

    # Full structured details serialized into EvaluationReport.predictionMetricsJson (<= 32768 chars)
    prediction_metrics_detail: Dict[str, Any] = {
        "schemaVersion": SCHEMA_VERSION,
        **prediction_metrics,
        "brierSkillScore": float(brier["brier_skill_score"]),
        "marketLogLoss": float(ll["market_log_loss"]),
        "marketEce": float(cal["market_ece"]),
        "eceAdvantage": float(cal["ece_advantage"]),
        "eceByTimeToExpiry": cal["by_time_to_expiry"],
        "annualizedNetReturnBps": float(ret["annualized_net_return_bps"]) if ret else None,
        "effectiveRfHurdleBps": float(ret["effective_rf_hurdle_bps"]) if ret else None,
        "capitalWeightedHorizonDays": float(ret["capital_weighted_horizon_days"]) if ret else None,
        "beatsRfHurdle": bool(ret["beats_rf_hurdle"]) if ret else None,
        "negRiskSimplexMeanAbsDrift": float(simplex["mean_abs_model_drift"]) if simplex else None,
        "negRiskSimplexCoherent": bool(simplex["coherence_gate_passed"]) if simplex else None,
        "makerQueueBreakevenHaircut": queue["breakeven_fill_haircut"] if queue else None,
        "makerQueueProfitableAt50Pct": bool(queue["profitable_at_50pct_haircut"]) if queue else None,
        "makerQueueScenarios": queue["scenarios"] if queue else [],
    }

    # Standard MondayV3 PerformanceMetrics & ExecutionCostBreakdown structs (types.mjs)
    perf_metrics: Dict[str, Any] = {
        "tradeCount": int(ret["trade_count"]) if ret else 0,
        "grossAccountingBasis": "pre_all_costs",
    }
    cost_breakdown: Dict[str, Any] = {
        "totalCostBps": 0.0,
        "coverage": "partial",
        "unverifiedNotes": "No trade ledger supplied; forecast scoring metrics only.",
    }
    if ret:
        perf_metrics.update({
            "grossReturnBps": float(ret["total_gross_return_bps"]),
            "netReturnBps": float(ret["total_net_return_bps"]),
            "realizedSlippageBps": float(ret["total_slippage_bps"]),
            "netPnl": format_signed_decimal(ret["total_net_pnl_usd"], places=6),
            "quoteAsset": "USDC",
            "sharpe": float(ret["annualized_sharpe"]),
            "winRate": float(ret["win_rate"]),
        })
        cost_breakdown = {
            "venueFeeBps": float(ret["total_fee_bps"]),
            "networkFeeBps": 0.0,
            "slippageBps": float(ret["total_slippage_bps"]),
            "financingBps": float(ret["effective_rf_hurdle_bps"]),
            "rebalanceAmortizedBps": 0.0,
            "totalCostBps": float(ret["total_fee_bps"] + ret["total_slippage_bps"]),
            "coverage": "complete",
        }

    # Fail-closed evaluation verdict
    gates_passed = (
        prediction_metrics["cumulativeBrierAdvantage"] > 0.0
        and prediction_metrics["logLossAdvantage"] > 0.0
        and (prediction_metrics_detail["beatsRfHurdle"] is not False)
        and (prediction_metrics_detail["negRiskSimplexCoherent"] is not False)
    )
    conclusion = "meets_objectives" if (gates_passed and ret is not None) else (
        "inconclusive" if (gates_passed and ret is None) else "does_not_meet"
    )

    known_at = str(eval_result.get("evaluatedAt") or utc_now_iso())
    prediction_metrics_json = canonical_json_bytes(prediction_metrics_detail).decode("utf-8")
    digest_input = {
        "reportId": report_id,
        "studyRef": study_id,
        "splitRef": split_id,
        "conclusion": conclusion,
        "metrics": perf_metrics,
        "costBreakdown": cost_breakdown,
        "predictionMetrics": prediction_metrics,
        "predictionMetricsDetail": prediction_metrics_detail,
        "knownAt": known_at,
    }
    evidence_digest = sha256_canonical(digest_input)

    return {
        "reportId": report_id or f"gov:eval:pm-{evidence_digest[:12]}",
        "studyRef": study_id,
        "splitRef": split_id,
        "conclusion": conclusion,
        "evaluatorRole": evaluator_role,
        "protocolVersion": protocol_version,
        "metrics": perf_metrics,
        "costBreakdown": cost_breakdown,
        "predictionMetrics": prediction_metrics,
        "predictionMetricsJson": prediction_metrics_json,
        "evidenceDigest": evidence_digest,
        "knownAt": known_at,
        "dataClassification": {"sensitivity": "INTERNAL", "compartments": []},
        "markings": [],
        "executable": False,
    }


def build_decision_observation_payload(
    eval_result: Mapping[str, Any],
    *,
    decision_id: str,
    study_id: Optional[str] = None,
    evaluation_report_id: Optional[str] = None,
    split_id: Optional[str] = None,
    observation_domain: str = "research_evaluation",
    source_system: str = "monday-pm-prediction-eval-metrics",
) -> Dict[str, Any]:
    """Build MondayV3 `DecisionObservation` payload from prediction evaluation output."""
    if not decision_id or not str(decision_id).strip():
        raise ValueError("decision_id is required")
    if observation_domain not in ("research_evaluation", "trading_pnl"):
        raise ValueError(f"Invalid observation_domain: {observation_domain!r}")

    brier = eval_result["brier"]
    ll = eval_result["logLoss"]
    cal = eval_result["calibration"]
    ret = eval_result.get("returns")
    simplex = eval_result.get("negRiskSimplex")
    queue = eval_result.get("makerQueueSensitivity")

    observed_at = str(eval_result.get("evaluatedAt") or utc_now_iso())
    obs_metrics: Dict[str, Any] = {
        "brierScore": round(float(brier["brier_score"]), 8),
        "marketBrierScore": round(float(brier["market_brier_score"]), 8),
        "cumulativeBrierAdvantage": round(float(brier["cumulative_brier_advantage"]), 8),
        "logLoss": round(float(ll["log_loss"]), 8),
        "logLossAdvantage": round(float(ll["log_loss_advantage"]), 8),
        "ece": round(float(cal["ece"]), 8),
        "sampleCount": int(brier["sample_count"]),
    }
    if ret:
        obs_metrics.update({
            "annualizedExcessReturnBps": round(float(ret["annualized_excess_return_bps"]), 4),
            "annualizedNetReturnBps": round(float(ret["annualized_net_return_bps"]), 4),
            "effectiveRfHurdleBps": round(float(ret["effective_rf_hurdle_bps"]), 4),
            "tradeCount": int(ret["trade_count"]),
            "winRate": round(float(ret["win_rate"]), 6),
        })
    if simplex:
        obs_metrics["negRiskSimplexMaxAbsDrift"] = round(float(simplex["max_abs_model_drift"]), 8)
        obs_metrics["negRiskSimplexCoherent"] = bool(simplex["coherence_gate_passed"])
    if queue and queue["breakeven_fill_haircut"] is not None:
        obs_metrics["makerQueueBreakevenHaircut"] = round(float(queue["breakeven_fill_haircut"]), 6)

    evidence_digest = str(eval_result.get("evidenceDigest") or sha256_canonical(obs_metrics))
    obs_id = f"gov:obs:pm-eval-{evidence_digest[:12]}"
    evidence_summary = (
        f"Prediction evaluation ({brier['sample_count']} samples): "
        f"brier_adv={brier['cumulative_brier_advantage']:+.6f}, "
        f"ll_adv={ll['log_loss_advantage']:+.6f}, "
        f"ece={cal['ece']:.6f}, digest={evidence_digest[:16]}."
    )

    return {
        "id": obs_id,
        "decisionId": decision_id,
        "studyRef": study_id,
        "evaluationReportRef": evaluation_report_id,
        "splitRef": split_id,
        "observationDomain": observation_domain,
        "observedAt": observed_at,
        "evidence": evidence_summary,
        "metrics": obs_metrics,
        "sourceSystem": source_system,
        "evidenceDigest": evidence_digest,
        "executable": False,
    }


# ---------------------------------------------------------------------------
# Fail-closed file loading & CLI
# ---------------------------------------------------------------------------

def load_records_fail_closed(path: str | Path) -> List[Dict[str, Any]]:
    """Load JSON, NDJSON, CSV, or Parquet records; fail closed on missing or empty input."""
    p = Path(path)
    if not p.exists() or not p.is_file():
        raise FileNotFoundError(f"Required input file does not exist: {p}")

    suffix = p.suffix.lower()
    records: List[Dict[str, Any]]
    if suffix == ".parquet":
        records = _load_parquet_records(p)
    elif suffix in (".jsonl", ".ndjson"):
        records = []
        with p.open("r", encoding="utf-8") as fh:
            for line_no, line in enumerate(fh, start=1):
                stripped = line.strip()
                if not stripped:
                    continue
                obj = json.loads(stripped)
                if not isinstance(obj, dict):
                    raise ValueError(f"Expected JSON object on line {line_no} of {p}")
                records.append(obj)
    elif suffix == ".json":
        with p.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, list):
            records = data
        elif isinstance(data, dict) and isinstance(data.get("records"), list):
            records = data["records"]
        else:
            raise ValueError(f"Expected JSON array or {{'records': [...]}} in {p}")
    elif suffix == ".csv":
        with p.open("r", encoding="utf-8", newline="") as fh:
            records = list(csv.DictReader(fh))
    else:
        raise ValueError(f"Unsupported input format {suffix!r} for {p}")

    if not records:
        raise ValueError(f"Fail-closed: input file contains zero records: {p}")
    return records


def _load_parquet_records(path: Path) -> List[Dict[str, Any]]:
    try:
        import duckdb  # type: ignore
        con = duckdb.connect(":memory:")
        try:
            rel = con.execute("SELECT * FROM read_parquet(?)", [str(path)])
            cols = [d[0] for d in rel.description]
            return [dict(zip(cols, row)) for row in rel.fetchall()]
        finally:
            con.close()
    except ImportError:
        pass

    try:
        import pyarrow.parquet as pq  # type: ignore
        table = pq.read_table(path)
        return table.to_pylist()
    except ImportError as exc:
        raise RuntimeError(
            f"Cannot read Parquet file {path}: neither duckdb nor pyarrow is installed"
        ) from exc


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="MondayV3 clean-room Polymarket prediction evaluation metrics CLI (fail-closed)."
    )
    parser.add_argument("--predictions", required=True, help="Path to predictions file (JSON/NDJSON/CSV/Parquet)")
    parser.add_argument("--trades", help="Optional path to realized trades file")
    parser.add_argument("--neg-risk-events", help="Optional path to NegRisk multi-outcome events JSON")
    parser.add_argument("--risk-free-rate", type=float, default=DEFAULT_RISK_FREE_RATE)
    parser.add_argument("--default-fee-coeff", type=float, default=0.0)
    parser.add_argument("--ece-bins", type=int, default=DEFAULT_ECE_BINS)
    parser.add_argument("--simplex-tolerance", type=float, default=DEFAULT_SIMPLEX_TOLERANCE)
    parser.add_argument("--adverse-retention-factor", type=float, default=0.5)
    parser.add_argument("--study-id", default=None)
    parser.add_argument("--decision-id", default=None)
    parser.add_argument("--output", help="Optional output JSON file path")
    args = parser.parse_args(argv)

    predictions = load_records_fail_closed(args.predictions)
    trades = load_records_fail_closed(args.trades) if args.trades else None
    neg_risk = load_records_fail_closed(args.neg_risk_events) if args.neg_risk_events else None

    result = evaluate_prediction_strategy(
        predictions=predictions,
        trades=trades,
        neg_risk_events=neg_risk,
        risk_free_rate=args.risk_free_rate,
        default_fee_coeff=args.default_fee_coeff,
        ece_bins=args.ece_bins,
        simplex_tolerance=args.simplex_tolerance,
        adverse_retention_factor=args.adverse_retention_factor,
    )
    report_payload = build_evaluation_report_prediction_metrics(
        result,
        study_id=args.study_id,
    )
    output_bundle: Dict[str, Any] = {
        "evaluation": result,
        "evaluationReportPayload": report_payload,
    }
    if args.decision_id:
        output_bundle["decisionObservationPayload"] = build_decision_observation_payload(
            result,
            decision_id=args.decision_id,
            study_id=args.study_id,
            evaluation_report_id=report_payload["reportId"],
        )

    serialized = json.dumps(output_bundle, indent=2, sort_keys=True, ensure_ascii=False)
    if args.output:
        Path(args.output).write_text(serialized + "\n", encoding="utf-8")
    else:
        print(serialized)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
