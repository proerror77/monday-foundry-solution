#!/usr/bin/env python3
"""Clean-room Polymarket Maker fill probability, latency & adverse-selection calibrator.

Inspired by `ent0n29/polybot` maker fill calibration concepts and Polymarket CLOB
maker queue dynamics — implemented 100% clean-room in Python (zero Java, ClickHouse,
Redpanda, or LGPL dependencies).

Capabilities:
  1. Stratified Empirical-Bayes & regularized logistic fill-probability calibration
     as a function of price level, queue depth proxy, and time-to-expiry (TTE).
  2. Censored-aware expected fill latency & fill hazard-rate estimation.
  3. Post-fill adverse-selection markout analysis (+5s, +15s, +60s, +300s, and
     settlement markout, plus optional 0s-16s MondayV3 MarkoutProfile mapping).
  4. Hard MondayV3 zero-fee Maker adverse-selection gate (verifying that zero
     maker fee is not negated by toxic adverse selection).
  5. Governed cold-backflow JSON emission compatible with MondayV3
     `ExecutionTelemetry` and `DecisionObservation` (`executable: false`).
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import math
import statistics
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

SCHEMA_VERSION = "monday.polymarket_maker_fill_calibration.v1"
DEFAULT_MARKOUT_HORIZONS_SEC: Tuple[int, ...] = (5, 15, 60, 300)
DEFAULT_PRICE_BUCKETS: Tuple[Tuple[str, float, float], ...] = (
    ("extreme_low_0.00_0.10", 0.0, 0.10),
    ("low_0.10_0.30", 0.10, 0.30),
    ("mid_0.30_0.70", 0.30, 0.70),
    ("high_0.70_0.90", 0.70, 0.90),
    ("extreme_high_0.90_1.00", 0.90, 1.00),
)
DEFAULT_QUEUE_BUCKETS: Tuple[Tuple[str, float, Optional[float]], ...] = (
    ("shallow_<=500usd", 0.0, 500.0),
    ("medium_500_2500usd", 500.0, 2500.0),
    ("deep_2500_10000usd", 2500.0, 10000.0),
    ("very_deep_>10000usd", 10000.0, None),
)
DEFAULT_TTE_BUCKETS: Tuple[Tuple[str, float, Optional[float]], ...] = (
    ("<=60s", 0.0, 60.0),
    ("60s-300s", 60.0, 300.0),
    ("300s-1800s", 300.0, 1800.0),
    ("1800s-86400s", 1800.0, 86400.0),
    (">86400s", 86400.0, None),
)


# ---------------------------------------------------------------------------
# Helpers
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


def format_signed_decimal(value: float, places: int = 4) -> str:
    f = _require_finite("decimal", value)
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
        raise ValueError(f"Expected finite float for {name}, got {value!r}") from exc
    if not math.isfinite(f):
        raise ValueError(f"Non-finite value for {name}: {value!r}")
    return f


def _get(row: Mapping[str, Any], keys: Sequence[str], default: Any = None) -> Any:
    for k in keys:
        if k in row and row[k] is not None:
            return row[k]
    return default


def _quantile(sorted_vals: Sequence[float], q: float) -> Optional[float]:
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    pos = q * (len(sorted_vals) - 1)
    lo = int(math.floor(pos))
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = pos - lo
    return float(sorted_vals[lo] + frac * (sorted_vals[hi] - sorted_vals[lo]))


def _bucket_range(value: float, buckets: Sequence[Tuple[str, float, Optional[float]]]) -> str:
    for label, lo, hi in buckets:
        if hi is None:
            if value > lo:
                return label
        elif lo == 0.0:
            if value <= hi:
                return label
        else:
            if lo < value <= hi:
                return label
    return buckets[-1][0]


def _bucket_price(price: float) -> str:
    for label, lo, hi in DEFAULT_PRICE_BUCKETS:
        if hi >= 1.0:
            if lo <= price <= hi:
                return label
        elif lo <= price < hi:
            return label
    return DEFAULT_PRICE_BUCKETS[-1][0]


def _sigmoid(z: float) -> float:
    if z >= 0.0:
        ez = math.exp(-min(z, 60.0))
        return 1.0 / (1.0 + ez)
    ez = math.exp(max(z, -60.0))
    return ez / (1.0 + ez)


def _solve_linear_system(a: List[List[float]], b: List[float]) -> Optional[List[float]]:
    """Gaussian elimination with partial pivoting (pure stdlib, small dimension d <= 8)."""
    n = len(b)
    mat = [row[:] + [b[i]] for i, row in enumerate(a)]
    for col in range(n):
        pivot_row = max(range(col, n), key=lambda r: abs(mat[r][col]))
        if abs(mat[pivot_row][col]) < 1e-12:
            return None
        mat[col], mat[pivot_row] = mat[pivot_row], mat[col]
        pivot = mat[col][col]
        for j in range(col, n + 1):
            mat[col][j] /= pivot
        for r in range(n):
            if r == col:
                continue
            factor = mat[r][col]
            if factor != 0.0:
                for j in range(col, n + 1):
                    mat[r][j] -= factor * mat[col][j]
    return [mat[i][n] for i in range(n)]


# ---------------------------------------------------------------------------
# Quote normalization & feature extraction
# ---------------------------------------------------------------------------

def _normalize_quote(row: Mapping[str, Any]) -> Dict[str, Any]:
    price = _require_finite("price", _get(row, ("price", "limit_price", "quote_price")))
    if price <= 0.0 or price >= 1.0:
        raise ValueError(f"Maker quote price must be strictly in (0, 1), got {price}")

    side = str(_get(row, ("side",), "BUY")).upper()
    if side not in ("BUY", "SELL"):
        raise ValueError(f"Maker quote side must be BUY or SELL, got {side!r}")
    side_sign = 1.0 if side == "BUY" else -1.0

    queue_depth_usd = _require_finite(
        "queue_depth_usd",
        _get(row, ("queue_depth_usd", "queue_ahead_usd", "depth_ahead_usd"), 0.0),
    )
    if queue_depth_usd < 0.0:
        raise ValueError(f"queue_depth_usd must be >= 0, got {queue_depth_usd}")

    tte_sec = _require_finite(
        "time_to_expiry_sec",
        _get(row, ("time_to_expiry_sec", "tte_sec", "seconds_to_expiry"), 3600.0),
    )
    if tte_sec < 0.0:
        raise ValueError(f"time_to_expiry_sec must be >= 0, got {tte_sec}")

    filled_raw = _get(row, ("filled", "is_filled"))
    if filled_raw is None:
        status = str(_get(row, ("status",), "")).lower()
        filled = status in ("filled", "partial_fill", "matched")
    elif isinstance(filled_raw, str):
        filled = filled_raw.strip().lower() in ("1", "true", "yes", "filled")
    else:
        filled = bool(filled_raw)

    fill_latency_ms_raw = _get(row, ("fill_latency_ms", "time_to_fill_ms"))
    fill_latency_ms = _require_finite("fill_latency_ms", fill_latency_ms_raw) if fill_latency_ms_raw is not None else None
    if fill_latency_ms is not None and fill_latency_ms < 0.0:
        raise ValueError(f"fill_latency_ms must be >= 0, got {fill_latency_ms}")

    active_duration_ms_raw = _get(row, ("active_duration_ms", "quote_lifetime_ms"))
    if active_duration_ms_raw is not None:
        active_duration_ms = _require_finite("active_duration_ms", active_duration_ms_raw)
    elif fill_latency_ms is not None:
        active_duration_ms = fill_latency_ms
    else:
        active_duration_ms = 60_000.0
    if active_duration_ms < 0.0:
        raise ValueError(f"active_duration_ms must be >= 0, got {active_duration_ms}")

    ticks_from_touch = _require_finite("ticks_from_touch", _get(row, ("ticks_from_touch", "distance_ticks"), 0.0))
    half_spread_bps = _require_finite(
        "half_spread_bps",
        _get(row, ("half_spread_bps", "quoted_half_spread_bps"), 0.0),
    )
    size_usd = _require_finite("size_usd", _get(row, ("size_usd", "notional_usd", "order_usd"), 100.0))
    if size_usd <= 0.0:
        raise ValueError(f"size_usd must be > 0, got {size_usd}")

    mid_at_quote = _get(row, ("mid_at_quote", "mid_price"))
    if mid_at_quote is not None and half_spread_bps == 0.0:
        mid_f = _require_finite("mid_at_quote", mid_at_quote)
        # Positive half-spread capture when buying below mid or selling above mid
        half_spread_bps = side_sign * (mid_f - price) * 10000.0

    # Extract post-fill reference prices across standard horizons
    post_mids: Dict[str, float] = {}
    for h_sec in (0, 1, 2, 4, 5, 8, 15, 16, 60, 300):
        val = _get(row, (f"mid_{h_sec}s", f"post_fill_mid_{h_sec}s", f"ref_mid_{h_sec}s"))
        if val is not None:
            p_ref = _require_finite(f"mid_{h_sec}s", val)
            if 0.0 <= p_ref <= 1.0:
                post_mids[f"{h_sec}s"] = p_ref

    settlement_raw = _get(row, ("settlement_price", "outcome", "resolved_price"))
    settlement_price = _require_finite("settlement_price", settlement_raw) if settlement_raw is not None else None
    if settlement_price is not None and (settlement_price < 0.0 or settlement_price > 1.0):
        raise ValueError(f"settlement_price must be in [0, 1], got {settlement_price}")

    cancel_race = bool(_get(row, ("cancel_race_fill", "is_cancel_race"), False))
    timestamp = _get(row, ("timestamp", "quote_ts", "event_at"))

    return {
        "price": price,
        "side": side,
        "side_sign": side_sign,
        "queue_depth_usd": queue_depth_usd,
        "time_to_expiry_sec": tte_sec,
        "filled": filled,
        "fill_latency_ms": fill_latency_ms,
        "active_duration_ms": active_duration_ms,
        "ticks_from_touch": ticks_from_touch,
        "half_spread_bps": half_spread_bps,
        "size_usd": size_usd,
        "post_mids": post_mids,
        "settlement_price": settlement_price,
        "cancel_race_fill": cancel_race,
        "timestamp": timestamp,
    }


def _feature_vector(
    price: float,
    queue_depth_usd: float,
    time_to_expiry_sec: float,
    ticks_from_touch: float = 0.0,
) -> List[float]:
    return [
        1.0,
        abs(price - 0.5),
        math.log1p(max(queue_depth_usd, 0.0)),
        math.log1p(max(time_to_expiry_sec, 0.0)),
        max(ticks_from_touch, 0.0),
    ]


FEATURE_NAMES: Tuple[str, ...] = (
    "intercept",
    "price_extremeness_abs_p_minus_0.5",
    "log1p_queue_depth_usd",
    "log1p_time_to_expiry_sec",
    "ticks_from_touch",
)


def _fit_logistic_fill_model(
    quotes: Sequence[Mapping[str, Any]],
    *,
    l2_reg: float = 1.0,
    max_iter: int = 40,
) -> Dict[str, Any]:
    """Fit L2-regularized logistic regression for P(fill | price, queue_depth, tte, ticks)."""
    d = len(FEATURE_NAMES)
    xs = [
        _feature_vector(
            q["price"],
            q["queue_depth_usd"],
            q["time_to_expiry_sec"],
            q["ticks_from_touch"],
        )
        for q in quotes
    ]
    ys = [1.0 if q["filled"] else 0.0 for q in quotes]

    # Initialize intercept to empirical log-odds
    p_bar = min(max(sum(ys) / len(ys), 1e-4), 1.0 - 1e-4)
    w = [math.log(p_bar / (1.0 - p_bar))] + [0.0] * (d - 1)

    converged = False
    for _ in range(max_iter):
        grad = [0.0] * d
        hess = [[0.0] * d for _ in range(d)]

        for x, y in zip(xs, ys):
            z = sum(wj * xj for wj, xj in zip(w, x))
            p = _sigmoid(z)
            diff = p - y
            wt = max(p * (1.0 - p), 1e-6)
            for j in range(d):
                grad[j] += diff * x[j]
                xj_wt = wt * x[j]
                for k in range(d):
                    hess[j][k] += xj_wt * x[k]

        # Regularize non-intercept terms
        for j in range(1, d):
            grad[j] += l2_reg * w[j]
            hess[j][j] += l2_reg
        hess[0][0] += 1e-6

        step = _solve_linear_system(hess, grad)
        if step is None:
            break
        max_step = max(abs(s) for s in step)
        scale = min(1.0, 5.0 / max_step) if max_step > 5.0 else 1.0
        w = [wj - scale * sj for wj, sj in zip(w, step)]
        if max_step < 1e-6:
            converged = True
            break

    # Compute in-sample calibration diagnostics
    preds = [_sigmoid(sum(wj * xj for wj, xj in zip(w, x))) for x in xs]
    brier = statistics.fmean((p - y) ** 2 for p, y in zip(preds, ys))
    eps = 1e-12
    log_loss = statistics.fmean(
        -(y * math.log(min(max(p, eps), 1.0 - eps)) + (1.0 - y) * math.log(min(max(1.0 - p, eps), 1.0 - eps)))
        for p, y in zip(preds, ys)
    )

    return {
        "feature_names": list(FEATURE_NAMES),
        "coefficients": {name: coeff for name, coeff in zip(FEATURE_NAMES, w)},
        "l2_regularization": l2_reg,
        "converged": converged,
        "in_sample_brier": brier,
        "in_sample_log_loss": log_loss,
    }


def predict_fill_probability(
    calibration: Mapping[str, Any],
    *,
    price: float,
    queue_depth_usd: float,
    time_to_expiry_sec: float,
    ticks_from_touch: float = 0.0,
) -> float:
    """Predict Maker fill probability from a calibrated logistic model."""
    if price <= 0.0 or price >= 1.0:
        raise ValueError(f"price must be in (0, 1), got {price}")
    coeffs = calibration["logisticModel"]["coefficients"]
    feats = _feature_vector(price, queue_depth_usd, time_to_expiry_sec, ticks_from_touch)
    z = sum(float(coeffs[name]) * val for name, val in zip(FEATURE_NAMES, feats))
    return _sigmoid(z)


def predict_expected_latency_ms(
    calibration: Mapping[str, Any],
    *,
    price: float,
    queue_depth_usd: float,
    time_to_expiry_sec: float,
) -> Optional[float]:
    """Predict expected Maker fill latency (ms) from stratified cell or global hazard fallback."""
    cell_key = f"{_bucket_price(price)}|{_bucket_range(queue_depth_usd, DEFAULT_QUEUE_BUCKETS)}|{_bucket_range(time_to_expiry_sec, DEFAULT_TTE_BUCKETS)}"
    cell = calibration.get("stratifiedCells", {}).get(cell_key)
    if cell and cell.get("mean_fill_latency_ms") is not None and cell.get("filled_count", 0) >= 3:
        return float(cell["mean_fill_latency_ms"])
    # Marginal queue fallback, then global
    q_bucket = _bucket_range(queue_depth_usd, DEFAULT_QUEUE_BUCKETS)
    q_stat = calibration.get("byQueueDepthBucket", {}).get(q_bucket)
    if q_stat and q_stat.get("mean_fill_latency_ms") is not None:
        return float(q_stat["mean_fill_latency_ms"])
    return calibration.get("overall", {}).get("mean_fill_latency_ms")


# ---------------------------------------------------------------------------
# Stratified fill/latency stats & adverse-selection markout
# ---------------------------------------------------------------------------

def _summarize_bucket(
    rows: Sequence[Mapping[str, Any]],
    *,
    global_fill_rate: float,
    prior_strength: float,
) -> Dict[str, Any]:
    n = len(rows)
    filled_rows = [r for r in rows if r["filled"]]
    k = len(filled_rows)
    raw_prob = k / n if n > 0 else 0.0
    shrunk_prob = (k + prior_strength * global_fill_rate) / (n + prior_strength) if (n + prior_strength) > 0 else 0.0

    latencies = sorted(r["fill_latency_ms"] for r in filled_rows if r["fill_latency_ms"] is not None)
    total_active_sec = sum(max(r["active_duration_ms"], 1.0) / 1000.0 for r in rows)
    hazard_per_sec = k / total_active_sec if total_active_sec > 0.0 else 0.0
    implied_expected_latency_ms = (1000.0 / hazard_per_sec) if hazard_per_sec > 0.0 else None

    return {
        "quote_count": n,
        "filled_count": k,
        "raw_fill_prob": raw_prob,
        "shrunk_fill_prob": shrunk_prob,
        "fill_hazard_per_sec": hazard_per_sec,
        "implied_censored_latency_ms": implied_expected_latency_ms,
        "mean_fill_latency_ms": statistics.fmean(latencies) if latencies else None,
        "median_fill_latency_ms": _quantile(latencies, 0.50),
        "p90_fill_latency_ms": _quantile(latencies, 0.90),
    }


def compute_adverse_selection_markouts(
    filled_quotes: Sequence[Mapping[str, Any]],
    *,
    horizons_sec: Sequence[int] = DEFAULT_MARKOUT_HORIZONS_SEC,
) -> Dict[str, Any]:
    """Compute post-fill adverse-selection markout across +5s/+15s/+60s/+300s and settlement.

    Convention (payout-notional bps, 1 cent = 100 bps):
      markout_bps = side_sign * (ref_price - fill_price) * 10000
      - Positive markout: favorable price drift after fill (spread capture held).
      - Negative markout: adverse selection (run over by informed flow).
    Also reports `mean_markout_on_capital_bps` scaled by capital at risk per share.
    """
    horizon_keys = [f"{int(h)}s" for h in horizons_sec]
    # Include MondayV3 short horizons if present in input records
    short_keys = ["0s", "1s", "2s", "4s", "8s", "16s"]
    present_short = [k for k in short_keys if any(k in q["post_mids"] for q in filled_quotes)]
    all_keys = list(dict.fromkeys(present_short + horizon_keys))

    by_horizon: Dict[str, Dict[str, Any]] = {}
    for key in all_keys:
        vals_bps: List[float] = []
        vals_cap_bps: List[float] = []
        weights: List[float] = []
        for q in filled_quotes:
            if key not in q["post_mids"]:
                continue
            ref_p = q["post_mids"][key]
            delta = q["side_sign"] * (ref_p - q["price"])
            cap_per_share = q["price"] if q["side"] == "BUY" else (1.0 - q["price"])
            vals_bps.append(delta * 10000.0)
            vals_cap_bps.append((delta / max(cap_per_share, 1e-6)) * 10000.0)
            weights.append(q["size_usd"])
        if not vals_bps:
            continue
        sorted_v = sorted(vals_bps)
        total_w = sum(weights)
        vw_mean = sum(v * w for v, w in zip(vals_bps, weights)) / total_w
        toxic_count = sum(1 for v in vals_bps if v < 0.0)
        by_horizon[key] = {
            "sample_count": len(vals_bps),
            "mean_markout_bps": statistics.fmean(vals_bps),
            "volume_weighted_markout_bps": vw_mean,
            "mean_markout_on_capital_bps": statistics.fmean(vals_cap_bps),
            "median_markout_bps": _quantile(sorted_v, 0.50),
            "p10_markout_bps": _quantile(sorted_v, 0.10),
            "p90_markout_bps": _quantile(sorted_v, 0.90),
            "toxic_fill_rate": toxic_count / len(vals_bps),
        }

    # Settlement markout
    settle_bps: List[float] = []
    settle_cap_bps: List[float] = []
    settle_w: List[float] = []
    for q in filled_quotes:
        if q["settlement_price"] is None:
            continue
        delta = q["side_sign"] * (q["settlement_price"] - q["price"])
        cap_per_share = q["price"] if q["side"] == "BUY" else (1.0 - q["price"])
        settle_bps.append(delta * 10000.0)
        settle_cap_bps.append((delta / max(cap_per_share, 1e-6)) * 10000.0)
        settle_w.append(q["size_usd"])

    settlement_summary: Optional[Dict[str, Any]] = None
    if settle_bps:
        sorted_s = sorted(settle_bps)
        tot_w = sum(settle_w)
        settlement_summary = {
            "sample_count": len(settle_bps),
            "mean_markout_bps": statistics.fmean(settle_bps),
            "volume_weighted_markout_bps": sum(v * w for v, w in zip(settle_bps, settle_w)) / tot_w,
            "mean_markout_on_capital_bps": statistics.fmean(settle_cap_bps),
            "median_markout_bps": _quantile(sorted_s, 0.50),
            "p10_markout_bps": _quantile(sorted_s, 0.10),
            "p90_markout_bps": _quantile(sorted_s, 0.90),
            "toxic_fill_rate": sum(1 for v in settle_bps if v < 0.0) / len(settle_bps),
        }

    return {
        "filled_sample_count": len(filled_quotes),
        "by_horizon": by_horizon,
        "settlement": settlement_summary,
    }


def evaluate_maker_adverse_selection_gate(
    *,
    overall_fill_prob: float,
    filled_count: int,
    mean_half_spread_bps: float,
    markouts: Mapping[str, Any],
    min_filled_samples: int = 20,
    min_fill_probability: float = 0.05,
    min_net_maker_edge_bps: float = 0.0,
    max_toxic_fill_rate: float = 0.65,
    primary_horizon: str = "60s",
) -> Dict[str, Any]:
    """Enforce MondayV3 zero-fee Maker adverse-selection gate (fail-closed)."""
    failed_checks: List[str] = []

    if filled_count < min_filled_samples:
        failed_checks.append(f"insufficient_filled_samples:{filled_count}<{min_filled_samples}")
    if overall_fill_prob < min_fill_probability:
        failed_checks.append(f"low_fill_probability:{overall_fill_prob:.4f}<{min_fill_probability:.4f}")

    by_h = markouts.get("by_horizon", {})
    settlement = markouts.get("settlement")

    # Select primary post-fill markout reference (prefer +60s, fallback to +300s/+15s/+5s/+16s/settlement).
    # When multiple horizons exist, prefer one meeting min_filled_samples; otherwise report the highest-priority
    # available horizon and fail closed on insufficient markout sample count.
    candidate_order: List[Tuple[str, Dict[str, Any]]] = []
    seen_horizons = set()
    for hk in (primary_horizon, "60s", "300s", "15s", "5s", "16s"):
        if hk not in seen_horizons and hk in by_h and by_h[hk] is not None:
            candidate_order.append((hk, by_h[hk]))
            seen_horizons.add(hk)
    if settlement is not None:
        candidate_order.append(("settlement", settlement))

    primary_stat = None
    used_horizon = primary_horizon
    for hk, stat in candidate_order:
        if int(stat.get("sample_count", 0)) >= min_filled_samples:
            primary_stat = stat
            used_horizon = hk
            break
    if primary_stat is None and candidate_order:
        used_horizon, primary_stat = candidate_order[0]

    primary_sample_count = int(primary_stat.get("sample_count", 0)) if primary_stat is not None else 0

    if primary_stat is None:
        failed_checks.append("missing_post_fill_markout_evidence")
        net_expected_edge_bps = 0.0
        adverse_cost_bps = 0.0
        toxic_rate = 1.0
    else:
        if primary_sample_count < min_filled_samples:
            failed_checks.append(
                f"insufficient_markout_samples_{used_horizon}:{primary_sample_count}<{min_filled_samples}"
            )
        primary_markout_bps = float(primary_stat["volume_weighted_markout_bps"])
        toxic_rate = float(primary_stat["toxic_fill_rate"])
        # Note: markout_bps already measures post-fill drift from fill price;
        # if half_spread_bps was captured at entry relative to mid, adverse_selection_cost
        # relative to entry mid is max(0, half_spread_bps - primary_markout_bps).
        # And net expected edge from fill_price is directly `primary_markout_bps`!
        net_expected_edge_bps = primary_markout_bps
        adverse_cost_bps = max(0.0, mean_half_spread_bps - primary_markout_bps)

        if net_expected_edge_bps < min_net_maker_edge_bps:
            failed_checks.append(
                f"negative_maker_markout_{used_horizon}:{net_expected_edge_bps:.2f}bps<{min_net_maker_edge_bps:.2f}bps"
            )
        if toxic_rate > max_toxic_fill_rate:
            failed_checks.append(
                f"high_toxic_fill_rate_{used_horizon}:{toxic_rate:.4f}>{max_toxic_fill_rate:.4f}"
            )
        if (
            settlement is not None
            and int(settlement.get("sample_count", 0)) >= min_filled_samples
            and float(settlement["volume_weighted_markout_bps"]) < min_net_maker_edge_bps
        ):
            failed_checks.append(
                f"negative_settlement_markout:{float(settlement['volume_weighted_markout_bps']):.2f}bps"
            )

    passed = len(failed_checks) == 0
    if passed:
        verdict = "pass"
        toxicity_guard_mode = "widen_spread" if adverse_cost_bps > 25.0 else "off"
    elif any(c.startswith("insufficient_") or c.startswith("missing_") for c in failed_checks):
        verdict = "reject_insufficient_samples"
        toxicity_guard_mode = "halt_mandate"
    elif any(c.startswith("negative_") or c.startswith("high_toxic_") for c in failed_checks):
        verdict = "reject_adverse_selection"
        toxicity_guard_mode = "pull_quotes" if net_expected_edge_bps > -50.0 else "halt_mandate"
    else:
        verdict = "reject_low_fill_rate"
        toxicity_guard_mode = "widen_spread"

    return {
        "passed": passed,
        "verdict": verdict,
        "primary_horizon": used_horizon,
        "primary_markout_sample_count": primary_sample_count,
        "net_expected_maker_edge_bps": net_expected_edge_bps,
        "adverse_selection_cost_bps": adverse_cost_bps,
        "primary_toxic_fill_rate": toxic_rate,
        "recommended_toxicity_guard_mode": toxicity_guard_mode,
        "thresholds": {
            "min_filled_samples": min_filled_samples,
            "min_fill_probability": min_fill_probability,
            "min_net_maker_edge_bps": min_net_maker_edge_bps,
            "max_toxic_fill_rate": max_toxic_fill_rate,
        },
        "failed_checks": failed_checks,
    }


# ---------------------------------------------------------------------------
# Master calibrator & MondayV3 cold-backflow artifact builders
# ---------------------------------------------------------------------------

def calibrate_maker_fill_model(
    quotes: Sequence[Mapping[str, Any]],
    *,
    prior_strength: float = 5.0,
    l2_reg: float = 1.0,
    min_filled_samples: int = 20,
    min_fill_probability: float = 0.05,
    min_net_maker_edge_bps: float = 0.0,
    max_toxic_fill_rate: float = 0.65,
    calibrated_at: Optional[str] = None,
) -> Dict[str, Any]:
    """Calibrate Polymarket Maker fill probability, latency, and adverse-selection gate."""
    if not quotes:
        raise ValueError("quotes must be non-empty")

    norm = [_normalize_quote(q) for q in quotes]
    overall_fill_prob = sum(1 for q in norm if q["filled"]) / len(norm)
    overall_stats = _summarize_bucket(norm, global_fill_rate=overall_fill_prob, prior_strength=0.0)

    # Marginal stratifications
    by_price_groups: Dict[str, List[Dict[str, Any]]] = {}
    by_queue_groups: Dict[str, List[Dict[str, Any]]] = {}
    by_tte_groups: Dict[str, List[Dict[str, Any]]] = {}
    cell_groups: Dict[str, List[Dict[str, Any]]] = {}

    for q in norm:
        pb = _bucket_price(q["price"])
        qb = _bucket_range(q["queue_depth_usd"], DEFAULT_QUEUE_BUCKETS)
        tb = _bucket_range(q["time_to_expiry_sec"], DEFAULT_TTE_BUCKETS)
        by_price_groups.setdefault(pb, []).append(q)
        by_queue_groups.setdefault(qb, []).append(q)
        by_tte_groups.setdefault(tb, []).append(q)
        cell_groups.setdefault(f"{pb}|{qb}|{tb}", []).append(q)

    by_price = {
        k: _summarize_bucket(v, global_fill_rate=overall_fill_prob, prior_strength=prior_strength)
        for k, v in sorted(by_price_groups.items())
    }
    by_queue = {
        k: _summarize_bucket(v, global_fill_rate=overall_fill_prob, prior_strength=prior_strength)
        for k, v in sorted(by_queue_groups.items())
    }
    by_tte = {
        k: _summarize_bucket(v, global_fill_rate=overall_fill_prob, prior_strength=prior_strength)
        for k, v in sorted(by_tte_groups.items())
    }
    cells = {
        k: _summarize_bucket(v, global_fill_rate=overall_fill_prob, prior_strength=prior_strength)
        for k, v in sorted(cell_groups.items())
    }

    logistic_model = _fit_logistic_fill_model(norm, l2_reg=l2_reg)

    filled_quotes = [q for q in norm if q["filled"]]
    mean_half_spread_bps = (
        statistics.fmean(q["half_spread_bps"] for q in filled_quotes) if filled_quotes else 0.0
    )
    cancel_race_fills = sum(1 for q in filled_quotes if q["cancel_race_fill"])

    markouts = compute_adverse_selection_markouts(filled_quotes)
    gate = evaluate_maker_adverse_selection_gate(
        overall_fill_prob=overall_fill_prob,
        filled_count=len(filled_quotes),
        mean_half_spread_bps=mean_half_spread_bps,
        markouts=markouts,
        min_filled_samples=min_filled_samples,
        min_fill_probability=min_fill_probability,
        min_net_maker_edge_bps=min_net_maker_edge_bps,
        max_toxic_fill_rate=max_toxic_fill_rate,
    )

    timestamps = sorted(str(q["timestamp"]) for q in norm if q["timestamp"] is not None)
    now_iso = calibrated_at or utc_now_iso()

    core: Dict[str, Any] = {
        "schemaVersion": SCHEMA_VERSION,
        "calibratedAt": now_iso,
        "windowFrom": timestamps[0] if timestamps else now_iso,
        "windowTo": timestamps[-1] if timestamps else now_iso,
        "executable": False,
        "overall": {
            **overall_stats,
            "mean_half_spread_bps": mean_half_spread_bps,
            "cancel_race_fill_count": cancel_race_fills,
        },
        "logisticModel": logistic_model,
        "byPriceBucket": by_price,
        "byQueueDepthBucket": by_queue,
        "byTimeToExpiryBucket": by_tte,
        "stratifiedCells": cells,
        "adverseSelectionMarkouts": markouts,
        "adverseSelectionGate": gate,
    }
    core["evidenceDigest"] = sha256_canonical(core)
    return core


def build_cold_backflow_artifact(
    calibration: Mapping[str, Any],
    *,
    mandate_id: str,
    decision_id: Optional[str] = None,
    market_id: Optional[str] = None,
    portfolio_id: Optional[str] = None,
    environment: str = "paper",
    source_system: str = "monday-pm-maker-fill-calibrator",
    executable: bool = False,
) -> Dict[str, Any]:
    """Emit MondayV3 cold-backflow JSON compatible with `ExecutionTelemetry` and `DecisionObservation`."""
    if executable:
        raise ValueError("ADR-0005 / §7.3 violation: calibration backflow must have executable=False")
    if environment not in ("shadow", "paper", "live_small", "live"):
        raise ValueError(f"Invalid ExecutionTelemetry environment: {environment!r}")
    if not mandate_id or not str(mandate_id).strip():
        raise ValueError("mandate_id is required for ExecutionTelemetry cold backflow")

    overall = calibration["overall"]
    markouts = calibration["adverseSelectionMarkouts"]
    gate = calibration["adverseSelectionGate"]
    by_h = markouts.get("by_horizon", {})
    digest = str(calibration["evidenceDigest"])
    known_at = str(calibration["calibratedAt"])

    # Map available short horizons onto MondayV3 MarkoutProfile (types.mjs SignedDecimalString)
    # Using exact 0s/1s/2s/4s/8s/16s when available, or nearest available Polymarket horizon (+5s/+15s) clearly documented
    def _pick_markout_str(exact_key: str, fallback_key: Optional[str] = None) -> Optional[str]:
        if exact_key in by_h:
            return format_signed_decimal(by_h[exact_key]["volume_weighted_markout_bps"], places=4)
        if fallback_key and fallback_key in by_h:
            return format_signed_decimal(by_h[fallback_key]["volume_weighted_markout_bps"], places=4)
        return None

    markout_profile: Dict[str, Any] = {
        "sampleCount": int(markouts["filled_sample_count"]),
    }
    m0 = _pick_markout_str("0s")
    if m0 is not None:
        markout_profile["markout0sBps"] = m0
    elif overall["filled_count"] > 0:
        markout_profile["markout0sBps"] = format_signed_decimal(overall["mean_half_spread_bps"], places=4)
    for exact_k, field_name, fb in (
        ("1s", "markout1sBps", None),
        ("2s", "markout2sBps", None),
        ("4s", "markout4sBps", "5s"),
        ("8s", "markout8sBps", None),
        ("16s", "markout16sBps", "15s"),
    ):
        val = _pick_markout_str(exact_k, fb)
        if val is not None:
            markout_profile[field_name] = val

    # SelectivityStats (types.mjs)
    selectivity_stats = {
        "evaluatedArmedSignals": int(overall["quote_count"]),
        "submittedOrders": int(overall["quote_count"]),
        "filledOrders": int(overall["filled_count"]),
        "missedDeepWicksCount": 0,
        "cancelRaceFillCount": int(overall["cancel_race_fill_count"]),
        "legRecoveryTriggers": 0,
        "bundleRevertCount": 0,
        "fillSelectivityGapBps": round(-float(gate["adverse_selection_cost_bps"]), 4),
    }

    # PerformanceMetrics (types.mjs)
    perf_metrics = {
        "tradeCount": int(overall["filled_count"]),
        "grossAccountingBasis": "pre_all_costs",
        "grossReturnBps": round(float(overall["mean_half_spread_bps"]), 4),
        "netReturnBps": round(float(gate["net_expected_maker_edge_bps"]), 4),
        "realizedSlippageBps": round(float(gate["adverse_selection_cost_bps"]), 4),
        "meanNetBps": round(float(gate["net_expected_maker_edge_bps"]), 4),
        "winRate": round(max(0.0, min(1.0, 1.0 - float(gate["primary_toxic_fill_rate"]))), 6),
    }

    execution_telemetry = {
        "telemetryId": f"gov:telem:pm-maker-{digest[:12]}",
        "mandateRef": mandate_id,
        "portfolioRef": portfolio_id,
        "marketRef": market_id,
        "environment": environment,
        "windowFrom": calibration["windowFrom"],
        "windowTo": calibration["windowTo"],
        "performance": perf_metrics,
        "markouts": markout_profile,
        "selectivity": selectivity_stats,
        "knownAt": known_at,
        "sourceSystem": source_system,
        "evidenceDigest": digest,
        "polymarketMakerMarkouts": markouts,
        "adverseSelectionGate": gate,
        "executable": False,
    }

    decision_obs: Optional[Dict[str, Any]] = None
    if decision_id:
        obs_metrics: Dict[str, Any] = {
            "quoteCount": int(overall["quote_count"]),
            "filledCount": int(overall["filled_count"]),
            "fillProbability": round(float(overall["raw_fill_prob"]), 6),
            "meanFillLatencyMs": overall["mean_fill_latency_ms"],
            "netExpectedMakerEdgeBps": round(float(gate["net_expected_maker_edge_bps"]), 4),
            "adverseSelectionCostBps": round(float(gate["adverse_selection_cost_bps"]), 4),
            "adverseSelectionGatePassed": bool(gate["passed"]),
            "adverseSelectionVerdict": gate["verdict"],
            "recommendedToxicityGuardMode": gate["recommended_toxicity_guard_mode"],
        }
        for hk in ("5s", "15s", "60s", "300s"):
            if hk in by_h:
                obs_metrics[f"markout_{hk}_bps"] = round(float(by_h[hk]["volume_weighted_markout_bps"]), 4)
        if markouts.get("settlement"):
            obs_metrics["markout_settlement_bps"] = round(
                float(markouts["settlement"]["volume_weighted_markout_bps"]), 4
            )
        decision_obs = {
            "id": f"gov:obs:pm-maker-{digest[:12]}",
            "decisionId": decision_id,
            "mandateRef": mandate_id,
            "telemetryRef": execution_telemetry["telemetryId"],
            "observationDomain": "trading_pnl" if environment in ("live_small", "live") else "research_evaluation",
            "observedAt": known_at,
            "evidence": (
                f"Polymarket maker fill calibration ({overall['filled_count']}/{overall['quote_count']} fills): "
                f"gate={gate['verdict']}, net_edge={gate['net_expected_maker_edge_bps']:+.2f}bps, "
                f"adverse_cost={gate['adverse_selection_cost_bps']:.2f}bps."
            ),
            "metrics": obs_metrics,
            "sourceSystem": source_system,
            "evidenceDigest": digest,
            "executable": False,
        }

    artifact = {
        "schemaVersion": SCHEMA_VERSION,
        "evidenceDigest": digest,
        "executable": False,
        "calibration": calibration,
        "executionTelemetry": execution_telemetry,
        "decisionObservation": decision_obs,
    }
    return artifact


# ---------------------------------------------------------------------------
# Fail-closed loader & CLI
# ---------------------------------------------------------------------------

def load_quotes_fail_closed(path: str | Path) -> List[Dict[str, Any]]:
    p = Path(path)
    if not p.exists() or not p.is_file():
        raise FileNotFoundError(f"Required maker quotes file does not exist: {p}")

    suffix = p.suffix.lower()
    rows: List[Dict[str, Any]]
    if suffix == ".parquet":
        rows = _load_parquet_rows(p)
    elif suffix in (".jsonl", ".ndjson"):
        rows = []
        with p.open("r", encoding="utf-8") as fh:
            for line in fh:
                s = line.strip()
                if s:
                    rows.append(json.loads(s))
    elif suffix == ".json":
        with p.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        rows = data if isinstance(data, list) else data.get("quotes", [])
    elif suffix == ".csv":
        with p.open("r", encoding="utf-8", newline="") as fh:
            rows = list(csv.DictReader(fh))
    else:
        raise ValueError(f"Unsupported maker quotes format: {suffix!r}")

    if not rows:
        raise ValueError(f"Fail-closed: maker quotes file contains zero rows: {p}")
    return rows


def _load_parquet_rows(path: Path) -> List[Dict[str, Any]]:
    try:
        import duckdb  # type: ignore
        con = duckdb.connect(":memory:")
        try:
            rel = con.execute("SELECT * FROM read_parquet(?)", [str(path)])
            cols = [d[0] for d in rel.description]
            return [dict(zip(cols, r)) for r in rel.fetchall()]
        finally:
            con.close()
    except ImportError:
        pass
    try:
        import pyarrow.parquet as pq  # type: ignore
        return pq.read_table(path).to_pylist()
    except ImportError as exc:
        raise RuntimeError(
            f"Cannot read Parquet file {path}: neither duckdb nor pyarrow is installed"
        ) from exc


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="MondayV3 Polymarket Maker fill & adverse-selection calibrator (fail-closed)."
    )
    parser.add_argument("--quotes", required=True, help="Path to maker quotes/fills (Parquet/JSON/NDJSON/CSV)")
    parser.add_argument("--mandate-id", default="gov:mandate:pm-maker-paper-calibration")
    parser.add_argument("--decision-id", default=None)
    parser.add_argument("--environment", default="paper", choices=("shadow", "paper", "live_small", "live"))
    parser.add_argument("--min-filled-samples", type=int, default=20)
    parser.add_argument("--min-net-maker-edge-bps", type=float, default=0.0)
    parser.add_argument("--max-toxic-fill-rate", type=float, default=0.65)
    parser.add_argument("--output", help="Optional output JSON file path")
    args = parser.parse_args(argv)

    quotes = load_quotes_fail_closed(args.quotes)
    cal = calibrate_maker_fill_model(
        quotes,
        min_filled_samples=args.min_filled_samples,
        min_net_maker_edge_bps=args.min_net_maker_edge_bps,
        max_toxic_fill_rate=args.max_toxic_fill_rate,
    )
    artifact = build_cold_backflow_artifact(
        cal,
        mandate_id=args.mandate_id,
        decision_id=args.decision_id,
        environment=args.environment,
    )

    serialized = json.dumps(artifact, indent=2, sort_keys=True, ensure_ascii=False)
    if args.output:
        Path(args.output).write_text(serialized + "\n", encoding="utf-8")
    else:
        print(serialized)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
