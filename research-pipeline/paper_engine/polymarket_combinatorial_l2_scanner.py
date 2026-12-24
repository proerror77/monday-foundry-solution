#!/usr/bin/env python3
"""Read-only Polymarket Combinatorial & Logical-Constraint L2 Orderbook Scanner.

SHADOW_ONLY_ZERO_REAL_MONEY — zero order placement, zero wallet/key access.
Discovers live Polymarket Gamma events and walks real CLOB L2 orderbook depth to evaluate:
  1. Mutually exclusive NegRisk multi-outcome partitions (complete vs incomplete/augmented gate)
  2. Monotonic threshold implication ladders (e.g. BTC/ETH reach >= X => reach >= Y, dip <= X => dip <= Y)
  3. Binary YES/NO complement parity

Emits RFC-8785-compatible canonical JSON SHA-256 hash-chained `snapshots.jsonl` with strict
Point-in-Time timestamps (`captured_utc_ms`, `book_timestamp_ms`) for offline replay and
MondayV3 Ontology graph projection (`polymarket_combinatorial_to_v3.mjs`).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "monday.polymarket_combinatorial_l2.v1"
MODE_STAMP = "SHADOW_ONLY_ZERO_REAL_MONEY"
GAMMA_API_BASE = "https://gamma-api.polymarket.com"
CLOB_API_BASE = "https://clob.polymarket.com"
DEFAULT_CLIP_SIZES_USD = (25.0, 100.0, 250.0, 500.0)

# Fee schedules (conservative upper bounds when CLOB /fee-rate does not override)
FEE_TYPE_PARABOLIC_RATES: dict[str, tuple[float, float]] = {
    "crypto_fees_v2": (0.072, 1.0),
    "sports_fees_v2": (0.030, 1.0),
    "economics_fees": (0.044, 1.0),
    "politics_fees": (0.040, 1.0),
    "default": (0.050, 1.0),
}

THRESHOLD_TOUCH_UP_RE = re.compile(
    r"\b(?:reach|hit)\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)([kKmMbB])?(?![a-zA-Z])",
    re.IGNORECASE,
)
THRESHOLD_CLOSE_UP_RE = re.compile(
    r"(?:\b(?:above|over|exceed|at least)\b|>=?)\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)([kKmMbB])?(?![a-zA-Z])",
    re.IGNORECASE,
)
THRESHOLD_TOUCH_DOWN_RE = re.compile(
    r"\b(?:dip|drop|fall)\s*(?:to\s*)?\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)([kKmMbB])?(?![a-zA-Z])",
    re.IGNORECASE,
)
THRESHOLD_CLOSE_DOWN_RE = re.compile(
    r"(?:\b(?:below|under|at most)\b|<=?)\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)([kKmMbB])?(?![a-zA-Z])",
    re.IGNORECASE,
)


def _es6_number_str(val: float) -> str:
    """Serialize an IEEE-754 float identically to ECMAScript Number.prototype.toString (RFC-8785 JCS)."""
    if not math.isfinite(val):
        raise ValueError(f"Non-finite number in canonical JSON: {val}")
    if val == 0.0:
        return "0"
    sign = "-" if val < 0 else ""
    s = repr(abs(val))
    if "e" in s or "E" in s:
        mant, exp_s = s.lower().split("e")
        exp = int(exp_s)
    else:
        mant = s
        exp = 0
    if "." in mant:
        int_part, frac_part = mant.split(".")
        digits = int_part + frac_part
        exp -= len(frac_part)
    else:
        digits = mant
    digits = digits.lstrip("0") or "0"
    n_orig = len(digits)
    digits = digits.rstrip("0") or "0"
    exp += n_orig - len(digits)
    e_sci = exp + len(digits) - 1
    if -6 <= e_sci <= 20:
        point_pos = e_sci + 1
        if point_pos >= len(digits):
            return sign + digits + ("0" * (point_pos - len(digits)))
        if point_pos > 0:
            return sign + digits[:point_pos] + "." + digits[point_pos:]
        return sign + "0." + ("0" * (-point_pos)) + digits
    coeff = digits[0] if len(digits) == 1 else f"{digits[0]}.{digits[1:]}"
    exp_sign = "+" if e_sci >= 0 else "-"
    return f"{sign}{coeff}e{exp_sign}{abs(e_sci)}"


def canonical_json(obj: Any) -> str:
    """RFC-8785 / ES6-compatible canonical JSON serializer matching JavaScript JSON.stringify."""
    if obj is None:
        return "null"
    if isinstance(obj, bool):
        return "true" if obj else "false"
    if isinstance(obj, int):
        return str(obj)
    if isinstance(obj, float):
        return _es6_number_str(obj)
    if isinstance(obj, str):
        return json.dumps(obj, ensure_ascii=False)
    if isinstance(obj, (list, tuple)):
        return "[" + ",".join(canonical_json(v) for v in obj) + "]"
    if isinstance(obj, dict):
        items = sorted(obj.items(), key=lambda kv: str(kv[0]))
        return "{" + ",".join(f"{json.dumps(str(k), ensure_ascii=False)}:{canonical_json(v)}" for k, v in items) + "}"
    raise TypeError(f"Unsupported type for canonical_json: {type(obj).__name__}")


def sha256_canonical(obj: Any) -> str:
    return hashlib.sha256(canonical_json(obj).encode("utf-8")).hexdigest()


def parse_threshold_predicate(question: str) -> tuple[str, str, float, str] | None:
    """Parse directional settlement predicate, normalized question template, and threshold.

    Separates path-dependent barriers ("reach/hit" vs "dip/drop/fall") from point-in-time
    terminal predicates ("above/over" vs "below/under") and captures the surrounding question
    template with the threshold masked out so mismatched observation windows (e.g. "reach by
    Dec 31" vs "above on Dec 31") are never falsely paired as logical implications.

    Returns (direction, predicate_kind, value, normalized_template) or None.
    """
    q = str(question or "").strip()
    if not q:
        return None
    matches: list[tuple[str, str, re.Match[str]]] = []
    for direction, pred_kind, pattern in (
        ("up", "touch_up", THRESHOLD_TOUCH_UP_RE),
        ("up", "close_up", THRESHOLD_CLOSE_UP_RE),
        ("down", "touch_down", THRESHOLD_TOUCH_DOWN_RE),
        ("down", "close_down", THRESHOLD_CLOSE_DOWN_RE),
    ):
        found = list(pattern.finditer(q))
        if len(found) > 1:
            return None
        if len(found) == 1:
            matches.append((direction, pred_kind, found[0]))
    # Reject ambiguous questions matching multiple distinct predicates or directions
    if len(matches) != 1:
        return None
    direction, pred_kind, m = matches[0]
    raw_num = m.group(1).replace(",", "")
    suffix = (m.group(2) or "").lower()
    try:
        val = float(raw_num)
    except ValueError:
        return None
    if not math.isfinite(val) or val <= 0:
        return None
    if suffix == "k":
        val *= 1_000.0
    elif suffix == "m":
        val *= 1_000_000.0
    elif suffix == "b":
        val *= 1_000_000_000.0
    masked = q[: m.start(1)] + "<THRESHOLD>" + q[m.end(2) if m.group(2) else m.end(1) :]
    normalized_template = re.sub(r"\s+", " ", masked).strip().lower()
    return (direction, pred_kind, val, normalized_template)


def parse_threshold_question(question: str) -> tuple[str, float] | None:
    """Backward-compatible wrapper returning (direction, threshold) for valid single-predicate questions."""
    parsed = parse_threshold_predicate(question)
    if parsed is None:
        return None
    direction, _pred_kind, val, _template = parsed
    return (direction, val)


def parabolic_v2_fee_prob(price: float, fee_rate: float = 0.05, exponent: float = 1.0) -> float:
    if fee_rate <= 0.0 or not math.isfinite(price) or price <= 0.0 or price >= 1.0:
        return 0.0
    return fee_rate * ((price * (1.0 - price)) ** exponent)


def resolve_market_fee_params(fee_type: str | None, clob_fee_rate_bps: float | None = None) -> tuple[float, float]:
    """Resolve Polymarket V2 parabolic taker fee parameters conservatively."""
    if clob_fee_rate_bps is not None and math.isfinite(clob_fee_rate_bps):
        if clob_fee_rate_bps <= 0:
            return (0.0, 1.0)
        # CLOB base fee rate bps scales linear fee; convert to parabolic equivalent conservatively
        return (min(0.25, max(0.0, clob_fee_rate_bps / 10_000.0)), 1.0)
    ft = str(fee_type or "").strip().lower()
    return FEE_TYPE_PARABOLIC_RATES.get(ft, FEE_TYPE_PARABOLIC_RATES["default"])


def walk_l2_side_for_shares(
    levels: list[tuple[float, float]],
    target_shares: float,
) -> dict[str, Any]:
    """Walk sorted L2 price/size levels for `target_shares` (asks asc or bids desc).

    Never fabricates liquidity beyond recorded book levels.
    """
    if target_shares <= 0 or not levels:
        return {
            "fillable": False,
            "filled_shares": 0.0,
            "vwap": None,
            "notional_usd": 0.0,
            "levels_consumed": 0,
            "worst_price": None,
        }
    rem = float(target_shares)
    cost = 0.0
    filled = 0.0
    lvls = 0
    worst = None
    for px, sz in levels:
        if not (math.isfinite(px) and math.isfinite(sz) and 0.0 < px < 1.0 and sz > 0.0):
            continue
        take = min(rem, sz)
        cost += take * px
        filled += take
        rem -= take
        lvls += 1
        worst = px
        if rem <= 1e-9:
            break
    fillable = rem <= 1e-6 and filled > 0.0
    return {
        "fillable": fillable,
        "filled_shares": round(filled, 6),
        "vwap": round(cost / filled, 6) if filled > 0.0 else None,
        "notional_usd": round(cost, 4),
        "levels_consumed": lvls,
        "worst_price": round(worst, 6) if worst is not None else None,
    }


def walk_l2_side_for_notional(
    levels: list[tuple[float, float]],
    target_usd: float,
) -> dict[str, Any]:
    """Walk sorted L2 levels for `target_usd` notional."""
    if target_usd <= 0 or not levels:
        return {"fillable": False, "shares": 0.0, "vwap": None, "filled_usd": 0.0, "levels_consumed": 0}
    rem_usd = float(target_usd)
    shares = 0.0
    spent = 0.0
    lvls = 0
    for px, sz in levels:
        if not (math.isfinite(px) and math.isfinite(sz) and 0.0 < px < 1.0 and sz > 0.0):
            continue
        lvl_usd = px * sz
        take_usd = min(rem_usd, lvl_usd)
        shares += take_usd / px
        spent += take_usd
        rem_usd -= take_usd
        lvls += 1
        if rem_usd <= 1e-6:
            break
    return {
        "fillable": rem_usd <= 1e-4 and shares > 0.0,
        "shares": round(shares, 6),
        "vwap": round(spent / shares, 6) if shares > 0.0 else None,
        "filled_usd": round(spent, 4),
        "levels_consumed": lvls,
    }


def evaluate_negrisk_basket(
    event_meta: dict[str, Any],
    quoted_legs: list[dict[str, Any]],
    total_market_count: int,
    clip_sizes_usd: tuple[float, ...] = DEFAULT_CLIP_SIZES_USD,
) -> dict[str, Any]:
    """Evaluate a live mutually exclusive NegRisk event across exact L2 depth clips."""
    neg_risk = bool(event_meta.get("neg_risk", False))
    neg_risk_augmented = bool(event_meta.get("neg_risk_augmented", False))
    missing_count = max(0, int(total_market_count) - len(quoted_legs))
    has_placeholder = any(
        re.search(r"\bplaceholder\b|\bunmapped\b", str(leg.get("question", "")), re.IGNORECASE)
        for leg in quoted_legs
    )
    complete_exhaustive = neg_risk and (not neg_risk_augmented) and (missing_count == 0) and (not has_placeholder) and len(quoted_legs) >= 3

    sum_bid = sum(leg["best_bid"] for leg in quoted_legs)
    sum_ask = sum(leg["best_ask"] for leg in quoted_legs)
    sum_mid = sum(leg["mid"] for leg in quoted_legs)

    clip_reports = []
    for clip_usd in clip_sizes_usd:
        # Complete-set share count: 1 complete set pays $1.00 at settlement
        target_shares = float(clip_usd)
        long_walks = [walk_l2_side_for_shares(leg["asks"], target_shares) for leg in quoted_legs]
        short_walks = [walk_l2_side_for_shares(leg["bids"], target_shares) for leg in quoted_legs]

        long_fillable = complete_exhaustive and all(w["fillable"] for w in long_walks)
        short_fillable = neg_risk and all(w["fillable"] for w in short_walks)

        long_vwap_sum = sum(w["vwap"] for w in long_walks) if long_fillable else None
        long_fee_sum = (
            sum(parabolic_v2_fee_prob(w["vwap"], leg["fee_rate"], leg["fee_exponent"]) for w, leg in zip(long_walks, quoted_legs))
            if long_fillable
            else None
        )
        short_vwap_sum = sum(w["vwap"] for w in short_walks) if short_fillable else None
        short_fee_sum = (
            sum(parabolic_v2_fee_prob(w["vwap"], leg["fee_rate"], leg["fee_exponent"]) for w, leg in zip(short_walks, quoted_legs))
            if short_fillable
            else None
        )

        clip_reports.append({
            "clip_shares": target_shares,
            "long_fillable": long_fillable,
            "long_vwap_sum": round(long_vwap_sum, 6) if long_vwap_sum is not None else None,
            "long_v2_fee_bps": round(long_fee_sum * 10_000.0, 2) if long_fee_sum is not None else None,
            "long_net_edge_bps": round((1.0 - long_vwap_sum - long_fee_sum) * 10_000.0, 2) if (long_vwap_sum is not None and long_fee_sum is not None) else None,
            "short_fillable": short_fillable,
            "short_vwap_sum": round(short_vwap_sum, 6) if short_vwap_sum is not None else None,
            "short_v2_fee_bps": round(short_fee_sum * 10_000.0, 2) if short_fee_sum is not None else None,
            "short_net_edge_bps": round((short_vwap_sum - 1.0 - short_fee_sum) * 10_000.0, 2) if (short_vwap_sum is not None and short_fee_sum is not None) else None,
        })

    # Conservative 0-fee Maker structural coherence edge (bounded by |1 - sum_mid| to prevent spread mirage)
    structural_dislocation_bps = abs(1.0 - sum_mid) * 10_000.0 if complete_exhaustive else 0.0
    best_maker_edge_bps = 0.0
    best_maker_leg = None
    if complete_exhaustive and structural_dislocation_bps > 0:
        for leg in quoted_legs:
            other_mid_sum = sum_mid - leg["mid"]
            implied_fair = min(max(1.0 - other_mid_sum, 1e-4), 1.0 - 1e-4)
            tick = leg["tick_size"]
            if sum_mid < 1.0 and implied_fair > leg["mid"]:
                cand = round(leg["best_bid"] + tick, 6)
                quote_px = cand if cand < (leg["best_ask"] - 1e-6) else leg["best_bid"]
                edge = min(structural_dislocation_bps, (implied_fair - quote_px) * 10_000.0)
                if edge > best_maker_edge_bps:
                    best_maker_edge_bps = edge
                    best_maker_leg = {"market_id": leg["market_id"], "question": leg["question"], "side": "buy", "quote_price": quote_px}
            elif sum_mid > 1.0 and implied_fair < leg["mid"]:
                cand = round(leg["best_ask"] - tick, 6)
                quote_px = cand if cand > (leg["best_bid"] + 1e-6) else leg["best_ask"]
                edge = min(structural_dislocation_bps, (quote_px - implied_fair) * 10_000.0)
                if edge > best_maker_edge_bps:
                    best_maker_edge_bps = edge
                    best_maker_leg = {"market_id": leg["market_id"], "question": leg["question"], "side": "sell", "quote_price": quote_px}

    top_clip = clip_reports[0] if clip_reports else {}
    best_taker_bps = max(
        top_clip.get("long_net_edge_bps") if top_clip.get("long_net_edge_bps") is not None else -10_000.0,
        top_clip.get("short_net_edge_bps") if top_clip.get("short_net_edge_bps") is not None else -10_000.0,
    )

    if not neg_risk or has_placeholder or (neg_risk_augmented and not complete_exhaustive):
        verdict = "blocked_incomplete_or_augmented" if best_taker_bps < 50.0 else "short_subset_only_taker"
    elif best_taker_bps >= 50.0:
        verdict = "taker_combinatorial_arb"
    elif complete_exhaustive and best_maker_edge_bps >= 100.0:
        verdict = "maker_zero_fee_coherence"
    else:
        verdict = "no_trade_efficient_book"

    return {
        "kind": "mutual_exclusion_negrisk",
        "event_slug": event_meta["slug"],
        "event_title": event_meta["title"],
        "end_date": event_meta.get("end_date"),
        "volume_24h_usd": round(float(event_meta.get("volume_24h_usd") or 0.0), 2),
        "neg_risk": neg_risk,
        "neg_risk_augmented": neg_risk_augmented,
        "total_market_count": total_market_count,
        "quoted_leg_count": len(quoted_legs),
        "missing_leg_count": missing_count,
        "complete_exhaustive": complete_exhaustive,
        "sum_bid": round(sum_bid, 6),
        "sum_ask": round(sum_ask, 6),
        "sum_mid": round(sum_mid, 6),
        "structural_dislocation_bps": round(structural_dislocation_bps, 2),
        "best_maker_edge_bps": round(best_maker_edge_bps, 2),
        "best_maker_leg": best_maker_leg,
        "clip_reports": clip_reports,
        "verdict": verdict,
        "legs": [
            {
                "market_id": leg["market_id"],
                "condition_id": leg["condition_id"],
                "yes_token_id": leg["yes_token_id"],
                "question": leg["question"],
                "best_bid": leg["best_bid"],
                "best_ask": leg["best_ask"],
                "mid": leg["mid"],
                "tick_size": leg["tick_size"],
                "min_order_size": leg["min_order_size"],
                "volume_24h_usd": leg["volume_24h_usd"],
                "fee_type": leg["fee_type"],
                "fee_rate": leg["fee_rate"],
                "fee_exponent": leg["fee_exponent"],
                "book_timestamp_ms": leg.get("book_timestamp_ms"),
                "top3_bid_usd": leg["top3_bid_usd"],
                "top3_ask_usd": leg["top3_ask_usd"],
            }
            for leg in quoted_legs
        ],
    }


def evaluate_implication_ladders(
    event_meta: dict[str, Any],
    quoted_legs: list[dict[str, Any]],
    clip_sizes_usd: tuple[float, ...] = DEFAULT_CLIP_SIZES_USD,
) -> list[dict[str, Any]]:
    """Extract monotonic threshold implication pairs (A => B) sharing exact predicate, template, and endDate."""
    buckets: dict[tuple[str, str, str, str], list[tuple[float, dict[str, Any]]]] = {}
    for leg in quoted_legs:
        parsed = parse_threshold_predicate(leg.get("question", ""))
        if not parsed:
            continue
        direction, pred_kind, threshold, norm_template = parsed
        end_date = str(leg.get("end_date") or event_meta.get("end_date") or "").strip()
        if not end_date:
            continue
        buckets.setdefault((direction, pred_kind, norm_template, end_date), []).append((threshold, leg))

    results = []
    for (direction, pred_kind, _norm_template, end_date), items in sorted(buckets.items()):
        if len(items) < 2:
            continue
        # Deduplicate identical thresholds fail-closed (ambiguous wording)
        by_thresh: dict[float, list[dict[str, Any]]] = {}
        for th, leg in items:
            by_thresh.setdefault(th, []).append(leg)
        clean_items = [(th, legs[0]) for th, legs in by_thresh.items() if len(legs) == 1]
        if len(clean_items) < 2:
            continue

        # Sort from strictest child (smallest probability) to broadest parent (largest probability):
        # - direction == "up": reach $150k => reach $120k => reach $100k (descending threshold)
        # - direction == "down": dip $60k => dip $70k => dip $80k (ascending threshold)
        clean_items.sort(key=lambda x: x[0], reverse=(direction == "up"))

        for idx in range(len(clean_items) - 1):
            th_child, child = clean_items[idx]
            th_parent, parent = clean_items[idx + 1]

            clip_reports = []
            for clip_usd in clip_sizes_usd:
                w_child_bid = walk_l2_side_for_shares(child["bids"], clip_usd)
                w_parent_ask = walk_l2_side_for_shares(parent["asks"], clip_usd)
                fillable = w_child_bid["fillable"] and w_parent_ask["fillable"]
                if fillable:
                    fee_sum = parabolic_v2_fee_prob(w_child_bid["vwap"], child["fee_rate"], child["fee_exponent"]) + parabolic_v2_fee_prob(w_parent_ask["vwap"], parent["fee_rate"], parent["fee_exponent"])
                    gross_bps = (w_child_bid["vwap"] - w_parent_ask["vwap"]) * 10_000.0
                    net_bps = (w_child_bid["vwap"] - w_parent_ask["vwap"] - fee_sum) * 10_000.0
                else:
                    fee_sum = None
                    gross_bps = None
                    net_bps = None
                clip_reports.append({
                    "clip_shares": clip_usd,
                    "fillable": fillable,
                    "child_bid_vwap": w_child_bid["vwap"],
                    "parent_ask_vwap": w_parent_ask["vwap"],
                    "v2_fee_bps": round(fee_sum * 10_000.0, 2) if fee_sum is not None else None,
                    "gross_taker_edge_bps": round(gross_bps, 2) if gross_bps is not None else None,
                    "net_taker_edge_bps": round(net_bps, 2) if net_bps is not None else None,
                })

            mid_violation_bps = (child["mid"] - parent["mid"]) * 10_000.0
            cand_bid_p = round(parent["best_bid"] + parent["tick_size"], 6)
            maker_bid_p = cand_bid_p if cand_bid_p < (parent["best_ask"] - 1e-6) else parent["best_bid"]
            cand_ask_c = round(child["best_ask"] - child["tick_size"], 6)
            maker_ask_c = cand_ask_c if cand_ask_c > (child["best_bid"] + 1e-6) else child["best_ask"]
            maker_edge_bps = (
                min(mid_violation_bps, max((child["mid"] - maker_bid_p) * 10_000.0, (maker_ask_c - parent["mid"]) * 10_000.0))
                if mid_violation_bps > 0
                else 0.0
            )
            top_net = clip_reports[0]["net_taker_edge_bps"] if clip_reports and clip_reports[0]["net_taker_edge_bps"] is not None else -10_000.0
            if top_net >= 50.0:
                verdict = "taker_combinatorial_arb"
            elif mid_violation_bps >= 100.0 and maker_edge_bps >= 100.0:
                verdict = "maker_zero_fee_coherence"
            else:
                verdict = "no_trade_monotonic"

            results.append({
                "kind": "implication_ladder",
                "event_slug": event_meta["slug"],
                "event_title": event_meta["title"],
                "direction": direction,
                "predicate_kind": pred_kind,
                "end_date": end_date,
                "child_threshold": th_child,
                "parent_threshold": th_parent,
                "child_market": {
                    "market_id": child["market_id"],
                    "condition_id": child["condition_id"],
                    "yes_token_id": child["yes_token_id"],
                    "question": child["question"],
                    "best_bid": child["best_bid"],
                    "best_ask": child["best_ask"],
                    "mid": child["mid"],
                    "tick_size": child["tick_size"],
                    "volume_24h_usd": child["volume_24h_usd"],
                    "fee_type": child["fee_type"],
                    "fee_rate": child["fee_rate"],
                    "fee_exponent": child["fee_exponent"],
                    "book_timestamp_ms": child.get("book_timestamp_ms"),
                },
                "parent_market": {
                    "market_id": parent["market_id"],
                    "condition_id": parent["condition_id"],
                    "yes_token_id": parent["yes_token_id"],
                    "question": parent["question"],
                    "best_bid": parent["best_bid"],
                    "best_ask": parent["best_ask"],
                    "mid": parent["mid"],
                    "tick_size": parent["tick_size"],
                    "volume_24h_usd": parent["volume_24h_usd"],
                    "fee_type": parent["fee_type"],
                    "fee_rate": parent["fee_rate"],
                    "fee_exponent": parent["fee_exponent"],
                    "book_timestamp_ms": parent.get("book_timestamp_ms"),
                },
                "mid_violation_bps": round(mid_violation_bps, 2),
                "maker_edge_bps": round(maker_edge_bps, 2),
                "clip_reports": clip_reports,
                "verdict": verdict,
            })
    return results


def http_get_json(url: str, timeout: float = 10.0) -> Any:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "monday-research-probe/1.0",
            "Accept": "application/json",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_clob_l2_book(token_id: str, clob_base: str = CLOB_API_BASE) -> dict[str, Any] | None:
    try:
        bk = http_get_json(f"{clob_base}/book?token_id={urllib.parse.quote(str(token_id))}", timeout=8.0)
    except (urllib.error.URLError, TimeoutError, ValueError):
        return None
    bids = sorted(
        [(float(b["price"]), float(b["size"])) for b in bk.get("bids", []) if float(b.get("size", 0)) > 0],
        key=lambda x: x[0],
        reverse=True,
    )
    asks = sorted(
        [(float(a["price"]), float(a["size"])) for a in bk.get("asks", []) if float(a.get("size", 0)) > 0],
        key=lambda x: x[0],
    )
    if not bids or not asks:
        return None
    best_bid, best_ask = bids[0][0], asks[0][0]
    if not (0.0 < best_bid < best_ask < 1.0):
        return None
    ts_raw = bk.get("timestamp")
    try:
        book_ts_ms = int(ts_raw) if ts_raw is not None else None
    except (TypeError, ValueError):
        book_ts_ms = None
    return {
        "bids": bids,
        "asks": asks,
        "best_bid": best_bid,
        "best_ask": best_ask,
        "mid": round(0.5 * (best_bid + best_ask), 6),
        "tick_size": float(bk.get("tick_size") or 0.01),
        "min_order_size": float(bk.get("min_order_size") or 5.0),
        "neg_risk": bool(bk.get("neg_risk", False)),
        "book_timestamp_ms": book_ts_ms,
        "top3_bid_usd": round(sum(px * sz for px, sz in bids[:3]), 2),
        "top3_ask_usd": round(sum(px * sz for px, sz in asks[:3]), 2),
    }


def scan_live_polymarket(
    *,
    event_limit: int = 50,
    max_events_to_walk: int = 12,
    max_legs_per_event: int = 32,
    workers: int = 8,
    gamma_base: str = GAMMA_API_BASE,
    clob_base: str = CLOB_API_BASE,
) -> dict[str, Any]:
    """Perform one read-only live Gamma + CLOB L2 combinatorial scan."""
    captured_utc_ms = int(time.time() * 1000)
    events: list[dict[str, Any]] = []
    seen_slugs: set[str] = set()
    page_size = 25
    offset = 0
    while len(events) < int(event_limit):
        batch_limit = min(page_size, int(event_limit) - len(events))
        page = http_get_json(
            f"{gamma_base}/events?active=true&closed=false&limit={batch_limit}&offset={offset}&order=volume24hr&ascending=false",
            timeout=15.0,
        )
        if not isinstance(page, list) or not page:
            break
        for ev in page:
            slug = str(ev.get("slug") or "")
            if slug and slug not in seen_slugs:
                seen_slugs.add(slug)
                events.append(ev)
        if len(page) < batch_limit:
            break
        offset += batch_limit

    candidate_events: list[tuple[str, dict[str, Any], list[dict[str, Any]]]] = []
    for ev in events:
        slug = str(ev.get("slug") or "")
        all_mkts = ev.get("markets") or []
        active_mkts = [
            m for m in all_mkts
            if m.get("active") and not m.get("closed") and m.get("acceptingOrders", True)
        ]
        if len(active_mkts) < 2 or len(active_mkts) > max_legs_per_event:
            continue
        is_negrisk = bool(ev.get("negRisk")) and len(active_mkts) >= 3
        thresh_count = sum(1 for m in active_mkts if parse_threshold_question(m.get("question", "")) is not None)
        is_ladder = (not bool(ev.get("negRisk"))) and thresh_count >= 2
        if is_negrisk:
            candidate_events.append(("negrisk", ev, active_mkts))
        elif is_ladder:
            candidate_events.append(("ladder", ev, active_mkts))
        if len(candidate_events) >= max_events_to_walk:
            break

    # Fetch CLOB L2 orderbooks concurrently (read-only)
    token_jobs: dict[str, dict[str, Any]] = {}
    for _kind, _ev, mkts in candidate_events:
        for m in mkts:
            try:
                tids = json.loads(m.get("clobTokenIds") or "[]")
            except (TypeError, ValueError):
                tids = []
            if tids:
                token_jobs[str(tids[0])] = m

    books_by_token: dict[str, dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=max(1, int(workers))) as pool:
        fut_map = {pool.submit(fetch_clob_l2_book, tid, clob_base): tid for tid in token_jobs}
        for fut in as_completed(fut_map):
            tid = fut_map[fut]
            bk = fut.result()
            if bk is not None:
                books_by_token[tid] = bk

    negrisk_reports = []
    implication_reports = []

    for kind, ev, active_mkts in candidate_events:
        ev_meta = {
            "slug": str(ev.get("slug") or ""),
            "title": str(ev.get("title") or ev.get("slug") or ""),
            "end_date": ev.get("endDate"),
            "volume_24h_usd": float(ev.get("volume24hr") or 0.0),
            "neg_risk": bool(ev.get("negRisk")),
            "neg_risk_augmented": bool(ev.get("negRiskAugmented")),
        }
        quoted_legs = []
        for m in active_mkts:
            try:
                tids = json.loads(m.get("clobTokenIds") or "[]")
            except (TypeError, ValueError):
                continue
            if not tids:
                continue
            tid = str(tids[0])
            bk = books_by_token.get(tid)
            if not bk:
                continue
            fee_rate, fee_exp = resolve_market_fee_params(m.get("feeType"), None)
            raw_vol24 = m.get("volume24hr")
            try:
                vol_24h = float(raw_vol24) if raw_vol24 is not None and raw_vol24 != "" else 0.0
                if not math.isfinite(vol_24h) or vol_24h < 0.0:
                    vol_24h = 0.0
            except (TypeError, ValueError):
                vol_24h = 0.0
            quoted_legs.append({
                "market_id": str(m.get("id") or m.get("conditionId") or tid),
                "condition_id": str(m.get("conditionId") or ""),
                "yes_token_id": tid,
                "question": str(m.get("question") or m.get("groupItemTitle") or tid),
                "end_date": m.get("endDate") or ev.get("endDate"),
                "volume_24h_usd": round(vol_24h, 2),
                "fee_type": str(m.get("feeType") or "default"),
                "fee_rate": fee_rate,
                "fee_exponent": fee_exp,
                **bk,
            })

        if kind == "negrisk" and len(quoted_legs) >= 2:
            total_mkts = len(ev.get("markets") or [])
            negrisk_reports.append(evaluate_negrisk_basket(ev_meta, quoted_legs, total_mkts))
        elif kind == "ladder" and len(quoted_legs) >= 2:
            implication_reports.extend(evaluate_implication_ladders(ev_meta, quoted_legs))

    return {
        "schema_version": SCHEMA_VERSION,
        "mode": MODE_STAMP,
        "captured_utc_ms": captured_utc_ms,
        "captured_iso": datetime.fromtimestamp(captured_utc_ms / 1000.0, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
        "scanned_gamma_events": len(events),
        "walked_candidate_events": len(candidate_events),
        "fetched_l2_books": len(books_by_token),
        "negrisk_baskets": negrisk_reports,
        "implication_pairs": implication_reports,
        "summary": {
            "negrisk_total": len(negrisk_reports),
            "negrisk_complete_exhaustive": sum(1 for r in negrisk_reports if r["complete_exhaustive"]),
            "negrisk_taker_arb": sum(1 for r in negrisk_reports if r["verdict"] == "taker_combinatorial_arb"),
            "negrisk_maker_coherence": sum(1 for r in negrisk_reports if r["verdict"] == "maker_zero_fee_coherence"),
            "implication_pairs_total": len(implication_reports),
            "implication_taker_arb": sum(1 for r in implication_reports if r["verdict"] == "taker_combinatorial_arb"),
            "implication_maker_coherence": sum(1 for r in implication_reports if r["verdict"] == "maker_zero_fee_coherence"),
        },
    }


def append_hash_chained_snapshot(state_dir: str | Path, frame_body: dict[str, Any]) -> dict[str, Any]:
    out_dir = Path(state_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    snap_path = out_dir / "snapshots.jsonl"
    prev_hash = "0" * 64
    if snap_path.exists():
        lines = [ln.strip() for ln in snap_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        if lines:
            last = json.loads(lines[-1])
            prev_hash = str(last.get("frame_sha256") or prev_hash)
    body = {**frame_body, "prev_frame_sha256": prev_hash}
    frame_sha256 = sha256_canonical(body)
    record = {**body, "frame_sha256": frame_sha256}
    with snap_path.open("a", encoding="utf-8") as fh:
        fh.write(canonical_json(record) + "\n")
    return record


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Read-only Polymarket L2 Combinatorial & Logical Constraint Scanner")
    p.add_argument("--state-dir", required=True, help="Output directory for hash-chained snapshots.jsonl")
    p.add_argument("--event-limit", type=int, default=60)
    p.add_argument("--max-events", type=int, default=12)
    p.add_argument("--max-legs", type=int, default=32)
    p.add_argument("--workers", type=int, default=8)
    args = p.parse_args(argv)

    frame_body = scan_live_polymarket(
        event_limit=args.event_limit,
        max_events_to_walk=args.max_events,
        max_legs_per_event=args.max_legs,
        workers=args.workers,
    )
    record = append_hash_chained_snapshot(args.state_dir, frame_body)
    print(json.dumps({
        "ok": True,
        "mode": MODE_STAMP,
        "schema_version": SCHEMA_VERSION,
        "frame_sha256": record["frame_sha256"],
        "captured_iso": record["captured_iso"],
        "summary": record["summary"],
        "snapshots_path": str(Path(args.state_dir) / "snapshots.jsonl"),
    }, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
