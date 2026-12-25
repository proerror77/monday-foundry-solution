#!/usr/bin/env python3
"""Strict-PIT 0-Fee Maker Fill Rate & Multi-Horizon Markout Replay Engine.

SHADOW_ONLY_ZERO_REAL_MONEY — read-only offline/online empirical verification tool.

Evaluates real recorded Polymarket L2 orderbook tapes under zero-lookahead Point-in-Time rules:
  1. `monday.polymarket_combinatorial_l2.v1` (`snapshots.jsonl` from `polymarket_combinatorial_l2_scanner.py`)
     - Complete-exhaustive NegRisk coherence Maker quotes
     - Monotonic threshold implication ladder Maker quotes
  2. `monday.nba_l2_inplay_tape.v1` (`l2_tape.jsonl` from Rust `polymarket-nba-cross-market`)
     - Polymarket vs. Kalshi cross-market lag Maker quotes (broken down by game phase)

Maintains TWO strictly separated fill tiers (never conflated):
  - `strict_through` (PRIMARY / conservative): BUY fills iff future `best_ask <= quote_px`;
    SELL fills iff future `best_bid >= quote_px`. Guaranteed fill regardless of queue rank.
  - `touch_or_through` (DIAGNOSTIC UPPER BOUND ONLY): also counts book moving past touch or
    top-level queue depletion >= `clip_shares` at `quote_px`. Never used for promotion verdict.

Computes exact `+60s`, `+300s` (5m), and `+900s` (15m) mid markout and V2-fee-adjusted
liquidation markout strictly from real future frames within tolerance (zero forward-fill).
"""
from __future__ import annotations

import argparse
import bisect
import json
import math
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_THIS_DIR = str(Path(__file__).resolve().parent)
if _THIS_DIR not in sys.path:
    sys.path.insert(0, _THIS_DIR)

from polymarket_combinatorial_l2_scanner import (
    MODE_STAMP,
    SCHEMA_VERSION as COMBINATORIAL_SCHEMA,
    parabolic_v2_fee_prob,
    sha256_canonical,
    walk_l2_side_for_shares,
)

NBA_TAPE_SCHEMA = "monday.nba_l2_inplay_tape.v1"
REPORT_SCHEMA = "monday.polymarket_maker_markout_report.v1"
DEFAULT_EDGE_GRID_BPS = (30.0, 50.0, 100.0, 150.0)
DEFAULT_HORIZONS_SECS = (60, 300, 900)


@dataclass(frozen=True)
class ReplayConfig:
    min_edge_bps: float = 50.0
    quote_ttl_secs: float = 300.0
    min_post_latency_ms: int = 1000
    clip_shares: float = 25.0
    horizons_secs: tuple[int, ...] = DEFAULT_HORIZONS_SECS
    horizon_tol_secs: float = 90.0
    min_samples_for_verdict: int = 20
    max_book_age_secs: float = 3600.0
    shock_only: bool = False


@dataclass
class ActiveMakerQuote:
    quote_id: str
    market_id: str
    question: str
    side: str  # "buy" | "sell"
    quote_price: float
    posted_ms: int
    posted_book_ts_ms: int
    posted_frame_idx: int
    edge_bps: float
    fair_price: float
    fee_rate: float
    fee_exponent: float
    signal_kind: str
    regime: str
    initial_dislocation_bps: float
    touch_armed: bool = False
    last_touch_size: float | None = None


@dataclass
class MakerFillEvent:
    quote_id: str
    tier: str  # "strict_through" | "touch_or_through"
    market_id: str
    question: str
    side: str
    fill_price: float
    posted_ms: int
    filled_ms: int
    filled_frame_idx: int
    time_to_fill_secs: float
    edge_bps: float
    fee_rate: float
    fee_exponent: float
    signal_kind: str
    regime: str
    markouts: dict[int, dict[str, Any] | None]


def _opt_float(raw: Any, default: float) -> float:
    if raw is None or raw == "":
        return float(default)
    val = float(raw)
    return val if math.isfinite(val) else float(default)


def _normalize_book_timestamp_ms(raw_ts: Any, captured_utc_ms: int, max_book_age_ms: int) -> int | None:
    """Validate and normalize per-book observation timestamp (seconds or ms) fail-closed."""
    if raw_ts is None or raw_ts == "":
        return None
    try:
        ms = int(float(raw_ts))
    except (TypeError, ValueError):
        return None
    if ms <= 0:
        return None
    if ms < 100_000_000_000:
        ms *= 1000
    if ms > captured_utc_ms:
        return None
    if (captured_utc_ms - ms) > max_book_age_ms:
        return None
    return ms


def _opposing_depth_at_or_better(levels: list[Any] | None, side: str, quote_price: float) -> float:
    """Sum available opposing L2 shares at or crossing `quote_price`."""
    if not levels:
        return 0.0
    total = 0.0
    for lvl in levels:
        if isinstance(lvl, (list, tuple)) and len(lvl) >= 2:
            px, sz = float(lvl[0]), float(lvl[1])
        elif isinstance(lvl, dict) and "price" in lvl and "size_shares" in lvl:
            px, sz = float(lvl["price"]), float(lvl["size_shares"])
        else:
            continue
        if not (math.isfinite(px) and math.isfinite(sz) and sz > 0.0):
            continue
        if side == "buy" and px <= quote_price + 1e-9:
            total += sz
        elif side == "sell" and px >= quote_price - 1e-9:
            total += sz
    return total


def _extract_top_level_size(levels: list[Any] | None, target_price: float) -> float | None:
    if not levels:
        return None
    for lvl in levels:
        if isinstance(lvl, (list, tuple)) and len(lvl) >= 2:
            px, sz = float(lvl[0]), float(lvl[1])
        elif isinstance(lvl, dict) and "price" in lvl and "size_shares" in lvl:
            px, sz = float(lvl["price"]), float(lvl["size_shares"])
        else:
            continue
        if abs(px - target_price) <= 1e-6:
            return sz
    return None


def _passive_quote_price(side: str, best_bid: float, best_ask: float, tick: float) -> float | None:
    if not (math.isfinite(best_bid) and math.isfinite(best_ask) and 0.0 < best_bid < best_ask < 1.0):
        return None
    t = tick if (math.isfinite(tick) and tick > 0.0) else 0.01
    if side == "buy":
        cand = round(best_bid + t, 6)
        q = cand if cand < (best_ask - 1e-6) else best_bid
        return q if q < (best_ask - 1e-6) else None
    if side == "sell":
        cand = round(best_ask - t, 6)
        q = cand if cand > (best_bid + 1e-6) else best_ask
        return q if q > (best_bid + 1e-6) else None
    return None


def load_verified_combinatorial_tape(path: str | Path) -> list[dict[str, Any]]:
    """Load and fail-closed verify RFC-8785 canonical SHA-256 hash chain of combinatorial tape."""
    tape_path = Path(path)
    if not tape_path.exists():
        raise FileNotFoundError(f"Combinatorial tape not found: {tape_path}")
    frames: list[dict[str, Any]] = []
    expected_prev = "0" * 64
    prev_ts = -1
    with tape_path.open("r", encoding="utf-8") as fh:
        for line_no, raw in enumerate(fh, start=1):
            ln = raw.strip()
            if not ln:
                continue
            rec = json.loads(ln)
            recorded_hash = rec.get("frame_sha256")
            if not isinstance(recorded_hash, str) or len(recorded_hash) != 64:
                raise ValueError(f"Line {line_no}: missing/invalid frame_sha256")
            body = {k: v for k, v in rec.items() if k != "frame_sha256"}
            if body.get("prev_frame_sha256") != expected_prev:
                raise ValueError(
                    f"Line {line_no}: hash-chain break (expected prev={expected_prev[:12]}, got={str(body.get('prev_frame_sha256'))[:12]})"
                )
            recomputed = sha256_canonical(body)
            if recomputed != recorded_hash:
                raise ValueError(
                    f"Line {line_no}: canonical SHA-256 mismatch (expected {recomputed[:12]}, got {recorded_hash[:12]})"
                )
            if body.get("schema_version") != COMBINATORIAL_SCHEMA:
                raise ValueError(f"Line {line_no}: unexpected schema_version={body.get('schema_version')}")
            if body.get("mode") != MODE_STAMP:
                raise ValueError(f"Line {line_no}: refusing non-shadow mode={body.get('mode')}")
            ts = int(body.get("captured_utc_ms") or 0)
            if ts < prev_ts:
                raise ValueError(f"Line {line_no}: non-monotonic captured_utc_ms ({ts} < {prev_ts})")
            prev_ts = ts
            expected_prev = recorded_hash
            frames.append(rec)
    return frames


def load_verified_nba_tape(path: str | Path) -> list[dict[str, Any]]:
    """Load and fail-closed verify RFC-8785 JCS SHA-256 hash chain & shadow mode of Rust NBA L2 tape."""
    tape_path = Path(path)
    if not tape_path.exists():
        raise FileNotFoundError(f"NBA L2 tape not found: {tape_path}")
    frames: list[dict[str, Any]] = []
    expected_prev = "0" * 64
    prev_ts = -1
    with tape_path.open("r", encoding="utf-8") as fh:
        for line_no, raw in enumerate(fh, start=1):
            ln = raw.strip()
            if not ln:
                continue
            rec = json.loads(ln)
            if rec.get("schema_version") != NBA_TAPE_SCHEMA:
                raise ValueError(f"Line {line_no}: unexpected NBA tape schema={rec.get('schema_version')}")
            if rec.get("execution_mode") != MODE_STAMP:
                raise ValueError(f"Line {line_no}: refusing non-shadow NBA mode={rec.get('execution_mode')}")
            recorded_hash = rec.get("frame_sha256")
            if not isinstance(recorded_hash, str) or len(recorded_hash) != 64:
                raise ValueError(f"Line {line_no}: missing/invalid frame_sha256")
            if rec.get("prev_frame_sha256") != expected_prev:
                raise ValueError(
                    f"Line {line_no}: NBA tape prev_frame_sha256 break (expected {expected_prev[:12]}, got {str(rec.get('prev_frame_sha256'))[:12]})"
                )
            body = {k: v for k, v in rec.items() if k != "frame_sha256"}
            recomputed = sha256_canonical(body)
            if recomputed != recorded_hash:
                raise ValueError(
                    f"Line {line_no}: NBA tape canonical SHA-256 mismatch (expected {recomputed[:12]}, got {recorded_hash[:12]})"
                )
            ts = int(rec.get("captured_utc_ms") or 0)
            if ts < prev_ts:
                raise ValueError(f"Line {line_no}: non-monotonic captured_utc_ms ({ts} < {prev_ts})")
            prev_ts = ts
            expected_prev = recorded_hash
            frames.append(rec)
    return frames


def _normalize_combinatorial_frames(
    frames: list[dict[str, Any]],
    *,
    max_book_age_secs: float = 3600.0,
) -> tuple[list[dict[str, Any]], int]:
    """Convert combinatorial snapshots into normalized PIT replay frames (`books` + `signals`).

    Enforces per-book timestamp presence and freshness (`<= max_book_age_secs` and `<= captured_utc_ms`)
    so stale books can never generate signals, fills, or forward markouts.
    """
    max_age_ms = int(round(max(0.0, float(max_book_age_secs)) * 1000.0))
    norm_frames: list[dict[str, Any]] = []
    stale_excluded = 0

    for rec in frames:
        ts_ms = int(rec["captured_utc_ms"])
        shock_state = rec.get("shock_state") or {}
        regime = str(shock_state.get("regime") or "calm")
        shock_active = bool(shock_state.get("shock_active", False))

        books: dict[str, dict[str, Any]] = {}
        signals: list[dict[str, Any]] = []

        for b in rec.get("negrisk_baskets") or []:
            legs = b.get("legs") or []
            basket_all_fresh = True
            for leg in legs:
                mid_id = str(leg.get("market_id") or "")
                if not mid_id:
                    basket_all_fresh = False
                    continue
                book_ts = _normalize_book_timestamp_ms(leg.get("book_timestamp_ms"), ts_ms, max_age_ms)
                if book_ts is None:
                    stale_excluded += 1
                    basket_all_fresh = False
                    continue
                books[mid_id] = {
                    "market_id": mid_id,
                    "question": str(leg.get("question") or mid_id),
                    "best_bid": float(leg["best_bid"]),
                    "best_ask": float(leg["best_ask"]),
                    "mid": float(leg["mid"]),
                    "tick_size": _opt_float(leg.get("tick_size"), 0.01),
                    "fee_rate": _opt_float(leg.get("fee_rate"), 0.05),
                    "fee_exponent": _opt_float(leg.get("fee_exponent"), 1.0),
                    "book_timestamp_ms": book_ts,
                    "top_bids": leg.get("top_bids") or [],
                    "top_asks": leg.get("top_asks") or [],
                }
            # Only complete-exhaustive NegRisk partitions with ALL fresh legs are eligible for Maker coherence quotes
            if not b.get("complete_exhaustive") or not basket_all_fresh:
                continue
            disloc_bps = float(b.get("structural_dislocation_bps") or 0.0)
            best_leg = b.get("best_maker_leg")
            edge_bps = float(b.get("best_maker_edge_bps") or 0.0)
            if best_leg and edge_bps > 0.0:
                mid_id = str(best_leg["market_id"])
                bk = books.get(mid_id)
                if bk:
                    side = str(best_leg["side"])
                    q_px = _passive_quote_price(side, bk["best_bid"], bk["best_ask"], bk["tick_size"])
                    if q_px is not None:
                        sum_mid = float(b.get("sum_mid") or 1.0)
                        other_sum = sum_mid - bk["mid"]
                        fair_px = min(max(1.0 - other_sum, 1e-4), 1.0 - 1e-4)
                        signals.append({
                            "market_id": mid_id,
                            "question": bk["question"],
                            "side": side,
                            "quote_price": q_px,
                            "edge_bps": edge_bps,
                            "fair_price": fair_px,
                            "fee_rate": bk["fee_rate"],
                            "fee_exponent": bk["fee_exponent"],
                            "signal_kind": "negrisk_coherence_maker",
                            "regime": regime,
                            "shock_active": shock_active,
                            "dislocation_bps": disloc_bps,
                        })

        for pair in rec.get("implication_pairs") or []:
            pair_fresh = True
            for role in ("child_market", "parent_market"):
                m = pair.get(role) or {}
                mid_id = str(m.get("market_id") or "")
                if not mid_id:
                    pair_fresh = False
                    continue
                book_ts = _normalize_book_timestamp_ms(m.get("book_timestamp_ms"), ts_ms, max_age_ms)
                if book_ts is None:
                    stale_excluded += 1
                    pair_fresh = False
                    continue
                books[mid_id] = {
                    "market_id": mid_id,
                    "question": str(m.get("question") or mid_id),
                    "best_bid": float(m["best_bid"]),
                    "best_ask": float(m["best_ask"]),
                    "mid": float(m["mid"]),
                    "tick_size": _opt_float(m.get("tick_size"), 0.01),
                    "fee_rate": _opt_float(m.get("fee_rate"), 0.05),
                    "fee_exponent": _opt_float(m.get("fee_exponent"), 1.0),
                    "book_timestamp_ms": book_ts,
                    "top_bids": m.get("top_bids") or [],
                    "top_asks": m.get("top_asks") or [],
                }
            if not pair_fresh:
                continue
            viol_bps = float(pair.get("mid_violation_bps") or 0.0)
            if viol_bps <= 0.0:
                continue
            child = pair.get("child_market") or {}
            parent = pair.get("parent_market") or {}
            c_id = str(child.get("market_id") or "")
            p_id = str(parent.get("market_id") or "")
            if p_id in books and c_id in books:
                pbk = books[p_id]
                q_buy = _passive_quote_price("buy", pbk["best_bid"], pbk["best_ask"], pbk["tick_size"])
                if q_buy is not None:
                    edge_buy = min(viol_bps, (float(child["mid"]) - q_buy) * 10_000.0)
                    if edge_buy > 0.0:
                        signals.append({
                            "market_id": p_id,
                            "question": pbk["question"],
                            "side": "buy",
                            "quote_price": q_buy,
                            "edge_bps": round(edge_buy, 2),
                            "fair_price": float(child["mid"]),
                            "fee_rate": pbk["fee_rate"],
                            "fee_exponent": pbk["fee_exponent"],
                            "signal_kind": "implication_parent_buy_maker",
                            "regime": regime,
                            "shock_active": shock_active,
                            "dislocation_bps": viol_bps,
                        })
                cbk = books[c_id]
                q_sell = _passive_quote_price("sell", cbk["best_bid"], cbk["best_ask"], cbk["tick_size"])
                if q_sell is not None:
                    edge_sell = min(viol_bps, (q_sell - float(parent["mid"])) * 10_000.0)
                    if edge_sell > 0.0:
                        signals.append({
                            "market_id": c_id,
                            "question": cbk["question"],
                            "side": "sell",
                            "quote_price": q_sell,
                            "edge_bps": round(edge_sell, 2),
                            "fair_price": float(parent["mid"]),
                            "fee_rate": cbk["fee_rate"],
                            "fee_exponent": cbk["fee_exponent"],
                            "signal_kind": "implication_child_sell_maker",
                            "regime": regime,
                            "shock_active": shock_active,
                            "dislocation_bps": viol_bps,
                        })

        norm_frames.append({
            "captured_utc_ms": ts_ms,
            "regime": regime,
            "shock_active": shock_active,
            "books": books,
            "signals": signals,
        })
    return norm_frames, stale_excluded


def _normalize_nba_frames(
    frames: list[dict[str, Any]],
    *,
    max_book_age_secs: float = 3600.0,
) -> tuple[list[dict[str, Any]], int]:
    """Convert Rust `monday.nba_l2_inplay_tape.v1` frames into normalized PIT replay frames."""
    max_age_ms = int(round(max(0.0, float(max_book_age_secs)) * 1000.0))
    norm_frames: list[dict[str, Any]] = []
    stale_excluded = 0
    # Polymarket sports_fees_v2 = 0.030 parabolic upper bound
    sports_fee_rate = 0.030
    sports_fee_exp = 1.0

    for rec in frames:
        ts_ms = int(rec["captured_utc_ms"])
        books: dict[str, dict[str, Any]] = {}
        signals: list[dict[str, Any]] = []
        any_live_phase = False

        for g in rec.get("games") or []:
            slug = str(g.get("poly_slug") or "")
            phase = str(g.get("phase") or "unknown")
            if phase != "pre_game_observing":
                any_live_phase = True
            game_candidates: list[dict[str, Any]] = []
            for side_name, l2_key, kalshi_key, team_key in (
                ("away", "away_l2", "kalshi_away_mid", "away_team"),
                ("home", "home_l2", "kalshi_home_mid", "home_team"),
            ):
                l2 = g.get(l2_key)
                if not isinstance(l2, dict) or l2.get("crossed"):
                    continue
                # If per-book timestamp is present on NBA L2 snapshot, validate freshness; else Rust captured live at ts_ms
                if "book_timestamp_ms" in l2:
                    book_ts = _normalize_book_timestamp_ms(l2.get("book_timestamp_ms"), ts_ms, max_age_ms)
                    if book_ts is None:
                        stale_excluded += 1
                        continue
                else:
                    book_ts = ts_ms
                bb = l2.get("best_bid")
                ba = l2.get("best_ask")
                mid = l2.get("mid_price")
                if not (
                    isinstance(bb, (int, float))
                    and isinstance(ba, (int, float))
                    and isinstance(mid, (int, float))
                    and 0.0 < bb < ba < 1.0
                ):
                    continue
                market_id = f"{slug}:{side_name}"
                question = f"{slug} ({g.get(team_key, side_name)} YES)"
                top_bids = [
                    [float(x["price"]), float(x["size_shares"])]
                    for x in (l2.get("bids") or [])[:5]
                    if isinstance(x, dict) and "price" in x and "size_shares" in x
                ]
                top_asks = [
                    [float(x["price"]), float(x["size_shares"])]
                    for x in (l2.get("asks") or [])[:5]
                    if isinstance(x, dict) and "price" in x and "size_shares" in x
                ]
                books[market_id] = {
                    "market_id": market_id,
                    "question": question,
                    "best_bid": float(bb),
                    "best_ask": float(ba),
                    "mid": float(mid),
                    "tick_size": 0.01,
                    "fee_rate": sports_fee_rate,
                    "fee_exponent": sports_fee_exp,
                    "book_timestamp_ms": book_ts,
                    "top_bids": top_bids,
                    "top_asks": top_asks,
                }
                k_mid = g.get(kalshi_key)
                if not (isinstance(k_mid, (int, float)) and math.isfinite(k_mid) and 0.0 < k_mid < 1.0):
                    continue
                diff_bps = (float(k_mid) - float(mid)) * 10_000.0
                if diff_bps > 0.0:
                    q_buy = _passive_quote_price("buy", float(bb), float(ba), 0.01)
                    if q_buy is not None:
                        # Conservative edge bounded by both structural Kalshi-Poly mid gap and (kalshi_mid - quote_px)
                        edge_bps = min(diff_bps, (float(k_mid) - q_buy) * 10_000.0)
                        if edge_bps > 0.0:
                            game_candidates.append({
                                "market_id": market_id,
                                "question": question,
                                "side": "buy",
                                "quote_price": q_buy,
                                "edge_bps": round(edge_bps, 2),
                                "fair_price": float(k_mid),
                                "fee_rate": sports_fee_rate,
                                "fee_exponent": sports_fee_exp,
                                "signal_kind": "nba_kalshi_lag_maker",
                                "regime": phase,
                                "shock_active": phase != "pre_game_observing",
                                "dislocation_bps": round(diff_bps, 2),
                            })
                elif diff_bps < 0.0:
                    q_sell = _passive_quote_price("sell", float(bb), float(ba), 0.01)
                    if q_sell is not None:
                        edge_bps = min(abs(diff_bps), (q_sell - float(k_mid)) * 10_000.0)
                        if edge_bps > 0.0:
                            game_candidates.append({
                                "market_id": market_id,
                                "question": question,
                                "side": "sell",
                                "quote_price": q_sell,
                                "edge_bps": round(edge_bps, 2),
                                "fair_price": float(k_mid),
                                "fee_rate": sports_fee_rate,
                                "fee_exponent": sports_fee_exp,
                                "signal_kind": "nba_kalshi_lag_maker",
                                "regime": phase,
                                "shock_active": phase != "pre_game_observing",
                                "dislocation_bps": round(abs(diff_bps), 2),
                            })
            # Binary game deduplication: emit at most ONE leg per game (highest edge, tie-break away first)
            if game_candidates:
                best_game_sig = max(game_candidates, key=lambda c: (c["edge_bps"], 1 if c["market_id"].endswith(":away") else 0))
                signals.append(best_game_sig)

        norm_frames.append({
            "captured_utc_ms": ts_ms,
            "regime": "in_play" if any_live_phase else "pre_game_observing",
            "shock_active": any_live_phase,
            "books": books,
            "signals": signals,
        })
    return norm_frames, stale_excluded


def _resolve_forward_markouts(
    norm_frames: list[dict[str, Any]],
    timestamps: list[int],
    fill: MakerFillEvent,
    horizons_secs: tuple[int, ...],
    horizon_tol_secs: float,
    clip_shares: float,
    max_book_age_secs: float,
) -> dict[int, dict[str, Any] | None]:
    """Lookup exact future L2 book observations within `[t_fill + H - tol, t_fill + H + tol]`.

    Applies horizon tolerance strictly to the book's own `book_timestamp_ms` (never accepting
    repeated stale books) and walks real recorded exit depth for `clip_shares` when pricing
    liquidation markout (leaving liquidation unresolved if recorded depth cannot cover the clip).
    """
    tol_ms = int(round(horizon_tol_secs * 1000.0))
    max_age_ms = int(round(max(0.0, float(max_book_age_secs)) * 1000.0))
    side_sign = 1.0 if fill.side == "buy" else -1.0
    out: dict[int, dict[str, Any] | None] = {}

    for h_sec in horizons_secs:
        target_ms = fill.filled_ms + int(h_sec) * 1000
        lo_ms = max(fill.filled_ms + 1, target_ms - tol_ms)
        hi_ms = target_ms + tol_ms
        # Frame captured_utc_ms is >= book_timestamp_ms and <= book_timestamp_ms + max_age_ms
        idx_lo = bisect.bisect_left(timestamps, lo_ms)
        idx_hi = bisect.bisect_right(timestamps, hi_ms + max_age_ms)

        best_idx = None
        best_bk_ts = None
        best_dist = None
        for idx in range(idx_lo, idx_hi):
            if idx <= fill.filled_frame_idx:
                continue
            bk_cand = norm_frames[idx]["books"].get(fill.market_id)
            if bk_cand is None:
                continue
            bk_ts = int(bk_cand.get("book_timestamp_ms") or 0)
            if bk_ts < lo_ms or bk_ts > hi_ms:
                continue
            dist = abs(bk_ts - target_ms)
            if best_dist is None or dist < best_dist:
                best_dist = dist
                best_idx = idx
                best_bk_ts = bk_ts

        if best_idx is None or best_bk_ts is None:
            out[int(h_sec)] = None
            continue

        bk = norm_frames[best_idx]["books"][fill.market_id]
        mid_bps = side_sign * (bk["mid"] - fill.fill_price) * 10_000.0
        raw_exit_levels = bk.get("top_bids") if fill.side == "buy" else bk.get("top_asks")
        exit_levels = sorted(
            [
                (float(lvl[0]), float(lvl[1]))
                for lvl in (raw_exit_levels or [])
                if isinstance(lvl, (list, tuple)) and len(lvl) >= 2
            ],
            key=lambda x: x[0],
            reverse=(fill.side == "buy"),
        )
        exit_walk = walk_l2_side_for_shares(exit_levels, float(clip_shares))
        if exit_walk["fillable"] and exit_walk["vwap"] is not None:
            exit_px = float(exit_walk["vwap"])
            exit_fee_bps = parabolic_v2_fee_prob(exit_px, fill.fee_rate, fill.fee_exponent) * 10_000.0
            liq_bps = round(side_sign * (exit_px - fill.fill_price) * 10_000.0 - exit_fee_bps, 2)
            exit_fee_bps_out = round(exit_fee_bps, 2)
        else:
            exit_px = None
            exit_fee_bps_out = None
            liq_bps = None

        out[int(h_sec)] = {
            "future_utc_ms": timestamps[best_idx],
            "future_book_timestamp_ms": best_bk_ts,
            "actual_horizon_secs": round((best_bk_ts - fill.filled_ms) / 1000.0, 2),
            "future_mid": bk["mid"],
            "future_exit_vwap": exit_px,
            "exit_depth_fillable": bool(exit_walk["fillable"]),
            "exit_levels_consumed": int(exit_walk["levels_consumed"]),
            "exit_v2_fee_bps": exit_fee_bps_out,
            "markout_mid_bps": round(mid_bps, 2),
            "markout_liq_bps": liq_bps,
            "adverse_selected": mid_bps < 0.0,
        }
    return out


def _summarize_tier(
    *,
    tier_name: str,
    quotes_posted: int,
    fills: list[MakerFillEvent],
    horizons_secs: tuple[int, ...],
    insufficient_depth_cross_count: int = 0,
) -> dict[str, Any]:
    fill_count = len(fills)
    fill_rate = round(fill_count / quotes_posted, 4) if quotes_posted > 0 else 0.0
    mean_ttf = round(sum(f.time_to_fill_secs for f in fills) / fill_count, 2) if fill_count > 0 else None

    horizon_stats: dict[str, Any] = {}
    for h_sec in horizons_secs:
        resolved = [f.markouts[h_sec] for f in fills if f.markouts.get(h_sec) is not None]
        n = len(resolved)
        if n == 0:
            horizon_stats[f"{h_sec}s"] = {
                "resolved_count": 0,
                "resolved_liq_count": 0,
                "mean_markout_mid_bps": None,
                "median_markout_mid_bps": None,
                "mean_markout_liq_bps": None,
                "adverse_selection_rate": None,
                "positive_mid_rate": None,
            }
            continue
        mids = sorted(float(r["markout_mid_bps"]) for r in resolved)
        liqs = [float(r["markout_liq_bps"]) for r in resolved if r.get("markout_liq_bps") is not None]
        median_mid = mids[n // 2] if n % 2 == 1 else 0.5 * (mids[n // 2 - 1] + mids[n // 2])
        adv_count = sum(1 for r in resolved if r["adverse_selected"])
        pos_count = sum(1 for m in mids if m > 0.0)
        horizon_stats[f"{h_sec}s"] = {
            "resolved_count": n,
            "resolved_liq_count": len(liqs),
            "mean_markout_mid_bps": round(sum(mids) / n, 2),
            "median_markout_mid_bps": round(median_mid, 2),
            "mean_markout_liq_bps": round(sum(liqs) / len(liqs), 2) if liqs else None,
            "adverse_selection_rate": round(adv_count / n, 4),
            "positive_mid_rate": round(pos_count / n, 4),
        }

    by_regime: dict[str, dict[str, Any]] = {}
    regimes = sorted({f.regime for f in fills})
    for reg in regimes:
        sub = [f for f in fills if f.regime == reg]
        res_5m = [f.markouts.get(300) for f in sub if f.markouts.get(300) is not None]
        liqs_5m = [float(r["markout_liq_bps"]) for r in res_5m if r.get("markout_liq_bps") is not None]
        by_regime[reg] = {
            "fill_count": len(sub),
            "resolved_5m_count": len(res_5m),
            "resolved_5m_liq_count": len(liqs_5m),
            "mean_5m_mid_bps": round(sum(float(r["markout_mid_bps"]) for r in res_5m) / len(res_5m), 2) if res_5m else None,
            "mean_5m_liq_bps": round(sum(liqs_5m) / len(liqs_5m), 2) if liqs_5m else None,
        }

    return {
        "tier": tier_name,
        "quotes_posted": quotes_posted,
        "fill_count": fill_count,
        "fill_rate": fill_rate,
        "insufficient_depth_cross_count": insufficient_depth_cross_count,
        "mean_time_to_fill_secs": mean_ttf,
        "horizons": horizon_stats,
        "by_regime": by_regime,
    }


def _simulate_single_tier(
    norm_frames: list[dict[str, Any]],
    timestamps: list[int],
    cfg: ReplayConfig,
    *,
    tier: str,
) -> tuple[int, list[MakerFillEvent], int]:
    """Strictly causal frame-by-frame simulation for one fill tier (`strict_through` or `touch_or_through`)."""
    ttl_ms = int(round(cfg.quote_ttl_secs * 1000.0))
    active: dict[tuple[str, str], ActiveMakerQuote] = {}
    quotes_posted = 0
    insufficient_depth_crosses = 0
    fills: list[MakerFillEvent] = []
    seq = 0

    for idx, frame in enumerate(norm_frames):
        ts_ms = timestamps[idx]
        books = frame["books"]

        # 1. Check resting quotes against current frame (strictly causal: posted_ms + latency <= ts_ms)
        to_remove: list[tuple[str, str]] = []
        for key, q in active.items():
            if ts_ms > q.posted_ms + ttl_ms:
                to_remove.append(key)
                continue
            if ts_ms < q.posted_ms + cfg.min_post_latency_ms:
                continue
            bk = books.get(q.market_id)
            if bk is None:
                continue
            # Require book observation to be strictly newer than posted book AND past posting latency deadline
            bk_ts = int(bk.get("book_timestamp_ms") or 0)
            if bk_ts <= q.posted_book_ts_ms or bk_ts < q.posted_ms + cfg.min_post_latency_ms:
                continue

            filled = False
            if tier == "strict_through":
                if q.side == "buy":
                    price_crossed = bk["best_ask"] <= q.quote_price + 1e-9
                    if price_crossed:
                        opp_depth = _opposing_depth_at_or_better(bk.get("top_asks"), "buy", q.quote_price)
                        if opp_depth >= cfg.clip_shares - 1e-9:
                            filled = True
                        else:
                            insufficient_depth_crosses += 1
                else:
                    price_crossed = bk["best_bid"] >= q.quote_price - 1e-9
                    if price_crossed:
                        opp_depth = _opposing_depth_at_or_better(bk.get("top_bids"), "sell", q.quote_price)
                        if opp_depth >= cfg.clip_shares - 1e-9:
                            filled = True
                        else:
                            insufficient_depth_crosses += 1
            elif tier == "touch_or_through":
                if q.side == "buy":
                    curr_sz = _extract_top_level_size(bk.get("top_bids"), q.quote_price)
                    opp_depth = _opposing_depth_at_or_better(bk.get("top_asks"), "buy", q.quote_price)
                    crossed = (bk["best_ask"] <= q.quote_price + 1e-9) and (opp_depth >= cfg.clip_shares - 1e-9)
                    wiped = q.touch_armed and (bk["best_bid"] < q.quote_price - 1e-9)
                    depleted = (
                        abs(bk["best_bid"] - q.quote_price) <= 1e-9
                        and q.last_touch_size is not None
                        and curr_sz is not None
                        and (q.last_touch_size - curr_sz) >= cfg.clip_shares
                    )
                    filled = crossed or wiped or depleted
                    if bk["best_bid"] >= q.quote_price - 1e-9:
                        q.touch_armed = True
                    if abs(bk["best_bid"] - q.quote_price) <= 1e-9 and curr_sz is not None:
                        q.last_touch_size = curr_sz
                    elif bk["best_bid"] > q.quote_price + 1e-9:
                        q.last_touch_size = None
                else:
                    curr_sz = _extract_top_level_size(bk.get("top_asks"), q.quote_price)
                    opp_depth = _opposing_depth_at_or_better(bk.get("top_bids"), "sell", q.quote_price)
                    crossed = (bk["best_bid"] >= q.quote_price - 1e-9) and (opp_depth >= cfg.clip_shares - 1e-9)
                    wiped = q.touch_armed and (bk["best_ask"] > q.quote_price + 1e-9)
                    depleted = (
                        abs(bk["best_ask"] - q.quote_price) <= 1e-9
                        and q.last_touch_size is not None
                        and curr_sz is not None
                        and (q.last_touch_size - curr_sz) >= cfg.clip_shares
                    )
                    filled = crossed or wiped or depleted
                    if bk["best_ask"] <= q.quote_price + 1e-9:
                        q.touch_armed = True
                    if abs(bk["best_ask"] - q.quote_price) <= 1e-9 and curr_sz is not None:
                        q.last_touch_size = curr_sz
                    elif bk["best_ask"] < q.quote_price - 1e-9:
                        q.last_touch_size = None
            else:
                raise ValueError(f"Unknown fill tier: {tier}")

            if filled:
                ev = MakerFillEvent(
                    quote_id=q.quote_id,
                    tier=tier,
                    market_id=q.market_id,
                    question=q.question,
                    side=q.side,
                    fill_price=q.quote_price,
                    posted_ms=q.posted_ms,
                    filled_ms=ts_ms,
                    filled_frame_idx=idx,
                    time_to_fill_secs=round((ts_ms - q.posted_ms) / 1000.0, 2),
                    edge_bps=q.edge_bps,
                    fee_rate=q.fee_rate,
                    fee_exponent=q.fee_exponent,
                    signal_kind=q.signal_kind,
                    regime=q.regime,
                    markouts={},
                )
                ev.markouts = _resolve_forward_markouts(
                    norm_frames,
                    timestamps,
                    ev,
                    cfg.horizons_secs,
                    cfg.horizon_tol_secs,
                    cfg.clip_shares,
                    cfg.max_book_age_secs,
                )
                fills.append(ev)
                to_remove.append(key)

        for key in to_remove:
            active.pop(key, None)

        # 2. Evaluate new passive Maker quotes from current frame signals (max 1 open per (market_id, side))
        for sig in frame["signals"]:
            if cfg.shock_only and not sig.get("shock_active"):
                continue
            if float(sig["edge_bps"]) < cfg.min_edge_bps:
                continue
            key = (str(sig["market_id"]), str(sig["side"]))
            if key in active:
                continue
            bk = books.get(sig["market_id"])
            if bk is None:
                continue
            seq += 1
            q_px = float(sig["quote_price"])
            is_buy = sig["side"] == "buy"
            init_touch_armed = (bk["best_bid"] >= q_px - 1e-9) if is_buy else (bk["best_ask"] <= q_px + 1e-9)
            init_sz = (
                _extract_top_level_size(bk.get("top_bids") if is_buy else bk.get("top_asks"), q_px)
                if init_touch_armed
                else None
            )
            active[key] = ActiveMakerQuote(
                quote_id=f"{tier}:{seq}",
                market_id=str(sig["market_id"]),
                question=str(sig["question"]),
                side=str(sig["side"]),
                quote_price=q_px,
                posted_ms=ts_ms,
                posted_book_ts_ms=int(bk.get("book_timestamp_ms") or ts_ms),
                posted_frame_idx=idx,
                edge_bps=float(sig["edge_bps"]),
                fair_price=float(sig["fair_price"]),
                fee_rate=float(sig["fee_rate"]),
                fee_exponent=float(sig["fee_exponent"]),
                signal_kind=str(sig["signal_kind"]),
                regime=str(sig["regime"]),
                initial_dislocation_bps=float(sig["dislocation_bps"]),
                touch_armed=init_touch_armed,
                last_touch_size=init_sz,
            )
            quotes_posted += 1

    return quotes_posted, fills, insufficient_depth_crosses


def replay_normalized_frames(
    norm_frames: list[dict[str, Any]],
    cfg: ReplayConfig,
) -> dict[str, Any]:
    """Run strict-PIT Maker fill & multi-horizon markout replay on normalized frames."""
    timestamps = [int(f["captured_utc_ms"]) for f in norm_frames]
    strict_posted, strict_fills, strict_shallow = _simulate_single_tier(norm_frames, timestamps, cfg, tier="strict_through")
    touch_posted, touch_fills, touch_shallow = _simulate_single_tier(norm_frames, timestamps, cfg, tier="touch_or_through")

    strict_summary = _summarize_tier(
        tier_name="strict_through",
        quotes_posted=strict_posted,
        fills=strict_fills,
        horizons_secs=cfg.horizons_secs,
        insufficient_depth_cross_count=strict_shallow,
    )
    touch_summary = _summarize_tier(
        tier_name="touch_or_through_diagnostic_upper_bound",
        quotes_posted=touch_posted,
        fills=touch_fills,
        horizons_secs=cfg.horizons_secs,
        insufficient_depth_cross_count=touch_shallow,
    )

    h5 = strict_summary["horizons"].get("300s") or {}
    n5 = int(h5.get("resolved_count") or 0)
    n5_liq = int(h5.get("resolved_liq_count") or 0)
    mean_mid_5m = h5.get("mean_markout_mid_bps")
    mean_liq_5m = h5.get("mean_markout_liq_bps")

    if n5 < cfg.min_samples_for_verdict or mean_mid_5m is None:
        verdict = "INSUFFICIENT_SAMPLES"
    elif mean_mid_5m <= 0.0:
        verdict = "NO_PROMOTION_NEGATIVE_MARKOUT"
    elif n5_liq < cfg.min_samples_for_verdict or mean_liq_5m is None:
        verdict = "INSUFFICIENT_LIQUIDATION_DEPTH_SAMPLES"
    elif mean_liq_5m <= 0.0:
        verdict = "NO_PROMOTION_LIQUIDATION_COST_EXCEEDS_EDGE"
    else:
        verdict = "SHADOW_CANDIDATE_POSITIVE_MARKOUT"

    return {
        "min_edge_bps": cfg.min_edge_bps,
        "shock_only": cfg.shock_only,
        "executable": False,
        "verdict": verdict,
        "strict_through": strict_summary,
        "touch_or_through_diagnostic": touch_summary,
        "sample_strict_fills": [
            {
                "market_id": f.market_id,
                "side": f.side,
                "fill_price": f.fill_price,
                "edge_bps": f.edge_bps,
                "time_to_fill_secs": f.time_to_fill_secs,
                "regime": f.regime,
                "signal_kind": f.signal_kind,
                "markout_5m": f.markouts.get(300),
            }
            for f in strict_fills[:10]
        ],
    }


def evaluate_tape_grid(
    *,
    tape_kind: str,
    raw_frames: list[dict[str, Any]],
    edge_grid_bps: tuple[float, ...] = DEFAULT_EDGE_GRID_BPS,
    quote_ttl_secs: float = 300.0,
    min_post_latency_ms: int = 1000,
    clip_shares: float = 25.0,
    horizons_secs: tuple[int, ...] = DEFAULT_HORIZONS_SECS,
    horizon_tol_secs: float = 90.0,
    min_samples_for_verdict: int = 20,
    max_book_age_secs: float = 3600.0,
    shock_only: bool = False,
) -> dict[str, Any]:
    if tape_kind == "combinatorial":
        norm_frames, stale_books_excluded = _normalize_combinatorial_frames(
            raw_frames, max_book_age_secs=max_book_age_secs
        )
    elif tape_kind == "nba":
        norm_frames, stale_books_excluded = _normalize_nba_frames(
            raw_frames, max_book_age_secs=max_book_age_secs
        )
    else:
        raise ValueError(f"Unsupported tape_kind: {tape_kind}")

    span_secs = 0.0
    if len(norm_frames) >= 2:
        span_secs = round((norm_frames[-1]["captured_utc_ms"] - norm_frames[0]["captured_utc_ms"]) / 1000.0, 2)

    regime_counts: dict[str, int] = {}
    max_dislocation_bps = 0.0
    total_raw_signals = 0
    for f in norm_frames:
        reg = str(f["regime"])
        regime_counts[reg] = regime_counts.get(reg, 0) + 1
        for sig in f["signals"]:
            total_raw_signals += 1
            if float(sig["dislocation_bps"]) > max_dislocation_bps:
                max_dislocation_bps = float(sig["dislocation_bps"])

    grid_results = []
    for edge in edge_grid_bps:
        cfg = ReplayConfig(
            min_edge_bps=float(edge),
            quote_ttl_secs=quote_ttl_secs,
            min_post_latency_ms=min_post_latency_ms,
            clip_shares=clip_shares,
            horizons_secs=horizons_secs,
            horizon_tol_secs=horizon_tol_secs,
            min_samples_for_verdict=min_samples_for_verdict,
            max_book_age_secs=max_book_age_secs,
            shock_only=shock_only,
        )
        grid_results.append(replay_normalized_frames(norm_frames, cfg))

    return {
        "schema_version": REPORT_SCHEMA,
        "mode": MODE_STAMP,
        "executable": False,
        "tape_kind": tape_kind,
        "frame_count": len(norm_frames),
        "tape_span_secs": span_secs,
        "first_utc_ms": norm_frames[0]["captured_utc_ms"] if norm_frames else None,
        "last_utc_ms": norm_frames[-1]["captured_utc_ms"] if norm_frames else None,
        "stale_books_excluded": stale_books_excluded,
        "regime_frame_counts": regime_counts,
        "total_raw_dislocation_signals": total_raw_signals,
        "max_observed_dislocation_bps": round(max_dislocation_bps, 2),
        "replay_params": {
            "quote_ttl_secs": quote_ttl_secs,
            "min_post_latency_ms": min_post_latency_ms,
            "clip_shares": clip_shares,
            "horizons_secs": list(horizons_secs),
            "horizon_tol_secs": horizon_tol_secs,
            "min_samples_for_verdict": min_samples_for_verdict,
            "max_book_age_secs": max_book_age_secs,
            "shock_only": shock_only,
        },
        "threshold_grid": grid_results,
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Strict-PIT Polymarket 0-Fee Maker Fill & Markout Replay Engine")
    p.add_argument("--combinatorial-tape", default=None, help="Path to combinatorial snapshots.jsonl")
    p.add_argument("--nba-tape", default=None, help="Path to Rust NBA l2_tape.jsonl")
    p.add_argument("--min-edge-bps-grid", default="30,50,100,150", help="Comma-separated edge thresholds in bps")
    p.add_argument("--quote-ttl-secs", type=float, default=300.0)
    p.add_argument("--min-post-latency-ms", type=int, default=1000)
    p.add_argument("--clip-shares", type=float, default=25.0)
    p.add_argument("--horizon-tol-secs", type=float, default=90.0)
    p.add_argument("--min-samples", type=int, default=20)
    p.add_argument("--shock-only", action="store_true")
    p.add_argument("--output-json", default=None)
    args = p.parse_args(argv)

    if not args.combinatorial_tape and not args.nba_tape:
        p.error("Provide at least one of --combinatorial-tape or --nba-tape")

    edge_grid = tuple(float(x.strip()) for x in args.min_edge_bps_grid.split(",") if x.strip())
    reports: dict[str, Any] = {
        "schema_version": REPORT_SCHEMA,
        "mode": MODE_STAMP,
        "executable": False,
        "audits": {},
    }

    if args.combinatorial_tape:
        raw = load_verified_combinatorial_tape(args.combinatorial_tape)
        reports["audits"]["combinatorial"] = evaluate_tape_grid(
            tape_kind="combinatorial",
            raw_frames=raw,
            edge_grid_bps=edge_grid,
            quote_ttl_secs=args.quote_ttl_secs,
            min_post_latency_ms=args.min_post_latency_ms,
            clip_shares=args.clip_shares,
            horizon_tol_secs=args.horizon_tol_secs,
            min_samples_for_verdict=args.min_samples,
            shock_only=args.shock_only,
        )

    if args.nba_tape:
        raw = load_verified_nba_tape(args.nba_tape)
        reports["audits"]["nba"] = evaluate_tape_grid(
            tape_kind="nba",
            raw_frames=raw,
            edge_grid_bps=edge_grid,
            quote_ttl_secs=args.quote_ttl_secs,
            min_post_latency_ms=args.min_post_latency_ms,
            clip_shares=args.clip_shares,
            horizon_tol_secs=args.horizon_tol_secs,
            min_samples_for_verdict=args.min_samples,
            shock_only=args.shock_only,
        )

    out_text = json.dumps(reports, indent=2, ensure_ascii=False)
    if args.output_json:
        out_path = Path(args.output_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(out_text + "\n", encoding="utf-8")
    print(out_text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
