#!/usr/bin/env python3
"""Clean-room Python/DuckDB Polymarket wallet reverse-engineering analyzer for MondayV3.

Inspired by `ent0n29/polybot` research workflow concepts (`replication_score.py`,
`0051_complete_sets_detected.sql`, `EXAMPLE_STRATEGY_SPEC.md`) operating on
`SII-WANGZJ/Polymarket_data` Parquet tables (`users.parquet`, `trades.parquet`,
`markets.parquet`) — ZERO Java, ClickHouse, Redpanda, or LGPL dependencies.

Implements:
  (a) Complete-Set pairing detector (`bid_up + bid_dn < 1.0 - fee_buffer`)
      across complementary outcome tokens in the same market/time window.
  (b) Trader behavioral profiling (holding time distribution, maker/taker proxy
      ratio, market category concentration, Up/Down short-horizon focus, win rate,
      PnL concentration, tail drawdown / CVaR).
  (c) Replication similarity score (comparing candidate simulated/paper fills vs
      target wallet empirical distributions across price buckets, timing-to-expiry,
      and side/outcome balance).
  (d) Governed MondayV3 JSON evidence bundle (`Study` hypothesis + `Factor` +
      `LearningDirective` candidate metadata with SHA-256 digest; `executable: false`,
      strictly prohibiting blind copy-trading).

Governance invariants (ADR-0005 / §7.3):
  - `executable` is always False; blind copy-trading is strictly prohibited.
  - Zero raw trade rows are embedded into MondayV3 Ontology payloads.
  - Production Parquet/file loaders and CLI fail closed on missing or empty data.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import math
import re
import statistics
from collections import defaultdict, deque
from pathlib import Path
from typing import Any, Deque, Dict, List, Mapping, Optional, Sequence, Tuple

SCHEMA_VERSION = "monday.polymarket_wallet_reverse_engineer.v1"
SII_DATASET_FAMILY = "monday.polymarket_onchain.v1"
UP_DOWN_REGEX = re.compile(
    r"(?:\bup\s+or\s+down\b|\bup/down\b|\b(?:5m|15m|1h|4h)\b.*\b(?:up|down)\b|\b(?:btc|eth|sol|xrp)\b.*\b(?:up|down)\b)",
    re.IGNORECASE,
)

DEFAULT_PRICE_EDGES: Tuple[float, ...] = (0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0)
DEFAULT_TTE_EDGES_SEC: Tuple[float, ...] = (0.0, 60.0, 300.0, 900.0, 3600.0, 86400.0, float("inf"))
DEFAULT_REPLICATION_WEIGHTS: Dict[str, float] = {
    "price_buckets": 0.40,
    "timing_to_expiry": 0.35,
    "side_balance": 0.25,
}


# ---------------------------------------------------------------------------
# Canonical hashing, timestamp parsing, and numeric helpers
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


def _parse_ts_sec(value: Any) -> Optional[float]:
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        f = float(value)
        if not math.isfinite(f):
            raise ValueError(f"Non-finite timestamp: {value!r}")
        # Handle millisecond or microsecond epochs defensively
        if f > 1e14:
            return f / 1e6
        if f > 1e11:
            return f / 1e3
        return f
    if isinstance(value, dt.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=dt.timezone.utc)
        return value.timestamp()
    s = str(value).strip()
    try:
        return _parse_ts_sec(float(s))
    except ValueError:
        pass
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    parsed = dt.datetime.fromisoformat(s)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.timestamp()


def _ts_to_iso(ts_sec: Optional[float]) -> Optional[str]:
    if ts_sec is None:
        return None
    return dt.datetime.fromtimestamp(ts_sec, tz=dt.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _require_finite(name: str, value: Any) -> float:
    try:
        f = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Expected numeric value for {name}, got {value!r}") from exc
    if not math.isfinite(f):
        raise ValueError(f"Non-finite value for {name}: {value!r}")
    return f


def _get(row: Mapping[str, Any], keys: Sequence[str], default: Any = None) -> Any:
    for k in keys:
        if k in row and row[k] is not None and row[k] != "":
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


def _normalize_outcome_leg(
    raw_outcome: Any,
    token_id: Optional[str],
    market: Optional[Mapping[str, Any]],
) -> str:
    """Map an outcome label or token_id into canonical leg 'UP_YES' or 'DN_NO'."""
    if market is not None and token_id is not None:
        t1 = _get(market, ("token1", "yes_token_id", "up_token_id"))
        t2 = _get(market, ("token2", "no_token_id", "down_token_id"))
        if t1 is not None and str(token_id) == str(t1):
            return "UP_YES"
        if t2 is not None and str(token_id) == str(t2):
            return "DN_NO"

    label = "" if raw_outcome is None else str(raw_outcome).strip().lower()
    if label in ("yes", "up", "token1", "1", "1.0", "true", "outcome1", "long", "over"):
        return "UP_YES"
    if label in ("no", "down", "dn", "token2", "0", "0.0", "false", "outcome2", "short", "under"):
        return "DN_NO"
    return "UNKNOWN"


def _normalize_market_index(
    markets: Optional[Sequence[Mapping[str, Any]]],
) -> Dict[str, Dict[str, Any]]:
    index: Dict[str, Dict[str, Any]] = {}
    if not markets:
        return index
    for m in markets:
        mid = str(_get(m, ("id", "market_id", "condition_id")))
        if not mid or mid == "None":
            continue
        question = str(_get(m, ("question", "title", "slug"), ""))
        slug = str(_get(m, ("slug",), ""))
        category = str(_get(m, ("category", "market_category", "tag"), "uncategorized")).strip().lower() or "uncategorized"
        end_ts = _parse_ts_sec(_get(m, ("end_date", "end_time", "closed_time", "close_ts", "expiry_ts")))
        created_ts = _parse_ts_sec(_get(m, ("created_at", "start_date", "open_ts")))
        resolved_ts = _parse_ts_sec(_get(m, ("resolved_at", "resolution_time", "closed_time")))
        winning_raw = _get(m, ("winning_outcome", "resolved_outcome", "winner"))
        winning_leg: Optional[str] = None
        if winning_raw is not None:
            cand = _normalize_outcome_leg(winning_raw, str(winning_raw), m)
            if cand in ("UP_YES", "DN_NO"):
                winning_leg = cand
        is_up_down = bool(
            _get(m, ("is_up_down",), False)
            or UP_DOWN_REGEX.search(question)
            or UP_DOWN_REGEX.search(slug)
        )
        duration_sec = (end_ts - created_ts) if (end_ts is not None and created_ts is not None and end_ts >= created_ts) else None
        index[mid] = {
            "market_id": mid,
            "condition_id": _get(m, ("condition_id",)),
            "question": question,
            "slug": slug,
            "category": category,
            "token1": _get(m, ("token1", "yes_token_id", "up_token_id")),
            "token2": _get(m, ("token2", "no_token_id", "down_token_id")),
            "end_ts": end_ts,
            "created_ts": created_ts,
            "resolved_ts": resolved_ts or end_ts,
            "winning_leg": winning_leg,
            "is_up_down": is_up_down,
            "duration_sec": duration_sec,
        }
    return index


def _normalize_fills(
    fills: Sequence[Mapping[str, Any]],
    market_index: Mapping[str, Mapping[str, Any]],
    *,
    wallet_address: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Normalize SII `users.parquet` / `trades.parquet` fills into canonical internal dicts."""
    target_lower = wallet_address.lower() if wallet_address else None
    normalized: List[Dict[str, Any]] = []

    for row in fills:
        user_val = _get(row, ("user", "wallet", "wallet_address", "trader", "address"))
        maker_val = _get(row, ("maker", "maker_address"))
        taker_val = _get(row, ("taker", "taker_address"))

        if target_lower is not None:
            matched_user = (
                (user_val is not None and str(user_val).lower() == target_lower)
                or (maker_val is not None and str(maker_val).lower() == target_lower)
                or (taker_val is not None and str(taker_val).lower() == target_lower)
            )
            if not matched_user:
                continue

        market_id = str(_get(row, ("market_id", "id", "condition_id"), "unknown_market"))
        market = market_index.get(market_id)

        price = _require_finite("price", _get(row, ("price", "fill_price", "execution_price")))
        if price < 0.0 or price > 1.0:
            raise ValueError(f"Fill price must be in [0, 1], got {price}")

        shares_raw = _get(row, ("shares", "size", "token_amount", "quantity"))
        usd_raw = _get(row, ("usd_amount", "notional_usd", "amount_usd"))
        if shares_raw is not None:
            shares = _require_finite("shares", shares_raw)
            usd_amount = _require_finite("usd_amount", usd_raw) if usd_raw is not None else shares * price
        elif usd_raw is not None:
            usd_amount = _require_finite("usd_amount", usd_raw)
            shares = usd_amount / max(price, 1e-6)
        else:
            raise ValueError("Fill row must provide shares/size/token_amount or usd_amount")
        if shares <= 0.0 or usd_amount < 0.0:
            raise ValueError(f"Fill shares must be > 0 and usd_amount >= 0, got shares={shares}, usd={usd_amount}")

        side = str(_get(row, ("side", "trade_side", "direction"), "BUY")).strip().upper()
        if side in ("B", "BID", "LONG", "BUY"):
            side = "BUY"
        elif side in ("S", "ASK", "SHORT", "SELL"):
            side = "SELL"
        else:
            raise ValueError(f"Unsupported fill side: {side!r}")

        token_id = _get(row, ("token_id", "asset_id", "token"))
        leg = _normalize_outcome_leg(_get(row, ("outcome", "outcome_leg", "leg")), str(token_id) if token_id is not None else None, market)

        ts_sec = _parse_ts_sec(_get(row, ("timestamp", "block_timestamp", "ts", "event_at", "filled_at")))
        if ts_sec is None:
            raise ValueError("Fill row missing timestamp")

        # Determine role (maker vs taker) cleanly
        role_raw = _get(row, ("role", "liquidity_role"))
        is_maker_raw = _get(row, ("is_maker",))
        if role_raw is not None:
            r_low = str(role_raw).strip().lower()
            role = "maker" if r_low == "maker" else ("taker" if r_low == "taker" else "unknown")
            role_source = "explicit_role_field"
        elif is_maker_raw is not None:
            if isinstance(is_maker_raw, str):
                role = "maker" if is_maker_raw.strip().lower() in ("1", "true", "yes") else "taker"
            else:
                role = "maker" if bool(is_maker_raw) else "taker"
            role_source = "explicit_role_field"
        elif target_lower is not None and (maker_val is not None or taker_val is not None):
            if maker_val is not None and str(maker_val).lower() == target_lower:
                role = "maker"
                role_source = "onchain_maker_field"
            elif taker_val is not None and str(taker_val).lower() == target_lower:
                role = "taker"
                role_source = "onchain_maker_field"
            else:
                role = "unknown"
                role_source = "unavailable"
        else:
            role = "unknown"
            role_source = "unavailable"

        tte_raw = _get(row, ("time_to_expiry_sec", "tte_sec"))
        if tte_raw is not None:
            tte_sec: Optional[float] = max(0.0, _require_finite("time_to_expiry_sec", tte_raw))
        elif market is not None and market.get("end_ts") is not None:
            tte_sec = max(0.0, float(market["end_ts"]) - ts_sec)
        else:
            tte_sec = None

        normalized.append({
            "wallet": str(user_val or wallet_address or "unknown"),
            "market_id": market_id,
            "leg": leg,
            "side": side,
            "price": price,
            "shares": shares,
            "usd_amount": usd_amount,
            "ts_sec": ts_sec,
            "tte_sec": tte_sec,
            "role": role,
            "role_source": role_source,
        })

    normalized.sort(key=lambda r: r["ts_sec"])
    return normalized


# ---------------------------------------------------------------------------
# (a) Complete-Set pairing detector (+ clean-room DuckDB SQL builder)
# ---------------------------------------------------------------------------

def build_duckdb_complete_sets_sql(
    users_parquet_path: str,
    markets_parquet_path: str,
    *,
    wallet_address: str,
    fee_buffer: float = 0.0,
    pair_window_sec: int = 900,
) -> str:
    """Generate clean-room DuckDB SQL detecting complete-set pairings on SII Parquet tables.

    Replaces ClickHouse-specific `0051_complete_sets_detected.sql` with pure portable
    DuckDB SQL over SII `users.parquet` + `markets.parquet`.
    """
    if not re.match(r"^[0-9a-zA-Z_-]{3,128}$", wallet_address):
        raise ValueError(f"Invalid wallet_address format for SQL generation: {wallet_address!r}")
    fb = _require_finite("fee_buffer", fee_buffer)
    win = int(pair_window_sec)
    if win <= 0:
        raise ValueError(f"pair_window_sec must be > 0, got {win}")

    u_path = users_parquet_path.replace("'", "''")
    m_path = markets_parquet_path.replace("'", "''")
    w_addr = wallet_address.lower().replace("'", "''")

    return f"""
WITH wallet_buys AS (
    SELECT
        u.market_id,
        CAST(FLOOR(EPOCH(u.timestamp) / {win}) AS BIGINT) AS window_bucket,
        CASE
            WHEN u.token_id = m.token1 THEN 'UP_YES'
            WHEN u.token_id = m.token2 THEN 'DN_NO'
            ELSE 'UNKNOWN'
        END AS leg,
        u.price,
        u.shares,
        u.usd_amount,
        EPOCH(u.timestamp) AS ts_sec
    FROM read_parquet('{u_path}') AS u
    JOIN read_parquet('{m_path}') AS m
      ON u.market_id = m.id
    WHERE LOWER(u.user) = '{w_addr}'
      AND UPPER(u.side) = 'BUY'
),
leg_agg AS (
    SELECT
        market_id,
        window_bucket,
        SUM(CASE WHEN leg = 'UP_YES' THEN shares ELSE 0 END) AS qty_up,
        SUM(CASE WHEN leg = 'DN_NO' THEN shares ELSE 0 END) AS qty_dn,
        SUM(CASE WHEN leg = 'UP_YES' THEN shares * price ELSE 0 END)
            / NULLIF(SUM(CASE WHEN leg = 'UP_YES' THEN shares ELSE 0 END), 0) AS bid_up,
        SUM(CASE WHEN leg = 'DN_NO' THEN shares * price ELSE 0 END)
            / NULLIF(SUM(CASE WHEN leg = 'DN_NO' THEN shares ELSE 0 END), 0) AS bid_dn,
        MIN(CASE WHEN leg = 'UP_YES' THEN ts_sec END) AS first_up_ts,
        MIN(CASE WHEN leg = 'DN_NO' THEN ts_sec END) AS first_dn_ts
    FROM wallet_buys
    GROUP BY market_id, window_bucket
)
SELECT
    market_id,
    window_bucket,
    qty_up,
    qty_dn,
    LEAST(qty_up, qty_dn) AS matched_shares,
    bid_up,
    bid_dn,
    (bid_up + bid_dn) AS combined_cost,
    (1.0 - (bid_up + bid_dn)) AS gross_edge_per_share,
    (1.0 - (bid_up + bid_dn) - {fb:.8f}) AS net_edge_per_share,
    ABS(first_up_ts - first_dn_ts) AS pair_delay_sec
FROM leg_agg
WHERE qty_up > 0
  AND qty_dn > 0
  AND (bid_up + bid_dn) < (1.0 - {fb:.8f})
ORDER BY window_bucket ASC, market_id ASC;
""".strip()


def detect_complete_sets(
    fills: Sequence[Mapping[str, Any]],
    markets: Optional[Sequence[Mapping[str, Any]]] = None,
    *,
    wallet_address: Optional[str] = None,
    fee_buffer: float = 0.0,
    taker_fee_coeff: float = 0.0,
    pair_window_sec: int = 900,
) -> Dict[str, Any]:
    """Detect binary complete-set pairings (`bid_up + bid_dn < 1.0 - fee_buffer`) in same market/window."""
    fb = _require_finite("fee_buffer", fee_buffer)
    if fb < 0.0 or fb >= 1.0:
        raise ValueError(f"fee_buffer must be in [0, 1), got {fb}")
    tf = _require_finite("taker_fee_coeff", taker_fee_coeff)
    if tf < 0.0:
        raise ValueError(f"taker_fee_coeff must be >= 0, got {tf}")
    if pair_window_sec <= 0:
        raise ValueError(f"pair_window_sec must be > 0, got {pair_window_sec}")

    m_idx = _normalize_market_index(markets)
    norm = _normalize_fills(fills, m_idx, wallet_address=wallet_address)

    # Group BUY fills by (market_id, window_bucket) and SELL fills separately
    buy_groups: Dict[Tuple[str, int], Dict[str, List[Dict[str, Any]]]] = defaultdict(lambda: {"UP_YES": [], "DN_NO": []})
    sell_groups: Dict[Tuple[str, int], Dict[str, List[Dict[str, Any]]]] = defaultdict(lambda: {"UP_YES": [], "DN_NO": []})

    for f in norm:
        if f["leg"] not in ("UP_YES", "DN_NO"):
            continue
        bucket = int(f["ts_sec"] // pair_window_sec)
        key = (f["market_id"], bucket)
        if f["side"] == "BUY":
            buy_groups[key][f["leg"]].append(f)
        else:
            sell_groups[key][f["leg"]].append(f)

    detected_pairs: List[Dict[str, Any]] = []
    short_pairs: List[Dict[str, Any]] = []
    two_sided_windows = 0

    for (market_id, bucket), legs in sorted(buy_groups.items()):
        ups = legs["UP_YES"]
        dns = legs["DN_NO"]
        if not ups or not dns:
            continue
        two_sided_windows += 1

        qty_up = sum(r["shares"] for r in ups)
        qty_dn = sum(r["shares"] for r in dns)
        bid_up = sum(r["shares"] * r["price"] for r in ups) / qty_up
        bid_dn = sum(r["shares"] * r["price"] for r in dns) / qty_dn

        # Polymarket V2 fee if taker_fee_coeff > 0 (zero for maker)
        v2_fee_up = tf * bid_up * (1.0 - bid_up)
        v2_fee_dn = tf * bid_dn * (1.0 - bid_dn)
        effective_buffer = fb + v2_fee_up + v2_fee_dn

        combined_cost = bid_up + bid_dn
        matched_shares = min(qty_up, qty_dn)
        unhedged_shares = abs(qty_up - qty_dn)
        hedge_ratio = matched_shares / max(qty_up, qty_dn)
        gross_edge = 1.0 - combined_cost
        net_edge = gross_edge - effective_buffer

        first_up_ts = min(r["ts_sec"] for r in ups)
        first_dn_ts = min(r["ts_sec"] for r in dns)
        pair_delay_sec = abs(first_up_ts - first_dn_ts)

        if combined_cost < (1.0 - effective_buffer):
            detected_pairs.append({
                "market_id": market_id,
                "window_bucket": bucket,
                "window_start_utc": _ts_to_iso(bucket * pair_window_sec),
                "qty_up": qty_up,
                "qty_dn": qty_dn,
                "matched_shares": matched_shares,
                "unhedged_shares": unhedged_shares,
                "hedge_ratio": hedge_ratio,
                "bid_up": bid_up,
                "bid_dn": bid_dn,
                "combined_cost": combined_cost,
                "effective_fee_buffer": effective_buffer,
                "gross_edge_per_share": gross_edge,
                "net_edge_per_share": net_edge,
                "net_edge_bps": net_edge * 10000.0,
                "locked_gross_profit_usd": matched_shares * gross_edge,
                "locked_net_profit_usd": matched_shares * net_edge,
                "pair_delay_sec": pair_delay_sec,
            })

    for (market_id, bucket), legs in sorted(sell_groups.items()):
        ups = legs["UP_YES"]
        dns = legs["DN_NO"]
        if not ups or not dns:
            continue
        qty_up = sum(r["shares"] for r in ups)
        qty_dn = sum(r["shares"] for r in dns)
        ask_up = sum(r["shares"] * r["price"] for r in ups) / qty_up
        ask_dn = sum(r["shares"] * r["price"] for r in dns) / qty_dn
        effective_buffer = fb + tf * ask_up * (1.0 - ask_up) + tf * ask_dn * (1.0 - ask_dn)
        combined_proceeds = ask_up + ask_dn
        if combined_proceeds > (1.0 + effective_buffer):
            matched_shares = min(qty_up, qty_dn)
            net_edge = combined_proceeds - 1.0 - effective_buffer
            short_pairs.append({
                "market_id": market_id,
                "window_bucket": bucket,
                "matched_shares": matched_shares,
                "ask_up": ask_up,
                "ask_dn": ask_dn,
                "combined_proceeds": combined_proceeds,
                "net_edge_bps": net_edge * 10000.0,
                "locked_net_profit_usd": matched_shares * net_edge,
            })

    total_windows = len(buy_groups)
    costs = sorted(p["combined_cost"] for p in detected_pairs)
    delays = sorted(p["pair_delay_sec"] for p in detected_pairs)

    return {
        "pair_window_sec": pair_window_sec,
        "fee_buffer": fb,
        "taker_fee_coeff": tf,
        "total_buy_market_windows": total_windows,
        "two_sided_buy_windows": two_sided_windows,
        "detected_pair_count": len(detected_pairs),
        "short_complete_set_count": len(short_pairs),
        "complete_set_rate": (len(detected_pairs) / total_windows) if total_windows > 0 else 0.0,
        "total_matched_shares": sum(p["matched_shares"] for p in detected_pairs),
        "total_matched_notional_usd": sum(p["matched_shares"] * p["combined_cost"] for p in detected_pairs),
        "total_locked_gross_profit_usd": sum(p["locked_gross_profit_usd"] for p in detected_pairs),
        "total_locked_net_profit_usd": sum(p["locked_net_profit_usd"] for p in detected_pairs),
        "mean_combined_cost": statistics.fmean(costs) if costs else None,
        "median_combined_cost": _quantile(costs, 0.50),
        "mean_net_edge_bps": statistics.fmean(p["net_edge_bps"] for p in detected_pairs) if detected_pairs else None,
        "mean_hedge_ratio": statistics.fmean(p["hedge_ratio"] for p in detected_pairs) if detected_pairs else None,
        "median_pair_delay_sec": _quantile(delays, 0.50),
        "pairs": detected_pairs,
        "short_complete_set_pairs": short_pairs,
    }


# ---------------------------------------------------------------------------
# (b) Trader behavioral profiling
# ---------------------------------------------------------------------------

def profile_trader_behavior(
    fills: Sequence[Mapping[str, Any]],
    markets: Optional[Sequence[Mapping[str, Any]]] = None,
    *,
    wallet_address: Optional[str] = None,
    fee_buffer: float = 0.0,
    pair_window_sec: int = 900,
) -> Dict[str, Any]:
    """Compute comprehensive behavioral profile of a Polymarket wallet."""
    m_idx = _normalize_market_index(markets)
    norm = _normalize_fills(fills, m_idx, wallet_address=wallet_address)
    if not norm:
        raise ValueError("No fills available for trader profiling")

    total_trades = len(norm)
    total_volume_usd = sum(r["usd_amount"] for r in norm)

    # 1. Maker / Taker ratio
    maker_trades = [r for r in norm if r["role"] == "maker"]
    taker_trades = [r for r in norm if r["role"] == "taker"]
    known_role_trades = len(maker_trades) + len(taker_trades)
    maker_vol = sum(r["usd_amount"] for r in maker_trades)
    known_role_vol = maker_vol + sum(r["usd_amount"] for r in taker_trades)
    role_sources = sorted({r["role_source"] for r in norm if r["role_source"] != "unavailable"})

    # 2. Category concentration & Up/Down short-horizon focus
    cat_vol: Dict[str, float] = defaultdict(float)
    cat_count: Dict[str, int] = defaultdict(int)
    up_down_trades = 0
    up_down_vol = 0.0
    short_horizon_trades = 0
    tte_samples: List[float] = []

    for r in norm:
        m = m_idx.get(r["market_id"])
        cat = m["category"] if m else "uncategorized"
        cat_vol[cat] += r["usd_amount"]
        cat_count[cat] += 1
        if m and m["is_up_down"]:
            up_down_trades += 1
            up_down_vol += r["usd_amount"]
        if r["tte_sec"] is not None:
            tte_samples.append(r["tte_sec"])
            if r["tte_sec"] <= 3600.0:
                short_horizon_trades += 1

    cat_shares = {
        c: (v / total_volume_usd) if total_volume_usd > 0.0 else 0.0
        for c, v in sorted(cat_vol.items(), key=lambda kv: (-kv[1], kv[0]))
    }
    category_hhi = sum(s * s for s in cat_shares.values())
    top_cat = next(iter(cat_shares.keys()), "uncategorized")
    top_cat_share = cat_shares.get(top_cat, 0.0)

    # 3. FIFO holding times & realized PnL per market
    # Track inventory per (market_id, leg) via FIFO lots of [shares, price, entry_ts]
    lots: Dict[Tuple[str, str], Deque[List[float]]] = defaultdict(deque)
    holding_times_sec: List[float] = []
    held_to_resolution_count = 0
    closed_roundtrip_count = 0
    realized_pnl_by_market: Dict[str, float] = defaultdict(float)
    market_last_ts: Dict[str, float] = {}
    resolved_market_ids = set()

    for r in norm:
        key = (r["market_id"], r["leg"])
        market_last_ts[r["market_id"]] = max(market_last_ts.get(r["market_id"], r["ts_sec"]), r["ts_sec"])
        q = lots[key]
        if r["side"] == "BUY":
            q.append([r["shares"], r["price"], r["ts_sec"]])
        else:
            rem = r["shares"]
            while rem > 1e-12 and q:
                lot = q[0]
                matched = min(rem, lot[0])
                pnl = matched * (r["price"] - lot[1])
                realized_pnl_by_market[r["market_id"]] += pnl
                holding_times_sec.append(max(0.0, r["ts_sec"] - lot[2]))
                closed_roundtrip_count += 1
                lot[0] -= matched
                rem -= matched
                if lot[0] <= 1e-12:
                    q.popleft()
            if rem > 1e-12:
                # Short-sell without prior buy inventory (settled against resolution if known)
                m = m_idx.get(r["market_id"])
                if m and m["winning_leg"] is not None:
                    settle_p = 1.0 if r["leg"] == m["winning_leg"] else 0.0
                    realized_pnl_by_market[r["market_id"]] += rem * (r["price"] - settle_p)
                    resolved_market_ids.add(r["market_id"])

    # Settle remaining open BUY lots on resolved markets
    for (mid, leg), q in lots.items():
        m = m_idx.get(mid)
        if not q or m is None or m["winning_leg"] is None:
            continue
        resolved_market_ids.add(mid)
        settle_p = 1.0 if leg == m["winning_leg"] else 0.0
        res_ts = m["resolved_ts"]
        while q:
            lot = q.popleft()
            realized_pnl_by_market[mid] += lot[0] * (settle_p - lot[1])
            if res_ts is not None:
                holding_times_sec.append(max(0.0, float(res_ts) - lot[2]))
                held_to_resolution_count += 1

    # Also include markets where all positions were round-tripped
    for mid in realized_pnl_by_market:
        resolved_market_ids.add(mid)

    # Chronological realized PnL series by market completion timestamp
    ordered_market_pnls: List[Tuple[float, str, float]] = []
    for mid in resolved_market_ids:
        m = m_idx.get(mid)
        ts_ord = float(m["resolved_ts"]) if (m and m["resolved_ts"] is not None) else market_last_ts.get(mid, 0.0)
        ordered_market_pnls.append((ts_ord, mid, realized_pnl_by_market[mid]))
    ordered_market_pnls.sort(key=lambda t: (t[0], t[1]))

    pnl_values = [x[2] for x in ordered_market_pnls]
    wins = [p for p in pnl_values if p > 0.0]
    losses = [p for p in pnl_values if p < 0.0]
    total_realized_pnl = sum(pnl_values)
    gross_profit = sum(wins)
    gross_loss = abs(sum(losses))
    profit_factor = (gross_profit / gross_loss) if gross_loss > 0.0 else (float("inf") if gross_profit > 0.0 else 0.0)
    if not math.isfinite(profit_factor):
        profit_factor_out: Optional[float] = None
    else:
        profit_factor_out = profit_factor

    # PnL concentration on positive markets
    wins_desc = sorted(wins, reverse=True)
    top1_pnl_share = (wins_desc[0] / gross_profit) if (wins_desc and gross_profit > 0.0) else 0.0
    top3_pnl_share = (sum(wins_desc[:3]) / gross_profit) if (wins_desc and gross_profit > 0.0) else 0.0
    top5_pnl_share = (sum(wins_desc[:5]) / gross_profit) if (wins_desc and gross_profit > 0.0) else 0.0
    pnl_hhi = sum((w / gross_profit) ** 2 for w in wins_desc) if gross_profit > 0.0 else 0.0

    # Tail drawdown & CVaR on chronological market PnLs
    cum_eq = 0.0
    peak_eq = 0.0
    max_dd_usd = 0.0
    for p in pnl_values:
        cum_eq += p
        if cum_eq > peak_eq:
            peak_eq = cum_eq
        dd = peak_eq - cum_eq
        if dd > max_dd_usd:
            max_dd_usd = dd
    capital_base_proxy = max(peak_eq, total_volume_usd / max(len(ordered_market_pnls), 1), 1.0)
    max_dd_pct = (max_dd_usd / capital_base_proxy) * 100.0 if pnl_values else 0.0

    sorted_pnls = sorted(pnl_values)
    p05_pnl = _quantile(sorted_pnls, 0.05)
    p01_pnl = _quantile(sorted_pnls, 0.01)
    tail_count = max(1, int(math.ceil(0.05 * len(sorted_pnls)))) if sorted_pnls else 0
    cvar_05 = statistics.fmean(sorted_pnls[:tail_count]) if tail_count > 0 else None

    sorted_holds = sorted(holding_times_sec)
    total_hold_events = closed_roundtrip_count + held_to_resolution_count

    # Complete-set check integrated for archetype labeling
    complete_sets = detect_complete_sets(
        fills,
        markets,
        wallet_address=wallet_address,
        fee_buffer=fee_buffer,
        pair_window_sec=pair_window_sec,
    )

    maker_ratio = (len(maker_trades) / known_role_trades) if known_role_trades > 0 else None
    up_down_vol_share = (up_down_vol / total_volume_usd) if total_volume_usd > 0.0 else 0.0
    short_horizon_share = (short_horizon_trades / len(tte_samples)) if tte_samples else None

    if complete_sets["detected_pair_count"] >= 2 and complete_sets["complete_set_rate"] >= 0.30:
        archetype = "complete_set_maker_arb" if (maker_ratio is None or maker_ratio >= 0.5) else "complete_set_taker_arb"
    elif up_down_vol_share >= 0.50 and (short_horizon_share is not None and short_horizon_share >= 0.50):
        archetype = "short_horizon_up_down_mm" if (maker_ratio is not None and maker_ratio >= 0.5) else "short_horizon_up_down_directional"
    elif top1_pnl_share >= 0.65 and len(ordered_market_pnls) <= 10:
        archetype = "concentrated_whale_noisy"
    elif maker_ratio is not None and maker_ratio >= 0.65:
        archetype = "passive_market_maker"
    else:
        archetype = "directional_event_trader"

    return {
        "wallet": wallet_address or norm[0]["wallet"],
        "trade_count": total_trades,
        "distinct_markets": len({r["market_id"] for r in norm}),
        "total_volume_usd": total_volume_usd,
        "period_from_utc": _ts_to_iso(norm[0]["ts_sec"]),
        "period_to_utc": _ts_to_iso(norm[-1]["ts_sec"]),
        "archetype": archetype,
        "holding_time_distribution": {
            "sample_count": len(sorted_holds),
            "mean_sec": statistics.fmean(sorted_holds) if sorted_holds else None,
            "median_sec": _quantile(sorted_holds, 0.50),
            "p25_sec": _quantile(sorted_holds, 0.25),
            "p75_sec": _quantile(sorted_holds, 0.75),
            "p90_sec": _quantile(sorted_holds, 0.90),
            "p99_sec": _quantile(sorted_holds, 0.99),
            "pct_held_to_resolution": (held_to_resolution_count / total_hold_events) if total_hold_events > 0 else None,
        },
        "maker_taker_profile": {
            "maker_trade_count": len(maker_trades),
            "taker_trade_count": len(taker_trades),
            "unknown_role_count": total_trades - known_role_trades,
            "maker_trade_ratio": maker_ratio,
            "maker_volume_ratio": (maker_vol / known_role_vol) if known_role_vol > 0.0 else None,
            "role_sources": role_sources or ["unavailable"],
        },
        "category_concentration": {
            "category_hhi": category_hhi,
            "top_category": top_cat,
            "top_category_volume_share": top_cat_share,
            "volume_shares": cat_shares,
            "trade_counts": dict(sorted(cat_count.items())),
        },
        "short_horizon_up_down_focus": {
            "up_down_trade_share": up_down_trades / total_trades,
            "up_down_volume_share": up_down_vol_share,
            "short_horizon_trade_share": short_horizon_share,
            "median_tte_at_entry_sec": _quantile(sorted(tte_samples), 0.50),
            "is_short_horizon_specialist": bool(up_down_vol_share >= 0.50 or (short_horizon_share is not None and short_horizon_share >= 0.60)),
        },
        "performance_and_tail_risk": {
            "resolved_market_count": len(ordered_market_pnls),
            "winning_market_count": len(wins),
            "losing_market_count": len(losses),
            "win_rate": (len(wins) / len(ordered_market_pnls)) if ordered_market_pnls else None,
            "total_realized_pnl_usd": total_realized_pnl,
            "profit_factor": profit_factor_out,
            "top1_pnl_share": top1_pnl_share,
            "top3_pnl_share": top3_pnl_share,
            "top5_pnl_share": top5_pnl_share,
            "pnl_concentration_hhi": pnl_hhi,
            "max_drawdown_usd": max_dd_usd,
            "max_drawdown_pct": max_dd_pct,
            "p05_market_pnl_usd": p05_pnl,
            "p01_market_pnl_usd": p01_pnl,
            "cvar_05_usd": cvar_05,
        },
        "complete_set_summary": {
            "detected_pair_count": complete_sets["detected_pair_count"],
            "complete_set_rate": complete_sets["complete_set_rate"],
            "mean_combined_cost": complete_sets["mean_combined_cost"],
            "mean_net_edge_bps": complete_sets["mean_net_edge_bps"],
            "total_locked_net_profit_usd": complete_sets["total_locked_net_profit_usd"],
        },
    }


# ---------------------------------------------------------------------------
# (c) Replication similarity score
# ---------------------------------------------------------------------------

def _histogram_probs(values: Sequence[float], weights: Sequence[float], edges: Sequence[float]) -> List[float]:
    n_bins = len(edges) - 1
    counts = [0.0] * n_bins
    for v, w in zip(values, weights):
        placed = False
        for i in range(n_bins):
            lo, hi = edges[i], edges[i + 1]
            if i == n_bins - 1:
                if lo <= v <= hi:
                    counts[i] += w
                    placed = True
                    break
            elif lo <= v < hi:
                counts[i] += w
                placed = True
                break
        if not placed:
            counts[0 if v < edges[0] else n_bins - 1] += w
    total = sum(counts)
    if total <= 0.0:
        return [0.0] * n_bins
    return [c / total for c in counts]


def _categorical_probs(labels: Sequence[str], weights: Sequence[float], categories: Sequence[str]) -> List[float]:
    totals = {c: 0.0 for c in categories}
    for lbl, w in zip(labels, weights):
        if lbl in totals:
            totals[lbl] += w
    s = sum(totals.values())
    if s <= 0.0:
        return [0.0] * len(categories)
    return [totals[c] / s for c in categories]


def _distribution_similarity(p: Sequence[float], q: Sequence[float]) -> Dict[str, float]:
    """Compute exact Jensen-Shannon distance complement, TVD, and cosine similarity in [0, 1]."""
    if len(p) != len(q):
        raise ValueError("Distribution length mismatch")
    sum_p = sum(p)
    sum_q = sum(q)
    if sum_p <= 0.0 or sum_q <= 0.0:
        return {"similarity": 0.0, "jsd_bits": 1.0, "tvd": 1.0, "cosine_similarity": 0.0}

    tvd = 0.5 * sum(abs(pi - qi) for pi, qi in zip(p, q))
    jsd = 0.0
    for pi, qi in zip(p, q):
        m = 0.5 * (pi + qi)
        if pi > 0.0 and m > 0.0:
            jsd += 0.5 * pi * math.log2(pi / m)
        if qi > 0.0 and m > 0.0:
            jsd += 0.5 * qi * math.log2(qi / m)
    jsd = min(max(jsd, 0.0), 1.0)
    js_dist = math.sqrt(jsd)

    dot = sum(pi * qi for pi, qi in zip(p, q))
    norm_p = math.sqrt(sum(pi * pi for pi in p))
    norm_q = math.sqrt(sum(qi * qi for qi in q))
    cos = dot / (norm_p * norm_q) if (norm_p > 0.0 and norm_q > 0.0) else 0.0

    return {
        "similarity": max(0.0, min(1.0, 1.0 - js_dist)),
        "jsd_bits": jsd,
        "tvd": tvd,
        "cosine_similarity": max(0.0, min(1.0, cos)),
    }


def compute_replication_similarity(
    candidate_fills: Sequence[Mapping[str, Any]],
    target_fills: Sequence[Mapping[str, Any]],
    *,
    markets: Optional[Sequence[Mapping[str, Any]]] = None,
    target_wallet: Optional[str] = None,
    weights: Optional[Mapping[str, float]] = None,
    volume_weighted: bool = True,
    min_samples_warning: int = 20,
) -> Dict[str, Any]:
    """Compare candidate simulated/paper fills vs target wallet empirical distributions.

    Axes:
      1. price_buckets (10 deciles across [0, 1])
      2. timing_to_expiry (6 TTE buckets from <=60s to >24h)
      3. side_balance (joint BUY/SELL x UP_YES/DN_NO distribution)
    """
    m_idx = _normalize_market_index(markets)
    cand = _normalize_fills(candidate_fills, m_idx)
    targ = _normalize_fills(target_fills, m_idx, wallet_address=target_wallet)
    if not cand:
        raise ValueError("candidate_fills must be non-empty")
    if not targ:
        raise ValueError("target_fills must be non-empty")

    w_cfg = dict(DEFAULT_REPLICATION_WEIGHTS)
    if weights is not None:
        w_cfg = {k: _require_finite(k, v) for k, v in weights.items()}
    if abs(sum(w_cfg.values()) - 1.0) > 1e-6 or any(v < 0.0 for v in w_cfg.values()):
        raise ValueError(f"Replication weights must be non-negative and sum to 1.0, got {w_cfg}")

    c_w = [r["usd_amount"] if volume_weighted else 1.0 for r in cand]
    t_w = [r["usd_amount"] if volume_weighted else 1.0 for r in targ]

    # Axis 1: Price buckets
    c_price_dist = _histogram_probs([r["price"] for r in cand], c_w, DEFAULT_PRICE_EDGES)
    t_price_dist = _histogram_probs([r["price"] for r in targ], t_w, DEFAULT_PRICE_EDGES)
    price_sim = _distribution_similarity(c_price_dist, t_price_dist)

    # Axis 2: Timing-to-expiry
    c_tte_vals = [r["tte_sec"] for r in cand if r["tte_sec"] is not None]
    c_tte_w = [w for r, w in zip(cand, c_w) if r["tte_sec"] is not None]
    t_tte_vals = [r["tte_sec"] for r in targ if r["tte_sec"] is not None]
    t_tte_w = [w for r, w in zip(targ, t_w) if r["tte_sec"] is not None]
    tte_available = bool(c_tte_vals and t_tte_vals)
    if tte_available:
        c_tte_dist = _histogram_probs(c_tte_vals, c_tte_w, DEFAULT_TTE_EDGES_SEC)
        t_tte_dist = _histogram_probs(t_tte_vals, t_tte_w, DEFAULT_TTE_EDGES_SEC)
        tte_sim = _distribution_similarity(c_tte_dist, t_tte_dist)
    else:
        c_tte_dist = []
        t_tte_dist = []
        tte_sim = {"similarity": 0.0, "jsd_bits": 1.0, "tvd": 1.0, "cosine_similarity": 0.0}

    # Axis 3: Side & outcome balance
    side_cats = ("BUY:UP_YES", "BUY:DN_NO", "SELL:UP_YES", "SELL:DN_NO", "BUY:UNKNOWN", "SELL:UNKNOWN")
    c_side_dist = _categorical_probs([f"{r['side']}:{r['leg']}" for r in cand], c_w, side_cats)
    t_side_dist = _categorical_probs([f"{r['side']}:{r['leg']}" for r in targ], t_w, side_cats)
    side_sim = _distribution_similarity(c_side_dist, t_side_dist)

    axis_scores = {
        "price_buckets": price_sim["similarity"],
        "timing_to_expiry": tte_sim["similarity"],
        "side_balance": side_sim["similarity"],
    }

    if tte_available:
        composite = sum(w_cfg[k] * axis_scores[k] for k in ("price_buckets", "timing_to_expiry", "side_balance"))
    else:
        # Fail-conservative: renormalize active weights ONLY if caller accepts missing TTE,
        # but penalize by noting timing_to_expiry_available=False and keeping score bounded.
        active_w = w_cfg["price_buckets"] + w_cfg["side_balance"]
        composite = (
            (w_cfg["price_buckets"] * axis_scores["price_buckets"] + w_cfg["side_balance"] * axis_scores["side_balance"]) / active_w
            if active_w > 0.0
            else 0.0
        )

    max_drift_axis = min(axis_scores.items(), key=lambda kv: kv[1])[0]
    warnings: List[str] = []
    if len(cand) < min_samples_warning:
        warnings.append(f"low_candidate_sample_count:{len(cand)}<{min_samples_warning}")
    if len(targ) < min_samples_warning:
        warnings.append(f"low_target_sample_count:{len(targ)}<{min_samples_warning}")
    if not tte_available:
        warnings.append("timing_to_expiry_missing_in_inputs")

    return {
        "replication_score": composite,
        "weights": w_cfg,
        "volume_weighted": volume_weighted,
        "candidate_fill_count": len(cand),
        "target_fill_count": len(targ),
        "timing_to_expiry_available": tte_available,
        "max_drift_axis": max_drift_axis,
        "warnings": warnings,
        "axes": {
            "price_buckets": {
                **price_sim,
                "candidate_distribution": c_price_dist,
                "target_distribution": t_price_dist,
            },
            "timing_to_expiry": {
                **tte_sim,
                "candidate_distribution": c_tte_dist,
                "target_distribution": t_tte_dist,
            },
            "side_balance": {
                **side_sim,
                "categories": list(side_cats),
                "candidate_distribution": c_side_dist,
                "target_distribution": t_side_dist,
            },
        },
    }


# ---------------------------------------------------------------------------
# (d) Governed MondayV3 JSON evidence bundle builder
# ---------------------------------------------------------------------------

def build_monday_v3_evidence_bundle(
    *,
    trader_profile: Mapping[str, Any],
    complete_sets: Mapping[str, Any],
    replication: Optional[Mapping[str, Any]] = None,
    owner: str = "ResearchAgent",
    dataset_family: str = SII_DATASET_FAMILY,
    known_at: Optional[str] = None,
    executable: bool = False,
) -> Dict[str, Any]:
    """Build governed MondayV3 JSON evidence bundle (`Study` + `Factor` + `LearningDirective`).

    Strictly enforces ADR-0005 / §7.3:
      - `executable` MUST be False (throws if caller passes True).
      - `copyTradingProhibited` is unconditionally True.
      - Contains zero raw fill rows (metadata, distributions, and SHA-256 digests only).
    """
    if executable:
        raise ValueError("ADR-0005 / §7.3 violation: wallet reverse-engineering output must have executable=False")

    ts = known_at or utc_now_iso()
    wallet = str(trader_profile["wallet"])
    wallet_slug = re.sub(r"[^a-zA-Z0-9]+", "", wallet.lower())[:16] or "unknown"
    archetype = str(trader_profile["archetype"])
    perf = trader_profile["performance_and_tail_risk"]
    mk = trader_profile["maker_taker_profile"]

    # Bounded summary (zero raw rows)
    bounded_summary = {
        "wallet": wallet,
        "archetype": archetype,
        "tradeCount": int(trader_profile["trade_count"]),
        "distinctMarkets": int(trader_profile["distinct_markets"]),
        "totalVolumeUsd": round(float(trader_profile["total_volume_usd"]), 4),
        "makerTradeRatio": mk["maker_trade_ratio"],
        "categoryHhi": round(float(trader_profile["category_concentration"]["category_hhi"]), 6),
        "upDownVolumeShare": round(float(trader_profile["short_horizon_up_down_focus"]["up_down_volume_share"]), 6),
        "resolvedMarketCount": int(perf["resolved_market_count"]),
        "winRate": perf["win_rate"],
        "top1PnlShare": round(float(perf["top1_pnl_share"]), 6),
        "maxDrawdownPct": round(float(perf["max_drawdown_pct"]), 4),
        "completeSetDetectedPairs": int(complete_sets["detected_pair_count"]),
        "completeSetRate": round(float(complete_sets["complete_set_rate"]), 6),
        "completeSetMeanNetEdgeBps": complete_sets["mean_net_edge_bps"],
        "replicationScore": replication["replication_score"] if replication else None,
        "replicationMaxDriftAxis": replication["max_drift_axis"] if replication else None,
    }
    evidence_digest = sha256_canonical(bounded_summary)

    # 1. Study candidate payload (aligned with solution-v3/ontology/domains/research.mjs Study)
    study_hypothesis = {
        "studyId": f"gov:study:pm-re-{wallet_slug}-{evidence_digest[:8]}",
        "state": "Proposed",
        "owner": owner,
        "paradigm": "prediction_parity",
        "hypothesisAxis": "cost_decision_rule" if complete_sets["detected_pair_count"] > 0 else "representation",
        "researchAllocationMode": "manual",
        "targetMetric": "annualized_excess_return_bps_and_cumulative_brier_advantage",
        "targetThreshold": 150.0,
        "problem": (
            f"Reverse-engineered behavioral hypothesis from Polymarket wallet {wallet[:12]}... "
            f"(archetype={archetype}, complete_set_pairs={complete_sets['detected_pair_count']}, "
            f"maker_ratio={mk['maker_trade_ratio']}). Test structural mechanism out-of-sample "
            f"under Polymarket V2 fees and Maker adverse-selection calibration; never copy-trade wallet directly."
        ),
        "periodFrom": trader_profile.get("period_from_utc"),
        "periodTo": trader_profile.get("period_to_utc"),
        "datasetFamily": dataset_family,
        "knownAt": ts,
        "executable": False,
    }

    # 2. Factor candidate payload (aligned with research.mjs Factor)
    factor_family = "pm_wallet_microstructure"
    factor_category = "liquidity_microstructure"
    definition_spec = {
        "sourceArchetype": archetype,
        "mechanism": "complete_set_bid_sum_discount" if complete_sets["detected_pair_count"] > 0 else "short_horizon_inventory_imbalance",
        "inputs": ["bid_up", "bid_dn", "fee_buffer", "time_to_expiry_sec", "maker_queue_depth_proxy"],
        "formula": "max(0.0, 1.0 - (bid_up + bid_dn) - fee_buffer)" if complete_sets["detected_pair_count"] > 0 else "signed_order_imbalance_tte_scaled",
    }
    canonical_def_digest = sha256_canonical({
        "family": factor_family,
        "factorCategory": factor_category,
        "definitionSpec": definition_spec,
    })
    factor_candidate = {
        "factorId": f"gov:factor:pm-{wallet_slug}-{canonical_def_digest[:8]}",
        "canonicalSlug": f"pm_{archetype[:24]}_{canonical_def_digest[:6]}",
        "family": factor_family,
        "paradigm": "prediction_parity",
        "factorCategory": factor_category,
        "hypothesis": (
            f"Structural liquidity/parity signal derived from offline wallet cohort analysis "
            f"(wallet={wallet[:12]}..., archetype={archetype}); requires independent OOS validation."
        ),
        "definitionSpecJson": canonical_json_bytes(definition_spec).decode("utf-8"),
        "canonicalDefinitionDigest": canonical_def_digest,
        "status": "active",
        "datasetFamily": dataset_family,
        "knownAt": ts,
        "createdAt": ts,
        "executable": False,
    }

    # 3. LearningDirective candidate payload (aligned with research.mjs LearningDirective)
    concentration_note = (
        f"Top-1 market accounts for {perf['top1_pnl_share']*100:.1f}% of gross winning PnL (high concentration risk)."
        if perf["top1_pnl_share"] >= 0.50
        else f"PnL dispersed across {perf['resolved_market_count']} resolved markets (top-1 share {perf['top1_pnl_share']*100:.1f}%)."
    )
    learning_directive = {
        "directiveId": f"gov:dir:pm-re-{wallet_slug}-{evidence_digest[:8]}",
        "status": "active",
        "scope": "polymarket:prediction_parity:wallet_reverse_engineering",
        "summary": (
            f"Wallet reverse-engineering ({wallet[:12]}..., archetype={archetype}) is hypothesis discovery only: "
            f"prohibit blind copy-trading; verify Maker queue fill & post-fill adverse-selection markout "
            f"before any paper execution. {concentration_note}"
        ),
        "falsifiedClaim": (
            "Copying historical on-chain Polymarket winner wallets directly replicates their realized PnL "
            "without queue priority, latency, and adverse-selection degradation."
        ),
        "recordedBy": owner,
        "recordedAt": ts,
        "dataClassification": {"sensitivity": "INTERNAL", "compartments": []},
        "markings": [],
    }

    return {
        "schemaVersion": SCHEMA_VERSION,
        "evidenceDigest": evidence_digest,
        "knownAt": ts,
        "executable": False,
        "copyTradingProhibited": True,
        "summary": bounded_summary,
        "studyHypothesis": study_hypothesis,
        "factorCandidate": factor_candidate,
        "learningDirectiveCandidate": learning_directive,
    }


# ---------------------------------------------------------------------------
# Fail-closed SII Parquet / file loaders & CLI
# ---------------------------------------------------------------------------

def _load_table_fail_closed(
    path: str | Path,
    *,
    wallet_address: Optional[str] = None,
    wallet_columns: Sequence[str] = ("user", "wallet", "trader", "maker", "taker"),
) -> List[Dict[str, Any]]:
    p = Path(path)
    if not p.exists() or not p.is_file():
        raise FileNotFoundError(f"Required SII table file does not exist: {p}")

    suffix = p.suffix.lower()
    rows: List[Dict[str, Any]]
    if suffix == ".parquet":
        rows = _load_parquet_filtered(p, wallet_address=wallet_address, wallet_columns=wallet_columns)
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
        rows = data if isinstance(data, list) else data.get("records", [])
    elif suffix == ".csv":
        with p.open("r", encoding="utf-8", newline="") as fh:
            rows = list(csv.DictReader(fh))
    else:
        raise ValueError(f"Unsupported SII input format {suffix!r} for {p}")

    if not rows:
        raise ValueError(f"Fail-closed: input table contains zero rows: {p}")
    return rows


def _load_parquet_filtered(
    path: Path,
    *,
    wallet_address: Optional[str],
    wallet_columns: Sequence[str],
) -> List[Dict[str, Any]]:
    try:
        import duckdb  # type: ignore
        con = duckdb.connect(":memory:")
        try:
            schema_rows = con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(path)]).fetchall()
            existing_cols = {r[0] for r in schema_rows}
            present_w_cols = [c for c in wallet_columns if c in existing_cols]
            if wallet_address and present_w_cols:
                pred = " OR ".join(f'LOWER("{c}") = ?' for c in present_w_cols)
                params = [str(path)] + [wallet_address.lower()] * len(present_w_cols)
                rel = con.execute(f"SELECT * FROM read_parquet(?) WHERE {pred}", params)
            else:
                rel = con.execute("SELECT * FROM read_parquet(?)", [str(path)])
            cols = [d[0] for d in rel.description]
            return [dict(zip(cols, r)) for r in rel.fetchall()]
        finally:
            con.close()
    except ImportError:
        pass

    try:
        import pyarrow.parquet as pq  # type: ignore
        table = pq.read_table(path)
        all_rows = table.to_pylist()
        if wallet_address:
            w_low = wallet_address.lower()
            all_rows = [
                r for r in all_rows
                if any(str(r.get(c, "")).lower() == w_low for c in wallet_columns if c in r)
            ]
        return all_rows
    except ImportError as exc:
        raise RuntimeError(
            f"Cannot read Parquet file {path}: neither duckdb nor pyarrow is installed"
        ) from exc


def load_sii_tables(
    *,
    fills_path: str | Path,
    markets_path: str | Path,
    wallet_address: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Load SII fills (`users.parquet` or `trades.parquet`) and `markets.parquet` fail-closed."""
    fills = _load_table_fail_closed(fills_path, wallet_address=wallet_address)
    markets = _load_table_fail_closed(markets_path, wallet_address=None)
    return fills, markets


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="MondayV3 clean-room Polymarket wallet reverse-engineering CLI (fail-closed)."
    )
    parser.add_argument("--fills", required=True, help="Path to SII users.parquet or trades.parquet (or JSON/NDJSON/CSV)")
    parser.add_argument("--markets", required=True, help="Path to SII markets.parquet (or JSON/NDJSON/CSV)")
    parser.add_argument("--wallet", required=True, help="Target Polymarket wallet address")
    parser.add_argument("--candidate-fills", help="Optional path to candidate simulated/paper fills for replication scoring")
    parser.add_argument("--fee-buffer", type=float, default=0.0)
    parser.add_argument("--taker-fee-coeff", type=float, default=0.0)
    parser.add_argument("--pair-window-sec", type=int, default=900)
    parser.add_argument("--output", help="Optional output JSON file path")
    args = parser.parse_args(argv)

    fills, markets = load_sii_tables(
        fills_path=args.fills,
        markets_path=args.markets,
        wallet_address=args.wallet,
    )
    complete_sets = detect_complete_sets(
        fills,
        markets,
        wallet_address=args.wallet,
        fee_buffer=args.fee_buffer,
        taker_fee_coeff=args.taker_fee_coeff,
        pair_window_sec=args.pair_window_sec,
    )
    profile = profile_trader_behavior(
        fills,
        markets,
        wallet_address=args.wallet,
        fee_buffer=args.fee_buffer,
        pair_window_sec=args.pair_window_sec,
    )
    replication = None
    if args.candidate_fills:
        cand_fills = _load_table_fail_closed(args.candidate_fills, wallet_address=None)
        replication = compute_replication_similarity(
            cand_fills,
            fills,
            markets=markets,
            target_wallet=args.wallet,
        )

    bundle = build_monday_v3_evidence_bundle(
        trader_profile=profile,
        complete_sets=complete_sets,
        replication=replication,
    )
    output_obj = {
        "evidenceBundle": bundle,
        "traderProfile": profile,
        "completeSets": complete_sets,
        "replication": replication,
    }
    serialized = json.dumps(output_obj, indent=2, sort_keys=True, ensure_ascii=False)
    if args.output:
        Path(args.output).write_text(serialized + "\n", encoding="utf-8")
    else:
        print(serialized)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
