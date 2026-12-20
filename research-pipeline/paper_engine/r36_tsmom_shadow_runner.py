#!/usr/bin/env python3
"""Monday RSI-R36 Engine 2 Read-Only Live Shadow Runner (F1 TSMOM Majors + F5 Long-Only Cash).

Study ID: gov:study:lowfreq-4h-72h-directional-carry-202612
Sealed Holdout Final Review: gov:study:sealed-holdout-dual-engine-final-202612 (RSI-R37)
Mode: SHADOW_ONLY_ZERO_REAL_MONEY (strictly public Bybit v5 REST read-only, ZERO API keys, ZERO orders).

Zero-dependency pure Python stdlib runner implementing the exact frozen RSI-R36/R37 formulas:
  - Universe: 8 liquid Bybit linear USDT perpetual majors
      BTCUSDT, ETHUSDT, SOLUSDT, BNBUSDT, XRPUSDT, DOGEUSDT, ADAUSDT, AVAXUSDT
  - Signal (strictly causal on completed 1h candles):
      * Annualized 168h realized volatility: sigma_ann = sqrt(mean(r_1h^2 over last 168h) * 8760)
      * Multi-horizon vol-scaled trend score:
          score = 0.15*tanh(r24/s24) + 0.25*tanh(r72/s72) + 0.30*tanh(r168/s168) + 0.30*tanh(r336/s336)
          where s_H = max(sigma_ann * sqrt(H / 8760), 1e-4)
      * Book 0 (F1_TSMOM_Majors_MultiTF): raw = score * (0.20 / max(sigma_ann, 0.15)) / sqrt(n_valid)
      * Book 1 (F5_TSMOM_LongOnly_Cash):  same with score = max(score, 0.0)
      * Gross leverage strictly capped <= 1.0x; deadband |w_target - w_cur| < 0.005 suppresses micro-churn
  - Cadence:
      * `tick` runs every 15 minutes (marks open positions to latest completed 1h candle & accrues
        all newly settled real Bybit 8h funding events).
      * Rebalances strictly once per 12h UTC boundary (00:00Z & 12:00Z) when a new 12h bucket closes.
      * Tracks BOTH realistic VIP0 Maker (4bp RT = 2bp/way) and VIP0 Taker (11bp RT = 5.5bp/way) NAV.
"""
import argparse
from bisect import bisect_right
import hashlib
import json
import math
import os
import resource
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

SCHEMA_VERSION = "monday.r36_tsmom_shadow_status.v1"
SERVICE_NAME = "monday-r36-tsmom-shadow"
STUDY_ID = "gov:study:lowfreq-4h-72h-directional-carry-202612"
SEALED_REVIEW_ID = "gov:study:sealed-holdout-dual-engine-final-202612"
MODE = "SHADOW_ONLY_ZERO_REAL_MONEY"

MAJORS_8 = (
    "BTCUSDT",
    "ETHUSDT",
    "SOLUSDT",
    "BNBUSDT",
    "XRPUSDT",
    "DOGEUSDT",
    "ADAUSDT",
    "AVAXUSDT",
)

INITIAL_NAV_USD = 1000.0
REBAL_HOURS = 12
TARGET_VOL_ANN = 0.20
VOL_FLOOR_ANN = 0.15
VOL_MIN_VALID = 0.05
DEADBAND_WEIGHT = 0.005
ONEWAY_FEE_MAKER = 0.0002   # 4.0 bp RT
ONEWAY_FEE_TAKER = 0.00055  # 11.0 bp RT
HORIZONS = ((24, 0.15), (72, 0.25), (168, 0.30), (336, 0.30))
MIN_CLOSED_BARS = 340       # >= 337 bars required for 336h log return

BYBIT_BASE_URL = os.environ.get("BYBIT_PUBLIC_REST_URL", "https://api.bybit.com")
USER_AGENT = "monday-r36-tsmom-shadow/1.0"


def utc_now_iso(now_ms: int | None = None) -> str:
    ms = int(time.time() * 1000) if now_ms is None else int(now_ms)
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def http_get_json(url: str, timeout_s: float = 12.0, retries: int = 3) -> dict:
    last_err = None
    for attempt in range(retries):
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            if data.get("retCode") != 0:
                raise RuntimeError(f"Bybit API error retCode={data.get('retCode')} msg={data.get('retMsg')}")
            return data
        except Exception as exc:
            last_err = exc
            if attempt + 1 < retries:
                time.sleep(1.0 * (attempt + 1))
    raise RuntimeError(f"GET {url} failed after {retries} attempts: {last_err}")


def fetch_closed_1h_klines(symbol: str, now_ms: int, need_bars: int = 380) -> list[tuple[int, float]]:
    """Fetch strictly COMPLETED 1h klines [(open_ms, close_px), ...] sorted ascending by open_ms."""
    collected: dict[int, float] = {}
    end_ms = now_ms
    # Two paginated requests of limit=200 cover 400 hours
    for _ in range(3):
        qs = urllib.parse.urlencode({
            "category": "linear",
            "symbol": symbol,
            "interval": "60",
            "limit": "200",
            "end": str(end_ms),
        })
        payload = http_get_json(f"{BYBIT_BASE_URL}/v5/market/kline?{qs}")
        rows = (payload.get("result") or {}).get("list") or []
        if not rows:
            break
        min_ts = None
        for r in rows:
            open_ms = int(r[0])
            close_px = float(r[4])
            if min_ts is None or open_ms < min_ts:
                min_ts = open_ms
            # Strict causality: accept ONLY completed hourly bars (open_ms + 1h <= now_ms)
            if open_ms + 3_600_000 <= now_ms and math.isfinite(close_px) and close_px > 0.0:
                collected[open_ms] = close_px
        if len(collected) >= need_bars or min_ts is None:
            break
        end_ms = min_ts - 1
    bars = sorted(collected.items(), key=lambda x: x[0])
    return bars[-need_bars:]


def fetch_recent_funding(symbol: str, since_ms: int = 0, page_limit: int = 200, max_pages: int = 10) -> list[tuple[int, float]]:
    """Fetch settled Bybit funding events [(ts_ms, rate_decimal), ...] ascending, paginating back to since_ms."""
    collected: dict[int, float] = {}
    end_ms: int | None = None
    covered = (since_ms <= 0)
    for _ in range(max_pages):
        params = {
            "category": "linear",
            "symbol": symbol,
            "limit": str(page_limit),
        }
        if end_ms is not None:
            params["endTime"] = str(end_ms)
        qs = urllib.parse.urlencode(params)
        payload = http_get_json(f"{BYBIT_BASE_URL}/v5/market/funding/history?{qs}")
        rows = (payload.get("result") or {}).get("list") or []
        if not rows:
            covered = True
            break
        earliest_ts = None
        for r in rows:
            try:
                ts_ms = int(r["fundingRateTimestamp"])
                rate = float(r["fundingRate"])
                if math.isfinite(rate):
                    collected[ts_ms] = rate
                    if earliest_ts is None or ts_ms < earliest_ts:
                        earliest_ts = ts_ms
            except (KeyError, TypeError, ValueError):
                continue
        if earliest_ts is None:
            break
        if since_ms <= 0 or earliest_ts <= since_ms or len(rows) < page_limit:
            covered = True
            break
        end_ms = earliest_ts - 1
    if since_ms > 0 and not covered:
        raise RuntimeError(f"Funding history for {symbol} did not reach persisted cursor {since_ms} within {max_pages} pages")
    return sorted(collected.items(), key=lambda x: x[0])


def align_bars_to_common_endpoint(
    bars_by_sym: dict[str, list[tuple[int, float]]],
) -> tuple[int, dict[str, list[float]], dict[str, float], dict[str, list[tuple[int, float]]]]:
    """Align all 8 symbols strictly to the latest completed bar open_ms present across ALL symbols."""
    if not all(bars_by_sym.get(s) for s in MAJORS_8):
        return 0, {}, {}, {}
    common_open_ms = min(bars_by_sym[s][-1][0] for s in MAJORS_8)
    closes_by_sym: dict[str, list[float]] = {}
    latest_prices: dict[str, float] = {}
    bar_end_prices_by_sym: dict[str, list[tuple[int, float]]] = {}
    for sym in MAJORS_8:
        trunc = [(ts, px) for ts, px in bars_by_sym[sym] if ts <= common_open_ms]
        if not trunc or trunc[-1][0] != common_open_ms:
            return 0, {}, {}, {}
        closes_by_sym[sym] = [px for _, px in trunc]
        latest_prices[sym] = trunc[-1][1]
        bar_end_prices_by_sym[sym] = [(ts + 3_600_000, px) for ts, px in trunc]
    return common_open_ms + 3_600_000, closes_by_sym, latest_prices, bar_end_prices_by_sym


def lookup_settlement_price(
    bar_end_prices: list[tuple[int, float]] | None,
    settlement_ts_ms: int,
    fallback_px: float,
) -> float:
    """Lookup historical completed-bar close price at or immediately preceding funding settlement timestamp."""
    if not bar_end_prices:
        return fallback_px
    ts_list = [x[0] for x in bar_end_prices]
    idx = bisect_right(ts_list, settlement_ts_ms) - 1
    if idx >= 0:
        return float(bar_end_prices[idx][1])
    return float(bar_end_prices[0][1])


def compute_symbol_tsmom_signal(closes: list[float]) -> tuple[float | None, float | None]:
    """Compute exact RSI-R36 causal annualized 168h vol and multi-horizon trend score in [-1, 1].

    `closes` is an ascending list of strictly completed 1h close prices (last element = bar t-1).
    Returns `(score, vol_ann)` or `(None, None)` if insufficient valid history.
    """
    n = len(closes)
    if n < 337:
        return None, None
    # Verify last 337 closes are strictly positive & finite
    tail = closes[-337:]
    if any((not math.isfinite(p) or p <= 0.0) for p in tail):
        return None, None

    log_c = [math.log(p) for p in tail]
    # Annualized realized vol over last 168 hourly log-returns (exact match to run_r36 rolling_mean_causal(r^2, 168))
    r2_sum = 0.0
    for i in range(len(log_c) - 168, len(log_c)):
        d = log_c[i] - log_c[i - 1]
        r2_sum += d * d
    mean_r2 = r2_sum / 168.0
    vol_ann = math.sqrt(max(mean_r2, 1e-12) * 8760.0)
    if not math.isfinite(vol_ann) or vol_ann <= VOL_MIN_VALID:
        return None, None

    score = 0.0
    for h_bars, h_w in HORIZONS:
        ret_h = log_c[-1] - log_c[-1 - h_bars]
        denom = max(vol_ann * math.sqrt(h_bars / 8760.0), 1e-4)
        score += h_w * math.tanh(ret_h / denom)
    return float(score), float(vol_ann)


def compute_target_weights(
    closes_by_sym: dict[str, list[float]],
    current_weights: dict[str, float],
    long_only: bool = False,
) -> tuple[dict[str, float], dict[str, dict]]:
    """Exact bit-for-bit RSI-R36 target portfolio weight allocator (<= 1.0x gross + deadband)."""
    diagnostics: dict[str, dict] = {}
    valid_syms: list[str] = []
    scores: dict[str, float] = {}
    vols: dict[str, float] = {}

    for sym in MAJORS_8:
        sc, va = compute_symbol_tsmom_signal(closes_by_sym.get(sym) or [])
        if sc is not None and va is not None:
            sc_eff = max(sc, 0.0) if long_only else sc
            valid_syms.append(sym)
            scores[sym] = sc_eff
            vols[sym] = va
            diagnostics[sym] = {"score": round(sc_eff, 6), "vol_ann": round(va, 6), "valid": True}
        else:
            diagnostics[sym] = {"score": None, "vol_ann": None, "valid": False}

    n_valid = max(1, len(valid_syms))
    raw_target: dict[str, float] = {}
    for sym in MAJORS_8:
        if sym in scores:
            raw_target[sym] = scores[sym] * (TARGET_VOL_ANN / max(vols[sym], VOL_FLOOR_ANN)) / math.sqrt(n_valid)
        else:
            raw_target[sym] = 0.0

    gross = sum(abs(v) for v in raw_target.values())
    if gross > 1.0:
        raw_target = {k: v / gross for k, v in raw_target.items()}

    new_weights: dict[str, float] = {}
    for sym in MAJORS_8:
        prev_w = float(current_weights.get(sym, 0.0))
        tgt_w = float(raw_target[sym])
        new_weights[sym] = prev_w if abs(tgt_w - prev_w) < DEADBAND_WEIGHT else tgt_w

    # Re-enforce hard <= 1.0x gross invariant after deadband preservation
    gross_final = sum(abs(v) for v in new_weights.values())
    if gross_final > 1.0:
        new_weights = {k: v / gross_final for k, v in new_weights.items()}

    return new_weights, diagnostics


def run_self_parity_check() -> float:
    """Deterministic self-check proving compute_target_weights matches exact R36 analytical reference."""
    # Geometric 1h trend: +0.001 log-return/bar -> vol_ann = sqrt(1e-6 * 8760) = 0.0935948716543807
    # r_H = 0.001 * H; denom_H = vol_ann * sqrt(H / 8760) = 0.001 * sqrt(H); ret/denom = sqrt(H)
    closes_up = [100.0 * math.exp(0.001 * i) for i in range(340)]
    sc, va = compute_symbol_tsmom_signal(closes_up)
    assert sc is not None and va is not None
    expected_va = math.sqrt(1e-6 * 8760.0)
    expected_sc = sum(w * math.tanh(math.sqrt(h)) for h, w in HORIZONS)
    err = max(abs(va - expected_va), abs(sc - expected_sc))
    assert err < 1e-12, f"TSMOM parity check failed: err={err}"

    # Verify gross cap <= 1.0 and long_only clamp on downtrend
    closes_dn = [100.0 * math.exp(-0.001 * i) for i in range(340)]
    w_f1, _ = compute_target_weights({s: closes_dn for s in MAJORS_8}, {}, long_only=False)
    w_f5, _ = compute_target_weights({s: closes_dn for s in MAJORS_8}, {}, long_only=True)
    assert sum(abs(v) for v in w_f1.values()) <= 1.0 + 1e-12
    assert all(v == 0.0 for v in w_f5.values())
    return err


def init_book_state(book_key: str, long_only: bool, now_iso: str) -> dict:
    return {
        "book_key": book_key,
        "long_only": long_only,
        "started_at": now_iso,
        "equity_usd": INITIAL_NAV_USD,
        "equity_taker_usd": INITIAL_NAV_USD,
        "peak_equity_usd": INITIAL_NAV_USD,
        "peak_equity_taker_usd": INITIAL_NAV_USD,
        "max_dd_pct": 0.0,
        "max_dd_taker_pct": 0.0,
        "ret_pct": 0.0,
        "ret_taker_pct": 0.0,
        "weights": {s: 0.0 for s in MAJORS_8},
        "position_qty": {s: 0.0 for s in MAJORS_8},
        "position_qty_taker": {s: 0.0 for s in MAJORS_8},
        "last_mark_prices": {},
        "last_mark_bar_ms": 0,
        "last_rebalance_bucket": 0,
        "last_rebalance_at": None,
        "last_funding_ts_by_sym": {},
        "rebalance_count": 0,
        "trade_leg_count": 0,
        "cumulative_turnover": 0.0,
        "cumulative_price_pnl_usd": 0.0,
        "cumulative_funding_pnl_usd": 0.0,
        "cumulative_fee_maker_usd": 0.0,
        "cumulative_fee_taker_usd": 0.0,
        "gross_leverage": 0.0,
        "net_exposure": 0.0,
        "halted_reason": None,
    }


def apply_mark_funding_and_maybe_rebalance(
    book: dict,
    closes_by_sym: dict[str, list[float]],
    latest_prices: dict[str, float],
    latest_bar_end_ms: int,
    funding_by_sym: dict[str, list[tuple[int, float]]],
    now_iso: str,
    bar_end_prices_by_sym: dict[str, list[tuple[int, float]]] | None = None,
) -> dict | None:
    """Mark persistent position quantities to aligned 1h prices, accrue real funding, and rebalance on new 12h bucket."""
    eq = float(book["equity_usd"])
    eq_tk = float(book["equity_taker_usd"])
    prev_prices = book.get("last_mark_prices") or {}
    # Migrate/initialize signed coin quantities (path-independent PnL between 12h rebalances!)
    qty_mk = {s: float((book.get("position_qty") or {}).get(s, 0.0)) for s in MAJORS_8}
    qty_tk = {s: float((book.get("position_qty_taker") or {}).get(s, 0.0)) for s in MAJORS_8}

    # 1. Mark-to-market price PnL using fixed position quantities ONLY when aligned bar endpoint advances
    bar_advanced = latest_bar_end_ms > int(book.get("last_mark_bar_ms") or 0)
    if bar_advanced and prev_prices:
        pnl_usd = 0.0
        pnl_tk_usd = 0.0
        for sym in MAJORS_8:
            p0 = float(prev_prices.get(sym) or 0.0)
            p1 = float(latest_prices.get(sym) or 0.0)
            if p0 > 0.0 and p1 > 0.0:
                dp = p1 - p0
                pnl_usd += qty_mk[sym] * dp
                pnl_tk_usd += qty_tk[sym] * dp
        eq += pnl_usd
        eq_tk += pnl_tk_usd
        book["cumulative_price_pnl_usd"] = round(float(book["cumulative_price_pnl_usd"]) + pnl_usd, 6)

    # 2. Accrue strictly new real Bybit 8h funding settlements valued at each event's historical settlement price
    last_fts = book.setdefault("last_funding_ts_by_sym", {})
    if book["rebalance_count"] > 0:
        fpnl = 0.0
        fpnl_tk = 0.0
        for sym in MAJORS_8:
            prev_ts = int(last_fts.get(sym) or latest_bar_end_ms)
            events = funding_by_sym.get(sym) or []
            fallback_p = float(latest_prices.get(sym) or prev_prices.get(sym) or 0.0)
            hist_series = (bar_end_prices_by_sym or {}).get(sym)
            max_seen = prev_ts
            for fts, frate in events:
                if fts > prev_ts and fts <= latest_bar_end_ms:
                    settle_p = lookup_settlement_price(hist_series, fts, fallback_p)
                    # Long pays funding (-qty * price * frate), Short earns funding (-qty * price * frate)
                    if settle_p > 0.0:
                        fpnl += -qty_mk[sym] * settle_p * frate
                        fpnl_tk += -qty_tk[sym] * settle_p * frate
                    if fts > max_seen:
                        max_seen = fts
            last_fts[sym] = max_seen
        if fpnl != 0.0 or fpnl_tk != 0.0:
            eq += fpnl
            eq_tk += fpnl_tk
            book["cumulative_funding_pnl_usd"] = round(float(book["cumulative_funding_pnl_usd"]) + fpnl, 6)
    else:
        # Seed funding cursors on initial startup (>= latest_bar_end_ms) so historical funding is NEVER accrued
        for sym in MAJORS_8:
            events = funding_by_sym.get(sym) or []
            last_fts[sym] = max(latest_bar_end_ms, int(events[-1][0])) if events else latest_bar_end_ms

    eq = max(eq, 0.01)
    eq_tk = max(eq_tk, 0.01)

    # Compute current effective weights from persistent quantities & latest prices
    eff_weights = {
        s: (qty_mk[s] * float(latest_prices[s]) / eq) if (s in latest_prices and latest_prices[s] > 0.0) else 0.0
        for s in MAJORS_8
    }

    # 3. Check if a new 12h UTC boundary has closed (ONLY scheduled rebalances resize position quantities!)
    rebal_bucket = latest_bar_end_ms // (REBAL_HOURS * 3_600_000)
    rebal_event = None
    if rebal_bucket > int(book.get("last_rebalance_bucket") or 0):
        new_weights, diag = compute_target_weights(closes_by_sym, eff_weights, long_only=bool(book["long_only"]))
        new_qty_mk: dict[str, float] = {}
        new_qty_tk: dict[str, float] = {}
        turnover_mk_usd = 0.0
        turnover_tk_usd = 0.0
        changed_legs = 0
        # Compute target coin quantities, then enforce hard post-fee <= 1.0x gross cap even with deadband-preserved legs
        def _size_book_legs(eq_cur: float, qty_cur: dict[str, float], oneway_fee: float) -> tuple[dict[str, float], float, float]:
            est_turn = sum(abs(new_weights[s] - eff_weights[s]) for s in MAJORS_8)
            eq_avail = max(eq_cur - eq_cur * est_turn * oneway_fee, 0.01)
            q_new: dict[str, float] = {}
            for sym in MAJORS_8:
                px = float(latest_prices.get(sym) or 0.0)
                if px > 0.0:
                    if abs(new_weights[sym] - eff_weights[sym]) < 1e-12:
                        q_new[sym] = qty_cur[sym]
                    else:
                        q_new[sym] = (eq_avail * new_weights[sym]) / px
                else:
                    q_new[sym] = qty_cur[sym]
            # Final post-fee gross cap enforcement (converges in <= 2 steps when deadband legs keep gross > post-fee eq)
            for _ in range(3):
                turn_usd = sum(abs(q_new[s] - qty_cur[s]) * float(latest_prices.get(s) or 0.0) for s in MAJORS_8)
                fee_usd = turn_usd * oneway_fee
                eq_post = max(eq_cur - fee_usd, 0.01)
                gross_notional = sum(abs(q_new[s]) * float(latest_prices.get(s) or 0.0) for s in MAJORS_8)
                if gross_notional <= eq_post + 1e-9:
                    return q_new, turn_usd, fee_usd
                scale = (eq_post / gross_notional) * (1.0 - 1e-9)
                q_new = {s: q_new[s] * scale for s in MAJORS_8}
            turn_usd = sum(abs(q_new[s] - qty_cur[s]) * float(latest_prices.get(s) or 0.0) for s in MAJORS_8)
            return q_new, turn_usd, turn_usd * oneway_fee

        new_qty_mk, turnover_mk_usd, fee_mk = _size_book_legs(eq, qty_mk, ONEWAY_FEE_MAKER)
        new_qty_tk, turnover_tk_usd, fee_tk = _size_book_legs(eq_tk, qty_tk, ONEWAY_FEE_TAKER)
        changed_legs = sum(
            1 for s in MAJORS_8 if abs(new_qty_mk[s] - qty_mk[s]) * float(latest_prices.get(s) or 0.0) >= 1e-6
        )
        turnover_frac = turnover_mk_usd / max(eq, 1e-9)
        eq = max(eq - fee_mk, 0.01)
        eq_tk = max(eq_tk - fee_tk, 0.01)
        qty_mk = new_qty_mk
        qty_tk = new_qty_tk
        eff_weights = {
            s: (qty_mk[s] * float(latest_prices[s]) / eq) if (s in latest_prices and latest_prices[s] > 0.0) else 0.0
            for s in MAJORS_8
        }

        book["last_rebalance_bucket"] = int(rebal_bucket)
        book["last_rebalance_at"] = now_iso
        book["rebalance_count"] = int(book["rebalance_count"]) + 1
        book["trade_leg_count"] = int(book["trade_leg_count"]) + changed_legs
        book["cumulative_turnover"] = round(float(book["cumulative_turnover"]) + turnover_frac, 6)
        book["cumulative_fee_maker_usd"] = round(float(book["cumulative_fee_maker_usd"]) + fee_mk, 6)
        book["cumulative_fee_taker_usd"] = round(float(book["cumulative_fee_taker_usd"]) + fee_tk, 6)
        rebal_event = {
            "event": "rebalance",
            "book": book["book_key"],
            "timestamp": now_iso,
            "bar_end_ms": int(latest_bar_end_ms),
            "rebal_bucket": int(rebal_bucket),
            "turnover": round(turnover_frac, 6),
            "changed_legs": changed_legs,
            "fee_maker_usd": round(fee_mk, 6),
            "fee_taker_usd": round(fee_tk, 6),
            "equity_usd": round(eq, 4),
            "equity_taker_usd": round(eq_tk, 4),
            "weights": {s: round(float(eff_weights[s]), 6) for s in MAJORS_8},
            "position_qty": {s: round(float(qty_mk[s]), 8) for s in MAJORS_8},
            "prices": {s: latest_prices.get(s) for s in MAJORS_8},
            "signals": diag,
        }

    # 4. Update mark state ONLY when bar advanced or on initial baseline seed
    if bar_advanced or not prev_prices:
        book["last_mark_prices"] = {s: latest_prices[s] for s in MAJORS_8 if s in latest_prices}
        book["last_mark_bar_ms"] = int(latest_bar_end_ms)

    book["position_qty"] = {s: round(float(qty_mk[s]), 10) for s in MAJORS_8}
    book["position_qty_taker"] = {s: round(float(qty_tk[s]), 10) for s in MAJORS_8}
    book["weights"] = {s: round(float(eff_weights[s]), 6) for s in MAJORS_8}
    book["equity_usd"] = round(eq, 4)
    book["equity_taker_usd"] = round(eq_tk, 4)
    book["peak_equity_usd"] = round(max(float(book["peak_equity_usd"]), eq), 4)
    book["peak_equity_taker_usd"] = round(max(float(book["peak_equity_taker_usd"]), eq_tk), 4)
    dd = (book["peak_equity_usd"] - eq) / max(book["peak_equity_usd"], 1e-9) * 100.0
    dd_tk = (book["peak_equity_taker_usd"] - eq_tk) / max(book["peak_equity_taker_usd"], 1e-9) * 100.0
    book["max_dd_pct"] = round(max(float(book["max_dd_pct"]), dd), 4)
    book["max_dd_taker_pct"] = round(max(float(book["max_dd_taker_pct"]), dd_tk), 4)
    book["ret_pct"] = round((eq - INITIAL_NAV_USD) / INITIAL_NAV_USD * 100.0, 4)
    book["ret_taker_pct"] = round((eq_tk - INITIAL_NAV_USD) / INITIAL_NAV_USD * 100.0, 4)
    book["gross_leverage"] = round(sum(abs(v) for v in eff_weights.values()), 6)
    book["net_exposure"] = round(sum(eff_weights.values()), 6)
    return rebal_event


def load_or_init_state(state_path: Path, now_iso: str) -> dict:
    if state_path.exists():
        data = json.loads(state_path.read_text(encoding="utf-8"))
        if data.get("schema") == SCHEMA_VERSION and isinstance(data.get("books"), dict):
            return data
    return {
        "schema": SCHEMA_VERSION,
        "service": SERVICE_NAME,
        "study_id": STUDY_ID,
        "sealed_review_id": SEALED_REVIEW_ID,
        "mode": MODE,
        "started_at": now_iso,
        "updated_at": now_iso,
        "tick_count": 0,
        "universe": list(MAJORS_8),
        "rebal_hours": REBAL_HOURS,
        "target_vol_ann": TARGET_VOL_ANN,
        "deadband_weight": DEADBAND_WEIGHT,
        "books": {
            "book0_r36_tsmom_f1_majors": init_book_state("book0_r36_tsmom_f1_majors", False, now_iso),
            "book1_r36_tsmom_f5_long_cash": init_book_state("book1_r36_tsmom_f5_long_cash", True, now_iso),
        },
    }


def atomic_write_json(path: Path, payload: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def run_tick(state_dir: Path) -> dict:
    parity_err = run_self_parity_check()
    now_ms = int(time.time() * 1000)
    now_iso = utc_now_iso(now_ms)
    status_path = state_dir / "status.json"
    journal_path = state_dir / "rebalances.jsonl"

    state = load_or_init_state(status_path, now_iso)
    bars_by_sym: dict[str, list[tuple[int, float]]] = {}
    funding_by_sym: dict[str, list[tuple[int, float]]] = {}
    fetch_errors: list[str] = []

    for sym in MAJORS_8:
        # Find earliest persisted funding cursor across active books so backfill never skips unpaid settlements
        cursors = [
            int((bk.get("last_funding_ts_by_sym") or {}).get(sym) or 0)
            for bk in state["books"].values()
            if int(bk.get("rebalance_count") or 0) > 0
        ]
        since_ms = min((c for c in cursors if c > 0), default=0)
        try:
            bars_by_sym[sym] = fetch_closed_1h_klines(sym, now_ms, need_bars=380)
            funding_by_sym[sym] = fetch_recent_funding(sym, since_ms=since_ms)
        except Exception as exc:
            fetch_errors.append(f"{sym}: {exc}")
            bars_by_sym[sym] = []

    latest_bar_end_ms, closes_by_sym, latest_prices, bar_end_prices_by_sym = align_bars_to_common_endpoint(bars_by_sym)
    bar_counts = {s: len(closes_by_sym.get(s) or []) for s in MAJORS_8}
    valid_syms = sum(1 for c in bar_counts.values() if c >= MIN_CLOSED_BARS)
    min_bars = min(bar_counts.values()) if bar_counts else 0
    feed_healthy = (len(fetch_errors) == 0) and (valid_syms == len(MAJORS_8)) and (latest_bar_end_ms > 0)
    armed = feed_healthy and (min_bars >= MIN_CLOSED_BARS)

    rebal_events = []
    if armed:
        for book_key in ("book0_r36_tsmom_f1_majors", "book1_r36_tsmom_f5_long_cash"):
            ev = apply_mark_funding_and_maybe_rebalance(
                state["books"][book_key],
                closes_by_sym,
                latest_prices,
                latest_bar_end_ms,
                funding_by_sym,
                now_iso,
                bar_end_prices_by_sym=bar_end_prices_by_sym,
            )
            if ev is not None:
                rebal_events.append(ev)

    if rebal_events:
        journal_path.parent.mkdir(parents=True, exist_ok=True)
        with journal_path.open("a", encoding="utf-8") as f:
            for ev in rebal_events:
                f.write(json.dumps(ev, sort_keys=True) + "\n")

    rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_mb = round(rss_kb / (1024.0 * 1024.0 if sys.platform == "darwin" else 1024.0), 2)

    state["updated_at"] = now_iso
    state["tick_count"] = int(state.get("tick_count") or 0) + 1
    state["parity_proof_max_abs_err"] = parity_err
    state["rss_mb"] = rss_mb
    state["feed_health"] = {
        "bybit_rest_ok": len(fetch_errors) == 0,
        "valid_syms": valid_syms,
        "total_syms": len(MAJORS_8),
        "min_bars_ready": min_bars,
        "latest_closed_bar_utc": utc_now_iso(latest_bar_end_ms) if latest_bar_end_ms else None,
        "bar_lag_sec": round((now_ms - latest_bar_end_ms) / 1000.0, 1) if latest_bar_end_ms else 999999.0,
        "armed": armed,
        "errors": fetch_errors[:8],
    }

    atomic_write_json(status_path, state)
    return {
        "ok": True,
        "updated_at": now_iso,
        "armed": armed,
        "valid_syms": valid_syms,
        "min_bars_ready": min_bars,
        "rebalances_emitted": len(rebal_events),
        "books": {
            k: {
                "equity_usd": v["equity_usd"],
                "ret_pct": v["ret_pct"],
                "gross_leverage": v["gross_leverage"],
                "net_exposure": v["net_exposure"],
                "rebalance_count": v["rebalance_count"],
            }
            for k, v in state["books"].items()
        },
    }


def main():
    parser = argparse.ArgumentParser(description="Monday RSI-R36 TSMOM Majors Read-Only Shadow Runner")
    parser.add_argument("command", choices=["tick", "self-test"], default="tick", nargs="?")
    parser.add_argument("--state-dir", default=os.environ.get("MONDAY_R36_STATE_DIR", "/var/lib/monday-r36-tsmom-shadow"))
    args = parser.parse_args()

    if args.command == "self-test":
        err = run_self_parity_check()
        print(json.dumps({"ok": True, "parity_max_abs_err": err}))
        return

    res = run_tick(Path(args.state_dir))
    print(json.dumps(res, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
