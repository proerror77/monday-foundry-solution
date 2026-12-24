#!/usr/bin/env python3
"""RSI-R31 Live Read-Only 6-Book Regime-Conditioned Sizing A/B Shadow Engine.

Study: gov:study:sync-flush-liquidity-gate-202612 (Concluded on Dec 8-15 sealed holdout)
Directive: gov:dir:deep-wick-sync-liquidity-fee-vs-isolated-knife

Runs 6 synchronized live shadow books on ONE shared Bybit V5 Public WebSocket + REST feed
using the exact frozen live production `Strategy B v2` pooled multi-depth LightGBM model
(`strategy_b_gbdt_v2.json`, SHA-256 `409dbab56900...`, Pure-NumPy evaluator verified to
0.000e+00 max abs error vs golden vectors — ZERO LightGBM native runtime dependency, ZERO
private keys, ZERO real orders, ZERO modification to `bybit-strategy-b-paper.service`).

Synchronized 6-Book A/B Design (all <= 1.0x gross leverage, $1000 reference, max_concurrent=4):
  - book0_ctrl_sb_200bp_1x           : Control — exact live prod 200bp, uniform 1.0x slot
  - book1_r31_200bp_p4_sync1_other05 : R31 200bp Winner — 1.0x broad_sync, 0.5x partial/isolated
  - book2_ctrl_sb_comb_120_200_1x    : Control — pooled {120, 200}bp, uniform 1.0x slot
  - book3_r31_comb_p7_deep_iso025    : R31 Phase 3 Candidate P7 — {120,200}bp at 1.0x sync / 0.5x partial;
                                       200bp-only at 0.25x isolated (100% inside {120,200} support)
  - book4_r31_comb_p2_soft           : R31 Sealed-Holdout Winner P2 — {120,200}bp continuous soft sizing
                                       (1.0x broad_sync / 0.5x partial_sync / 0.25x isolated; 0 signals dropped)
  - book5_r31_comb_p6_depth_route    : R31 Sealed-Holdout #1 Champion P6 — 120bp ONLY in broad_sync (1.0x),
                                       200bp-only in partial_sync (0.5x) and isolated (0.25x)
"""
import asyncio
import datetime
import hashlib
import json
import math
import os
import resource
import sys
import time
from collections import defaultdict, deque
from pathlib import Path

import numpy as np
import requests
import websockets

PINNED_STRATEGY_B_V2_SHA256 = "409dbab56900f6d5d5ff0d982baedb0107f7ce83a64da2bc2a9b85aa91cd01da"
FEE_MAKER_BPS = 2.0
FEE_TAKER_BPS = 5.5
LATENCY_MS = 250
TTL_MS = 60 * 60 * 1000
WARMUP_BARS = 1500
MIN_BARS_REQUIRED = 1445
RING_LEN = 1600
MAX_BBO_AGE_MS = 60_000
DAILY_KILL_PCT = -5.0
MAX_DD_KILL_PCT = 15.0

BOOK_SPECS = {
    "book0_ctrl_sb_200bp_1x": {
        "depths": (200.0,),
        "slot_mult": {"1_isolated": 1.00, "2_partial_sync": 1.00, "3_broad_sync": 1.00},
        "min_depth_by_regime": {},
        "role": "control_200bp_uniform",
    },
    "book1_r31_200bp_p4_sync1_other05": {
        "depths": (200.0,),
        "slot_mult": {"1_isolated": 0.50, "2_partial_sync": 0.50, "3_broad_sync": 1.00},
        "min_depth_by_regime": {},
        "role": "r31_200bp_p4_winner",
    },
    "book2_ctrl_sb_comb_120_200_1x": {
        "depths": (200.0, 120.0),
        "slot_mult": {"1_isolated": 1.00, "2_partial_sync": 1.00, "3_broad_sync": 1.00},
        "min_depth_by_regime": {},
        "role": "control_combined_uniform",
    },
    "book3_r31_comb_p7_deep_iso025": {
        "depths": (200.0, 120.0),
        "slot_mult": {"1_isolated": 0.25, "2_partial_sync": 0.50, "3_broad_sync": 1.00},
        "min_depth_by_regime": {"1_isolated": 200.0},
        "role": "r31_phase3_champion_p7",
    },
    "book4_r31_comb_p2_soft": {
        "depths": (200.0, 120.0),
        "slot_mult": {"1_isolated": 0.25, "2_partial_sync": 0.50, "3_broad_sync": 1.00},
        "min_depth_by_regime": {},
        "role": "r31_sealed_winner_p2_soft",
    },
    "book5_r31_comb_p6_depth_route": {
        "depths": (200.0, 120.0),
        "slot_mult": {"1_isolated": 0.25, "2_partial_sync": 0.50, "3_broad_sync": 1.00},
        "min_depth_by_regime": {"1_isolated": 200.0, "2_partial_sync": 200.0},
        "role": "r31_sealed_winner_p6_depth_route",
    },
}


def utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def parse_lgbm_model(model_str: str):
    """Parse LightGBM text booster string into pure-Python tree dicts (zero C++/libgomp dependency)."""
    trees, cur, objective = [], None, ""
    for line in model_str.splitlines():
        if line.startswith("objective="):
            objective = line.split("=", 1)[1].strip()
        elif line.startswith("Tree="):
            if cur is not None:
                trees.append(cur)
            cur = {}
        elif cur is not None and "=" in line:
            k, v = line.split("=", 1)
            if k in ("split_feature", "left_child", "right_child", "decision_type"):
                cur[k] = [int(x) for x in v.strip().split()] if v.strip() else []
            elif k in ("threshold", "leaf_value"):
                cur[k] = [float(x) for x in v.strip().split()] if v.strip() else []
    if cur is not None:
        trees.append(cur)
    return objective, trees


def eval_lgbm_batch(objective: str, trees: list, X: np.ndarray) -> np.ndarray:
    """Bit-exact Pure-NumPy LightGBM batch predictor (0.000e+00 max error vs Strategy B v2 golden vectors)."""
    n = X.shape[0]
    raw = np.zeros(n, dtype=np.float64)
    for tr in trees:
        sf = tr.get("split_feature", [])
        if not sf:
            raw += tr["leaf_value"][0]
            continue
        th = tr["threshold"]
        lc = tr["left_child"]
        rc = tr["right_child"]
        lv = tr["leaf_value"]
        dt = tr["decision_type"]
        for i in range(n):
            node = 0
            while node >= 0:
                val = float(X[i, sf[node]])
                go_left = bool(dt[node] & 2) if math.isnan(val) else (val <= th[node])
                node = lc[node] if go_left else rc[node]
            raw[i] += lv[~node]
    return (1.0 / (1.0 + np.exp(-raw))) if "binary" in objective else raw


def classify_causal_regime(btc_r60: float, cs_med60: float, cs_fdown60_50: float, cs_ndown60_100: int) -> str:
    """Strictly causal (<= t-1) RSI-R31 3-regime classification."""
    pre_isolated = (btc_r60 > 0.0) and (cs_med60 > -20.0) and (cs_ndown60_100 <= 2)
    pre_broad_sync = (
        (cs_fdown60_50 >= 0.50)
        or (btc_r60 <= -50.0)
        or (cs_med60 <= -60.0)
        or (cs_ndown60_100 >= 8)
    )
    if pre_isolated:
        return "1_isolated"
    if pre_broad_sync:
        return "3_broad_sync"
    return "2_partial_sync"


class PureNumpyStrategyBV2Scorer:
    """Frozen Strategy B v2 Pure-NumPy LightGBM ensemble with SHA-256 pinning and rolling causal q50."""

    def __init__(self, model_path: Path, expected_sha: str = PINNED_STRATEGY_B_V2_SHA256, parity_spec_path: Path = None):
        got_sha = sha256_file(model_path)
        if expected_sha and got_sha != expected_sha:
            raise RuntimeError(f"Strategy B v2 model SHA-256 mismatch: got {got_sha} expected {expected_sha}")
        self.sha256 = got_sha
        bundle = json.loads(model_path.read_text())
        self.model_id = str(bundle["model_id"])
        self.symbols = list(bundle["symbols"])
        self.feature_names = list(bundle["feature_names"])
        self.policy = dict(bundle["policy"])
        pm = bundle["pooled_model"]
        self.m_std = parse_lgbm_model(pm["lgbm_clf_std_model"])
        self.m_et = parse_lgbm_model(pm["lgbm_clf_et_model"])
        self.m_hub = parse_lgbm_model(pm["lgbm_reg_huber_model"])

        self.rolling_window = int(self.policy.get("rolling_window", 200))
        self.rolling_q = float(self.policy.get("rolling_q", 0.50))
        self.score_buffers = {
            k: deque([float(x) for x in v[-self.rolling_window:]], maxlen=self.rolling_window)
            for k, v in bundle.get("rolling_seed_scores", {}).items()
        }
        self.parity_max_err = None
        if parity_spec_path is not None and parity_spec_path.exists():
            spec = json.loads(parity_spec_path.read_text())
            gvs = spec.get("golden_vectors") or []
            if gvs:
                Xg = np.array([g["input_f32_51"] for g in gvs], dtype=np.float64)
                exp = np.array([g["ensemble_score"] for g in gvs], dtype=np.float64)
                got = self.score_batch(Xg)
                self.parity_max_err = float(np.max(np.abs(got - exp)))
                if self.parity_max_err > 1e-6:
                    raise RuntimeError(f"Strategy B v2 golden-vector parity failed: max_err={self.parity_max_err:.3e}")

    def score_batch(self, X_51: np.ndarray) -> np.ndarray:
        p1 = eval_lgbm_batch(*self.m_std, X_51)
        p2 = eval_lgbm_batch(*self.m_et, X_51)
        r1 = 0.5 + 0.5 * np.tanh(eval_lgbm_batch(*self.m_hub, X_51) / 100.0)
        return (p1 + p2 + r1) / 3.0

    def current_threshold(self, sleeve_key: str) -> float:
        buf = self.score_buffers.get(sleeve_key)
        if buf and len(buf) >= 20:
            return float(np.quantile(list(buf), self.rolling_q))
        return 0.5

    def record_candidate_score(self, sleeve_key: str, score: float):
        buf = self.score_buffers.setdefault(sleeve_key, deque(maxlen=self.rolling_window))
        buf.append(float(score))


class R31ShadowBook:
    """One isolated Strategy B v2 shadow book applying regime-conditioned slot sizing & in-support depth routing."""

    def __init__(
        self,
        name: str,
        spec: dict,
        symbols: list,
        max_concurrent: int = 4,
        catastrophic_sl_bps: float = 800.0,
        initial_usd: float = 1000.0,
        started_at: str = None,
    ):
        self.name = name
        self.depths = tuple(float(d) for d in spec["depths"])
        self.slot_mult = {k: float(v) for k, v in spec["slot_mult"].items()}
        self.min_depth_by_regime = {k: float(v) for k, v in spec.get("min_depth_by_regime", {}).items()}
        self.role = str(spec.get("role", "shadow"))
        self.symbols = list(symbols)
        self.sym_idx = {s: i for i, s in enumerate(self.symbols)}
        self.ns = len(self.symbols)
        self.max_concurrent = int(max_concurrent)
        self.catastrophic_sl_bps = float(catastrophic_sl_bps)
        self.initial_usd = float(initial_usd)
        self.started_at = started_at or utc_now_iso()

        self.equity_usd = float(initial_usd)
        self.peak_usd = float(initial_usd)
        self.max_dd_pct = 0.0
        self.day_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
        self.day_start_usd = float(initial_usd)
        self.halted_reason = None

        self.armed_quotes = {i: [] for i in range(self.ns)}
        self.open_positions = {}  # s -> dict
        self.closed_trades = []
        self.signals_seen = 0
        self.quotes_armed_total = 0

    def _roll_daily_baseline(self, now_ms: int):
        cur_day = datetime.datetime.fromtimestamp(now_ms / 1000.0, tz=datetime.timezone.utc).strftime("%Y-%m-%d")
        if cur_day != self.day_utc:
            self.day_utc = cur_day
            self.day_start_usd = self.equity_usd
            if self.halted_reason and self.halted_reason.startswith("DAILY_KILL"):
                self.halted_reason = None

    def _check_risk_halts(self, now_ms: int):
        self._roll_daily_baseline(now_ms)
        day_pnl_pct = 100.0 * (self.equity_usd / max(self.day_start_usd, 1.0) - 1.0)
        dd_pct = 100.0 * (self.peak_usd - self.equity_usd) / max(self.peak_usd, 1.0)
        if dd_pct >= MAX_DD_KILL_PCT:
            self.halted_reason = f"EMERGENCY_MAX_DD_{dd_pct:.2f}pct"
        elif day_pnl_pct <= DAILY_KILL_PCT:
            self.halted_reason = f"DAILY_KILL_{day_pnl_pct:.2f}pct"

    def requote(
        self,
        now_ms: int,
        regime: str,
        regime_ctx: dict,
        cb_active: bool,
        scores_by_depth: dict,
        thr_by_depth: dict,
        bid1: np.ndarray,
        ask1: np.ndarray,
        valid_bbo: np.ndarray,
    ) -> int:
        self._check_risk_halts(now_ms)
        for s in range(self.ns):
            for q in self.armed_quotes[s]:
                if q["cancel_at_ms"] is None:
                    q["cancel_at_ms"] = now_ms + LATENCY_MS

        if self.halted_reason or cb_active:
            return 0

        mult = float(self.slot_mult.get(regime, 1.0))
        if mult <= 0.0:
            return 0
        min_d = float(self.min_depth_by_regime.get(regime, 0.0))

        n_new = 0
        for depth_bps in self.depths:
            if depth_bps < min_d:
                continue
            scores = scores_by_depth.get(depth_bps)
            thr = thr_by_depth.get(depth_bps)
            if scores is None or thr is None:
                continue
            skey = f"bps_{int(depth_bps)}__long_only"
            df = depth_bps * 1e-4
            for s in range(self.ns):
                if s in self.open_positions or not valid_bbo[s]:
                    continue
                sc = float(scores[s])
                if sc < thr:
                    continue
                self.signals_seen += 1
                mid = 0.5 * (float(bid1[s]) + float(ask1[s]))
                bid_px = mid * (1.0 - df)
                self.armed_quotes[s].append({
                    "sleeve": skey,
                    "depth_bps": depth_bps,
                    "bid_px": bid_px,
                    "anchor_mid": mid,
                    "score": sc,
                    "thr": float(thr),
                    "regime": regime,
                    "regime_ctx": dict(regime_ctx),
                    "slot_mult": mult,
                    "active_from_ms": now_ms + LATENCY_MS,
                    "cancel_at_ms": None,
                })
                n_new += 1
                self.quotes_armed_total += 1
        return n_new

    def on_public_trade(self, s: int, rx_ms: int, px: float, bid1_s: float) -> list:
        events = []
        pos = self.open_positions.get(s)
        if pos is not None:
            # 1. Wide catastrophic stop (-800bp default) checked BEFORE TP
            if self.catastrophic_sl_bps > 0 and px <= pos["sl_px"]:
                ex_px = min(bid1_s, pos["sl_px"]) if (np.isfinite(bid1_s) and bid1_s > 0) else pos["sl_px"]
                events.append(self._close_position(s, rx_ms, ex_px, reason="CATASTROPHIC_SL", half_spread_bps=0.0))
                return events
            # 2. Passive TP (strict trade-through px > tp_px after 250ms placement latency)
            if rx_ms >= pos["tp_active_ms"] and px > pos["tp_px"]:
                events.append(self._close_position(s, rx_ms, pos["tp_px"], reason="TP_PASSIVE", half_spread_bps=0.0))
                return events

        qs = self.armed_quotes[s]
        if not qs:
            return events
        alive = [q for q in qs if q["cancel_at_ms"] is None or rx_ms < q["cancel_at_ms"]]
        self.armed_quotes[s] = alive
        if not alive or s in self.open_positions or len(self.open_positions) >= self.max_concurrent:
            return events

        # Prefer deeper bid first (200bp > 120bp), then higher score
        for q in sorted(alive, key=lambda x: (-x["depth_bps"], -x["score"])):
            if rx_ms >= q["active_from_ms"] and px < q["bid_px"]:
                events.append(self._open_position(s, rx_ms, q, px))
                self.armed_quotes[s] = []
                break
        return events

    def _open_position(self, s: int, rx_ms: int, q: dict, trigger_px: float) -> dict:
        mult = float(q["slot_mult"])
        notional = (self.equity_usd / float(self.max_concurrent)) * mult
        fill_px = float(q["bid_px"])
        base_qty = notional / max(fill_px, 1e-12)
        sl_px = fill_px * (1.0 - self.catastrophic_sl_bps * 1e-4) if self.catastrophic_sl_bps > 0 else 0.0
        pos = {
            "symbol": self.symbols[s],
            "sym_idx": s,
            "sleeve": q["sleeve"],
            "depth_bps": float(q["depth_bps"]),
            "regime": q["regime"],
            "regime_ctx": q["regime_ctx"],
            "slot_mult": mult,
            "score": float(q["score"]),
            "thr": float(q["thr"]),
            "entry_ms": int(rx_ms),
            "entry_utc": utc_now_iso(),
            "fill_px": fill_px,
            "trigger_px": float(trigger_px),
            "tp_px": float(q["anchor_mid"]),
            "sl_px": sl_px,
            "tp_active_ms": int(rx_ms) + LATENCY_MS,
            "deadline_ms": int(rx_ms) + TTL_MS,
            "notional_usd": notional,
            "base_qty": base_qty,
            "was_cancel_race": q["cancel_at_ms"] is not None,
        }
        self.open_positions[s] = pos
        return {
            "event": "fill",
            "book": self.name,
            "ts": pos["entry_utc"],
            "ts_ms": int(rx_ms),
            "entry_ms": int(rx_ms),
            "deadline_ms": pos["deadline_ms"],
            "sym": pos["symbol"],
            "sym_idx": s,
            "side": 1,
            "sleeve": pos["sleeve"],
            "depth_bps": pos["depth_bps"],
            "regime": pos["regime"],
            "regime_ctx": pos["regime_ctx"],
            "slot_mult": round(mult, 4),
            "score": round(pos["score"], 5),
            "thr": round(pos["thr"], 5),
            "fill_px": round(fill_px, 8),
            "trigger_px": round(float(trigger_px), 8),
            "tp_px": round(pos["tp_px"], 8),
            "sl_px": round(sl_px, 8),
            "notional_usd": round(notional, 4),
            "base_qty": round(base_qty, 8),
            "was_cancel_race": pos["was_cancel_race"],
        }

    def _close_position(self, s: int, rx_ms: int, exit_px: float, reason: str, half_spread_bps: float) -> dict:
        # Roll UTC day baseline using pre-close equity so the first post-midnight close is counted against the new day
        self._roll_daily_baseline(rx_ms)
        pos = self.open_positions.pop(s)
        gross_bps = 1e4 * (exit_px - pos["fill_px"]) / pos["fill_px"]
        fee_bps = (FEE_MAKER_BPS + FEE_MAKER_BPS) if reason == "TP_PASSIVE" else (FEE_MAKER_BPS + FEE_TAKER_BPS)
        net_bps = gross_bps - fee_bps
        pnl_usd = pos["notional_usd"] * net_bps * 1e-4

        self.equity_usd = max(1.0, self.equity_usd + pnl_usd)
        if self.equity_usd > self.peak_usd:
            self.peak_usd = self.equity_usd
        dd_pct = 100.0 * (self.peak_usd - self.equity_usd) / max(self.peak_usd, 1.0)
        if dd_pct > self.max_dd_pct:
            self.max_dd_pct = dd_pct
        self._check_risk_halts(rx_ms)

        rec = {
            "event": "close",
            "book": self.name,
            "ts": utc_now_iso(),
            "ts_ms": int(rx_ms),
            "entry_ms": int(pos["entry_ms"]),
            "entry_utc": pos["entry_utc"],
            "hold_s": round(max(0.0, (rx_ms - pos["entry_ms"]) / 1000.0), 1),
            "sym": pos["symbol"],
            "sym_idx": s,
            "side": 1,
            "sleeve": pos["sleeve"],
            "depth_bps": pos["depth_bps"],
            "regime": pos["regime"],
            "slot_mult": round(float(pos["slot_mult"]), 4),
            "score": round(float(pos["score"]), 5),
            "fill_px": round(float(pos["fill_px"]), 8),
            "exit_px": round(float(exit_px), 8),
            "notional_usd": round(float(pos["notional_usd"]), 4),
            "base_qty": round(float(pos["base_qty"]), 8),
            "reason": reason,
            "was_cancel_race": bool(pos.get("was_cancel_race", False)),
            "timeout_half_spread_bps": round(float(half_spread_bps), 3),
            "gross_bp": round(float(gross_bps), 2),
            "fee_bp": float(fee_bps),
            "net_bp": round(float(net_bps), 2),
            "pnl_usd": round(float(pnl_usd), 4),
            "equity_usd": round(float(self.equity_usd), 2),
        }
        self.closed_trades.append(rec)
        return rec

    def check_timeouts(self, now_ms: int, bid1: np.ndarray, ask1: np.ndarray, last_px: np.ndarray) -> list:
        events = []
        for s in list(self.open_positions.keys()):
            pos = self.open_positions[s]
            if now_ms >= pos["deadline_ms"] + LATENCY_MS:
                bb, aa = float(bid1[s]), float(ask1[s])
                if np.isfinite(bb) and np.isfinite(aa) and bb > 0 and aa >= bb:
                    hs = 1e4 * (0.5 * (aa - bb)) / (0.5 * (aa + bb))
                    ex_px = bb
                else:
                    lp = float(last_px[s])
                    ex_px = lp if (np.isfinite(lp) and lp > 0) else pos["fill_px"]
                    hs = 2.0
                events.append(self._close_position(s, now_ms, ex_px, reason="TTL_60M_TAKER", half_spread_bps=hs))
        return events

    def reload_event(self, rec: dict):
        ev = rec.get("event")
        s = rec.get("sym_idx")
        if s is None and rec.get("sym") in self.sym_idx:
            s = self.sym_idx[rec["sym"]]
        if ev == "fill" and s is not None:
            entry_ms = int(rec.get("entry_ms") or rec.get("ts_ms") or 0)
            fill_px = float(rec["fill_px"])
            notional = float(rec["notional_usd"])
            base_qty = float(rec.get("base_qty") or (notional / max(fill_px, 1e-12)))
            self.open_positions[s] = {
                "symbol": rec.get("sym") or self.symbols[s],
                "sym_idx": int(s),
                "sleeve": str(rec.get("sleeve") or f"bps_{int(rec.get('depth_bps', 200))}__long_only"),
                "depth_bps": float(rec.get("depth_bps", 200.0)),
                "regime": str(rec.get("regime", "2_partial_sync")),
                "regime_ctx": rec.get("regime_ctx") or {},
                "slot_mult": float(rec.get("slot_mult", 1.0)),
                "score": float(rec.get("score", 0.5)),
                "thr": float(rec.get("thr", 0.5)),
                "entry_ms": entry_ms,
                "entry_utc": str(rec.get("ts") or utc_now_iso()),
                "fill_px": fill_px,
                "trigger_px": float(rec.get("trigger_px", fill_px)),
                "tp_px": float(rec["tp_px"]),
                "sl_px": float(rec.get("sl_px", fill_px * (1.0 - self.catastrophic_sl_bps * 1e-4))),
                "tp_active_ms": entry_ms + LATENCY_MS,
                "deadline_ms": int(rec.get("deadline_ms") or (entry_ms + TTL_MS)),
                "notional_usd": notional,
                "base_qty": base_qty,
                "was_cancel_race": bool(rec.get("was_cancel_race", False)),
            }
        elif ev == "close":
            if s is not None and s in self.open_positions:
                del self.open_positions[s]
            self.closed_trades.append(rec)
            self.equity_usd = max(1.0, self.equity_usd + float(rec.get("pnl_usd", 0.0)))
            if self.equity_usd > self.peak_usd:
                self.peak_usd = self.equity_usd
            dd_pct = 100.0 * (self.peak_usd - self.equity_usd) / max(self.peak_usd, 1.0)
            if dd_pct > self.max_dd_pct:
                self.max_dd_pct = dd_pct
            ev_day = str(rec.get("ts") or "")[:10]
            if ev_day and ev_day < self.day_utc:
                self.day_start_usd = self.equity_usd

    def summary(self) -> dict:
        n = len(self.closed_trades)
        n_armed = sum(len([q for q in qs if q["cancel_at_ms"] is None]) for qs in self.armed_quotes.values())
        base = {
            "role": self.role,
            "started_at": self.started_at,
            "depths_bps": list(self.depths),
            "slot_mult": self.slot_mult,
            "min_depth_by_regime": self.min_depth_by_regime,
            "halted_reason": self.halted_reason,
            "n_trades": n,
            "n_open": len(self.open_positions),
            "n_armed": n_armed,
            "signals_seen": self.signals_seen,
            "quotes_armed_total": self.quotes_armed_total,
            "equity_usd": round(self.equity_usd, 2),
            "ret_pct": round(100.0 * (self.equity_usd / self.initial_usd - 1.0), 3),
            "max_dd_pct": round(self.max_dd_pct, 3),
            "open_notional_usd": round(sum(float(p["notional_usd"]) for p in self.open_positions.values()), 2),
            "open_positions": [
                {
                    "sym": p["symbol"],
                    "depth_bps": p["depth_bps"],
                    "regime": p["regime"],
                    "slot_mult": round(float(p["slot_mult"]), 4),
                    "notional_usd": round(float(p["notional_usd"]), 2),
                    "fill_px": round(float(p["fill_px"]), 8),
                    "tp_px": round(float(p["tp_px"]), 8),
                    "sl_px": round(float(p["sl_px"]), 8),
                }
                for p in self.open_positions.values()
            ],
        }
        if n == 0:
            return base
        nets = np.array([float(t["net_bp"]) for t in self.closed_trades], dtype=np.float64)
        gross = np.array([float(t["gross_bp"]) for t in self.closed_trades], dtype=np.float64)
        mults = np.array([float(t.get("slot_mult", 1.0)) for t in self.closed_trades], dtype=np.float64)
        pnls = np.array([float(t.get("pnl_usd", 0.0)) for t in self.closed_trades], dtype=np.float64)
        gains = float(pnls[pnls > 0].sum())
        losses = float(-pnls[pnls < 0].sum())
        pf = gains / losses if losses > 1e-9 else (99.0 if gains > 0 else 0.0)
        counts = defaultdict(int)
        for t in self.closed_trades:
            counts[t["sym"]] += 1
        ordered = sorted(counts.items(), key=lambda x: -x[1])
        top2 = {k for k, _ in ordered[:2]} if len(ordered) > 2 else set()
        ex_nets = [float(t["net_bp"]) for t in self.closed_trades if t["sym"] not in top2]
        reg_bd = {}
        for rg in ("1_isolated", "2_partial_sync", "3_broad_sync"):
            rn = [float(t["net_bp"]) for t in self.closed_trades if t.get("regime") == rg]
            if rn:
                ra = np.array(rn, dtype=np.float64)
                reg_bd[rg] = {"n": len(rn), "mean_net_bp": round(float(ra.mean()), 2), "wr": round(float(np.mean(ra > 0)), 4)}
        base.update({
            "n_syms": len(counts),
            "top_sym": f"{ordered[0][0]}({ordered[0][1]}/{n})",
            "n_tp": sum(1 for t in self.closed_trades if t.get("reason") == "TP_PASSIVE"),
            "n_sl": sum(1 for t in self.closed_trades if t.get("reason") == "CATASTROPHIC_SL"),
            "wr": round(float(np.mean(nets > 0)), 4),
            "pf": round(float(pf), 3),
            "mean_gross_bps": round(float(gross.mean()), 2),
            "mean_net_bps": round(float(nets.mean()), 2),
            "w_mean_net_bps": round(float(np.sum(nets * mults) / max(np.sum(mults), 1e-9)), 2),
            "median_net_bps": round(float(np.median(nets)), 2),
            "ex_top2_net_bps": round(float(np.mean(ex_nets)), 2) if ex_nets else None,
            "worst_pnl_usd": round(float(pnls.min()), 2),
            "regime_breakdown": reg_bd,
        })
        return base


class R31RegimeShadowDaemon:
    """Shared-feed 6-book synchronized live shadow orchestrator for RSI-R31 A/B validation."""

    def __init__(self, model_path: Path, state_dir: Path, expected_sha: str = PINNED_STRATEGY_B_V2_SHA256, parity_spec_path: Path = None):
        self.model_path = model_path
        self.state_dir = state_dir
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.trades_path = self.state_dir / "trades.jsonl"
        self.status_path = self.state_dir / "status.json"

        self.scorer = PureNumpyStrategyBV2Scorer(model_path, expected_sha=expected_sha, parity_spec_path=parity_spec_path)
        self.symbols = self.scorer.symbols
        self.sym_idx = {s: i for i, s in enumerate(self.symbols)}
        self.btc_idx = self.sym_idx["BTCUSDT"]
        self.ns = len(self.symbols)
        self.max_concurrent = int(self.scorer.policy.get("max_concurrent", 4))
        self.catastrophic_sl_bps = float(self.scorer.policy.get("catastrophic_sl_bps", 800.0))
        self.cb_mode = str(self.scorer.policy.get("circuit_breaker_mode", "cb_moderate"))
        self.cb_cooldown_ms = int(self.scorer.policy.get("circuit_breaker_cooldown_bars", 60)) * 60_000
        self.cb_blocked_until_ms = 0

        self.O = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.H = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.L = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.C = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.TV = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.bar_ts = np.zeros((self.ns, RING_LEN), np.int64)
        self.bar_len = np.zeros(self.ns, np.int64)
        self.last_bar_ms = np.zeros(self.ns, np.int64)
        self.needs_resync = False
        self.bars_contiguous = False

        self.bid1 = np.full(self.ns, np.nan, np.float64)
        self.ask1 = np.full(self.ns, np.nan, np.float64)
        self.bbo_rx_ms = np.zeros(self.ns, np.int64)
        self.last_px = np.full(self.ns, np.nan, np.float64)

        # Shared virtual candidate tracker for drift-proof rolling_q50 updates (records all unblocked pierces!)
        self.virtual_refs = {}  # (s, depth_bps) -> {"min_bucket": int, "bid_px": float, "score": float, "recorded": bool}
        self.current_regime = "unknown"
        self.current_regime_ctx = {}
        self.last_requote_ms = 0
        self.last_infer_ms = 0.0
        self.requote_count = 0

        self.started_at = utc_now_iso()
        self.books = {
            name: R31ShadowBook(
                name,
                spec,
                self.symbols,
                max_concurrent=self.max_concurrent,
                catastrophic_sl_bps=self.catastrophic_sl_bps,
                started_at=self.started_at,
            )
            for name, spec in BOOK_SPECS.items()
        }
        self._restore_persisted_daemon_state()
        self._reload_prior_trades()

        self.started_mono = time.monotonic()
        self.bybit_connected = False
        self.bybit_msgs = 0
        self.last_ws_ms = 0

    def _restore_persisted_daemon_state(self):
        if not self.status_path.exists():
            return
        try:
            st = json.loads(self.status_path.read_text())
        except Exception:
            return
        if st.get("model_sha256") != self.scorer.sha256:
            return
        prior_started = st.get("started_at")
        if isinstance(prior_started, str) and prior_started:
            self.started_at = prior_started
        prior_books = st.get("books") if isinstance(st.get("books"), dict) else {}
        for bname, bk in self.books.items():
            pb = prior_books.get(bname)
            if isinstance(pb, dict):
                b_start = pb.get("started_at")
                if isinstance(b_start, str) and b_start:
                    bk.started_at = b_start
                elif isinstance(prior_started, str) and prior_started:
                    # Legacy 5-book status.json predated per-book started_at: inherit daemon start only for pre-existing books.
                    bk.started_at = prior_started
        ws_h = st.get("ws_health") or {}
        cb_until = int(ws_h.get("cb_blocked_until_ms") or st.get("cb_blocked_until_ms") or 0)
        if cb_until > self.cb_blocked_until_ms:
            self.cb_blocked_until_ms = cb_until

    def _reload_prior_trades(self):
        if not self.trades_path.exists():
            return
        reloaded = 0
        earliest_ts = None
        for line in self.trades_path.read_text().splitlines():
            if not line.strip():
                continue
            try:
                rec = json.loads(line)
            except Exception:
                continue
            bk = self.books.get(rec.get("book"))
            if bk is not None and rec.get("event") in ("fill", "close"):
                bk.reload_event(rec)
                reloaded += 1
                ts_val = rec.get("entry_utc") or rec.get("ts")
                if isinstance(ts_val, str) and ts_val:
                    if ts_val < bk.started_at:
                        bk.started_at = ts_val
                    if earliest_ts is None or ts_val < earliest_ts:
                        earliest_ts = ts_val
        if earliest_ts is not None and earliest_ts < self.started_at:
            self.started_at = earliest_ts
        if reloaded:
            n_closed = sum(len(bk.closed_trades) for bk in self.books.values())
            n_open = sum(len(bk.open_positions) for bk in self.books.values())
            print(f"[r31-shadow] Replayed {reloaded} events from {self.trades_path} (restored {n_closed} closed, {n_open} open, started_at={self.started_at})", flush=True)

    def _append_trade_log(self, rec: dict):
        with open(self.trades_path, "a", encoding="utf-8") as fp:
            fp.write(json.dumps(rec, sort_keys=True) + "\n")

    def _reset_bar_rings(self):
        self.O.fill(np.nan)
        self.H.fill(np.nan)
        self.L.fill(np.nan)
        self.C.fill(np.nan)
        self.TV.fill(np.nan)
        self.bar_ts.fill(0)
        self.bar_len.fill(0)
        self.last_bar_ms.fill(0)

    def _append_bar(self, s: int, ts_ms: int, o: float, h: float, l: float, c: float, tv: float):
        if ts_ms <= self.last_bar_ms[s]:
            return
        if self.last_bar_ms[s] > 0 and ts_ms != self.last_bar_ms[s] + 60_000:
            self.needs_resync = True
        n = int(self.bar_len[s])
        if n < RING_LEN:
            self.O[s, n] = o
            self.H[s, n] = h
            self.L[s, n] = l
            self.C[s, n] = c
            self.TV[s, n] = tv
            self.bar_ts[s, n] = ts_ms
            self.bar_len[s] = n + 1
        else:
            self.O[s, :-1] = self.O[s, 1:]
            self.O[s, -1] = o
            self.H[s, :-1] = self.H[s, 1:]
            self.H[s, -1] = h
            self.L[s, :-1] = self.L[s, 1:]
            self.L[s, -1] = l
            self.C[s, :-1] = self.C[s, 1:]
            self.C[s, -1] = c
            self.TV[s, :-1] = self.TV[s, 1:]
            self.TV[s, -1] = tv
            self.bar_ts[s, :-1] = self.bar_ts[s, 1:]
            self.bar_ts[s, -1] = ts_ms
        self.last_bar_ms[s] = ts_ms

    def on_bybit_ticker(self, s: int, rx_ms: int, data: dict):
        # Track BBO freshness strictly from incoming bid1/ask1 quote fields (never lastPrice alone)
        updated_bbo = False
        if data.get("bid1Price"):
            self.bid1[s] = float(data["bid1Price"])
            updated_bbo = True
        if data.get("ask1Price"):
            self.ask1[s] = float(data["ask1Price"])
            updated_bbo = True
        if updated_bbo and np.isfinite(self.bid1[s]) and np.isfinite(self.ask1[s]) and self.bid1[s] > 0 and self.ask1[s] >= self.bid1[s]:
            self.bbo_rx_ms[s] = rx_ms
        if data.get("lastPrice"):
            self.last_px[s] = float(data["lastPrice"])
        self.last_ws_ms = rx_ms

    def warmup_from_public_rest(self):
        print(f"[{utc_now_iso()}] [r31-shadow] Warming up {self.ns} symbols x {WARMUP_BARS} 1m bars via Bybit Public REST...", flush=True)
        self._reset_bar_rings()
        self.needs_resync = False
        sess = requests.Session()
        now_min_ms = (int(time.time() * 1000) // 60_000) * 60_000
        start_ms = now_min_ms - WARMUP_BARS * 60_000
        for idx, sym in enumerate(self.symbols):
            rows_map = {}
            end_ms = now_min_ms - 1
            for _ in range(3):
                r = sess.get(
                    "https://api.bybit.com/v5/market/kline",
                    params={"category": "linear", "symbol": sym, "interval": "1", "start": start_ms, "end": end_ms, "limit": 1000},
                    timeout=15,
                )
                r.raise_for_status()
                lst = (r.json().get("result") or {}).get("list") or []
                if not lst:
                    break
                min_ts = None
                for row in lst:
                    ts = int(row[0])
                    if start_ms <= ts < now_min_ms:
                        rows_map[ts] = (float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[6]))
                    if min_ts is None or ts < min_ts:
                        min_ts = ts
                if min_ts is None or min_ts <= start_ms or len(lst) < 1000:
                    break
                end_ms = min_ts - 1
            for ts in sorted(rows_map.keys()):
                self._append_bar(idx, ts, *rows_map[ts])
        r = sess.get("https://api.bybit.com/v5/market/tickers", params={"category": "linear"}, timeout=15)
        r.raise_for_status()
        now_ms = int(time.time() * 1000)
        for it in (r.json().get("result") or {}).get("list") or []:
            s = self.sym_idx.get(it.get("symbol"))
            if s is not None:
                self.on_bybit_ticker(s, now_ms, it)
        self._reconstruct_cb_cooldown_from_ring()
        print(f"[{utc_now_iso()}] [r31-shadow] Warmup complete (min_bars={int(self.bar_len.min())}, cb_blocked_until={self.cb_blocked_until_ms}, books={len(self.books)})", flush=True)

    def _eval_cb_trigger_on_slice(self, O: np.ndarray, H: np.ndarray, L: np.ndarray, C: np.ndarray) -> bool:
        lc = np.log(np.maximum(C, 1e-12))
        r15m = 1e4 * (lc[:, -1] - lc[:, -16])
        r60m = 1e4 * (lc[:, -1] - lc[:, -61])
        btc = self.btc_idx
        btc_r15_v, btc_r60_v = float(r15m[btc]), float(r60m[btc])
        cs_fd15_v = float(np.mean(r15m < 0))
        cs_med15_v = float(np.nanmedian(r15m))
        wick120 = (
            ((O[:, -15:] - L[:, -15:]) / np.maximum(O[:, -15:], 1e-12) >= 0.012)
            | ((H[:, -15:] - O[:, -15:]) / np.maximum(O[:, -15:], 1e-12) >= 0.012)
        ).sum()
        rw15_v = float(wick120)
        if self.cb_mode == "cb_moderate":
            return (rw15_v >= 8.0) or (btc_r15_v <= -150.0) or (btc_r60_v <= -250.0) or (cs_fd15_v >= 0.90 and cs_med15_v <= -80.0)
        if self.cb_mode == "cb_strict":
            return (rw15_v >= 5.0) or (btc_r15_v <= -100.0) or (btc_r60_v <= -180.0) or (cs_fd15_v >= 0.85 and cs_med15_v <= -60.0)
        return False

    def _reconstruct_cb_cooldown_from_ring(self):
        """Reconstruct any active circuit-breaker cooldown from the trailing 60 aligned historical bars."""
        min_len = int(self.bar_len.min())
        if min_len < 65:
            return
        lookback = min(60, min_len - 61)
        for off in range(lookback, -1, -1):
            # Evaluate bars ending at bar index (bar_len[s] - 1 - off)
            ts_end = np.array([self.bar_ts[s, int(self.bar_len[s]) - 1 - off] for s in range(self.ns)], dtype=np.int64)
            if np.any(ts_end <= 0) or not np.all(ts_end == ts_end[0]):
                continue
            O_sl = np.empty((self.ns, 61), np.float64)
            H_sl = np.empty((self.ns, 61), np.float64)
            L_sl = np.empty((self.ns, 61), np.float64)
            C_sl = np.empty((self.ns, 61), np.float64)
            for s in range(self.ns):
                end_i = int(self.bar_len[s]) - off
                O_sl[s] = self.O[s, end_i - 61:end_i]
                H_sl[s] = self.H[s, end_i - 61:end_i]
                L_sl[s] = self.L[s, end_i - 61:end_i]
                C_sl[s] = self.C[s, end_i - 61:end_i]
            if self._eval_cb_trigger_on_slice(O_sl, H_sl, L_sl, C_sl):
                bar_close_ms = int(ts_end[0]) + 60_000
                self.cb_blocked_until_ms = max(self.cb_blocked_until_ms, bar_close_ms + self.cb_cooldown_ms)

    def _extract_aligned_window(self, ts_ms: int):
        """Fail-closed validation that all symbols hold a current, aligned, 60s-contiguous 1445-bar window."""
        if int(self.bar_len.min()) < MIN_BARS_REQUIRED:
            self.bars_contiguous = False
            return None
        W = MIN_BARS_REQUIRED
        O = np.empty((self.ns, W), np.float64)
        H = np.empty((self.ns, W), np.float64)
        L = np.empty((self.ns, W), np.float64)
        C = np.empty((self.ns, W), np.float64)
        TV = np.empty((self.ns, W), np.float64)
        TS = np.empty((self.ns, W), np.int64)
        for s in range(self.ns):
            n = int(self.bar_len[s])
            O[s] = self.O[s, n - W:n]
            H[s] = self.H[s, n - W:n]
            L[s] = self.L[s, n - W:n]
            C[s] = self.C[s, n - W:n]
            TV[s] = self.TV[s, n - W:n]
            TS[s] = self.bar_ts[s, n - W:n]

        latest_ts = int(TS[0, -1])
        if latest_ts <= 0:
            self.bars_contiguous = False
            self.needs_resync = True
            return None
        # All symbols must end on the exact same confirmed 1m bar, have exact 60_000ms steps, and be within 3m of now
        if not np.all(TS[:, -1] == latest_ts):
            self.bars_contiguous = False
            return None
        if not np.all(np.diff(TS, axis=1) == 60_000):
            self.bars_contiguous = False
            self.needs_resync = True
            return None
        if (ts_ms - latest_ts) > 180_000:
            self.bars_contiguous = False
            self.needs_resync = True
            return None
        self.bars_contiguous = True
        return O, H, L, C, TV

    def compute_features_and_regime(self, depths: tuple, ts_ms: int):
        win = self._extract_aligned_window(ts_ms)
        if win is None:
            return None, False, "unknown", {}
        O, H, L, C, TV = win
        W = MIN_BARS_REQUIRED

        lc = np.log(np.maximum(C, 1e-12))
        hl = 1e4 * (H - L) / np.maximum(O, 1e-12)
        c_last = C[:, -1]
        r_h = lambda k: 1e4 * (lc[:, -1] - lc[:, -1 - k])
        r1m, r5m, r15m, r60m, r240m, r1440m = r_h(1), r_h(5), r_h(15), r_h(60), r_h(240), r_h(1440)
        atr15 = np.nanmean(hl[:, -15:], axis=1)
        atr60 = np.nanmean(hl[:, -60:], axis=1)
        atr240 = np.nanmean(hl[:, -240:], axis=1)
        atr1440 = np.nanmean(hl[:, -1440:], axis=1)
        z60 = np.clip((c_last - np.nanmean(C[:, -60:], axis=1)) / np.maximum(np.nanstd(C[:, -60:], axis=1), 1e-8), -10.0, 10.0)
        z240 = np.clip((c_last - np.nanmean(C[:, -240:], axis=1)) / np.maximum(np.nanstd(C[:, -240:], axis=1), 1e-8), -10.0, 10.0)
        hi240, lo240 = np.nanmax(H[:, -240:], axis=1), np.nanmin(L[:, -240:], axis=1)
        dd240 = 1e4 * (c_last - hi240) / np.maximum(hi240, 1e-12)
        rl240 = 1e4 * (c_last - lo240) / np.maximum(lo240, 1e-12)
        consec = np.zeros(self.ns, np.float64)
        for s in range(self.ns):
            st = 0.0
            for j in range(W - 30, W):
                st = (st + 1.0 if st > 0 else 1.0) if C[s, j] > O[s, j] else ((st - 1.0 if st < 0 else -1.0) if C[s, j] < O[s, j] else 0.0)
            consec[s] = st

        tv5, tv15, tv60, tv240, tv1440 = (np.nanmean(TV[:, -k:], axis=1) for k in (5, 15, 60, 240, 1440))
        ord_tv = np.argsort(np.nan_to_num(tv1440, nan=-1.0), kind="stable")
        tv_rank = np.empty(self.ns, np.float64)
        tv_rank[ord_tv] = np.arange(self.ns, dtype=np.float64) / max(self.ns - 1, 1)

        btc = self.btc_idx
        btc_r15_v, btc_r60_v = float(r15m[btc]), float(r60m[btc])
        cs_fd15_v = float(np.mean(r15m < 0))
        cs_med15_v = float(np.nanmedian(r15m))
        cs_med60_v = float(np.nanmedian(r60m))
        cs_fdown60_50 = float(np.mean(r60m <= -50.0))
        cs_ndown60_100 = int(np.sum(r60m <= -100.0))
        wick120 = (
            ((O[:, -60:] - L[:, -60:]) / np.maximum(O[:, -60:], 1e-12) >= 0.012)
            | ((H[:, -60:] - O[:, -60:]) / np.maximum(O[:, -60:], 1e-12) >= 0.012)
        ).sum(axis=0)
        rw5_v, rw15_v, rw60_v = float(wick120[-5:].sum()), float(wick120[-15:].sum()), float(wick120.sum())

        cb_trig = False
        if self.cb_mode == "cb_moderate":
            cb_trig = (rw15_v >= 8.0) or (btc_r15_v <= -150.0) or (btc_r60_v <= -250.0) or (cs_fd15_v >= 0.90 and cs_med15_v <= -80.0)
        elif self.cb_mode == "cb_strict":
            cb_trig = (rw15_v >= 5.0) or (btc_r15_v <= -100.0) or (btc_r60_v <= -180.0) or (cs_fd15_v >= 0.85 and cs_med15_v <= -60.0)

        regime = classify_causal_regime(btc_r60_v, cs_med60_v, cs_fdown60_50, cs_ndown60_100)
        regime_ctx = {
            "btc_r60": round(btc_r60_v, 2),
            "cs_med60": round(cs_med60_v, 2),
            "cs_fdown60_50": round(cs_fdown60_50, 4),
            "cs_ndown60_100": cs_ndown60_100,
            "rw15": int(rw15_v),
        }

        ts_sec = ts_ms // 1000
        hr = (ts_sec % 86400) / 3600.0
        dow = ((ts_sec // 86400) + 3) % 7
        sd_f = np.ones(self.ns, np.float64)

        X_by_depth = {}
        for d in depths:
            X_51 = np.column_stack([
                sd_f,
                r1m, r5m, r15m, r60m, r240m, r1440m,
                sd_f * r5m, sd_f * r15m, sd_f * r60m, sd_f * r240m,
                atr15, atr60, atr240,
                atr15 / np.maximum(atr240, 1.0), atr60 / np.maximum(atr1440, 1.0),
                d / np.maximum(atr60, 1.0), d / np.maximum(atr240, 1.0),
                z60, z240, dd240, rl240, sd_f * consec,
                np.log1p(np.maximum(tv60, 0.0)), np.log1p(np.maximum(tv1440, 0.0)),
                np.log1p(np.maximum(tv5, 0.0)) - np.log1p(np.maximum(tv60, 0.0)),
                np.log1p(np.maximum(tv15, 0.0)) - np.log1p(np.maximum(tv240, 0.0)),
                tv_rank,
                np.full(self.ns, r5m[btc]), np.full(self.ns, btc_r15_v), np.full(self.ns, btc_r60_v), np.full(self.ns, r240m[btc]),
                np.full(self.ns, abs(btc_r15_v)), np.full(self.ns, atr60[btc]),
                np.full(self.ns, atr15[btc] / max(atr240[btc], 1.0)), np.full(self.ns, btc_r15_v),
                np.full(self.ns, float(np.mean(r5m < 0))), np.full(self.ns, cs_fd15_v), np.full(self.ns, float(np.mean(r60m < 0))),
                np.full(self.ns, cs_med15_v), np.full(self.ns, float(np.nanstd(r15m))),
                r15m - btc_r15_v, r60m - btc_r60_v,
                np.full(self.ns, rw5_v), np.full(self.ns, rw15_v), np.full(self.ns, rw60_v),
                np.full(self.ns, math.sin(2.0 * math.pi * hr / 24.0)), np.full(self.ns, math.cos(2.0 * math.pi * hr / 24.0)),
                np.full(self.ns, math.sin(2.0 * math.pi * dow / 7.0)), np.full(self.ns, math.cos(2.0 * math.pi * dow / 7.0)),
                np.full(self.ns, float(d)),
            ]).astype(np.float32)
            X_by_depth[float(d)] = np.nan_to_num(X_51, nan=0.0, posinf=0.0, neginf=0.0).astype(np.float64)
        return X_by_depth, cb_trig, regime, regime_ctx

    def _valid_bbo_mask(self, now_ms: int) -> np.ndarray:
        return (
            np.isfinite(self.bid1)
            & np.isfinite(self.ask1)
            & (self.bid1 > 0)
            & (self.ask1 >= self.bid1)
            & ((now_ms - self.bbo_rx_ms) <= MAX_BBO_AGE_MS)
        )

    def requote_all_books(self, now_ms: int):
        depths = (200.0, 120.0)
        ti0 = time.monotonic()
        X_by_depth, cb_trig, regime, regime_ctx = self.compute_features_and_regime(depths, now_ms)
        if cb_trig:
            self.cb_blocked_until_ms = max(self.cb_blocked_until_ms, now_ms + self.cb_cooldown_ms)
        cb_active = now_ms < self.cb_blocked_until_ms
        self.current_regime = regime
        self.current_regime_ctx = regime_ctx

        scores_by_depth = {}
        thr_by_depth = {}
        if X_by_depth is not None and not cb_active:
            for d in depths:
                skey = f"bps_{int(d)}__long_only"
                scores_by_depth[d] = self.scorer.score_batch(X_by_depth[d])
                thr_by_depth[d] = self.scorer.current_threshold(skey)
        self.last_infer_ms = (time.monotonic() - ti0) * 1000.0

        # Capture post-inference timestamp so compute duration never counts toward LATENCY_MS!
        submit_ms = int(time.time() * 1000)
        valid_bbo = self._valid_bbo_mask(submit_ms)
        min_bucket = submit_ms // 60_000

        # Update virtual candidate refs for drift-proof rolling_q50 score population tracking
        self.virtual_refs.clear()
        if not cb_active and scores_by_depth:
            for d in depths:
                df = d * 1e-4
                sc_arr = scores_by_depth[d]
                for s in range(self.ns):
                    if valid_bbo[s]:
                        mid = 0.5 * (float(self.bid1[s]) + float(self.ask1[s]))
                        self.virtual_refs[(s, d)] = {
                            "min_bucket": min_bucket,
                            "bid_px": mid * (1.0 - df),
                            "score": float(sc_arr[s]),
                            "active_from_ms": submit_ms + LATENCY_MS,
                            "recorded": False,
                        }

        for bk in self.books.values():
            bk.requote(submit_ms, regime, regime_ctx, cb_active, scores_by_depth, thr_by_depth, self.bid1, self.ask1, valid_bbo)

        self.last_requote_ms = submit_ms
        self.requote_count += 1
        self.write_status(submit_ms)
        if self.requote_count % 15 == 1:
            b0 = self.books["book0_ctrl_sb_200bp_1x"].summary()
            b3 = self.books["book3_r31_comb_p7_deep_iso025"].summary()
            b4 = self.books["book4_r31_comb_p2_soft"].summary()
            b5 = self.books["book5_r31_comb_p6_depth_route"].summary()
            print(
                f"[{utc_now_iso()}] [r31-shadow] HEARTBEAT req={self.requote_count} regime={regime} cb={cb_active} "
                f"bbo={int(valid_bbo.sum())}/{self.ns} infer={self.last_infer_ms:.1f}ms "
                f"b0_ctrl(n={b0['n_trades']},open={b0['n_open']},eq=${b0['equity_usd']:.2f}) "
                f"b3_p7(n={b3['n_trades']},open={b3['n_open']},eq=${b3['equity_usd']:.2f}) "
                f"b4_p2(n={b4['n_trades']},open={b4['n_open']},eq=${b4['equity_usd']:.2f}) "
                f"b5_p6(n={b5['n_trades']},open={b5['n_open']},eq=${b5['equity_usd']:.2f})",
                flush=True,
            )

    def on_public_trade(self, s: int, rx_ms: int, px: float):
        self.last_px[s] = px
        self.last_ws_ms = rx_ms

        # Drift-proof rolling_q50 update: record ALL unblocked pierced candidates (both above and below thr!)
        for d in (200.0, 120.0):
            ref = self.virtual_refs.get((s, d))
            if ref is not None and not ref["recorded"] and rx_ms >= ref["active_from_ms"] and px < ref["bid_px"]:
                ref["recorded"] = True
                self.scorer.record_candidate_score(f"bps_{int(d)}__long_only", ref["score"])

        bb_s = float(self.bid1[s])
        any_ev = False
        for bk in self.books.values():
            evs = bk.on_public_trade(s, rx_ms, px, bb_s)
            for ev in evs:
                any_ev = True
                self._append_trade_log(ev)
                if ev["event"] == "fill":
                    print(
                        f"[{utc_now_iso()}] [r31-shadow] FILL {ev['book']} {ev['sym']} d={ev['depth_bps']:.0f}bp "
                        f"regime={ev['regime']} mult={ev['slot_mult']:.2f}x px={ev['fill_px']:.6g} score={ev['score']:.4f}",
                        flush=True,
                    )
                elif ev["event"] == "close":
                    print(
                        f"[{utc_now_iso()}] [r31-shadow] CLOSE {ev['book']} {ev['sym']} ({ev['reason']}) "
                        f"regime={ev['regime']} net={ev['net_bp']:+.2f}bp pnl=${ev['pnl_usd']:+.2f} eq=${ev['equity_usd']:.2f}",
                        flush=True,
                    )
        if any_ev:
            self.write_status(rx_ms)

    def check_timeouts(self, now_ms: int):
        any_ev = False
        for bk in self.books.values():
            evs = bk.check_timeouts(now_ms, self.bid1, self.ask1, self.last_px)
            for ev in evs:
                any_ev = True
                self._append_trade_log(ev)
                print(
                    f"[{utc_now_iso()}] [r31-shadow] CLOSE {ev['book']} {ev['sym']} ({ev['reason']}) "
                    f"regime={ev['regime']} net={ev['net_bp']:+.2f}bp pnl=${ev['pnl_usd']:+.2f} eq=${ev['equity_usd']:.2f}",
                    flush=True,
                )
        if any_ev:
            self.write_status(now_ms)

    def write_status(self, now_ms: int):
        rss_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1024.0 * 1024.0 if sys.platform == "darwin" else 1024.0)
        valid_bbo = self._valid_bbo_mask(now_ms)
        min_bars = int(self.bar_len.min())
        armed = min_bars >= MIN_BARS_REQUIRED and self.bars_contiguous and self.requote_count > 0
        payload = {
            "schema": "monday.r31_regime_sizing_shadow_status.v1",
            "service": "bybit-r31-regime-shadow",
            "mode": "SHADOW_ONLY_ZERO_REAL_MONEY",
            "study_id": "gov:study:sync-flush-liquidity-gate-202612",
            "directive_id": "gov:dir:deep-wick-sync-liquidity-fee-vs-isolated-knife",
            "model_id": self.scorer.model_id,
            "model_sha256": self.scorer.sha256,
            "parity_proof_max_abs_err": self.scorer.parity_max_err,
            "circuit_breaker_mode": self.cb_mode,
            "catastrophic_sl_bps": self.catastrophic_sl_bps,
            "started_at": self.started_at,
            "updated_at": utc_now_iso(),
            "uptime_sec": round(time.monotonic() - self.started_mono, 1),
            "rss_mb": round(rss_mb, 1),
            "ws_health": {
                "bybit_connected": self.bybit_connected,
                "bybit_msgs": self.bybit_msgs,
                "ws_age_ms": max(0, now_ms - self.last_ws_ms) if self.last_ws_ms else -1,
                "valid_bbo_syms": int(valid_bbo.sum()),
                "symbols_tracked": self.ns,
                "min_bars_ready": min_bars,
                "min_bars_required": MIN_BARS_REQUIRED,
                "bars_contiguous": self.bars_contiguous,
                "armed": armed,
                "cb_active": now_ms < self.cb_blocked_until_ms,
                "cb_blocked_until_ms": int(self.cb_blocked_until_ms),
                "current_regime": self.current_regime,
                "regime_ctx": self.current_regime_ctx,
                "requote_count": self.requote_count,
                "last_infer_ms": round(self.last_infer_ms, 2),
                "thr_200bp": round(self.scorer.current_threshold("bps_200__long_only"), 5),
                "thr_120bp": round(self.scorer.current_threshold("bps_120__long_only"), 5),
            },
            "books": {k: bk.summary() for k, bk in self.books.items()},
        }
        tmp = self.status_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
        os.replace(tmp, self.status_path)

    async def run(self):
        ws_url = "wss://stream.bybit.com/v5/public/linear"
        topics = []
        for sym in self.symbols:
            topics.extend([f"publicTrade.{sym}", f"tickers.{sym}", f"kline.1.{sym}"])

        self.warmup_from_public_rest()
        last_minute_bucket = int(time.time()) // 60
        self.requote_all_books(int(time.time() * 1000))

        async def scheduler():
            nonlocal last_minute_bucket
            while True:
                await asyncio.sleep(0.5)
                now_ms = int(time.time() * 1000)
                self.check_timeouts(now_ms)
                cur_min = (now_ms // 1000) // 60
                if cur_min > last_minute_bucket:
                    await asyncio.sleep(1.5)
                    last_minute_bucket = cur_min
                    if self.needs_resync:
                        print(f"[{utc_now_iso()}] [r31-shadow] Detected bar gap/staleness; backfilling contiguous 1m bars via REST...", flush=True)
                        try:
                            await asyncio.to_thread(self.warmup_from_public_rest)
                        except Exception as exc:
                            print(f"[{utc_now_iso()}] [r31-shadow] REST backfill failed (quotes withheld): {exc}", flush=True)
                    self.requote_all_books(int(time.time() * 1000))

        sched_task = asyncio.create_task(scheduler())
        backoff = 1.0
        ever_connected = False
        try:
            while True:
                try:
                    async with websockets.connect(ws_url, ping_interval=None, max_size=4 * 1024 * 1024, open_timeout=15, max_queue=4096) as ws:
                        for i in range(0, len(topics), 10):
                            await ws.send(json.dumps({"op": "subscribe", "args": topics[i:i + 10]}))
                            await asyncio.sleep(0.05)
                        if ever_connected:
                            self.needs_resync = True
                        ever_connected = True
                        self.bybit_connected = True
                        backoff = 1.0
                        print(f"[{utc_now_iso()}] [r31-shadow] Connected Bybit Public Linear WS ({len(topics)} topics)", flush=True)

                        async def pinger():
                            while True:
                                await asyncio.sleep(20)
                                await ws.send(json.dumps({"op": "ping"}))

                        ping_task = asyncio.create_task(pinger())
                        try:
                            async for raw in ws:
                                rx_ms = int(time.time() * 1000)
                                self.bybit_msgs += 1
                                msg = json.loads(raw)
                                topic = msg.get("topic")
                                if not topic:
                                    continue
                                data = msg.get("data")
                                if topic.startswith("publicTrade."):
                                    s = self.sym_idx.get(topic.split(".", 1)[1])
                                    if s is not None and isinstance(data, list):
                                        for tr in data:
                                            self.on_public_trade(s, rx_ms, float(tr["p"]))
                                elif topic.startswith("tickers."):
                                    s = self.sym_idx.get(topic.split(".", 1)[1])
                                    if s is not None and isinstance(data, dict):
                                        self.on_bybit_ticker(s, rx_ms, data)
                                elif topic.startswith("kline.1."):
                                    s = self.sym_idx.get(topic.split(".", 2)[2])
                                    if s is not None and isinstance(data, list):
                                        for kl in data:
                                            if kl.get("confirm"):
                                                self._append_bar(
                                                    s,
                                                    int(kl["start"]),
                                                    float(kl["open"]),
                                                    float(kl["high"]),
                                                    float(kl["low"]),
                                                    float(kl["close"]),
                                                    float(kl["turnover"]),
                                                )
                        finally:
                            ping_task.cancel()
                except Exception as exc:
                    self.bybit_connected = False
                    print(f"[{utc_now_iso()}] [r31-shadow] WS reconnect in {backoff:.1f}s: {exc}", flush=True)
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2.0, 30.0)
        finally:
            sched_task.cancel()


def main():
    model_path = Path(os.environ.get("R31_MODEL_PATH", "/opt/bybit-paper/strategy-b-paper/strategy_b_gbdt_v2.json"))
    expected_sha = os.environ.get("R31_EXPECTED_MODEL_SHA256", PINNED_STRATEGY_B_V2_SHA256)
    state_dir = Path(os.environ.get("R31_STATE_DIR", "/opt/bybit-paper/r31-regime-shadow/state"))
    parity_env = os.environ.get("R31_PARITY_SPEC", "")
    parity_spec = Path(parity_env) if parity_env else None
    daemon = R31RegimeShadowDaemon(model_path, state_dir, expected_sha=expected_sha, parity_spec_path=parity_spec)
    print(
        f"[{utc_now_iso()}] [r31-shadow] Loaded frozen {daemon.scorer.model_id} sha={daemon.scorer.sha256[:12]} "
        f"parity_err={daemon.scorer.parity_max_err} [SHADOW ONLY, {len(daemon.books)} A/B BOOKS]",
        flush=True,
    )
    asyncio.run(daemon.run())


if __name__ == "__main__":
    main()
