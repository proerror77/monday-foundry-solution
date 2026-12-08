"""Strategy B v2 (Hardened Long-Only Deep Wick-Catching) Live Paper Trading Engine.

Hardened per LD-RSI-R4-01 / LD-RSI-R6-01 / LD-RSI-R7-01:
  - 100% PAPER MODE ONLY: connects ONLY to Bybit V5 PUBLIC REST & PUBLIC WebSocket (ZERO private API keys / ZERO real orders).
  - Loads SHA-256-verified frozen `strategy_b_gbdt_v2.json` (pooled multi-depth LightGBM Standard + ExtraTrees + Huber boosters).
  - Cross-Market Systemic Waterfall Circuit Breaker (`cb_moderate`, 100% causal <= t-1, 60m cooldown):
      Halts new Long bids for 60m when `recent_wicks_15m >= 8` OR `btc_r15m <= -150 bps` OR `btc_r60m <= -250 bps`
      OR (`cs_frac_down_15m >= 0.90` AND `cs_med_r15m <= -80 bps`).
  - Wide Catastrophic Tail Stop (`-800 bps` = `-8.0%`, checked on live trades; NO tight -2.5%/-4.0% SL).
  - Drift-Proof Rolling Causal Quantile Filter (`rolling_q50` over trailing 200 scores, seeded from Nov 2026).
  - Real 250ms placement latency + 250ms cancel-race + strict trade-through fills + live L2 bid1 timeout exit.
  - Hard risk limits: max_concurrent=4 (25% slot, 1x), max 1 per symbol, daily kill-switch -5%, emergency circuit breaker -15%.
"""
import asyncio
import datetime
import hashlib
import json
import math
import os
import time
from collections import deque
from pathlib import Path

import lightgbm as lgb
import numpy as np
import requests
import websockets

FEE_MAKER_BPS = 2.0
FEE_TAKER_BPS = 5.5
LATENCY_MS = 250
TTL_MS = 60 * 60 * 1000
WARMUP_BARS = 1500
RING_LEN = 1600
DAILY_KILL_PCT = -5.0
MAX_DD_KILL_PCT = 15.0


def utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


class FrozenStrategyBV2Scorer:
    """Loads pooled multi-depth LightGBM boosters + rolling causal quantile seeds from `strategy_b_gbdt_v2.json`."""

    def __init__(self, model_path: Path, expected_sha: str = ""):
        got_sha = sha256_file(model_path)
        if expected_sha and got_sha != expected_sha:
            raise RuntimeError(f"Model SHA-256 mismatch: got {got_sha} expected {expected_sha}")
        self.sha256 = got_sha
        bundle = json.loads(model_path.read_text())
        self.model_id = bundle["model_id"]
        self.symbols = list(bundle["symbols"])
        self.feature_names = list(bundle["feature_names"])
        self.policy = bundle["policy"]
        pm = bundle["pooled_model"]
        self.clf_std = lgb.Booster(model_str=pm["lgbm_clf_std_model"])
        self.clf_et = lgb.Booster(model_str=pm["lgbm_clf_et_model"])
        self.reg_hub = lgb.Booster(model_str=pm["lgbm_reg_huber_model"])
        self.rolling_window = int(self.policy.get("rolling_window", 200))
        self.rolling_q = float(self.policy.get("rolling_q", 0.50))
        self.score_buffers = {
            k: deque([float(x) for x in v[-self.rolling_window:]], maxlen=self.rolling_window)
            for k, v in bundle.get("rolling_seed_scores", {}).items()
        }

    def score_batch(self, X_51: np.ndarray) -> np.ndarray:
        p1 = self.clf_std.predict(X_51)
        p2 = self.clf_et.predict(X_51)
        r1 = 0.5 + 0.5 * np.tanh(self.reg_hub.predict(X_51) / 100.0)
        return (p1 + p2 + r1) / 3.0

    def current_threshold(self, sleeve_key: str) -> float:
        buf = self.score_buffers.get(sleeve_key)
        if buf and len(buf) >= 20:
            return float(np.quantile(list(buf), self.rolling_q))
        return 0.5

    def record_candidate_score(self, sleeve_key: str, score: float):
        buf = self.score_buffers.setdefault(sleeve_key, deque(maxlen=self.rolling_window))
        buf.append(float(score))


class PaperPortfolioEngineV2:
    def __init__(self, scorer: FrozenStrategyBV2Scorer, state_dir: Path, depths=(200.0,), initial_usd: float = 1000.0, live_scale_usd: float = 189.0):
        self.scorer = scorer
        self.state_dir = state_dir
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.symbols = scorer.symbols
        self.sym_idx = {s: i for i, s in enumerate(self.symbols)}
        self.btc_idx = self.sym_idx["BTCUSDT"]
        self.ns = len(self.symbols)
        self.max_concurrent = int(scorer.policy.get("max_concurrent", 4))
        self.catastrophic_sl_bps = float(scorer.policy.get("catastrophic_sl_bps", 800.0))
        self.cb_mode = str(scorer.policy.get("circuit_breaker_mode", "cb_moderate"))
        self.cb_cooldown_ms = int(scorer.policy.get("circuit_breaker_cooldown_bars", 60)) * 60_000
        self.cb_blocked_until_ms = 0
        self.depths = list(depths)

        self.O = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.H = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.L = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.C = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.TV = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.bar_len = np.zeros(self.ns, np.int64)
        self.last_bar_ms = np.zeros(self.ns, np.int64)

        self.bid1 = np.full(self.ns, np.nan, np.float64)
        self.ask1 = np.full(self.ns, np.nan, np.float64)
        self.last_px = np.full(self.ns, np.nan, np.float64)
        self.last_ws_ms = 0

        self.armed_quotes = {i: [] for i in range(self.ns)}
        self.open_positions = {}

        self.initial_usd = initial_usd
        self.live_scale_usd = live_scale_usd
        self.equity_usd = initial_usd
        self.peak_usd = initial_usd
        self.max_dd_pct = 0.0
        self.day_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
        self.day_start_usd = initial_usd
        self.total_trades = 0
        self.win_trades = 0
        self.tp_hits = 0
        self.sl_hits = 0
        self.realized_bps_sum = 0.0
        self.started_at_utc = utc_now_iso()
        self.halted_reason = None
        self._load_persisted_state()

    def _load_persisted_state(self):
        st_path = self.state_dir / "status.json"
        if not st_path.exists():
            return
        try:
            st = json.loads(st_path.read_text())
            if st.get("model_sha256") == self.scorer.sha256:
                self.equity_usd = float(st.get("equity_1000_usd", self.initial_usd))
                self.peak_usd = max(self.equity_usd, float(st.get("peak_1000_usd", self.initial_usd)))
                self.max_dd_pct = float(st.get("max_dd_pct", 0.0))
                self.total_trades = int(st.get("total_trades", 0))
                self.win_trades = int(st.get("win_trades", 0))
                self.tp_hits = int(st.get("tp_hits", 0))
                self.sl_hits = int(st.get("sl_hits", 0))
                self.realized_bps_sum = float(st.get("realized_bps_sum", 0.0))
                self.day_start_usd = float(st.get("day_start_usd", self.equity_usd)) if st.get("day_utc") == self.day_utc else self.equity_usd
        except Exception:
            pass

    def _append_bar(self, s: int, ts_ms: int, o: float, h: float, l: float, c: float, tv: float):
        if ts_ms <= self.last_bar_ms[s]:
            return
        n = int(self.bar_len[s])
        if n < RING_LEN:
            self.O[s, n] = o; self.H[s, n] = h; self.L[s, n] = l; self.C[s, n] = c; self.TV[s, n] = tv
            self.bar_len[s] = n + 1
        else:
            self.O[s, :-1] = self.O[s, 1:]; self.O[s, -1] = o
            self.H[s, :-1] = self.H[s, 1:]; self.H[s, -1] = h
            self.L[s, :-1] = self.L[s, 1:]; self.L[s, -1] = l
            self.C[s, :-1] = self.C[s, 1:]; self.C[s, -1] = c
            self.TV[s, :-1] = self.TV[s, 1:]; self.TV[s, -1] = tv
        self.last_bar_ms[s] = ts_ms

    def warmup_from_public_rest(self):
        print(f"[{utc_now_iso()}] Warming up {self.ns} symbols x {WARMUP_BARS} 1m bars from Bybit Public REST...", flush=True)
        sess = requests.Session()
        now_min_ms = (int(time.time() * 1000) // 60_000) * 60_000
        start_ms = now_min_ms - WARMUP_BARS * 60_000
        for idx, sym in enumerate(self.symbols):
            rows_map = {}
            end_ms = now_min_ms - 1
            for _ in range(3):
                r = sess.get(
                    "https://api.bybit.com/v5/market/kline",
                    params={"category": "linear", "symbol": sym, "interval": "1",
                            "start": start_ms, "end": end_ms, "limit": 1000},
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
        for it in (r.json().get("result") or {}).get("list") or []:
            s = self.sym_idx.get(it.get("symbol"))
            if s is not None:
                try:
                    self.bid1[s] = float(it.get("bid1Price") or 0)
                    self.ask1[s] = float(it.get("ask1Price") or 0)
                    self.last_px[s] = float(it.get("lastPrice") or 0)
                except Exception:
                    pass
        print(f"[{utc_now_iso()}] Warmup complete. Hardened Strategy B v2 Paper ready (depths={self.depths}, cb={self.cb_mode}, sl=-{self.catastrophic_sl_bps:.0f}bp).", flush=True)

    def _compute_features_and_breaker(self, depth_bps: float, ts_ms: int):
        if int(self.bar_len.min()) < 1445:
            return None, False
        W = 1445
        O = np.empty((self.ns, W), np.float64)
        H = np.empty((self.ns, W), np.float64)
        L = np.empty((self.ns, W), np.float64)
        C = np.empty((self.ns, W), np.float64)
        TV = np.empty((self.ns, W), np.float64)
        for s in range(self.ns):
            n = int(self.bar_len[s])
            O[s] = self.O[s, n - W:n]; H[s] = self.H[s, n - W:n]; L[s] = self.L[s, n - W:n]
            C[s] = self.C[s, n - W:n]; TV[s] = self.TV[s, n - W:n]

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
        wick120 = (
            ((O[:, -60:] - L[:, -60:]) / np.maximum(O[:, -60:], 1e-12) >= 0.012) |
            ((H[:, -60:] - O[:, -60:]) / np.maximum(O[:, -60:], 1e-12) >= 0.012)
        ).sum(axis=0)
        rw5_v, rw15_v, rw60_v = float(wick120[-5:].sum()), float(wick120[-15:].sum()), float(wick120.sum())

        # Causal cross-market waterfall circuit breaker check
        cb_trig = False
        if self.cb_mode == "cb_moderate":
            cb_trig = (rw15_v >= 8.0) or (btc_r15_v <= -150.0) or (btc_r60_v <= -250.0) or (cs_fd15_v >= 0.90 and cs_med15_v <= -80.0)
        elif self.cb_mode == "cb_strict":
            cb_trig = (rw15_v >= 5.0) or (btc_r15_v <= -100.0) or (btc_r60_v <= -180.0) or (cs_fd15_v >= 0.85 and cs_med15_v <= -60.0)

        ts_sec = ts_ms // 1000
        hr = (ts_sec % 86400) / 3600.0
        dow = ((ts_sec // 86400) + 3) % 7
        sd_f = np.ones(self.ns, np.float64)
        X_51 = np.column_stack([
            sd_f,
            r1m, r5m, r15m, r60m, r240m, r1440m,
            sd_f * r5m, sd_f * r15m, sd_f * r60m, sd_f * r240m,
            atr15, atr60, atr240,
            atr15 / np.maximum(atr240, 1.0), atr60 / np.maximum(atr1440, 1.0),
            depth_bps / np.maximum(atr60, 1.0), depth_bps / np.maximum(atr240, 1.0),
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
            np.full(self.ns, float(depth_bps)),  # Feature #51: depth_bps for pooled multi-depth GBDT v2!
        ]).astype(np.float32)
        return np.nan_to_num(X_51, nan=0.0, posinf=0.0, neginf=0.0), cb_trig

    def _check_risk_halts(self):
        cur_day = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
        if cur_day != self.day_utc:
            self.day_utc = cur_day
            self.day_start_usd = self.equity_usd
            if self.halted_reason and self.halted_reason.startswith("DAILY_KILL"):
                self.halted_reason = None
        day_pnl_pct = 100.0 * (self.equity_usd / max(self.day_start_usd, 1.0) - 1.0)
        dd_pct = 100.0 * (self.peak_usd - self.equity_usd) / max(self.peak_usd, 1.0)
        if dd_pct >= MAX_DD_KILL_PCT:
            self.halted_reason = f"EMERGENCY_MAX_DD_{dd_pct:.2f}pct"
        elif day_pnl_pct <= DAILY_KILL_PCT:
            self.halted_reason = f"DAILY_KILL_{day_pnl_pct:.2f}pct"

    def requote_all_symbols(self, now_ms: int):
        self._check_risk_halts()
        for s in range(self.ns):
            for q in self.armed_quotes[s]:
                if q["cancel_at_ms"] is None:
                    q["cancel_at_ms"] = now_ms + LATENCY_MS

        if self.halted_reason:
            self.write_status(now_ms)
            return

        armed_summary = []
        for depth_bps in self.depths:
            skey = f"bps_{int(depth_bps)}__long_only"
            X_51, cb_trig = self._compute_features_and_breaker(depth_bps, now_ms)
            if cb_trig:
                self.cb_blocked_until_ms = max(self.cb_blocked_until_ms, now_ms + self.cb_cooldown_ms)
            if X_51 is None or now_ms < self.cb_blocked_until_ms:
                continue

            scores = self.scorer.score_batch(X_51)
            thr = self.scorer.current_threshold(skey)
            df = depth_bps * 1e-4
            for s in range(self.ns):
                if s in self.open_positions:
                    continue
                if scores[s] < thr:
                    continue
                bb, aa = self.bid1[s], self.ask1[s]
                if not (np.isfinite(bb) and np.isfinite(aa) and bb > 0 and aa >= bb):
                    continue
                mid = 0.5 * (bb + aa)
                bid_px = mid * (1.0 - df)
                self.armed_quotes[s].append({
                    "sleeve": skey, "depth_bps": depth_bps,
                    "bid_px": bid_px, "anchor_mid": mid,
                    "score": float(scores[s]), "thr": thr,
                    "active_from_ms": now_ms + LATENCY_MS, "cancel_at_ms": None,
                })
                armed_summary.append({"sym": self.symbols[s], "sleeve": skey, "score": round(float(scores[s]), 4), "thr": round(thr, 4)})

        with open(self.state_dir / "signals.jsonl", "a") as fp:
            fp.write(json.dumps({
                "ts_utc": utc_now_iso(), "n_armed": len(armed_summary),
                "cb_active": now_ms < self.cb_blocked_until_ms,
                "open_positions": len(self.open_positions),
                "top5": sorted(armed_summary, key=lambda x: -x["score"])[:5],
            }) + "\n")
        self.write_status(now_ms)

    def on_public_trade(self, s: int, rx_ms: int, px: float, qty: float):
        self.last_px[s] = px
        self.last_ws_ms = rx_ms

        pos = self.open_positions.get(s)
        if pos is not None:
            # 1. Catastrophic wide tail stop (-8.0% default) checked BEFORE TP!
            if self.catastrophic_sl_bps > 0 and px <= pos["sl_px"]:
                bb = self.bid1[s] if (np.isfinite(self.bid1[s]) and self.bid1[s] > 0) else px
                self._close_position(s, rx_ms, min(bb, pos["sl_px"]), reason="CATASTROPHIC_SL", half_spread_bps=0.0)
                return
            # 2. Passive TP (strict trade-through px > tp_px after 250ms placement latency)
            if rx_ms >= pos["tp_active_ms"] and px > pos["tp_px"]:
                self._close_position(s, rx_ms, pos["tp_px"], reason="TP_PASSIVE", half_spread_bps=0.0)
                return

        qs = self.armed_quotes[s]
        if not qs:
            return
        alive = [q for q in qs if q["cancel_at_ms"] is None or rx_ms < q["cancel_at_ms"]]
        self.armed_quotes[s] = alive
        if not alive or s in self.open_positions or len(self.open_positions) >= self.max_concurrent:
            return

        for q in sorted(alive, key=lambda x: (-x["depth_bps"], -x["score"])):
            if rx_ms >= q["active_from_ms"] and px < q["bid_px"]:
                self.scorer.record_candidate_score(q["sleeve"], q["score"])
                self._open_position(s, rx_ms, q, px)
                self.armed_quotes[s] = []
                break

    def _open_position(self, s: int, rx_ms: int, q: dict, trigger_px: float):
        slot_usd = self.equity_usd / float(self.max_concurrent)
        sl_px = q["bid_px"] * (1.0 - self.catastrophic_sl_bps * 1e-4) if self.catastrophic_sl_bps > 0 else 0.0
        self.open_positions[s] = {
            "symbol": self.symbols[s], "sleeve": q["sleeve"], "depth_bps": q["depth_bps"],
            "score": q["score"], "entry_ms": rx_ms, "entry_utc": utc_now_iso(),
            "fill_px": q["bid_px"], "trigger_px": trigger_px, "tp_px": q["anchor_mid"],
            "sl_px": sl_px, "tp_active_ms": rx_ms + LATENCY_MS, "deadline_ms": rx_ms + TTL_MS,
            "notional_usd": slot_usd, "was_cancel_race": q["cancel_at_ms"] is not None,
        }
        print(
            f"[{utc_now_iso()}] PAPER FILL LONG {self.symbols[s]} ({q['sleeve']}) "
            f"fill={q['bid_px']:.6g} tp={q['anchor_mid']:.6g} sl={sl_px:.6g} score={q['score']:.4f} open={len(self.open_positions)}/{self.max_concurrent}",
            flush=True,
        )
        self.write_status(rx_ms)

    def _close_position(self, s: int, rx_ms: int, exit_px: float, reason: str, half_spread_bps: float):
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

        self.total_trades += 1
        if net_bps > 0:
            self.win_trades += 1
        if reason == "TP_PASSIVE":
            self.tp_hits += 1
        elif reason == "CATASTROPHIC_SL":
            self.sl_hits += 1
        self.realized_bps_sum += net_bps

        rec = {
            "closed_utc": utc_now_iso(), "entry_utc": pos["entry_utc"],
            "hold_s": round((rx_ms - pos["entry_ms"]) / 1000.0, 1),
            "symbol": pos["symbol"], "sleeve": pos["sleeve"], "depth_bps": pos["depth_bps"],
            "score": round(pos["score"], 5), "fill_px": pos["fill_px"], "exit_px": exit_px,
            "reason": reason, "was_cancel_race": pos["was_cancel_race"],
            "timeout_half_spread_bps": round(half_spread_bps, 3),
            "gross_bps": round(gross_bps, 2), "fee_bps": fee_bps, "net_vip0_bps": round(net_bps, 2),
            "pnl_1000_usd": round(pnl_usd, 4), "equity_1000_usd": round(self.equity_usd, 2),
            "equity_189_usd": round(self.live_scale_usd * (self.equity_usd / self.initial_usd), 2),
        }
        with open(self.state_dir / "trades.jsonl", "a") as fp:
            fp.write(json.dumps(rec) + "\n")
        print(f"[{utc_now_iso()}] PAPER CLOSE {pos['symbol']} ({reason}) net={net_bps:+.2f}bp eq=${self.equity_usd:.2f}", flush=True)
        self._check_risk_halts()
        self.write_status(rx_ms)

    def check_timeouts(self, now_ms: int):
        for s in list(self.open_positions.keys()):
            pos = self.open_positions[s]
            if now_ms >= pos["deadline_ms"] + LATENCY_MS:
                bb, aa = self.bid1[s], self.ask1[s]
                if np.isfinite(bb) and np.isfinite(aa) and bb > 0 and aa >= bb:
                    hs = 1e4 * (0.5 * (aa - bb)) / (0.5 * (aa + bb))
                    ex_px = bb
                else:
                    ex_px = self.last_px[s] if np.isfinite(self.last_px[s]) else pos["fill_px"]
                    hs = 2.0
                self._close_position(s, now_ms, ex_px, reason="TTL_60M_TAKER", half_spread_bps=hs)

    def write_status(self, now_ms: int):
        n_armed = sum(len([q for q in qs if q["cancel_at_ms"] is None]) for qs in self.armed_quotes.values())
        st = {
            "mode": "PAPER_ONLY_ZERO_REAL_MONEY",
            "model_id": self.scorer.model_id,
            "model_sha256": self.scorer.sha256,
            "depths_bps": self.depths,
            "circuit_breaker_mode": self.cb_mode,
            "circuit_breaker_active": now_ms < self.cb_blocked_until_ms,
            "catastrophic_sl_bps": self.catastrophic_sl_bps,
            "updated_utc": utc_now_iso(), "started_at_utc": self.started_at_utc,
            "day_utc": self.day_utc, "halted_reason": self.halted_reason,
            "symbols_tracked": self.ns, "min_bars_ready": int(self.bar_len.min()),
            "armed_quotes": n_armed, "open_positions_count": len(self.open_positions),
            "open_positions": [
                {"symbol": p["symbol"], "sleeve": p["sleeve"], "fill_px": p["fill_px"], "tp_px": p["tp_px"], "sl_px": p["sl_px"]}
                for p in self.open_positions.values()
            ],
            "total_trades": self.total_trades, "win_trades": self.win_trades,
            "win_rate": round(self.win_trades / self.total_trades, 4) if self.total_trades else 0.0,
            "tp_hits": self.tp_hits, "sl_hits": self.sl_hits,
            "mean_net_vip0_bps": round(self.realized_bps_sum / self.total_trades, 2) if self.total_trades else 0.0,
            "realized_bps_sum": round(self.realized_bps_sum, 2),
            "equity_1000_usd": round(self.equity_usd, 2), "peak_1000_usd": round(self.peak_usd, 2),
            "day_start_usd": round(self.day_start_usd, 2),
            "total_return_pct": round(100.0 * (self.equity_usd / self.initial_usd - 1.0), 3),
            "max_dd_pct": round(self.max_dd_pct, 3),
            "equity_189_usd": round(self.live_scale_usd * (self.equity_usd / self.initial_usd), 2),
            "ws_age_ms": max(0, now_ms - self.last_ws_ms) if self.last_ws_ms else -1,
        }
        tmp = self.state_dir / "status.json.tmp"
        tmp.write_text(json.dumps(st, indent=2) + "\n")
        tmp.replace(self.state_dir / "status.json")


async def run_paper_loop(engine: PaperPortfolioEngineV2):
    ws_url = "wss://stream.bybit.com/v5/public/linear"
    topics = []
    for sym in engine.symbols:
        topics.extend([f"publicTrade.{sym}", f"tickers.{sym}", f"kline.1.{sym}"])

    last_minute_bucket = int(time.time()) // 60
    engine.requote_all_symbols(int(time.time() * 1000))

    async def scheduler():
        nonlocal last_minute_bucket
        while True:
            await asyncio.sleep(0.5)
            now_ms = int(time.time() * 1000)
            engine.check_timeouts(now_ms)
            cur_min = (now_ms // 1000) // 60
            if cur_min > last_minute_bucket:
                await asyncio.sleep(1.5)
                last_minute_bucket = cur_min
                engine.requote_all_symbols(int(time.time() * 1000))

    sched_task = asyncio.create_task(scheduler())
    try:
        while True:
            try:
                async with websockets.connect(ws_url, ping_interval=20, ping_timeout=20, max_queue=4096) as ws:
                    print(f"[{utc_now_iso()}] Connected Bybit Public Linear WS ({len(topics)} topics)", flush=True)
                    for i in range(0, len(topics), 10):
                        await ws.send(json.dumps({"op": "subscribe", "args": topics[i:i + 10]}))
                        await asyncio.sleep(0.05)
                    async for raw in ws:
                        rx_ms = int(time.time() * 1000)
                        msg = json.loads(raw)
                        topic = msg.get("topic")
                        if not topic:
                            continue
                        data = msg.get("data")
                        if topic.startswith("publicTrade."):
                            s = engine.sym_idx.get(topic.split(".", 1)[1])
                            if s is not None and isinstance(data, list):
                                for tr in data:
                                    engine.on_public_trade(s, rx_ms, float(tr["p"]), float(tr["v"]))
                        elif topic.startswith("tickers."):
                            s = engine.sym_idx.get(topic.split(".", 1)[1])
                            if s is not None and isinstance(data, dict):
                                if data.get("bid1Price"):
                                    engine.bid1[s] = float(data["bid1Price"])
                                if data.get("ask1Price"):
                                    engine.ask1[s] = float(data["ask1Price"])
                                if data.get("lastPrice"):
                                    engine.last_px[s] = float(data["lastPrice"])
                                engine.last_ws_ms = rx_ms
                        elif topic.startswith("kline.1."):
                            s = engine.sym_idx.get(topic.split(".", 2)[2])
                            if s is not None and isinstance(data, list):
                                for kl in data:
                                    if kl.get("confirm"):
                                        engine._append_bar(
                                            s, int(kl["start"]),
                                            float(kl["open"]), float(kl["high"]), float(kl["low"]),
                                            float(kl["close"]), float(kl["turnover"]),
                                        )
            except Exception as exc:
                print(f"[{utc_now_iso()}] WS reconnect after error: {exc}", flush=True)
                await asyncio.sleep(3.0)
    finally:
        sched_task.cancel()


def main():
    model_path = Path(os.environ.get("STRATEGY_B_MODEL", "/opt/bybit-paper/strategy-b-paper/strategy_b_gbdt_v2.json"))
    expected_sha = os.environ.get("STRATEGY_B_MODEL_SHA256", "")
    state_dir = Path(os.environ.get("STRATEGY_B_STATE_DIR", "/opt/bybit-paper/strategy-b-paper/state"))
    depths_env = os.environ.get("STRATEGY_B_DEPTHS", "200")
    depths = tuple(float(x.strip()) for x in depths_env.split(",") if x.strip())

    scorer = FrozenStrategyBV2Scorer(model_path, expected_sha=expected_sha)
    print(f"[{utc_now_iso()}] Loaded FROZEN {scorer.model_id} sha={scorer.sha256[:16]} depths={depths} [PAPER ONLY]", flush=True)
    engine = PaperPortfolioEngineV2(scorer, state_dir, depths=depths)
    engine.warmup_from_public_rest()
    asyncio.run(run_paper_loop(engine))


if __name__ == "__main__":
    main()
