"""Monday RSI-R25 Live L2 Orderbook Queue 5-Book Shadow Engine (SHADOW ONLY — ZERO REAL MONEY).

Runs 5 independent shadow books side-by-side on the EXACT same live Bybit V5 Linear Public WebSocket stream
(`orderbook.50` + `publicTrade` + `kline.1` across 36 Established_All symbols):
  1. `arm0_zerofit_200bp_cb`               — Unfiltered 200bp baseline + cb_moderate + -800bp SL
  2. `arm1_r25_gbdt_v2_seed42`             — Deep-Only All-Neg GBDT v2 (seed 42, X_51) + rolling_q50 + cb_moderate
  3. `arm2_r25_deep_allneg_lgbm_3seed`     — Foundry R25 Deep-Only All-Neg 3-Seed LightGBM (X_51) + rolling_q50
  4. `arm3_r25_deep_allneg_dl_resnet_3seed`— Foundry R25 Deep-Only All-Neg 3-Seed Pure-NumPy 1D ResNet (12ch seq)
  5. `arm4_r25_deep_allneg_hetero_lgb_dl`  — Foundry R25 Deep-Only All-Neg 50% LightGBM + 50% 1D ResNet

Key L2 Microstructure & Safety Properties:
  - ZERO private API keys, ZERO order signing, ZERO real capital (strictly public read-only Bybit WS/REST).
  - ZERO PyTorch runtime dependency: runs exact Folded Conv1d+BN 3-seed ResNet in pure NumPy (< 20 ms/min, < 90 MB RSS).
  - Real 50-level L2 book tracking (`orderbook.50`): records exact `queue_ahead_qty` / `queue_ahead_usd` resting >= bid_px,
    and evaluates BOTH strict trade-through fills AND realistic L2 queue consumption + live L2 `bid1` slippage + 250ms cancel-race.
  - SHA-256 verifies every frozen model file against `shadow_manifest_r25.json` fail-closed at startup.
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
from collections import deque
from pathlib import Path

import lightgbm as lgb
import numpy as np
import requests
import websockets

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from numpy_resnet_infer import NumpyMultiDepthASNet

FEE_MAKER_BPS = 2.0
FEE_TAKER_BPS = 5.5
LATENCY_MS = 250
TTL_MS = 60 * 60 * 1000
WARMUP_BARS = 1500
RING_LEN = 1600
DEPTH_BPS = 200.0
CATASTROPHIC_SL_BPS = 800.0
MAX_CONCURRENT = 4
CB_COOLDOWN_MS = 60 * 60 * 1000
SEQ_LEN = 60


def utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def _sigmoid_np(x: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-np.clip(x, -20.0, 20.0)))


def calibrated_score(p_win: np.ndarray, p_tail: np.ndarray, e_net: np.ndarray) -> np.ndarray:
    return (0.45 * p_win + 0.35 * (1.0 - p_tail) + 0.20 * _sigmoid_np(e_net / 150.0)).astype(np.float64)


class VerifiedR25ShadowBundle:
    """Loads & SHA-256-verifies Foundry-trained R25 3-Seed LightGBM (X_51) and Pure-NumPy 3-Seed ResNet."""

    def __init__(self, bundle_dir: Path):
        man_path = bundle_dir / "shadow_manifest_r25.json"
        if not man_path.exists():
            raise FileNotFoundError(f"Missing shadow_manifest_r25.json in {bundle_dir}")
        self.manifest = json.loads(man_path.read_text())
        if not self.manifest.get("verified"):
            raise RuntimeError("Refusing to load unverified R25 shadow bundle!")
        self.manifest_sha = sha256_file(man_path)
        for fname, info in self.manifest["files"].items():
            fp = bundle_dir / fname
            got = sha256_file(fp)
            if got != info["sha256"]:
                raise RuntimeError(f"SHA-256 mismatch on {fname}: got {got} expected {info['sha256']}")

        self.symbols = list(self.manifest["symbols"])
        self.seeds = [int(s) for s in self.manifest["seeds"]]
        self.rolling_window = int(self.manifest.get("rolling_window", 200))
        self.rolling_q = float(self.manifest.get("rolling_q", 0.50))

        # 1. R25 Deep All-Neg 3-Seed LightGBM (X_51 features, 3 heads per seed matching score_gbdt)
        l3 = json.loads((bundle_dir / "r25_deep_allneg_lgbm_3seed.json").read_text())
        self.lgb_seeds = {}
        for sd in self.seeds:
            md = l3["models"][str(sd)]
            self.lgb_seeds[sd] = {
                "clf_std": lgb.Booster(model_str=md["clf_std_str"]),
                "clf_et": lgb.Booster(model_str=md["clf_et_str"]),
                "reg": lgb.Booster(model_str=md["reg_str"]),
            }
        lgb_seed_list = [float(x) for x in l3["rolling_seed_scores"][-self.rolling_window:]]
        self.seed_buf_g1 = deque(lgb_seed_list, maxlen=self.rolling_window)
        self.seed_buf_lgb = deque(lgb_seed_list, maxlen=self.rolling_window)

        # 2. R25 Deep All-Neg 3-Seed Pure-NumPy ResNet (12ch sequence + 4ch depth)
        z = np.load(bundle_dir / "r25_deep_allneg_resnet_3seed_numpy.npz")
        w_dict = {k: z[k] for k in z.files}
        self.norm_mu = w_dict["norm_mu"].astype(np.float32)  # [1, 1, 12]
        self.norm_sd = w_dict["norm_sd"].astype(np.float32)  # [1, 1, 12]
        self.dl_nets = {sd: NumpyMultiDepthASNet(w_dict, f"s{sd}") for sd in self.seeds}
        self.seed_buf_dl = deque([float(x) for x in w_dict["rolling_seed_scores_dl"][-self.rolling_window:]], maxlen=self.rolling_window)
        self.seed_buf_hetero = deque([float(x) for x in w_dict["rolling_seed_scores_hetero"][-self.rolling_window:]], maxlen=self.rolling_window)

    def _score_gbdt_seed(self, sd: int, X_51: np.ndarray) -> np.ndarray:
        m = self.lgb_seeds[sd]
        return (
            0.45 * m["clf_std"].predict(X_51)
            + 0.35 * m["clf_et"].predict(X_51)
            + 0.20 * _sigmoid_np(m["reg"].predict(X_51) / 150.0)
        ).astype(np.float64)

    def score_all_arms(self, X_54: np.ndarray, X_seq: np.ndarray, depth_feat: np.ndarray) -> dict:
        X_51 = X_54[:, :51]
        l_scs = [self._score_gbdt_seed(sd, X_51) for sd in self.seeds]
        sc_g1 = l_scs[0]
        sc_lgb = np.mean(l_scs, axis=0)

        d_scs = []
        for sd in self.seeds:
            en, pw, pt, _ = self.dl_nets[sd].predict_calibrated(X_seq, depth_feat)
            d_scs.append(calibrated_score(pw, pt, en))
        sc_dl = np.mean(d_scs, axis=0)

        sc_hetero = 0.5 * sc_lgb + 0.5 * sc_dl
        return {
            "arm0_zerofit_200bp_cb": np.ones(len(X_54), dtype=np.float64),
            "arm1_r25_gbdt_v2_seed42": sc_g1.astype(np.float64),
            "arm2_r25_deep_allneg_lgbm_3seed": sc_lgb.astype(np.float64),
            "arm3_r25_deep_allneg_dl_resnet_3seed": sc_dl.astype(np.float64),
            "arm4_r25_deep_allneg_hetero_lgb_dl": sc_hetero.astype(np.float64),
        }


class ShadowBook:
    """One independent zero-capital shadow book with both trade-through & L2-queue fill tracking."""

    def __init__(self, arm_name: str, symbols: list, use_q50: bool, seed_buf: deque, rolling_window: int, rolling_q: float, state_dir: Path):
        self.arm = arm_name
        self.symbols = symbols
        self.ns = len(symbols)
        self.use_q50 = use_q50
        self.score_buf = deque(seed_buf, maxlen=rolling_window) if seed_buf is not None else deque(maxlen=rolling_window)
        self.rolling_q = rolling_q
        self.state_dir = state_dir

        self.armed_quotes = {i: [] for i in range(self.ns)}
        self.open_positions = {}
        self.last_fill_ms_by_sym = {}

        self.initial_usd = 1000.0
        self.equity_usd = 1000.0
        self.peak_usd = 1000.0
        self.max_dd_pct = 0.0
        self.total_trades = 0
        self.win_trades = 0
        self.tp_hits = 0
        self.sl_hits = 0
        self.realized_bps_sum = 0.0
        self.l2_queue_confirmed_fills = 0
        self.l2_covered_fills = 0
        self.same_sym_60m_fills = 0
        self.sym_counts = {}
        self._load_persisted()

    def _load_persisted(self):
        p = self.state_dir / f"trades_{self.arm}.jsonl"
        if not p.exists():
            return
        for line in p.read_text().splitlines():
            if not line.strip():
                continue
            r = json.loads(line)
            self.total_trades += 1
            nb = float(r["net_vip0_bps"])
            self.realized_bps_sum += nb
            if nb > 0:
                self.win_trades += 1
            if r["reason"] == "TP_PASSIVE":
                self.tp_hits += 1
            elif r["reason"] == "CATASTROPHIC_SL":
                self.sl_hits += 1
            if r.get("l2_queue_confirmed"):
                self.l2_queue_confirmed_fills += 1
            if r.get("l2_covered_to_bid"):
                self.l2_covered_fills += 1
            if r.get("same_sym_within_60m"):
                self.same_sym_60m_fills += 1
            sym = r["symbol"]
            self.sym_counts[sym] = self.sym_counts.get(sym, 0) + 1
            self.equity_usd = float(r["equity_1000_usd"])
            self.peak_usd = max(self.peak_usd, self.equity_usd)
            self.max_dd_pct = max(self.max_dd_pct, 100.0 * (self.peak_usd - self.equity_usd) / max(self.peak_usd, 1.0))

    def current_threshold(self) -> float:
        if not self.use_q50:
            return -1e9
        if len(self.score_buf) >= 20:
            return float(np.quantile(list(self.score_buf), self.rolling_q))
        return 0.50

    def requote(self, now_ms: int, scores: np.ndarray, cb_active: bool, bid1: np.ndarray, ask1: np.ndarray, l2_snapshot_fn) -> dict:
        for s in range(self.ns):
            for q in self.armed_quotes[s]:
                if q["cancel_at_ms"] is None:
                    q["cancel_at_ms"] = now_ms + LATENCY_MS
        if cb_active:
            return {"n_armed": 0, "thr": round(self.current_threshold(), 4)}

        thr = self.current_threshold()
        df = DEPTH_BPS * 1e-4
        n_armed = 0
        for s in range(self.ns):
            if s in self.open_positions:
                continue
            if self.use_q50 and scores[s] < thr:
                continue
            bb, aa = bid1[s], ask1[s]
            if not (np.isfinite(bb) and np.isfinite(aa) and bb > 0 and aa >= bb):
                continue
            mid = 0.5 * (bb + aa)
            bid_px = mid * (1.0 - df)
            q_ahead_qty, q_ahead_usd, covered, low_l2 = l2_snapshot_fn(s, bid_px)
            self.armed_quotes[s].append({
                "depth_bps": DEPTH_BPS,
                "bid_px": bid_px,
                "anchor_mid": mid,
                "score": float(scores[s]),
                "thr": float(thr),
                "active_from_ms": now_ms + LATENCY_MS,
                "cancel_at_ms": None,
                "queue_ahead_qty": q_ahead_qty,
                "queue_ahead_usd": q_ahead_usd,
                "l2_covered_to_bid": covered,
                "l2_lowest_bid_px": low_l2,
                "cum_sell_qty_le_bid": 0.0,
            })
            n_armed += 1
        return {"n_armed": n_armed, "thr": round(thr, 4)}

    def on_trade(self, s: int, rx_ms: int, px: float, qty: float, side: str, bid1_px: float):
        pos = self.open_positions.get(s)
        if pos is not None:
            if px <= pos["sl_px"]:
                ex_px = min(bid1_px, pos["sl_px"]) if (np.isfinite(bid1_px) and bid1_px > 0) else pos["sl_px"]
                self._close(s, rx_ms, ex_px, reason="CATASTROPHIC_SL", half_spread_bps=0.0)
                return
            if rx_ms >= pos["tp_active_ms"] and px > pos["tp_px"]:
                self._close(s, rx_ms, pos["tp_px"], reason="TP_PASSIVE", half_spread_bps=0.0)
                return

        qs = self.armed_quotes[s]
        if not qs:
            return
        alive = [q for q in qs if q["cancel_at_ms"] is None or rx_ms < q["cancel_at_ms"]]
        self.armed_quotes[s] = alive
        if not alive or s in self.open_positions or len(self.open_positions) >= MAX_CONCURRENT:
            return

        for q in alive:
            if rx_ms < q["active_from_ms"]:
                continue
            if px <= q["bid_px"] and side == "Sell":
                q["cum_sell_qty_le_bid"] += qty
            if px < q["bid_px"]:
                l2_q_ok = (not q["l2_covered_to_bid"]) or (q["cum_sell_qty_le_bid"] >= q["queue_ahead_qty"]) or (px < q["bid_px"] * 0.9999)
                if self.use_q50:
                    self.score_buf.append(q["score"])
                self._open(s, rx_ms, q, px, l2_q_ok)
                self.armed_quotes[s] = []
                break

    def _open(self, s: int, rx_ms: int, q: dict, trig_px: float, l2_q_ok: bool):
        slot_usd = self.equity_usd / float(MAX_CONCURRENT)
        sl_px = q["bid_px"] * (1.0 - CATASTROPHIC_SL_BPS * 1e-4)
        prev_ms = self.last_fill_ms_by_sym.get(s, 0)
        same_60m = (prev_ms > 0) and ((rx_ms - prev_ms) < 3600_000)
        self.last_fill_ms_by_sym[s] = rx_ms
        self.open_positions[s] = {
            "symbol": self.symbols[s], "depth_bps": q["depth_bps"], "score": q["score"], "thr": q["thr"],
            "entry_ms": rx_ms, "entry_utc": utc_now_iso(), "fill_px": q["bid_px"], "trigger_px": trig_px,
            "tp_px": q["anchor_mid"], "sl_px": sl_px, "tp_active_ms": rx_ms + LATENCY_MS,
            "deadline_ms": rx_ms + TTL_MS, "notional_usd": slot_usd,
            "was_cancel_race": q["cancel_at_ms"] is not None,
            "queue_ahead_usd": round(q["queue_ahead_usd"], 2),
            "l2_covered_to_bid": bool(q["l2_covered_to_bid"]),
            "l2_queue_confirmed": bool(l2_q_ok),
            "cum_sell_qty_le_bid": round(q["cum_sell_qty_le_bid"], 6),
            "same_sym_within_60m": same_60m,
        }
        with open(self.state_dir / "l2_fills.jsonl", "a") as fp:
            fp.write(json.dumps({"arm": self.arm, **self.open_positions[s]}) + "\n")
        print(
            f"[{utc_now_iso()}] SHADOW FILL [{self.arm}] {self.symbols[s]} "
            f"px={q['bid_px']:.6g} sc={q['score']:.4f} q_ahead=${q['queue_ahead_usd']:.0f} "
            f"l2_cov={q['l2_covered_to_bid']} l2_q_ok={l2_q_ok} cr={q['cancel_at_ms'] is not None}",
            flush=True,
        )

    def _close(self, s: int, rx_ms: int, exit_px: float, reason: str, half_spread_bps: float):
        pos = self.open_positions.pop(s)
        gross_bps = 1e4 * (exit_px - pos["fill_px"]) / pos["fill_px"]
        fee_bps = (FEE_MAKER_BPS + FEE_MAKER_BPS) if reason == "TP_PASSIVE" else (FEE_MAKER_BPS + FEE_TAKER_BPS)
        net_bps = gross_bps - fee_bps
        pnl_usd = pos["notional_usd"] * net_bps * 1e-4

        self.equity_usd = max(1.0, self.equity_usd + pnl_usd)
        self.peak_usd = max(self.peak_usd, self.equity_usd)
        self.max_dd_pct = max(self.max_dd_pct, 100.0 * (self.peak_usd - self.equity_usd) / max(self.peak_usd, 1.0))

        self.total_trades += 1
        if net_bps > 0:
            self.win_trades += 1
        if reason == "TP_PASSIVE":
            self.tp_hits += 1
        elif reason == "CATASTROPHIC_SL":
            self.sl_hits += 1
        if pos["l2_queue_confirmed"]:
            self.l2_queue_confirmed_fills += 1
        if pos["l2_covered_to_bid"]:
            self.l2_covered_fills += 1
        if pos["same_sym_within_60m"]:
            self.same_sym_60m_fills += 1
        self.realized_bps_sum += net_bps
        sym = pos["symbol"]
        self.sym_counts[sym] = self.sym_counts.get(sym, 0) + 1

        rec = {
            "arm": self.arm, "closed_utc": utc_now_iso(), "entry_utc": pos["entry_utc"],
            "hold_s": round((rx_ms - pos["entry_ms"]) / 1000.0, 1),
            "symbol": sym, "depth_bps": pos["depth_bps"], "score": round(pos["score"], 5), "thr": round(pos["thr"], 5),
            "fill_px": pos["fill_px"], "exit_px": exit_px, "reason": reason,
            "was_cancel_race": pos["was_cancel_race"],
            "queue_ahead_usd": pos["queue_ahead_usd"],
            "l2_covered_to_bid": pos["l2_covered_to_bid"],
            "l2_queue_confirmed": pos["l2_queue_confirmed"],
            "same_sym_within_60m": pos["same_sym_within_60m"],
            "timeout_half_spread_bps": round(half_spread_bps, 3),
            "gross_bps": round(gross_bps, 2), "fee_bps": fee_bps, "net_vip0_bps": round(net_bps, 2),
            "pnl_1000_usd": round(pnl_usd, 4), "equity_1000_usd": round(self.equity_usd, 2),
        }
        with open(self.state_dir / f"trades_{self.arm}.jsonl", "a") as fp:
            fp.write(json.dumps(rec) + "\n")
        print(f"[{utc_now_iso()}] SHADOW CLOSE [{self.arm}] {sym} ({reason}) net={net_bps:+.2f}bp eq=${self.equity_usd:.2f}", flush=True)

    def check_timeouts(self, now_ms: int, bid1: np.ndarray, ask1: np.ndarray, last_px: np.ndarray):
        for s in list(self.open_positions.keys()):
            pos = self.open_positions[s]
            if now_ms >= pos["deadline_ms"] + LATENCY_MS:
                bb, aa = bid1[s], ask1[s]
                if np.isfinite(bb) and np.isfinite(aa) and bb > 0 and aa >= bb:
                    hs = 1e4 * (0.5 * (aa - bb)) / (0.5 * (aa + bb))
                    ex_px = bb
                else:
                    ex_px = last_px[s] if np.isfinite(last_px[s]) else pos["fill_px"]
                    hs = 2.0
                self._close(s, now_ms, ex_px, reason="TTL_60M_TAKER", half_spread_bps=hs)

    def summary_dict(self) -> dict:
        n_armed = sum(len([q for q in qs if q["cancel_at_ms"] is None]) for qs in self.armed_quotes.values())
        top_sym = sorted(self.sym_counts.items(), key=lambda kv: -kv[1])[0] if self.sym_counts else None
        return {
            "armed_quotes": n_armed,
            "open_positions": len(self.open_positions),
            "thr": round(self.current_threshold(), 4) if self.use_q50 else None,
            "total_trades": self.total_trades,
            "win_rate": round(self.win_trades / self.total_trades, 4) if self.total_trades else 0.0,
            "tp_hits": self.tp_hits,
            "sl_hits": self.sl_hits,
            "mean_net_vip0_bps": round(self.realized_bps_sum / self.total_trades, 2) if self.total_trades else 0.0,
            "total_return_pct": round(100.0 * (self.equity_usd / self.initial_usd - 1.0), 3),
            "max_dd_pct": round(self.max_dd_pct, 3),
            "equity_1000_usd": round(self.equity_usd, 2),
            "l2_queue_confirmed_fills": self.l2_queue_confirmed_fills,
            "l2_covered_fills": self.l2_covered_fills,
            "same_sym_60m_fills": self.same_sym_60m_fills,
            "top_symbol": f"{top_sym[0]}({top_sym[1]}/{self.total_trades})" if top_sym else None,
        }


class MondayL2ShadowEngine:
    def __init__(self, bundle: VerifiedR25ShadowBundle, state_dir: Path):
        self.bundle = bundle
        self.state_dir = state_dir
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.symbols = bundle.symbols
        self.sym_idx = {s: i for i, s in enumerate(self.symbols)}
        self.btc_idx = self.sym_idx["BTCUSDT"]
        self.ns = len(self.symbols)

        self.O = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.H = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.L = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.C = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.TV = np.full((self.ns, RING_LEN), np.nan, np.float64)
        self.bar_len = np.zeros(self.ns, np.int64)
        self.last_bar_ms = np.zeros(self.ns, np.int64)

        self.l2_bids = [{} for _ in range(self.ns)]
        self.l2_asks = [{} for _ in range(self.ns)]
        self.l2_ready = np.zeros(self.ns, np.bool_)
        self.bid1 = np.full(self.ns, np.nan, np.float64)
        self.ask1 = np.full(self.ns, np.nan, np.float64)
        self.last_px = np.full(self.ns, np.nan, np.float64)
        self.last_ws_ms = 0
        self.cb_blocked_until_ms = 0
        self.started_at_utc = utc_now_iso()
        self.last_infer_ms = 0.0

        rw, rq = bundle.rolling_window, bundle.rolling_q
        self.books = {
            "arm0_zerofit_200bp_cb": ShadowBook("arm0_zerofit_200bp_cb", self.symbols, False, None, rw, rq, state_dir),
            "arm1_r25_gbdt_v2_seed42": ShadowBook("arm1_r25_gbdt_v2_seed42", self.symbols, True, bundle.seed_buf_g1, rw, rq, state_dir),
            "arm2_r25_deep_allneg_lgbm_3seed": ShadowBook("arm2_r25_deep_allneg_lgbm_3seed", self.symbols, True, bundle.seed_buf_lgb, rw, rq, state_dir),
            "arm3_r25_deep_allneg_dl_resnet_3seed": ShadowBook("arm3_r25_deep_allneg_dl_resnet_3seed", self.symbols, True, bundle.seed_buf_dl, rw, rq, state_dir),
            "arm4_r25_deep_allneg_hetero_lgb_dl": ShadowBook("arm4_r25_deep_allneg_hetero_lgb_dl", self.symbols, True, bundle.seed_buf_hetero, rw, rq, state_dir),
        }

    def _append_bar(self, s: int, ts_ms: int, o: float, h: float, l: float, c: float, tv: float):
        if ts_ms <= self.last_bar_ms[s]:
            return
        n = int(self.bar_len[s])
        if n >= RING_LEN:
            for arr in (self.O, self.H, self.L, self.C, self.TV):
                arr[s, :-1] = arr[s, 1:]
            n = RING_LEN - 1
        self.O[s, n], self.H[s, n], self.L[s, n], self.C[s, n], self.TV[s, n] = o, h, l, c, tv
        self.bar_len[s] = n + 1
        self.last_bar_ms[s] = ts_ms

    def warmup_from_public_rest(self):
        sess = requests.Session()
        now_min_ms = (int(time.time() * 1000) // 60_000) * 60_000
        start_ms = now_min_ms - (WARMUP_BARS + 20) * 60_000
        print(f"[{utc_now_iso()}] Warming up {self.ns} symbols ({WARMUP_BARS}m public Bybit REST)...", flush=True)
        for s, sym in enumerate(self.symbols):
            rows_all = {}
            end_ms = now_min_ms - 1
            for _page in range(4):
                lst = []
                for att in range(5):
                    try:
                        r = sess.get(
                            "https://api.bybit.com/v5/market/kline",
                            params={"category": "linear", "symbol": sym, "interval": "1", "start": start_ms, "end": end_ms, "limit": 1000},
                            timeout=15,
                        )
                        r.raise_for_status()
                        j = r.json()
                        if j.get("retCode") == 0:
                            lst = (j.get("result") or {}).get("list") or []
                            break
                    except Exception:
                        pass
                    time.sleep(0.35 * (att + 1))
                if not lst:
                    break
                min_ts = None
                for row in lst:
                    ts = int(row[0])
                    if start_ms <= ts < now_min_ms:
                        rows_all[ts] = (float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[6]))
                    if min_ts is None or ts < min_ts:
                        min_ts = ts
                if min_ts is None or min_ts <= start_ms or len(lst) < 1000:
                    break
                end_ms = min_ts - 1
            for ts in sorted(rows_all.keys())[-WARMUP_BARS:]:
                self._append_bar(s, ts, *rows_all[ts])
            if self.bar_len[s] < 1450:
                print(f"[{utc_now_iso()}] WARN warmup low bars for {sym}: {int(self.bar_len[s])}", flush=True)
            time.sleep(0.03)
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
        print(f"[{utc_now_iso()}] Warmup complete: min_bars={int(self.bar_len.min())} max_bars={int(self.bar_len.max())}", flush=True)

    def on_orderbook(self, s: int, rx_ms: int, msg_type: str, data: dict):
        bids, asks = self.l2_bids[s], self.l2_asks[s]
        if msg_type == "snapshot":
            bids.clear()
            asks.clear()
        for p_s, q_s in data.get("b", []):
            p, q = float(p_s), float(q_s)
            if q <= 0.0:
                bids.pop(p, None)
            else:
                bids[p] = q
        for p_s, q_s in data.get("a", []):
            p, q = float(p_s), float(q_s)
            if q <= 0.0:
                asks.pop(p, None)
            else:
                asks[p] = q
        if bids and asks:
            self.bid1[s] = max(bids.keys())
            self.ask1[s] = min(asks.keys())
            self.l2_ready[s] = True
            self.last_ws_ms = rx_ms

    def l2_queue_ahead(self, s: int, bid_px: float) -> tuple:
        bids = self.l2_bids[s]
        if not bids:
            return 0.0, 0.0, False, 0.0
        low_px = min(bids.keys())
        covered = low_px <= bid_px
        q_qty = 0.0
        q_usd = 0.0
        for p, q in bids.items():
            if p >= bid_px:
                q_qty += q
                q_usd += p * q
        return q_qty, q_usd, covered, low_px

    def _compute_features_and_seq(self, ts_ms: int):
        if int(self.bar_len.min()) < 1450:
            return None, None, None, False
        W = 1445
        O = np.empty((self.ns, W), np.float64)
        H = np.empty((self.ns, W), np.float64)
        L = np.empty((self.ns, W), np.float64)
        C = np.empty((self.ns, W), np.float64)
        TV = np.empty((self.ns, W), np.float64)
        for s in range(self.ns):
            n = int(self.bar_len[s])
            O[s] = self.O[s, n - W:n]
            H[s] = self.H[s, n - W:n]
            L[s] = self.L[s, n - W:n]
            C[s] = self.C[s, n - W:n]
            TV[s] = self.TV[s, n - W:n]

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
        cb_trig = (rw15_v >= 8.0) or (btc_r15_v <= -150.0) or (btc_r60_v <= -250.0) or (cs_fd15_v >= 0.90 and cs_med15_v <= -80.0)

        ts_sec = ts_ms // 1000
        hr = (ts_sec % 86400) / 3600.0
        dow = ((ts_sec // 86400) + 3) % 7
        sd_f = np.ones(self.ns, np.float64)
        dp = np.full(self.ns, DEPTH_BPS, np.float64)

        X_54 = np.column_stack([
            sd_f,
            r1m, r5m, r15m, r60m, r240m, r1440m,
            r5m, r15m, r60m, r240m,
            atr15, atr60, atr240,
            atr15 / np.maximum(atr240, 1.0), atr60 / np.maximum(atr1440, 1.0),
            dp / np.maximum(atr60, 1.0), dp / np.maximum(atr240, 1.0),
            z60, z240, dd240, rl240, consec,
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
            dp, np.log(dp), dp / np.maximum(atr15, 1.0), dp / np.maximum(atr60[btc], 1.0),
        ]).astype(np.float32)
        X_54 = np.nan_to_num(X_54, nan=0.0, posinf=0.0, neginf=0.0)

        M = SEQ_LEN + 60
        Os, Hs, Ls, Cs, TVs = O[:, -M:], H[:, -M:], L[:, -M:], C[:, -M:], TV[:, -M:]
        ret1_s = np.zeros((self.ns, M), np.float32)
        vc = (Cs[:, 1:] > 0) & (Cs[:, :-1] > 0)
        ret1_s[:, 1:] = np.where(vc, np.clip(np.log(np.maximum(Cs[:, 1:], 1e-12) / np.maximum(Cs[:, :-1], 1e-12)) * 100.0, -15.0, 15.0), 0.0)
        os_safe = np.maximum(Os, 1e-12)
        hl_s = np.clip((Hs - Ls) / os_safe * 100.0, 0.0, 20.0).astype(np.float32)
        uw_s = np.clip((Hs - np.maximum(Os, Cs)) / os_safe * 100.0, 0.0, 15.0).astype(np.float32)
        lw_s = np.clip((np.minimum(Os, Cs) - Ls) / os_safe * 100.0, 0.0, 15.0).astype(np.float32)

        ltv = np.log1p(np.maximum(np.nan_to_num(TVs, nan=0.0), 0.0)).astype(np.float32)
        cs_ltv = np.cumsum(ltv, axis=1, dtype=np.float64)
        ltv_ma60 = np.zeros_like(ltv)
        ltv_ma60[:, 60:] = ((cs_ltv[:, 60:] - cs_ltv[:, :-60]) / 60.0).astype(np.float32)
        vol_sh = np.clip(ltv - ltv_ma60, -5.0, 8.0).astype(np.float32)

        btc_r1_s = np.broadcast_to(ret1_s[btc:btc + 1, :], (self.ns, M))
        cs_med_s = np.broadcast_to(np.median(ret1_s, axis=0, keepdims=True), (self.ns, M))
        cs_dn_s = np.broadcast_to((ret1_s < 0).mean(axis=0, keepdims=True).astype(np.float32), (self.ns, M))

        hl_full = 1e4 * (H[:, -(SEQ_LEN + 240):] - L[:, -(SEQ_LEN + 240):]) / np.maximum(O[:, -(SEQ_LEN + 240):], 1e-12)
        cs_hl = np.concatenate([np.zeros((self.ns, 1)), np.cumsum(np.nan_to_num(hl_full, nan=0.0), axis=1)], axis=1)
        a15_seq = (cs_hl[:, -SEQ_LEN:] - cs_hl[:, -(SEQ_LEN + 15):-15]) / 15.0
        a240_seq = (cs_hl[:, -SEQ_LEN:] - cs_hl[:, -(SEQ_LEN + 240):-240]) / 240.0
        vr_seq = np.clip(a15_seq / np.maximum(a240_seq, 1.0), 0.0, 6.0).astype(np.float32)
        tv_rk_seq = np.broadcast_to(tv_rank[:, None].astype(np.float32), (self.ns, SEQ_LEN))

        btc_lc_s = np.log(np.maximum(Cs[btc], 1e-12))
        btc_r60_seq = np.clip((btc_lc_s[60:] - btc_lc_s[:-60]) * 100.0, -25.0, 25.0).astype(np.float32)
        btc_r60_2d = np.broadcast_to(btc_r60_seq[None, :], (self.ns, SEQ_LEN))

        wb_s = ((Os > 0) & (Ls > 0) & ((Os - Ls) / os_safe >= 0.010)).sum(axis=0).astype(np.float32)
        cs_wb = np.cumsum(wb_s, dtype=np.float64)
        w15_seq = np.log1p(np.maximum(cs_wb[60:] - cs_wb[45:M - 15], 0.0)).astype(np.float32)
        w15_2d = np.broadcast_to(w15_seq[None, :], (self.ns, SEQ_LEN))

        raw_60 = np.stack([
            ret1_s[:, -SEQ_LEN:], hl_s[:, -SEQ_LEN:], uw_s[:, -SEQ_LEN:], lw_s[:, -SEQ_LEN:], vol_sh[:, -SEQ_LEN:],
            btc_r1_s[:, -SEQ_LEN:], cs_med_s[:, -SEQ_LEN:], cs_dn_s[:, -SEQ_LEN:], vr_seq, tv_rk_seq,
            btc_r60_2d, w15_2d,
        ], axis=-1)
        raw_60 = np.nan_to_num(raw_60, nan=0.0, posinf=0.0, neginf=0.0)
        norm_60 = np.clip((raw_60 - self.bundle.norm_mu) / self.bundle.norm_sd, -6.0, 6.0).astype(np.float32)
        X_seq = np.transpose(norm_60, (0, 2, 1)).copy()

        depth_feat = np.clip(np.nan_to_num(np.column_stack([
            np.full(self.ns, DEPTH_BPS / 100.0, np.float32),
            np.full(self.ns, math.log(DEPTH_BPS / 100.0), np.float32),
            (DEPTH_BPS / np.maximum(atr60, 1.0)).astype(np.float32),
            (DEPTH_BPS / np.maximum(atr240, 1.0)).astype(np.float32),
        ]), nan=0.0), -10.0, 20.0).astype(np.float32)

        return X_54, X_seq, depth_feat, cb_trig

    def requote_all(self, now_ms: int):
        t0 = time.perf_counter()
        X_54, X_seq, depth_feat, cb_trig = self._compute_features_and_seq(now_ms)
        if cb_trig:
            self.cb_blocked_until_ms = max(self.cb_blocked_until_ms, now_ms + CB_COOLDOWN_MS)
        cb_active = now_ms < self.cb_blocked_until_ms
        if X_54 is None:
            self.write_status(now_ms)
            return
        scores_by_arm = self.bundle.score_all_arms(X_54, X_seq, depth_feat)
        self.last_infer_ms = round((time.perf_counter() - t0) * 1000.0, 2)

        sig_arms = {}
        for arm_name, book in self.books.items():
            sig_arms[arm_name] = book.requote(now_ms, scores_by_arm[arm_name], cb_active, self.bid1, self.ask1, self.l2_queue_ahead)

        with open(self.state_dir / "signals.jsonl", "a") as fp:
            fp.write(json.dumps({
                "ts_utc": utc_now_iso(), "cb_active": cb_active,
                "l2_ready_syms": int(self.l2_ready.sum()), "infer_ms": self.last_infer_ms,
                "arms": sig_arms,
            }) + "\n")
        self.write_status(now_ms)

    def on_public_trade(self, s: int, rx_ms: int, px: float, qty: float, side: str):
        self.last_px[s] = px
        self.last_ws_ms = rx_ms
        bb = self.bid1[s]
        for book in self.books.values():
            book.on_trade(s, rx_ms, px, qty, side, bb)

    def check_timeouts(self, now_ms: int):
        for book in self.books.values():
            book.check_timeouts(now_ms, self.bid1, self.ask1, self.last_px)

    def write_status(self, now_ms: int):
        rss_mb = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1)
        st = {
            "mode": "SHADOW_L2_ZERO_REAL_MONEY",
            "study_id": self.bundle.manifest["study_id"],
            "model_id": self.bundle.manifest.get("model_id", "r25_deep_allneg_5book_l2_shadow"),
            "foundry_artifact_id": self.bundle.manifest.get("foundry_artifact_id", ""),
            "foundry_training_run_id": self.bundle.manifest.get("foundry_training_run_id", ""),
            "bundle_tar_sha256": self.bundle.manifest.get("bundle_tar_sha256", ""),
            "manifest_sha256": self.bundle.manifest_sha,
            "numpy_vs_pytorch_max_abs_diff": self.bundle.manifest["numpy_vs_pytorch_max_abs_diff"],
            "updated_utc": utc_now_iso(),
            "started_at_utc": self.started_at_utc,
            "symbols_tracked": self.ns,
            "min_bars_ready": int(self.bar_len.min()),
            "l2_orderbook50_ready_syms": int(self.l2_ready.sum()),
            "ws_age_ms": max(0, now_ms - self.last_ws_ms) if self.last_ws_ms else -1,
            "last_infer_ms": self.last_infer_ms,
            "peak_rss_mb": rss_mb,
            "cb_active": now_ms < self.cb_blocked_until_ms,
            "books": {k: b.summary_dict() for k, b in self.books.items()},
        }
        tmp = self.state_dir / "status.json.tmp"
        tmp.write_text(json.dumps(st, indent=2) + "\n")
        tmp.replace(self.state_dir / "status.json")


async def run_loop(engine: MondayL2ShadowEngine):
    ws_url = "wss://stream.bybit.com/v5/public/linear"
    topics = []
    for sym in engine.symbols:
        topics.extend([f"orderbook.50.{sym}", f"publicTrade.{sym}", f"kline.1.{sym}"])

    last_min = int(time.time()) // 60
    initial_quoted = False

    async def scheduler():
        nonlocal last_min, initial_quoted
        while True:
            await asyncio.sleep(0.5)
            now_ms = int(time.time() * 1000)
            engine.check_timeouts(now_ms)
            if (not initial_quoted) and int(engine.l2_ready.sum()) >= engine.ns:
                initial_quoted = True
                engine.requote_all(now_ms)
            cur_min = (now_ms // 1000) // 60
            if cur_min > last_min:
                await asyncio.sleep(1.5)
                last_min = cur_min
                initial_quoted = True
                engine.requote_all(int(time.time() * 1000))

    sched_task = asyncio.create_task(scheduler())
    try:
        while True:
            try:
                async with websockets.connect(ws_url, ping_interval=20, ping_timeout=20, max_queue=4096) as ws:
                    print(f"[{utc_now_iso()}] Connected Bybit Public Linear WS ({len(topics)} topics incl. orderbook.50)", flush=True)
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
                        if topic.startswith("orderbook.50."):
                            s = engine.sym_idx.get(topic.split(".", 2)[2])
                            if s is not None and isinstance(data, dict):
                                engine.on_orderbook(s, rx_ms, msg.get("type", "delta"), data)
                        elif topic.startswith("publicTrade."):
                            s = engine.sym_idx.get(topic.split(".", 1)[1])
                            if s is not None and isinstance(data, list):
                                for tr in data:
                                    engine.on_public_trade(s, rx_ms, float(tr["p"]), float(tr["v"]), tr.get("S", ""))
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
    bundle_dir = Path(os.environ.get("MONDAY_SHADOW_BUNDLE_DIR", "/opt/bybit-paper/monday-l2-shadow/bundle"))
    state_dir = Path(os.environ.get("MONDAY_SHADOW_STATE_DIR", "/opt/bybit-paper/monday-l2-shadow/state"))
    bundle = VerifiedR25ShadowBundle(bundle_dir)
    print(
        f"[{utc_now_iso()}] Verified R25 Shadow Bundle (artifact={bundle.manifest.get('foundry_artifact_id', '')[:8]}, "
        f"manifest_sha={bundle.manifest_sha[:12]}, numpy_diff={bundle.manifest['numpy_vs_pytorch_max_abs_diff']:.2e}) "
        f"[5-BOOK SHADOW ONLY ZERO REAL MONEY]",
        flush=True,
    )
    engine = MondayL2ShadowEngine(bundle, state_dir)
    engine.warmup_from_public_rest()
    asyncio.run(run_loop(engine))


if __name__ == "__main__":
    main()
