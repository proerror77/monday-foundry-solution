#!/usr/bin/env python3
"""Monday RSI-R30 Live Read-Only Dual-Venue L2+OFP+Liquidation 5-Book Shadow Engine
(SHADOW ONLY — ZERO PRIVATE API KEYS, ZERO ORDER SIGNING, ZERO REAL MONEY).

Consumes strictly public read-only WebSocket feeds across 36 perpetuals:
  - Bybit V5 Linear Public WS: `tickers.<SYM>`, `publicTrade.<SYM>`, `allLiquidation.<SYM>`
  - Binance USD-M Futures Public WS: `<sym>@aggTrade`, `<sym>@depth20@500ms`, `!forceOrder@arr`

Runs 5 independent shadow books side-by-side on the exact same live 5-second bars using
the SHA-256-verified frozen RSI-R30 v3 Pure-NumPy DL ensemble (ZERO PyTorch runtime dependency,
< 80 MB RSS, exact < 1e-5 bps float32 parity with PyTorch, exact Buy<->Sell odd equivariance):
  1. `book0_arm6_pas7p5_sl120`    — PRIMARY: Frozen 3-Seed CausalTCN + 3-Seed MicroTransformer (30m, 34.63bp, passive 7.5bp, SL 120bp)
  2. `book1_arm5_tfm_pas7p5_sl120`— Frozen 3-Seed Patch MicroTransformer standalone (30m, 41.46bp, passive 7.5bp, SL 120bp)
  3. `book2_arm6_taker11_sl250`   — Frozen arm6 Full VIP0 Taker sensitivity (30m, 34.63bp, taker 11bp, SL 250bp)
  4. `book3_arm1_syncfade_pas7p5` — Zero-fit synchronized cross-market forced-liq exhaustion fade control (passive 7.5bp)
  5. `book4_arm0_cont_pas7p5`     — Zero-fit directional continuation negative control (passive 7.5bp)

Compliance & Safety:
  - Addresses `gov:dir:bybit-vs-binance-liquidation-side-opposite-convention`:
      Bybit `allLiquidation` `S=="Buy"` -> `bb_fsell_liq` (long liquidated = forced SELL);
      Binance `forceOrder` `S=="SELL"` -> `bn_fsell_liq` (forced SELL).
  - Strict bar-close PIT availability (+5000ms), 250ms latency-aware passive trade-through fills,
    30-minute live warmup (360 bars) before arming shadow entries, rolling 24h per-symbol cap (4 fills),
    15m per-symbol cooldown, and fail-closed SHA-256 manifest verification at startup.
"""
import asyncio
import datetime
import json
import math
import os
import resource
import sys
import time
from collections import deque
from pathlib import Path

import numpy as np
import requests
import websockets

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE / "lib"))
sys.path.insert(0, str(HERE.parent / "lib"))
from numpy_r30_dl_infer import (
    N_CHANNELS,
    SEQ_LEN,
    NumpyR30EquivariantEnsemble,
    sha256_file,
)

SYMBOLS_36 = [
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT", "AVAXUSDT",
    "SUIUSDT", "LINKUSDT", "LTCUSDT", "BCHUSDT", "NEARUSDT", "UNIUSDT", "AAVEUSDT", "TAOUSDT",
    "HYPEUSDT", "ENAUSDT", "WLDUSDT", "XMRUSDT", "ZECUSDT", "1000PEPEUSDT", "ARBUSDT", "INJUSDT",
    "TRUMPUSDT", "FARTCOINUSDT", "PENGUUSDT", "MEMEUSDT", "STRKUSDT", "ONDOUSDT", "TIAUSDT",
    "ETHFIUSDT", "OPUSDT", "APTUSDT", "JUPUSDT", "WIFUSDT",
]
SYM_IDX = {s: i for i, s in enumerate(SYMBOLS_36)}
NS = len(SYMBOLS_36)

BIN_MS = 5000
RING_LEN = 2200              # 2200 * 5s = 3h 03m (>= 3h rolling 2160-bar baseline)
WARMUP_BARS = int(os.environ.get("R30_SHADOW_WARMUP_BARS", "360"))  # 30m default live warmup
MAX_BBO_STALE_BARS = 12      # 60s max causal L1 carry-forward
MAX_AUX_STALE_BARS = 60      # 300s max causal OI/Mark/Binance carry-forward
LARGE_BB_USD = 5000.0
LARGE_BN_USD = 10000.0
LATENCY_MS = 250
HOLD_BARS_30M = 360
COOLDOWN_BARS = 180          # 15m
MAX_CONCURRENT = 4
MAX_TRADES_PER_SYM_24H = 4
ROLLING_24H_MS = 86_400_000


def utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _signed_log1p(x: np.ndarray) -> np.ndarray:
    return (np.sign(x) * np.log1p(np.abs(x))).astype(np.float64)


def _rsum_2d(x: np.ndarray, w: int) -> np.ndarray:
    ns, nb = x.shape
    cs = np.concatenate([np.zeros((ns, 1), dtype=np.float64), np.cumsum(x, axis=1)], axis=1)
    out = np.zeros((ns, nb), dtype=np.float64)
    if nb >= w:
        out[:, w - 1:] = cs[:, w:] - cs[:, :nb - w + 1]
    for t in range(min(w - 1, nb)):
        out[:, t] = cs[:, t + 1]
    return out


def _rmean_2d(x: np.ndarray, w: int) -> np.ndarray:
    denom = np.minimum(np.arange(1, x.shape[1] + 1, dtype=np.float64), float(w))[None, :]
    return _rsum_2d(x, w) / denom


def _ema_2d_exact(x: np.ndarray, tau: float) -> np.ndarray:
    alpha = 1.0 - math.exp(-1.0 / float(tau))
    out = np.empty_like(x, dtype=np.float64)
    out[:, 0] = x[:, 0]
    for t in range(1, x.shape[1]):
        out[:, t] = (1.0 - alpha) * out[:, t - 1] + alpha * x[:, t]
    return out


class LiveBarAccumulator:
    """Thread/async-safe current 5s bar accumulator for 36 symbols across Bybit + Binance."""

    def __init__(self):
        # Persistent latest Bybit ticker state (for delta merges)
        self.bb_ticker_latest = [{} for _ in range(NS)]
        self.bb_prev_side = [0] * NS
        self.bb_cur_run = [0] * NS
        self.bn_prev_side = [0] * NS
        self.bn_cur_run = [0] * NS
        self.reset_bar()

    def reset_bar(self):
        self.bb_bid1 = np.full(NS, np.nan, np.float32)
        self.bb_ask1 = np.full(NS, np.nan, np.float32)
        self.bb_bid1_sz = np.full(NS, np.nan, np.float32)
        self.bb_ask1_sz = np.full(NS, np.nan, np.float32)
        self.bb_oi_usd = np.full(NS, np.nan, np.float32)
        self.bb_mark = np.full(NS, np.nan, np.float32)
        self.bb_index = np.full(NS, np.nan, np.float32)
        self.bb_funding = np.full(NS, np.nan, np.float32)
        self.bb_ticker_obs = np.zeros(NS, np.uint8)

        self.bb_buy_usd = np.zeros(NS, np.float32)
        self.bb_sell_usd = np.zeros(NS, np.float32)
        self.bb_lrg_buy = np.zeros(NS, np.float32)
        self.bb_lrg_sell = np.zeros(NS, np.float32)
        self.bb_buy_cnt = np.zeros(NS, np.int32)
        self.bb_sell_cnt = np.zeros(NS, np.int32)
        self.bb_same_pairs = np.zeros(NS, np.int32)
        self.bb_tot_pairs = np.zeros(NS, np.int32)
        self.bb_max_buy_run = np.zeros(NS, np.int16)
        self.bb_max_sell_run = np.zeros(NS, np.int16)
        self.bb_end_run_signed = np.zeros(NS, np.int16)
        self.bb_tr_hi = np.full(NS, np.nan, np.float32)
        self.bb_tr_lo = np.full(NS, np.nan, np.float32)

        self.bn_last = np.full(NS, np.nan, np.float32)
        self.bn_buy_usd = np.zeros(NS, np.float32)
        self.bn_sell_usd = np.zeros(NS, np.float32)
        self.bn_lrg_buy = np.zeros(NS, np.float32)
        self.bn_lrg_sell = np.zeros(NS, np.float32)
        self.bn_buy_cnt = np.zeros(NS, np.int32)
        self.bn_sell_cnt = np.zeros(NS, np.int32)
        self.bn_same_pairs = np.zeros(NS, np.int32)
        self.bn_tot_pairs = np.zeros(NS, np.int32)
        self.bn_max_buy_run = np.zeros(NS, np.int16)
        self.bn_max_sell_run = np.zeros(NS, np.int16)
        self.bn_end_run_signed = np.zeros(NS, np.int16)

        self.bn_bid5_usd = np.full(NS, np.nan, np.float32)
        self.bn_ask5_usd = np.full(NS, np.nan, np.float32)
        self.bn_bid20_usd = np.full(NS, np.nan, np.float32)
        self.bn_ask20_usd = np.full(NS, np.nan, np.float32)
        self.bn_bid5_min_usd = np.full(NS, np.nan, np.float32)
        self.bn_ask5_min_usd = np.full(NS, np.nan, np.float32)
        self.bn_depth_obs = np.zeros(NS, np.uint16)

        self.bb_fsell_liq = np.zeros(NS, np.float32)
        self.bb_fbuy_liq = np.zeros(NS, np.float32)
        self.bn_fsell_liq = np.zeros(NS, np.float32)
        self.bn_fbuy_liq = np.zeros(NS, np.float32)

    def on_bybit_ticker(self, dd: dict):
        s = SYM_IDX.get(dd.get("symbol"))
        if s is None:
            return
        st = self.bb_ticker_latest[s]
        incoming_bbo = False
        for k in ("bid1Price", "ask1Price", "bid1Size", "ask1Size", "openInterestValue", "markPrice", "indexPrice", "fundingRate"):
            v = dd.get(k)
            if v not in (None, ""):
                try:
                    fv = float(v)
                except ValueError:
                    continue
                if np.isfinite(fv):
                    st[k] = fv
                    if k in ("bid1Price", "ask1Price") and fv > 0.0:
                        incoming_bbo = True
        # Update BBO and freshness ONLY when this message carried an incoming bid1/ask1 quote!
        if incoming_bbo:
            if "bid1Price" in st:
                self.bb_bid1[s] = st["bid1Price"]
            if "ask1Price" in st:
                self.bb_ask1[s] = st["ask1Price"]
            if "bid1Size" in st:
                self.bb_bid1_sz[s] = st["bid1Size"]
            if "ask1Size" in st:
                self.bb_ask1_sz[s] = st["ask1Size"]
            self.bb_ticker_obs[s] = 1
        if "openInterestValue" in st:
            self.bb_oi_usd[s] = st["openInterestValue"]
        if "markPrice" in st:
            self.bb_mark[s] = st["markPrice"]
        if "indexPrice" in st:
            self.bb_index[s] = st["indexPrice"]
        if "fundingRate" in st:
            self.bb_funding[s] = st["fundingRate"]

    def on_bybit_trade(self, tr: dict) -> tuple:
        s = SYM_IDX.get(tr.get("s"))
        if s is None:
            return None, 0.0
        px = float(tr["p"])
        notional = px * float(tr["v"])
        sd = 1 if tr.get("S") == "Buy" else (-1 if tr.get("S") == "Sell" else 0)
        if sd == 1:
            self.bb_buy_usd[s] += notional
            self.bb_buy_cnt[s] += 1
            if notional >= LARGE_BB_USD:
                self.bb_lrg_buy[s] += notional
        elif sd == -1:
            self.bb_sell_usd[s] += notional
            self.bb_sell_cnt[s] += 1
            if notional >= LARGE_BB_USD:
                self.bb_lrg_sell[s] += notional
        if sd != 0:
            ps = self.bb_prev_side[s]
            if ps != 0:
                self.bb_tot_pairs[s] += 1
                if ps == sd:
                    self.bb_same_pairs[s] += 1
                    self.bb_cur_run[s] = min(32000, self.bb_cur_run[s] + 1) if sd == 1 else max(-32000, self.bb_cur_run[s] - 1)
                else:
                    self.bb_cur_run[s] = sd
            else:
                self.bb_cur_run[s] = sd
            self.bb_prev_side[s] = sd
            cr = self.bb_cur_run[s]
            if cr > 0 and cr > self.bb_max_buy_run[s]:
                self.bb_max_buy_run[s] = cr
            elif cr < 0 and (-cr) > self.bb_max_sell_run[s]:
                self.bb_max_sell_run[s] = -cr
            self.bb_end_run_signed[s] = cr
        if np.isnan(self.bb_tr_hi[s]) or px > self.bb_tr_hi[s]:
            self.bb_tr_hi[s] = px
        if np.isnan(self.bb_tr_lo[s]) or px < self.bb_tr_lo[s]:
            self.bb_tr_lo[s] = px
        return s, px

    def on_bybit_liquidation(self, tr: dict) -> bool:
        s = SYM_IDX.get(tr.get("s"))
        if s is None:
            return False
        notional = float(tr["p"]) * float(tr["v"])
        # Bybit S=="Buy" => LONG liquidated (forced SELL); S=="Sell" => SHORT liquidated (forced BUY)
        if tr.get("S") == "Buy":
            self.bb_fsell_liq[s] += notional
            return True
        elif tr.get("S") == "Sell":
            self.bb_fbuy_liq[s] += notional
            return True
        return False

    def on_binance_aggtrade(self, dd: dict):
        s = SYM_IDX.get(dd.get("s"))
        if s is None:
            return
        px = float(dd["p"])
        notional = px * float(dd["q"])
        self.bn_last[s] = px
        sd = -1 if dd.get("m") else 1
        if sd == -1:
            self.bn_sell_usd[s] += notional
            self.bn_sell_cnt[s] += 1
            if notional >= LARGE_BN_USD:
                self.bn_lrg_sell[s] += notional
        else:
            self.bn_buy_usd[s] += notional
            self.bn_buy_cnt[s] += 1
            if notional >= LARGE_BN_USD:
                self.bn_lrg_buy[s] += notional
        ps = self.bn_prev_side[s]
        if ps != 0:
            self.bn_tot_pairs[s] += 1
            if ps == sd:
                self.bn_same_pairs[s] += 1
                self.bn_cur_run[s] = min(32000, self.bn_cur_run[s] + 1) if sd == 1 else max(-32000, self.bn_cur_run[s] - 1)
            else:
                self.bn_cur_run[s] = sd
        else:
            self.bn_cur_run[s] = sd
        self.bn_prev_side[s] = sd
        cr = self.bn_cur_run[s]
        if cr > 0 and cr > self.bn_max_buy_run[s]:
            self.bn_max_buy_run[s] = cr
        elif cr < 0 and (-cr) > self.bn_max_sell_run[s]:
            self.bn_max_sell_run[s] = -cr
        self.bn_end_run_signed[s] = cr

    def on_binance_depth20(self, dd: dict, fallback_sym: str = ""):
        sym = dd.get("s") or fallback_sym
        s = SYM_IDX.get(sym)
        if s is None:
            return
        bids = dd.get("b") or dd.get("bids")
        asks = dd.get("a") or dd.get("asks")
        if not bids or not asks:
            return
        b5 = b20 = a5 = a20 = 0.0
        for i, lv in enumerate(bids):
            u = float(lv[0]) * float(lv[1])
            b20 += u
            if i < 5:
                b5 += u
        for i, lv in enumerate(asks):
            u = float(lv[0]) * float(lv[1])
            a20 += u
            if i < 5:
                a5 += u
        self.bn_bid5_usd[s] = b5
        self.bn_ask5_usd[s] = a5
        self.bn_bid20_usd[s] = b20
        self.bn_ask20_usd[s] = a20
        if np.isnan(self.bn_bid5_min_usd[s]) or b5 < self.bn_bid5_min_usd[s]:
            self.bn_bid5_min_usd[s] = b5
        if np.isnan(self.bn_ask5_min_usd[s]) or a5 < self.bn_ask5_min_usd[s]:
            self.bn_ask5_min_usd[s] = a5
        if self.bn_depth_obs[s] < 65000:
            self.bn_depth_obs[s] += 1

    def on_binance_forceorder(self, oo: dict) -> bool:
        s = SYM_IDX.get(oo.get("s"))
        if s is None:
            return False
        px = float(oo.get("ap") or oo.get("p") or 0.0)
        notional = px * float(oo.get("q") or 0.0)
        # Binance S=="SELL" => forced SELL (long liquidated); S=="BUY" => forced BUY (short liquidated)
        if oo.get("S") == "SELL":
            self.bn_fsell_liq[s] += notional
            return True
        elif oo.get("S") == "BUY":
            self.bn_fbuy_liq[s] += notional
            return True
        return False

    def snapshot_and_reset(self) -> dict:
        snap = {
            "bb_bid1": self.bb_bid1.copy(), "bb_ask1": self.bb_ask1.copy(),
            "bb_bid1_sz": self.bb_bid1_sz.copy(), "bb_ask1_sz": self.bb_ask1_sz.copy(),
            "bb_oi_usd": self.bb_oi_usd.copy(), "bb_mark": self.bb_mark.copy(),
            "bb_index": self.bb_index.copy(), "bb_funding": self.bb_funding.copy(),
            "bb_ticker_obs": self.bb_ticker_obs.copy(),
            "bb_buy_usd": self.bb_buy_usd.copy(), "bb_sell_usd": self.bb_sell_usd.copy(),
            "bb_lrg_buy": self.bb_lrg_buy.copy(), "bb_lrg_sell": self.bb_lrg_sell.copy(),
            "bb_same_pairs": self.bb_same_pairs.copy(), "bb_tot_pairs": self.bb_tot_pairs.copy(),
            "bb_max_buy_run": self.bb_max_buy_run.copy(), "bb_max_sell_run": self.bb_max_sell_run.copy(),
            "bb_end_run_signed": self.bb_end_run_signed.copy(),
            "bb_tr_hi": self.bb_tr_hi.copy(), "bb_tr_lo": self.bb_tr_lo.copy(),
            "bn_last": self.bn_last.copy(),
            "bn_buy_usd": self.bn_buy_usd.copy(), "bn_sell_usd": self.bn_sell_usd.copy(),
            "bn_lrg_buy": self.bn_lrg_buy.copy(), "bn_lrg_sell": self.bn_lrg_sell.copy(),
            "bn_same_pairs": self.bn_same_pairs.copy(), "bn_tot_pairs": self.bn_tot_pairs.copy(),
            "bn_max_buy_run": self.bn_max_buy_run.copy(), "bn_max_sell_run": self.bn_max_sell_run.copy(),
            "bn_end_run_signed": self.bn_end_run_signed.copy(),
            "bn_bid5_usd": self.bn_bid5_usd.copy(), "bn_ask5_usd": self.bn_ask5_usd.copy(),
            "bn_bid20_usd": self.bn_bid20_usd.copy(), "bn_ask20_usd": self.bn_ask20_usd.copy(),
            "bn_bid5_min_usd": self.bn_bid5_min_usd.copy(), "bn_ask5_min_usd": self.bn_ask5_min_usd.copy(),
            "bn_depth_obs": self.bn_depth_obs.copy(),
            "bb_fsell_liq": self.bb_fsell_liq.copy(), "bb_fbuy_liq": self.bb_fbuy_liq.copy(),
            "bn_fsell_liq": self.bn_fsell_liq.copy(), "bn_fbuy_liq": self.bn_fbuy_liq.copy(),
        }
        self.reset_bar()
        return snap


class R30RingBuffer:
    """Fixed-size 2200-bar ring buffer implementing exact causal carry-forward and training-parity 34ch extraction."""

    FIELDS_F32 = (
        "bb_bid1", "bb_ask1", "bb_bid1_sz", "bb_ask1_sz", "bb_oi_usd", "bb_mark", "bb_index",
        "bb_buy_usd", "bb_sell_usd", "bb_lrg_buy", "bb_lrg_sell",
        "bb_same_pairs", "bb_tot_pairs", "bb_max_buy_run", "bb_max_sell_run", "bb_end_run_signed",
        "bn_last", "bn_buy_usd", "bn_sell_usd", "bn_lrg_buy", "bn_lrg_sell",
        "bn_same_pairs", "bn_tot_pairs", "bn_max_buy_run", "bn_max_sell_run", "bn_end_run_signed",
        "bn_bid5_usd", "bn_ask5_usd", "bn_bid20_usd", "bn_ask20_usd", "bn_bid5_min_usd", "bn_ask5_min_usd",
        "bb_fsell_liq", "bb_fbuy_liq", "bn_fsell_liq", "bn_fbuy_liq",
    )
    CARRY_BBO = ("bb_bid1", "bb_ask1", "bb_bid1_sz", "bb_ask1_sz")
    CARRY_AUX = ("bb_oi_usd", "bb_mark", "bb_index", "bn_last", "bn_bid5_usd", "bn_ask5_usd", "bn_bid20_usd", "bn_ask20_usd")

    def __init__(self, cap: int = RING_LEN):
        self.cap = cap
        self.count = 0
        self.buf = {k: np.full((NS, cap), np.nan if ("bid" in k or "ask" in k or "oi" in k or "mark" in k or "index" in k or "last" in k) else 0.0, np.float32) for k in self.FIELDS_F32}
        self.bb_ticker_obs = np.zeros((NS, cap), np.uint8)
        self.bn_depth_obs = np.zeros((NS, cap), np.uint16)
        self.last_val = {k: np.full(NS, np.nan, np.float32) for k in self.CARRY_BBO + self.CARRY_AUX}
        self.last_age = {k: np.full(NS, 999999, np.int32) for k in self.CARRY_BBO + self.CARRY_AUX}
        # Exact O(1) incremental EMAs matching `_ema_2d(comb_timb, tau)` for tau in (3, 12, 60)
        self.ema_15s = np.zeros((NS, cap), np.float32)
        self.ema_60s = np.zeros((NS, cap), np.float32)
        self.ema_300s = np.zeros((NS, cap), np.float32)
        self._a15 = 1.0 - math.exp(-1.0 / 3.0)
        self._a60 = 1.0 - math.exp(-1.0 / 12.0)
        self._a300 = 1.0 - math.exp(-1.0 / 60.0)
        self._cur_ema15 = np.zeros(NS, np.float64)
        self._cur_ema60 = np.zeros(NS, np.float64)
        self._cur_ema300 = np.zeros(NS, np.float64)

    def append(self, snap: dict):
        if self.count < self.cap:
            idx = self.count
            self.count += 1
        else:
            # Shift left by 1 (36 * 2200 float32 = 316 KB total; fast memmove once every 5s)
            for k in self.FIELDS_F32:
                self.buf[k][:, :-1] = self.buf[k][:, 1:]
            self.bb_ticker_obs[:, :-1] = self.bb_ticker_obs[:, 1:]
            self.bn_depth_obs[:, :-1] = self.bn_depth_obs[:, 1:]
            self.ema_15s[:, :-1] = self.ema_15s[:, 1:]
            self.ema_60s[:, :-1] = self.ema_60s[:, 1:]
            self.ema_300s[:, :-1] = self.ema_300s[:, 1:]
            idx = self.cap - 1

        # Exact causal carry-forward matching materialize_r30_ofp_l2_panel.py
        for k in self.FIELDS_F32:
            arr = snap[k].astype(np.float32, copy=False)
            if k in self.CARRY_BBO or k in self.CARRY_AUX:
                max_stale = MAX_BBO_STALE_BARS if k in self.CARRY_BBO else MAX_AUX_STALE_BARS
                fin = np.isfinite(arr)
                self.last_val[k] = np.where(fin, arr, self.last_val[k])
                self.last_age[k] = np.where(fin, 0, np.minimum(self.last_age[k] + 1, 999999))
                arr = np.where(fin, arr, np.where(self.last_age[k] <= max_stale, self.last_val[k], np.nan)).astype(np.float32)
            self.buf[k][:, idx] = arr
        self.bb_ticker_obs[:, idx] = snap["bb_ticker_obs"]
        self.bn_depth_obs[:, idx] = snap["bn_depth_obs"]

        # Exact incremental EMA update on comb_timb
        bb_b = self.buf["bb_buy_usd"][:, idx].astype(np.float64)
        bb_s = self.buf["bb_sell_usd"][:, idx].astype(np.float64)
        bn_b = self.buf["bn_buy_usd"][:, idx].astype(np.float64)
        bn_s = self.buf["bn_sell_usd"][:, idx].astype(np.float64)
        tot = bb_b + bb_s + bn_b + bn_s
        ct = np.where(tot > 0.0, (bb_b - bb_s + bn_b - bn_s) / np.maximum(tot, 1e-12), 0.0)
        if self.count == 1:
            self._cur_ema15 = ct.copy()
            self._cur_ema60 = ct.copy()
            self._cur_ema300 = ct.copy()
        else:
            self._cur_ema15 = (1.0 - self._a15) * self._cur_ema15 + self._a15 * ct
            self._cur_ema60 = (1.0 - self._a60) * self._cur_ema60 + self._a60 * ct
            self._cur_ema300 = (1.0 - self._a300) * self._cur_ema300 + self._a300 * ct
        self.ema_15s[:, idx] = self._cur_ema15.astype(np.float32)
        self.ema_60s[:, idx] = self._cur_ema60.astype(np.float32)
        self.ema_300s[:, idx] = self._cur_ema300.astype(np.float32)

    def compute_latest_features(self, norm_mu: np.ndarray, norm_sd: np.ndarray) -> dict:
        """Compute exact training-parity 34ch normalized tensor [NS, 34, 60], shock_dir [NS],
        fade_trigger [NS], valid_bbo [NS], live bid1/ask1 [NS], and diagnostic metrics at the latest bar.
        """
        nb = self.count
        if nb < SEQ_LEN:
            return None
        sl = slice(0, nb)
        b = self.buf

        bid1 = b["bb_bid1"][:, sl].astype(np.float64)
        ask1 = b["bb_ask1"][:, sl].astype(np.float64)
        bid1_sz = np.nan_to_num(b["bb_bid1_sz"][:, sl].astype(np.float64), nan=0.0)
        ask1_sz = np.nan_to_num(b["bb_ask1_sz"][:, sl].astype(np.float64), nan=0.0)

        # Freshness mask identical to compute_fresh_mask
        obs = self.bb_ticker_obs[:, sl]
        fresh_bbo = np.zeros((NS, nb), dtype=np.bool_)
        age = np.full(NS, MAX_BBO_STALE_BARS + 1, dtype=np.int32)
        for t in range(nb):
            o = obs[:, t] > 0
            age = np.where(o, 0, np.minimum(age + 1, MAX_BBO_STALE_BARS + 1))
            fresh_bbo[:, t] = age <= MAX_BBO_STALE_BARS

        valid_bbo = fresh_bbo & np.isfinite(bid1) & np.isfinite(ask1) & (bid1 > 0.0) & (ask1 >= bid1)
        mid = np.where(valid_bbo, 0.5 * (bid1 + ask1), np.nan)
        spread_bps = np.where(valid_bbo, np.clip(1e4 * (ask1 - bid1) / np.maximum(mid, 1e-12), 0.0, 200.0), np.nan)

        bb_ret = np.zeros((NS, nb), dtype=np.float64)
        vm = valid_bbo[:, 1:] & valid_bbo[:, :-1]
        bb_ret[:, 1:] = np.where(
            vm,
            np.clip(1e4 * np.log(np.maximum(mid[:, 1:], 1e-12) / np.maximum(mid[:, :-1], 1e-12)), -500.0, 500.0),
            0.0,
        )

        b_usd = np.where(valid_bbo, bid1 * bid1_sz, 0.0)
        a_usd = np.where(valid_bbo, ask1 * ask1_sz, 0.0)
        l1_imb = np.where((b_usd + a_usd) > 0, (b_usd - a_usd) / np.maximum(b_usd + a_usd, 1e-12), 0.0)
        bn_px = b["bn_last"][:, sl].astype(np.float64)
        bn_basis = np.where(
            valid_bbo & np.isfinite(bn_px) & (bn_px > 0),
            np.clip(1e4 * (bn_px - mid) / np.maximum(mid, 1e-12), -150.0, 150.0),
            0.0,
        )

        bb_b = b["bb_buy_usd"][:, sl].astype(np.float64)
        bb_s = b["bb_sell_usd"][:, sl].astype(np.float64)
        bn_b = b["bn_buy_usd"][:, sl].astype(np.float64)
        bn_s = b["bn_sell_usd"][:, sl].astype(np.float64)
        bb_tot = bb_b + bb_s
        bn_tot = bn_b + bn_s
        comb_tot = bb_tot + bn_tot
        bb_timb = np.where(bb_tot > 0, (bb_b - bb_s) / np.maximum(bb_tot, 1e-12), 0.0)
        bn_timb = np.where(bn_tot > 0, (bn_b - bn_s) / np.maximum(bn_tot, 1e-12), 0.0)
        comb_cvd_l = _signed_log1p(bb_b - bb_s + bn_b - bn_s)
        comb_vol_l = np.log1p(np.maximum(comb_tot, 0.0))

        lrg_net = (b["bb_lrg_buy"][:, sl].astype(np.float64) - b["bb_lrg_sell"][:, sl].astype(np.float64)) + (
            b["bn_lrg_buy"][:, sl].astype(np.float64) - b["bn_lrg_sell"][:, sl].astype(np.float64)
        )
        lrg_imb = np.where(comb_tot > 0, np.clip(lrg_net / np.maximum(comb_tot, 1e-12), -1.0, 1.0), 0.0)

        tot_pairs = (b["bb_tot_pairs"][:, sl] + b["bn_tot_pairs"][:, sl]).astype(np.float64)
        same_pairs = (b["bb_same_pairs"][:, sl] + b["bn_same_pairs"][:, sl]).astype(np.float64)
        tick_persist = np.where(tot_pairs >= 5, same_pairs / np.maximum(tot_pairs, 1.0) - 0.5, 0.0)
        end_run_l = _signed_log1p(b["bb_end_run_signed"][:, sl].astype(np.float64) + b["bn_end_run_signed"][:, sl].astype(np.float64))
        max_run_asym = _signed_log1p(
            np.maximum(b["bb_max_buy_run"][:, sl], b["bn_max_buy_run"][:, sl]).astype(np.float64)
            - np.maximum(b["bb_max_sell_run"][:, sl], b["bn_max_sell_run"][:, sl]).astype(np.float64)
        )

        ema_15s = self.ema_15s[:, sl].astype(np.float64)
        ema_60s = self.ema_60s[:, sl].astype(np.float64)
        ema_300s = self.ema_300s[:, sl].astype(np.float64)
        ofp_innov = ema_15s - ema_300s

        has_l2 = self.bn_depth_obs[:, sl] > 0
        b5 = np.nan_to_num(b["bn_bid5_usd"][:, sl].astype(np.float64), nan=0.0)
        a5 = np.nan_to_num(b["bn_ask5_usd"][:, sl].astype(np.float64), nan=0.0)
        b20 = np.nan_to_num(b["bn_bid20_usd"][:, sl].astype(np.float64), nan=0.0)
        a20 = np.nan_to_num(b["bn_ask20_usd"][:, sl].astype(np.float64), nan=0.0)
        b5_min = np.nan_to_num(b["bn_bid5_min_usd"][:, sl].astype(np.float64), nan=0.0)
        a5_min = np.nan_to_num(b["bn_ask5_min_usd"][:, sl].astype(np.float64), nan=0.0)

        b5_base = _rmean_2d(b5, 720 * 3)
        a5_base = _rmean_2d(a5, 720 * 3)
        bid5_log_ratio = np.where(has_l2 & (b5_base > 100.0), np.clip(np.log((b5 + 10.0) / np.maximum(b5_base, 10.0)), -4.0, 4.0), 0.0)
        ask5_log_ratio = np.where(has_l2 & (a5_base > 100.0), np.clip(np.log((a5 + 10.0) / np.maximum(a5_base, 10.0)), -4.0, 4.0), 0.0)
        l2_imb5 = np.where(has_l2 & ((b5 + a5) > 100.0), (b5 - a5) / np.maximum(b5 + a5, 1.0), 0.0)
        l2_imb20 = np.where(has_l2 & ((b20 + a20) > 100.0), (b20 - a20) / np.maximum(b20 + a20, 1.0), 0.0)
        bid5_refill = np.where(has_l2 & (b5_min > 10.0), np.clip(np.log((b5 + 10.0) / np.maximum(b5_min + 10.0, 10.0)), 0.0, 3.0), 0.0)
        ask5_refill = np.where(has_l2 & (a5_min > 10.0), np.clip(np.log((a5 + 10.0) / np.maximum(a5_min + 10.0, 10.0)), 0.0, 3.0), 0.0)
        l2_refill_asym = bid5_refill - ask5_refill
        l2_depth_asym_ratio = bid5_log_ratio - ask5_log_ratio

        abs_ret_60s = _rsum_2d(np.abs(bb_ret), 12)
        vol_60s = _rsum_2d(comb_tot, 12)
        kyle_lam = abs_ret_60s / np.maximum(np.log1p(vol_60s), 1.0)
        kyle_base = _rmean_2d(kyle_lam, 720 * 3)
        kyle_log_ratio = np.clip(np.log((kyle_lam + 1e-4) / np.maximum(kyle_base, 1e-4)), -4.0, 4.0)
        spr_clean = np.nan_to_num(spread_bps, nan=5.0)
        spr_log_ratio = np.clip(np.log((spr_clean + 0.1) / np.maximum(_rmean_2d(spr_clean, 720 * 3), 0.25)), -3.0, 4.0)

        fsell_raw = (b["bb_fsell_liq"][:, sl] + b["bn_fsell_liq"][:, sl]).astype(np.float64)
        fbuy_raw = (b["bb_fbuy_liq"][:, sl] + b["bn_fbuy_liq"][:, sl]).astype(np.float64)
        fnet_5s_l = _signed_log1p(fbuy_raw - fsell_raw)
        fsell_15s = _rsum_2d(fsell_raw, 3)
        fbuy_15s = _rsum_2d(fbuy_raw, 3)
        fsell_60s = _rsum_2d(fsell_raw, 12)
        fbuy_60s = _rsum_2d(fbuy_raw, 12)
        fnet_60s_l = _signed_log1p(fbuy_60s - fsell_60s)

        oi = b["bb_oi_usd"][:, sl].astype(np.float64)
        oi_ret60 = np.zeros((NS, nb), dtype=np.float64)
        if nb > 12:
            voi = np.isfinite(oi[:, 12:]) & np.isfinite(oi[:, :-12]) & (oi[:, :-12] > 0)
            oi_ret60[:, 12:] = np.where(voi, np.clip(1e4 * (oi[:, 12:] - oi[:, :-12]) / np.maximum(oi[:, :-12], 1e-12), -300.0, 300.0), 0.0)

        mk = b["bb_mark"][:, sl].astype(np.float64)
        ix = b["bb_index"][:, sl].astype(np.float64)
        mk_basis = np.where(np.isfinite(mk) & np.isfinite(ix) & (ix > 0), np.clip(1e4 * (mk - ix) / np.maximum(ix, 1e-12), -200.0, 200.0), 0.0)

        ret_5m = _rsum_2d(bb_ret, 60)
        ret_15m = _rsum_2d(bb_ret, 180)
        mkt_fnet_60s_l = np.broadcast_to(_signed_log1p((fbuy_60s - fsell_60s).sum(axis=0, keepdims=True)), (NS, nb)).copy()

        xs_med_5s = np.median(bb_ret, axis=0, keepdims=True)
        xs_med_5m = np.median(ret_5m, axis=0, keepdims=True)
        idiosync_ret_5s = np.clip(bb_ret - xs_med_5s, -500.0, 500.0)
        idiosync_ret_5m = np.clip(ret_5m - xs_med_5m, -600.0, 600.0)

        vol_5m = _rsum_2d(comb_tot, 60)
        vol_5m_base = _rmean_2d(vol_5m, 720 * 3)
        sigma_5m = np.sqrt(np.maximum(_rmean_2d(bb_ret * bb_ret, 720 * 3) * 60.0, 25.0))
        expected_sqrt_imp = sigma_5m * np.sqrt(np.maximum(vol_5m, 1.0) / np.maximum(vol_5m_base, 1.0))
        sqrt_excess_impact_5m = np.clip(idiosync_ret_5m / np.maximum(expected_sqrt_imp, 15.0), -8.0, 8.0)

        tot_mkt_liq_60s = (fsell_60s + fbuy_60s).sum(axis=0, keepdims=True)
        idio_liq_share = np.clip((fbuy_60s - fsell_60s) / np.maximum(tot_mkt_liq_60s, 25_000.0), -1.0, 1.0)

        tot_coin_liq_60s = fsell_60s + fbuy_60s
        tot_coin_liq_15s = fsell_15s + fbuy_15s
        liq_decay_ratio = np.where(tot_coin_liq_60s >= 5_000.0, np.clip(tot_coin_liq_15s / np.maximum(tot_coin_liq_60s, 1.0), 0.0, 1.0), 0.5)

        l2_refill_vel_60s = np.clip(
            (bid5_log_ratio - _rmean_2d(bid5_log_ratio, 12)) - (ask5_log_ratio - _rmean_2d(ask5_log_ratio, 12)),
            -4.0, 4.0,
        )

        # Slice ONLY trailing SEQ_LEN=60 bars for exact (NS, 34, 60) tensor
        s60 = slice(nb - SEQ_LEN, nb)
        raw_60 = np.stack([
            bb_ret[:, s60], spr_log_ratio[:, s60], l1_imb[:, s60], bn_basis[:, s60],
            bb_timb[:, s60], bn_timb[:, s60], comb_cvd_l[:, s60], comb_vol_l[:, s60], lrg_imb[:, s60],
            tick_persist[:, s60], end_run_l[:, s60], max_run_asym[:, s60],
            ema_15s[:, s60], ema_60s[:, s60], ema_300s[:, s60], ofp_innov[:, s60],
            bid5_log_ratio[:, s60], ask5_log_ratio[:, s60], l2_imb5[:, s60], l2_imb20[:, s60], l2_refill_asym[:, s60], l2_depth_asym_ratio[:, s60],
            kyle_log_ratio[:, s60], fnet_5s_l[:, s60], fnet_60s_l[:, s60], oi_ret60[:, s60], mk_basis[:, s60], mkt_fnet_60s_l[:, s60],
            idiosync_ret_5s[:, s60], idiosync_ret_5m[:, s60], sqrt_excess_impact_5m[:, s60],
            idio_liq_share[:, s60], liq_decay_ratio[:, s60], l2_refill_vel_60s[:, s60],
        ], axis=1).astype(np.float32)  # [NS, 34, 60]
        raw_60 = np.nan_to_num(raw_60, nan=0.0, posinf=0.0, neginf=0.0)

        mu_c = norm_mu.reshape(1, N_CHANNELS, 1)
        sd_c = norm_sd.reshape(1, N_CHANNELS, 1)
        norm_seq = np.clip((raw_60 - mu_c) / sd_c, -6.0, 6.0).astype(np.float32)

        # Latest bar scalar triggers (strictly matching pipeline_worker_r30_ofp_cascade_foundry.py v3)
        j = nb - 1
        bid5_ratio_j = np.where(has_l2[:, j] & (b5_base[:, j] > 100.0), b5[:, j] / np.maximum(b5_base[:, j], 1.0), 1.0)
        ask5_ratio_j = np.where(has_l2[:, j] & (a5_base[:, j] > 100.0), a5[:, j] / np.maximum(a5_base[:, j], 1.0), 1.0)
        kyle_ratio_j = kyle_lam[:, j] / np.maximum(kyle_base[:, j], 1e-6)

        sell_shock = (
            ((fsell_60s[:, j] >= 15_000.0) & (fsell_60s[:, j] > 2.5 * fbuy_60s[:, j]))
            | (has_l2[:, j] & (ema_60s[:, j] < -0.30) & (bid5_ratio_j < 0.65) & (vol_60s[:, j] >= 50_000.0))
            | ((ret_5m[:, j] <= -50.0) & (kyle_ratio_j >= 1.6) & (vol_60s[:, j] >= 50_000.0))
        )
        buy_shock = (
            ((fbuy_60s[:, j] >= 15_000.0) & (fbuy_60s[:, j] > 2.5 * fsell_60s[:, j]))
            | (has_l2[:, j] & (ema_60s[:, j] > 0.30) & (ask5_ratio_j < 0.65) & (vol_60s[:, j] >= 50_000.0))
            | ((ret_5m[:, j] >= 50.0) & (kyle_ratio_j >= 1.6) & (vol_60s[:, j] >= 50_000.0))
        )
        shock_dir = np.where(
            sell_shock & ~buy_shock, -1,
            np.where(buy_shock & ~sell_shock, 1,
            np.where(sell_shock & buy_shock, np.where(ema_60s[:, j] >= 0, 1, -1), 0)),
        ).astype(np.int8)

        sync_sell = (ret_5m[:, j] <= -60.0) & (fsell_60s[:, j] >= 20_000.0) & (np.abs(idio_liq_share[:, j]) <= 0.45) & ((liq_decay_ratio[:, j] <= 0.40) | (ema_15s[:, j] > -0.05))
        sync_buy = (ret_5m[:, j] >= 60.0) & (fbuy_60s[:, j] >= 20_000.0) & (np.abs(idio_liq_share[:, j]) <= 0.45) & ((liq_decay_ratio[:, j] <= 0.40) | (ema_15s[:, j] < 0.05))
        fade_trigger = np.where(sync_sell & ~sync_buy, 1, np.where(sync_buy & ~sync_sell, -1, 0)).astype(np.int8)

        sh_f = shock_dir.astype(np.float32)
        inst_34 = raw_60[:, :, -1]
        ms30_34 = raw_60[:, :, -6:].astype(np.float64).mean(axis=2).astype(np.float32)
        ms180_34 = raw_60[:, :, -36:].astype(np.float64).mean(axis=2).astype(np.float32)
        ctx_6 = np.stack([
            sh_f,
            (ret_5m[:, j] * shock_dir).astype(np.float32),
            (ret_15m[:, j] * shock_dir).astype(np.float32),
            (float(ret_5m[0, j]) * shock_dir).astype(np.float32),
            (ema_15s[:, j] * shock_dir).astype(np.float32),
            (ema_300s[:, j] * shock_dir).astype(np.float32),
        ], axis=-1)
        tab_108 = np.nan_to_num(np.concatenate([inst_34, ms30_34, ms180_34, ctx_6], axis=-1), nan=0.0, posinf=0.0, neginf=0.0).astype(np.float32)

        return {
            "norm_seq": norm_seq,
            "tab_108": tab_108,
            "shock_dir": shock_dir,
            "fade_trigger": fade_trigger,
            "valid_bbo": valid_bbo[:, j],
            "has_l2": has_l2[:, j],
            "bid1": bid1[:, j],
            "ask1": ask1[:, j],
            "spread_bps": np.nan_to_num(spread_bps[:, j], nan=50.0),
            "b5_usd": b5[:, j],
            "a5_usd": a5[:, j],
            "fsell_60s": fsell_60s[:, j],
            "fbuy_60s": fbuy_60s[:, j],
            "idio_liq_share": idio_liq_share[:, j],
        }


class ShadowBook:
    """One isolated shadow book with exact trade-through (250ms latency), L1 spread crossing, SL, TTL, cooldown, and 24h cap."""

    def __init__(self, name: str, mode: str, hurdle_bps: float, fee_rt_bps: float, stop_loss_bps: float, hold_bars: int = HOLD_BARS_30M):
        self.name = name
        self.mode = mode  # "passive_entry" or "taker"
        self.hurdle_bps = float(hurdle_bps)
        self.fee_rt_bps = float(fee_rt_bps)
        self.stop_loss_bps = float(stop_loss_bps)
        self.hold_bars = int(hold_bars)

        self.equity = 1000.0
        self.peak = 1000.0
        self.max_dd = 0.0
        self.open_pos = {}        # s -> dict
        self.pending_limit = {}   # s -> dict
        self.blocked_until = {}   # s -> bar_seq
        self.sym_fill_times = {s: deque() for s in range(NS)}
        self.closed_trades = []
        self.signals_seen = 0
        self.passive_submitted = 0
        self.passive_expired = 0

    def _prune_24h(self, s: int, now_ms: int):
        dq = self.sym_fill_times[s]
        cutoff = now_ms - ROLLING_24H_MS
        while dq and dq[0] < cutoff:
            dq.popleft()

    def on_live_bybit_trade(self, s: int, px: float, recv_ms: int, bar_seq: int) -> dict:
        """Real-time strict trade-through check for resting passive entry order (enforcing >= 250ms submission latency!)."""
        ord_d = self.pending_limit.get(s)
        if ord_d is None:
            return None
        if recv_ms < ord_d["placed_ms"] + LATENCY_MS:
            return None
        if s in self.open_pos or len(self.open_pos) >= MAX_CONCURRENT:
            self.pending_limit.pop(s, None)
            return None
        sd = ord_d["side"]
        lim_px = ord_d["lim_px"]
        if (sd == 1 and px < lim_px) or (sd == -1 and px > lim_px):
            self.pending_limit.pop(s, None)
            notional = float(ord_d["notional"])
            base_qty = notional / max(lim_px, 1e-12)
            self.open_pos[s] = {
                "side": sd,
                "shock_dir": ord_d["shock_dir"],
                "entry_px": lim_px,
                "entry_bar": bar_seq,
                "entry_ms": recv_ms,
                "notional": notional,
                "base_qty": base_qty,
                "score_bps": ord_d["score_bps"],
                "meta": ord_d["meta"],
            }
            self.sym_fill_times[s].append(recv_ms)
            return {
                "event": "fill",
                "ts": utc_now_iso(),
                "ts_ms": recv_ms,
                "entry_ms": recv_ms,
                "book": self.name,
                "sym": SYMBOLS_36[s],
                "sym_idx": s,
                "side": sd,
                "shock_dir": ord_d["shock_dir"],
                "entry_px": round(lim_px, 8),
                "trade_px": round(px, 8),
                "notional_usd": round(notional, 4),
                "base_qty": round(base_qty, 8),
                "score_bps": round(float(ord_d["score_bps"]), 2),
                "meta": ord_d["meta"],
            }
        return None

    def on_bar_close(self, bar_seq: int, now_ms: int, scores: np.ndarray, feat: dict, armed: bool) -> list:
        events = []
        # 1. Expire unfilled 1-bar passive orders placed at previous bar
        for s in list(self.pending_limit.keys()):
            if bar_seq > self.pending_limit[s]["placed_bar"]:
                self.pending_limit.pop(s, None)
                self.passive_expired += 1

        # 2. Check exits on live Bybit L1 bid1/ask1 (wall-clock TTL survives daemon restarts cleanly)
        bid1, ask1, valid = feat["bid1"], feat["ask1"], feat["valid_bbo"]
        ttl_ms = self.hold_bars * BIN_MS
        for s in list(self.open_pos.keys()):
            if not valid[s]:
                continue
            pos = self.open_pos[s]
            sd = pos["side"]
            exit_px = float(bid1[s]) if sd == 1 else float(ask1[s])
            gross_bp = sd * 1e4 * (exit_px - pos["entry_px"]) / pos["entry_px"]
            hit_sl = gross_bp <= -self.stop_loss_bps
            elapsed_ms = max(0, int(now_ms - pos["entry_ms"]))
            hit_ttl = elapsed_ms >= ttl_ms or (pos.get("entry_bar") is not None and (bar_seq - pos["entry_bar"]) >= self.hold_bars)
            if hit_sl or hit_ttl:
                net_bp = gross_bp - self.fee_rt_bps
                notional = float(pos["notional"])
                base_qty = float(pos.get("base_qty", notional / max(pos["entry_px"], 1e-12)))
                pnl_usd = notional * (net_bp / 1e4)
                self.equity += pnl_usd
                self.peak = max(self.peak, self.equity)
                self.max_dd = max(self.max_dd, (self.peak - self.equity) / max(self.peak, 1e-9))
                hold_bars_est = max(1, int(round(elapsed_ms / (BIN_MS))))
                tr = {
                    "event": "close",
                    "ts": utc_now_iso(),
                    "ts_ms": now_ms,
                    "entry_ms": int(pos["entry_ms"]),
                    "book": self.name,
                    "sym": SYMBOLS_36[s],
                    "sym_idx": s,
                    "side": sd,
                    "is_cont": bool(sd == pos["shock_dir"]),
                    "entry_px": round(pos["entry_px"], 8),
                    "exit_px": round(exit_px, 8),
                    "notional_usd": round(notional, 4),
                    "base_qty": round(base_qty, 8),
                    "gross_bp": round(float(gross_bp), 3),
                    "net_bp": round(float(net_bp), 3),
                    "pnl_usd": round(float(pnl_usd), 4),
                    "hold_bars": hold_bars_est,
                    "reason": "sl" if hit_sl else "ttl",
                    "score_bps": round(float(pos["score_bps"]), 2),
                    "entry_meta": pos["meta"],
                }
                self.closed_trades.append(tr)
                events.append(tr)
                del self.open_pos[s]
                self.blocked_until[s] = bar_seq + COOLDOWN_BARS

        # 3. Entries (only once 30m warmup completes!)
        if armed and (len(self.open_pos) + len(self.pending_limit)) < MAX_CONCURRENT:
            cands = []
            shock_dir = feat["shock_dir"]
            for s in range(NS):
                if s in self.open_pos or s in self.pending_limit:
                    continue
                if bar_seq < self.blocked_until.get(s, 0):
                    continue
                if not valid[s]:
                    continue
                self._prune_24h(s, now_ms)
                if len(self.sym_fill_times[s]) >= MAX_TRADES_PER_SYM_24H:
                    continue
                sc = float(scores[s])
                if abs(sc) >= self.hurdle_bps:
                    sh_d = int(shock_dir[s])
                    if sh_d == 0:
                        sh_d = -1 if sc > 0 else 1
                    cands.append((abs(sc), s, 1 if sc > 0 else -1, sh_d, sc))
            cands.sort(key=lambda x: -x[0])
            for _, s, sd, sh_d, sc in cands:
                if (len(self.open_pos) + len(self.pending_limit)) >= MAX_CONCURRENT:
                    break
                self.signals_seen += 1
                notional = self.equity / float(MAX_CONCURRENT)
                meta = {
                    "spread_bps": round(float(feat["spread_bps"][s]), 2),
                    "b5_usd": round(float(feat["b5_usd"][s]), 1),
                    "a5_usd": round(float(feat["a5_usd"][s]), 1),
                    "fsell_60s": round(float(feat["fsell_60s"][s]), 1),
                    "fbuy_60s": round(float(feat["fbuy_60s"][s]), 1),
                    "idio_liq_share": round(float(feat["idio_liq_share"][s]), 3),
                }
                if self.mode == "taker":
                    entry_px = float(ask1[s]) if sd == 1 else float(bid1[s])
                    base_qty = notional / max(entry_px, 1e-12)
                    self.open_pos[s] = {
                        "side": sd,
                        "shock_dir": sh_d,
                        "entry_px": entry_px,
                        "entry_bar": bar_seq,
                        "entry_ms": now_ms,
                        "notional": notional,
                        "base_qty": base_qty,
                        "score_bps": sc,
                        "meta": meta,
                    }
                    self.sym_fill_times[s].append(now_ms)
                    events.append({
                        "event": "taker_entry",
                        "ts": utc_now_iso(),
                        "ts_ms": now_ms,
                        "entry_ms": now_ms,
                        "book": self.name,
                        "sym": SYMBOLS_36[s],
                        "sym_idx": s,
                        "side": sd,
                        "shock_dir": sh_d,
                        "entry_px": round(entry_px, 8),
                        "notional_usd": round(notional, 4),
                        "base_qty": round(base_qty, 8),
                        "score_bps": round(sc, 2),
                        "meta": meta,
                    })
                else:
                    lim_px = float(bid1[s]) if sd == 1 else float(ask1[s])
                    self.pending_limit[s] = {
                        "side": sd,
                        "shock_dir": sh_d,
                        "lim_px": lim_px,
                        "placed_bar": bar_seq,
                        "placed_ms": now_ms,
                        "notional": notional,
                        "score_bps": sc,
                        "meta": meta,
                    }
                    self.passive_submitted += 1
        return events

    def reload_event(self, rec: dict, now_ms: int = None):
        """Replay append-only trades.jsonl events chronologically to restore equity, open positions, and 24h cap."""
        ev = rec.get("event")
        s = rec.get("sym_idx")
        if s is None and rec.get("sym") in SYM_IDX:
            s = SYM_IDX[rec["sym"]]
        if now_ms is None:
            now_ms = int(time.time() * 1000)

        if ev in ("fill", "taker_entry"):
            if s is None or s not in range(NS):
                return
            entry_px = float(rec.get("entry_px", 0.0))
            if entry_px <= 0.0:
                return
            entry_ms = int(rec.get("entry_ms") or rec.get("ts_ms") or now_ms)
            notional = float(rec.get("notional_usd") or (self.equity / float(MAX_CONCURRENT)))
            base_qty = float(rec.get("base_qty") or (notional / max(entry_px, 1e-12)))
            sd = int(rec.get("side", 1))
            sh_d = int(rec.get("shock_dir", -sd))
            self.open_pos[s] = {
                "side": sd,
                "shock_dir": sh_d,
                "entry_px": entry_px,
                "entry_bar": None,
                "entry_ms": entry_ms,
                "notional": notional,
                "base_qty": base_qty,
                "score_bps": float(rec.get("score_bps", 0.0)),
                "meta": rec.get("meta") or {},
            }
            if entry_ms >= now_ms - ROLLING_24H_MS:
                self.sym_fill_times[s].append(entry_ms)
                self._prune_24h(s, now_ms)
        elif ev == "close":
            if s is not None and s in self.open_pos:
                del self.open_pos[s]
            self.closed_trades.append(rec)
            self.equity += float(rec.get("pnl_usd", 0.0))
            self.peak = max(self.peak, self.equity)
            self.max_dd = max(self.max_dd, (self.peak - self.equity) / max(self.peak, 1e-9))
            if s is not None and s in range(NS):
                entry_ms = rec.get("entry_ms")
                if entry_ms is None and rec.get("ts_ms") is not None:
                    entry_ms = int(rec["ts_ms"]) - int(rec.get("hold_bars", self.hold_bars)) * BIN_MS
                if entry_ms is not None and int(entry_ms) >= now_ms - ROLLING_24H_MS:
                    if int(entry_ms) not in self.sym_fill_times[s]:
                        self.sym_fill_times[s].append(int(entry_ms))
                    self._prune_24h(s, now_ms)

    def reload_closed_trade(self, tr: dict):
        self.reload_event(tr)

    def summary(self) -> dict:
        n = len(self.closed_trades)
        base = {
            "mode": self.mode,
            "hurdle_bps": self.hurdle_bps,
            "fee_rt_bps": self.fee_rt_bps,
            "stop_loss_bps": self.stop_loss_bps,
            "n_trades": n,
            "n_open": len(self.open_pos),
            "n_pending": len(self.pending_limit),
            "signals_seen": self.signals_seen,
            "passive_submitted": self.passive_submitted,
            "passive_expired": self.passive_expired,
            "equity_usd": round(self.equity, 2),
            "ret_pct": round((self.equity - 1000.0) / 10.0, 3),
            "max_dd_pct": round(self.max_dd * 100.0, 3),
        }
        if n == 0:
            return base
        net_a = np.array([t["net_bp"] for t in self.closed_trades], dtype=np.float64)
        gross_a = np.array([t["gross_bp"] for t in self.closed_trades], dtype=np.float64)
        syms = [t["sym"] for t in self.closed_trades]
        counts = {}
        for sy in syms:
            counts[sy] = counts.get(sy, 0) + 1
        ordered = sorted(counts.items(), key=lambda x: -x[1])
        top2 = {k for k, _ in ordered[:2]} if len(ordered) > 2 else set()
        ex_nets = [t["net_bp"] for t in self.closed_trades if t["sym"] not in top2]
        long_nets = [t["net_bp"] for t in self.closed_trades if t["side"] == 1]
        short_nets = [t["net_bp"] for t in self.closed_trades if t["side"] == -1]
        cont_nets = [t["net_bp"] for t in self.closed_trades if t["is_cont"]]
        fade_nets = [t["net_bp"] for t in self.closed_trades if not t["is_cont"]]
        base.update({
            "n_long": len(long_nets),
            "n_short": len(short_nets),
            "n_cont": len(cont_nets),
            "n_fade": len(fade_nets),
            "n_sl": sum(1 for t in self.closed_trades if t["reason"] == "sl"),
            "n_syms": len(counts),
            "top_sym": f"{ordered[0][0]}({ordered[0][1]}/{n})",
            "wr": round(float(np.mean(net_a > 0)), 4),
            "mean_gross_bps": round(float(gross_a.mean()), 2),
            "mean_net_bps": round(float(net_a.mean()), 2),
            "median_net_bps": round(float(np.median(net_a)), 2),
            "ex_top2_net_bps": round(float(np.mean(ex_nets)), 2) if ex_nets else None,
            "long_mean_net_bps": round(float(np.mean(long_nets)), 2) if long_nets else None,
            "short_mean_net_bps": round(float(np.mean(short_nets)), 2) if short_nets else None,
            "cont_mean_net_bps": round(float(np.mean(cont_nets)), 2) if cont_nets else None,
            "fade_mean_net_bps": round(float(np.mean(fade_nets)), 2) if fade_nets else None,
        })
        return base


class R30ShadowDaemon:
    """Asyncio live shadow orchestrator connecting Bybit + Binance public WS feeds to 5 frozen shadow books."""

    def __init__(self, bundle_dir: Path, state_dir: Path):
        self.bundle_dir = bundle_dir
        self.state_dir = state_dir
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.trades_path = self.state_dir / "trades.jsonl"
        self.status_path = self.state_dir / "status.json"

        mpath = bundle_dir / "r30_v3_shadow_manifest.json"
        if not mpath.exists():
            raise RuntimeError(f"Missing frozen shadow manifest: {mpath}")
        self.manifest = json.loads(mpath.read_text())
        if self.manifest.get("schema") != "monday.r30_ofp_l2_numpy_shadow_bundle.v3":
            raise RuntimeError(f"Unexpected shadow manifest schema: {self.manifest.get('schema')}")
        weights_path = bundle_dir / self.manifest["numpy_weights_file"]
        self.ensemble = NumpyR30EquivariantEnsemble.from_npz(weights_path, expected_sha256=self.manifest["numpy_weights_sha256"])

        pol = self.manifest.get("selected_policy")
        self.winning_arm = self.manifest.get("winning_arm")
        if not isinstance(pol, dict):
            from numpy_r30_dl_infer import VERIFIED_V3_SOURCE_TAR_SHA256, VERIFIED_V3_SELECTED_POLICY
            if self.manifest.get("source_bundle_sha256") != VERIFIED_V3_SOURCE_TAR_SHA256:
                raise RuntimeError("Shadow manifest missing selected_policy for non-v3 bundle")
            pol = VERIFIED_V3_SELECTED_POLICY

        has_legacy_dual = (
            "arm6_pure_dl_tcn_tfm_ensemble" in pol
            and "arm5_micro_transformer_sym_ofp_l2_3seed" in pol
            and not self.winning_arm
        )
        if has_legacy_dual:
            arm6_pas = pol["arm6_pure_dl_tcn_tfm_ensemble"]["passive"]
            arm6_tak = pol["arm6_pure_dl_tcn_tfm_ensemble"]["taker"]
            arm5_pas = pol["arm5_micro_transformer_sym_ofp_l2_3seed"]["passive"]
            self.book_routes = {
                "book0_arm6_pas7p5_sl120": ("arm6_pure_dl_tcn_tfm_ensemble", int(arm6_pas["horizon_idx"])),
                "book1_arm5_tfm_pas7p5_sl120": ("arm5_micro_transformer_sym_ofp_l2_3seed", int(arm5_pas["horizon_idx"])),
                "book2_arm6_taker11_sl250": ("arm6_pure_dl_tcn_tfm_ensemble", int(arm6_tak["horizon_idx"])),
                "book3_arm1_syncfade_pas7p5": ("arm1_zerofit_sync_flush_fade", 2),
                "book4_arm0_cont_pas7p5": ("arm0_zerofit_continuation", 2),
            }
            self.books = {
                "book0_arm6_pas7p5_sl120": ShadowBook("book0_arm6_pas7p5_sl120", "passive_entry", float(arm6_pas["hurdle_bps"]), 7.5, 120.0, hold_bars=int(arm6_pas["hold_bars"])),
                "book1_arm5_tfm_pas7p5_sl120": ShadowBook("book1_arm5_tfm_pas7p5_sl120", "passive_entry", float(arm5_pas["hurdle_bps"]), 7.5, 120.0, hold_bars=int(arm5_pas["hold_bars"])),
                "book2_arm6_taker11_sl250": ShadowBook("book2_arm6_taker11_sl250", "taker", float(arm6_tak["hurdle_bps"]), 11.0, 250.0, hold_bars=int(arm6_tak["hold_bars"])),
                "book3_arm1_syncfade_pas7p5": ShadowBook("book3_arm1_syncfade_pas7p5", "passive_entry", 15.0, 7.5, 120.0),
                "book4_arm0_cont_pas7p5": ShadowBook("book4_arm0_cont_pas7p5", "passive_entry", 15.0, 7.5, 120.0),
            }
        else:
            win_arm = self.winning_arm if (isinstance(self.winning_arm, str) and self.winning_arm in pol) else next(iter(pol))
            win_pas = pol[win_arm]["passive"]
            win_tak = pol[win_arm]["taker"]
            b0_name = f"book0_{win_arm}_pas7p5_sl120"
            b2_name = f"book2_{win_arm}_taker11_sl250"
            self.book_routes = {
                b0_name: (win_arm, int(win_pas["horizon_idx"])),
                b2_name: (win_arm, int(win_tak["horizon_idx"])),
                "book3_arm1_syncfade_pas7p5": ("arm1_zerofit_sync_flush_fade", 2),
                "book4_arm0_cont_pas7p5": ("arm0_zerofit_continuation", 2),
            }
            self.books = {
                b0_name: ShadowBook(b0_name, "passive_entry", float(win_pas["hurdle_bps"]), 7.5, 120.0, hold_bars=int(win_pas["hold_bars"])),
                b2_name: ShadowBook(b2_name, "taker", float(win_tak["hurdle_bps"]), 11.0, 250.0, hold_bars=int(win_tak["hold_bars"])),
                "book3_arm1_syncfade_pas7p5": ShadowBook("book3_arm1_syncfade_pas7p5", "passive_entry", 15.0, 7.5, 120.0),
                "book4_arm0_cont_pas7p5": ShadowBook("book4_arm0_cont_pas7p5", "passive_entry", 15.0, 7.5, 120.0),
            }
        self._reload_prior_trades()

        self.acc = LiveBarAccumulator()
        self.ring = R30RingBuffer()
        self.started_at = utc_now_iso()
        self.started_mono = time.monotonic()
        self.bar_seq = 0
        self.stats = {
            "bybit_connected": [False, False],
            "binance_depth_connected": [False, False],
            "binance_market_connected": [False, False],
            "bybit_msgs": 0,
            "binance_msgs": 0,
            "binance_depth_msgs": 0,
            "binance_aggtrade_msgs": 0,
            "bybit_liq_events": 0,
            "binance_liq_events": 0,
            "shocks_scored": 0,
            "last_infer_ms": 0.0,
        }

    def _reload_prior_trades(self):
        if not self.trades_path.exists():
            return
        now_ms = int(time.time() * 1000)
        reloaded_events = 0
        for line in self.trades_path.read_text().splitlines():
            if not line.strip():
                continue
            try:
                rec = json.loads(line)
            except Exception:
                continue
            if rec.get("book") in self.books and rec.get("event") in ("fill", "taker_entry", "close"):
                self.books[rec["book"]].reload_event(rec, now_ms=now_ms)
                reloaded_events += 1
        if reloaded_events:
            n_open = sum(len(bk.open_pos) for bk in self.books.values())
            n_closed = sum(len(bk.closed_trades) for bk in self.books.values())
            print(
                f"[r30-shadow] Replayed {reloaded_events} events from {self.trades_path} "
                f"(restored {n_closed} closed trades, {n_open} open positions)",
                flush=True,
            )

    def _append_trade_log(self, rec: dict):
        with open(self.trades_path, "a", encoding="utf-8") as fp:
            fp.write(json.dumps(rec, sort_keys=True) + "\n")

    def seed_bybit_rest_tickers(self):
        try:
            r = requests.get("https://api.bybit.com/v5/market/tickers", params={"category": "linear"}, timeout=10)
            r.raise_for_status()
            rows = (r.json().get("result") or {}).get("list") or []
            seeded = 0
            for dd in rows:
                if dd.get("symbol") in SYM_IDX:
                    self.acc.on_bybit_ticker(dd)
                    seeded += 1
            print(f"[r30-shadow] Seeded {seeded}/36 Bybit linear tickers via public REST", flush=True)
        except Exception as e:
            print(f"[r30-shadow] REST ticker seed warning (will hydrate from WS): {e}", flush=True)

    async def _bybit_ws_loop(self, shard_id: int, syms: list):
        url = "wss://stream.bybit.com/v5/public/linear"
        topics = [f"tickers.{s}" for s in syms] + [f"publicTrade.{s}" for s in syms] + [f"allLiquidation.{s}" for s in syms]
        backoff = 1.0
        while True:
            try:
                async with websockets.connect(url, ping_interval=None, max_size=4 * 1024 * 1024, open_timeout=15) as ws:
                    for i in range(0, len(topics), 10):
                        await ws.send(json.dumps({"op": "subscribe", "args": topics[i:i + 10]}))
                    self.stats["bybit_connected"][shard_id] = True
                    backoff = 1.0
                    print(f"[r30-shadow] Bybit WS shard {shard_id} connected ({len(syms)} syms, {len(topics)} topics)", flush=True)

                    async def pinger():
                        while True:
                            await asyncio.sleep(20)
                            await ws.send(json.dumps({"op": "ping"}))

                    ping_task = asyncio.create_task(pinger())
                    try:
                        async for raw in ws:
                            self.stats["bybit_msgs"] += 1
                            msg = json.loads(raw)
                            topic = msg.get("topic") or ""
                            data = msg.get("data")
                            if not topic or data is None:
                                continue
                            if topic.startswith("tickers."):
                                if isinstance(data, dict):
                                    self.acc.on_bybit_ticker(data)
                            elif topic.startswith("publicTrade."):
                                recv_ms = int(time.time() * 1000)
                                if isinstance(data, list):
                                    for tr in data:
                                        s, px = self.acc.on_bybit_trade(tr)
                                        if s is not None:
                                            for bk in self.books.values():
                                                if bk.mode == "passive_entry" and s in bk.pending_limit:
                                                    ev = bk.on_live_bybit_trade(s, px, recv_ms, self.bar_seq)
                                                    if ev:
                                                        self._append_trade_log(ev)
                            elif topic.startswith("allLiquidation."):
                                rows = data if isinstance(data, list) else ([data] if isinstance(data, dict) else [])
                                for tr in rows:
                                    if self.acc.on_bybit_liquidation(tr):
                                        self.stats["bybit_liq_events"] += 1
                    finally:
                        ping_task.cancel()
            except Exception as e:
                self.stats["bybit_connected"][shard_id] = False
                print(f"[r30-shadow] Bybit WS shard {shard_id} reconnect in {backoff:.1f}s: {e}", flush=True)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 30.0)

    @staticmethod
    def _binance_stream_urls(shard_id: int, syms: list) -> tuple:
        """Build Binance USD-M routed WebSocket URLs matching the /public (depth) vs /market (trades/liq) split."""
        depth_streams = [f"{s.lower()}@depth20@500ms" for s in syms]
        market_streams = [f"{s.lower()}@aggTrade" for s in syms]
        if shard_id == 0:
            market_streams.append("!forceOrder@arr")
        depth_url = "wss://fstream.binance.com/public/stream?streams=" + "/".join(depth_streams)
        market_url = "wss://fstream.binance.com/market/stream?streams=" + "/".join(market_streams)
        return depth_url, market_url

    def _dispatch_binance_msg(self, msg: dict):
        """Route one Binance combined-stream frame from /public (depth20) or /market (aggTrade/forceOrder)."""
        stream = msg.get("stream") or ""
        dd = msg.get("data")
        if not isinstance(dd, dict):
            return
        if stream.endswith("@aggTrade"):
            self.stats["binance_aggtrade_msgs"] += 1
            self.acc.on_binance_aggtrade(dd)
        elif "@depth20" in stream:
            self.stats["binance_depth_msgs"] += 1
            fb_sym = stream.split("@")[0].upper()
            self.acc.on_binance_depth20(dd, fallback_sym=fb_sym)
        elif stream == "!forceOrder@arr" or stream.endswith("@forceOrder"):
            oo = dd.get("o")
            if isinstance(oo, dict) and self.acc.on_binance_forceorder(oo):
                self.stats["binance_liq_events"] += 1

    async def _binance_routed_ws_loop(self, kind: str, shard_id: int, url: str):
        conn_key = "binance_depth_connected" if kind == "depth" else "binance_market_connected"
        backoff = 1.0
        while True:
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=4 * 1024 * 1024, open_timeout=15) as ws:
                    self.stats[conn_key][shard_id] = True
                    backoff = 1.0
                    print(f"[r30-shadow] Binance {kind} WS shard {shard_id} connected", flush=True)
                    async for raw in ws:
                        self.stats["binance_msgs"] += 1
                        self._dispatch_binance_msg(json.loads(raw))
            except Exception as e:
                self.stats[conn_key][shard_id] = False
                print(f"[r30-shadow] Binance {kind} WS shard {shard_id} reconnect in {backoff:.1f}s: {e}", flush=True)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 30.0)

    def _write_status(self, feat: dict = None):
        rss_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1024.0 * 1024.0 if sys.platform == "darwin" else 1024.0)
        payload = {
            "schema": "monday.r30_ofp_l2_shadow_status.v1",
            "service": "bybit-r30-ofp-l2-shadow",
            "mode": "SHADOW_ONLY_ZERO_REAL_MONEY",
            "study_id": self.manifest["study_id"],
            "plan_version_id": self.manifest["plan_version_id"],
            "source_bundle_sha256": self.manifest["source_bundle_sha256"],
            "numpy_weights_sha256": self.manifest["numpy_weights_sha256"],
            "parity_proof_max_abs_err_bps": self.manifest["parity_proof_max_abs_err_bps"],
            "started_at": self.started_at,
            "updated_at": utc_now_iso(),
            "uptime_sec": round(time.monotonic() - self.started_mono, 1),
            "rss_mb": round(rss_mb, 1),
            "ws_health": {
                "bybit_connected": all(self.stats["bybit_connected"]),
                "binance_connected": all(self.stats["binance_depth_connected"]) and all(self.stats["binance_market_connected"]),
                "binance_depth_connected": all(self.stats["binance_depth_connected"]),
                "binance_market_connected": all(self.stats["binance_market_connected"]),
                "bybit_msgs": self.stats["bybit_msgs"],
                "binance_msgs": self.stats["binance_msgs"],
                "binance_depth_msgs": self.stats["binance_depth_msgs"],
                "binance_aggtrade_msgs": self.stats["binance_aggtrade_msgs"],
                "bybit_liq_events": self.stats["bybit_liq_events"],
                "binance_liq_events": self.stats["binance_liq_events"],
                "bars_completed": self.ring.count,
                "warmup_bars_required": WARMUP_BARS,
                "armed": self.ring.count >= WARMUP_BARS,
                "valid_bbo_syms": int(feat["valid_bbo"].sum()) if feat is not None else (int(np.sum(np.isfinite(self.ring.buf["bb_bid1"][:, self.ring.count - 1]) & np.isfinite(self.ring.buf["bb_ask1"][:, self.ring.count - 1]))) if self.ring.count > 0 else 0),
                "l2_covered_syms": int(feat["has_l2"].sum()) if feat is not None else (int(np.sum(self.ring.bn_depth_obs[:, self.ring.count - 1] > 0)) if self.ring.count > 0 else 0),
                "shocks_scored": self.stats["shocks_scored"],
                "last_infer_ms": round(self.stats["last_infer_ms"], 2),
            },
            "books": {k: bk.summary() for k, bk in self.books.items()},
        }
        tmp = self.status_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
        os.replace(tmp, self.status_path)

    async def _bar_clock_loop(self):
        # Sleep until next 5s UTC boundary
        now = time.time()
        await asyncio.sleep(5.0 - (now % 5.0) + 0.05)
        while True:
            t_start = time.monotonic()
            now_ms = int(time.time() * 1000)
            snap = self.acc.snapshot_and_reset()
            self.ring.append(snap)
            self.bar_seq += 1

            feat = self.ring.compute_latest_features(self.ensemble.norm_mu, self.ensemble.norm_sd)
            if feat is not None:
                armed = self.ring.count >= WARMUP_BARS
                sh_mask = (feat["shock_dir"] != 0) & feat["valid_bbo"]
                sh_idx = np.where(sh_mask)[0]

                needed_arms = {arm for arm, _ in self.book_routes.values() if arm not in ("arm0_zerofit_continuation", "arm1_zerofit_sync_flush_fade")}
                shock_preds_by_arm = {}
                if len(sh_idx) > 0 and needed_arms:
                    ti0 = time.monotonic()
                    tab_sh = feat["tab_108"][sh_idx] if "tab_108" in feat else None
                    for arm_nm in sorted(needed_arms):
                        shock_preds_by_arm[arm_nm] = self.ensemble.predict_arm_bps(
                            arm_nm,
                            feat["norm_seq"][sh_idx],
                            tab_108=tab_sh,
                            shock_dir=feat["shock_dir"][sh_idx],
                            fade_trigger=feat["fade_trigger"][sh_idx],
                        )
                    self.stats["last_infer_ms"] = (time.monotonic() - ti0) * 1000.0
                    self.stats["shocks_scored"] += int(len(sh_idx))

                s_arm1 = feat["fade_trigger"].astype(np.float32) * 20.0
                s_arm0 = feat["shock_dir"].astype(np.float32) * 20.0

                score_map = {}
                for bname, (arm_nm, h_idx) in self.book_routes.items():
                    if arm_nm == "arm1_zerofit_sync_flush_fade":
                        score_map[bname] = s_arm1
                    elif arm_nm == "arm0_zerofit_continuation":
                        score_map[bname] = s_arm0
                    else:
                        vec = np.zeros(NS, dtype=np.float32)
                        if len(sh_idx) > 0 and arm_nm in shock_preds_by_arm:
                            vec[sh_idx] = shock_preds_by_arm[arm_nm][:, h_idx]
                        score_map[bname] = vec
                # Capture submission timestamp AFTER feature extraction & inference so compute time never satisfies LATENCY_MS!
                submit_ms = int(time.time() * 1000)
                for bname, bk in self.books.items():
                    evs = bk.on_bar_close(self.bar_seq, submit_ms, score_map[bname], feat, armed=armed)
                    for ev in evs:
                        self._append_trade_log(ev)
                        if ev.get("event") == "close":
                            print(
                                f"[r30-shadow] CLOSE {bname} {ev['sym']} side={ev['side']:+d} "
                                f"{'CONT' if ev['is_cont'] else 'FADE'} {ev['reason']} "
                                f"gross={ev['gross_bp']:+.1f}bp net={ev['net_bp']:+.1f}bp eq=${bk.equity:.2f}",
                                flush=True,
                            )

            self._write_status(feat)
            if self.bar_seq % 60 == 0:
                b0 = next(iter(self.books.values())).summary()
                print(
                    f"[r30-shadow] HEARTBEAT bars={self.ring.count}/{WARMUP_BARS} "
                    f"bbo={int(feat['valid_bbo'].sum()) if feat else 0}/36 l2={int(feat['has_l2'].sum()) if feat else 0}/36 "
                    f"shocks={self.stats['shocks_scored']} book0_n={b0['n_trades']}(open={b0['n_open']}) eq=${b0['equity_usd']:.2f}",
                    flush=True,
                )

            elapsed = time.monotonic() - t_start
            now2 = time.time()
            sleep_s = max(0.2, 5.0 - (now2 % 5.0) + 0.05)
            await asyncio.sleep(sleep_s)

    async def run(self):
        print(
            f"[r30-shadow] Starting SHADOW-ONLY runner | bundle={self.manifest['source_bundle_sha256'][:12]} "
            f"| weights={self.manifest['numpy_weights_sha256'][:12]} | warmup={WARMUP_BARS} bars ({WARMUP_BARS * 5 // 60}m)",
            flush=True,
        )
        self.seed_bybit_rest_tickers()
        self._write_status(None)
        half = NS // 2
        d0_url, m0_url = self._binance_stream_urls(0, SYMBOLS_36[:half])
        d1_url, m1_url = self._binance_stream_urls(1, SYMBOLS_36[half:])
        await asyncio.gather(
            self._bybit_ws_loop(0, SYMBOLS_36[:half]),
            self._bybit_ws_loop(1, SYMBOLS_36[half:]),
            self._binance_routed_ws_loop("depth", 0, d0_url),
            self._binance_routed_ws_loop("depth", 1, d1_url),
            self._binance_routed_ws_loop("market", 0, m0_url),
            self._binance_routed_ws_loop("market", 1, m1_url),
            self._bar_clock_loop(),
        )


def main():
    bundle_dir = Path(os.environ.get("R30_SHADOW_BUNDLE_DIR", "/opt/bybit-paper/r30-ofp-l2-shadow/bundle"))
    state_dir = Path(os.environ.get("R30_SHADOW_STATE_DIR", "/opt/bybit-paper/r30-ofp-l2-shadow/state"))
    daemon = R30ShadowDaemon(bundle_dir, state_dir)
    asyncio.run(daemon.run())


if __name__ == "__main__":
    main()
