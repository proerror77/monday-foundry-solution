"""Monday RSI-R25 Live L2 Orderbook.200 Queue & Taker Flow 5-Book Shadow Engine (SHADOW ONLY — ZERO REAL MONEY).

Runs 5 independent shadow books side-by-side on the EXACT same live Bybit V5 Linear Public WebSocket stream
(`orderbook.200` + `publicTrade` + `kline.1` + `tickers` across 36 Established_All symbols):
  1. `arm0_zerofit_200bp_cb`               — Unfiltered 200bp baseline + cb_moderate + -800bp SL
  2. `arm1_r25_gbdt_v2_seed42`             — Deep-Only All-Neg GBDT v2 (seed 42, X_51) + rolling_q50 + cb_moderate
  3. `arm2_r25_deep_allneg_lgbm_3seed`     — Foundry R25 Deep-Only All-Neg 3-Seed LightGBM (X_51) + rolling_q50
  4. `arm3_r25_deep_allneg_dl_resnet_3seed`— Foundry R25 Deep-Only All-Neg 3-Seed Pure-NumPy 1D ResNet (12ch seq)
  5. `arm4_r25_deep_allneg_hetero_lgb_dl`  — Foundry R25 Deep-Only All-Neg 50% LightGBM + 50% 1D ResNet

Key L2 Microstructure, Taker Flow & Parity Properties:
  - ZERO private API keys, ZERO order signing, ZERO real capital (strictly public read-only Bybit WS/REST).
  - ZERO PyTorch runtime dependency: runs exact Folded Conv1d+BN 3-seed ResNet in pure NumPy (< 120 MB RSS).
  - Real 200-level L2 book tracking (`orderbook.200`): reaches ~460–600 bps on mid-cap perps (`STRKUSDT`/`MEMEUSDT`),
    recording exact `queue_ahead_qty` / `queue_ahead_usd` resting >= bid_px, 50bp/200bp book depth & imbalance,
    strict trade-through fills, L2 queue consumption, live L2 `bid1` slippage, and 250ms cancel-race.
  - Bounded O(1) 1-second ring tracker (`TakerFlowRing`) over `publicTrade` + `tickers`: records causal 1m/5m/15m
    Taker Buy/Sell CVD, Taker imbalance, large prints (>= $5k), open interest, 15m OI delta, and funding rate on
    every shadow fill and close for zero-fit microstructure attribution.
  - Exact `rolling_causal_mask` parity: tracks ALL non-CB 200bp candidate touch events (both admitted AND rejected by
    rolling_q50) so the rolling score buffer matches the research evaluation population without upper-tail drift.
  - Exact 12-channel 60-bar sequence feature parity: reconstructs strictly causal per-bar historical `atr15/atr240`
    and per-bar historical 1440m cross-sectional `tv_rank` across all 60 timesteps identically to training.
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
sys.path.insert(0, str(HERE.parent / "lib"))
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
ORDERBOOK_DEPTH = 200
TAKER_RING_SECS = 900
LARGE_TRADE_USD = 5000.0
OI_DELTA_WINDOW_MS = 15 * 60 * 1000
OI_DELTA_TOLERANCE_MS = 120_000
OI_SAMPLE_INTERVAL_MS = 15_000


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


def compute_features_and_seq_from_ohlcv(
    O: np.ndarray,
    H: np.ndarray,
    L: np.ndarray,
    C: np.ndarray,
    TV: np.ndarray,
    btc_idx: int,
    ts_ms: int,
    norm_mu: np.ndarray,
    norm_sd: np.ndarray,
    depth_bps: float = DEPTH_BPS,
):
    """Compute exact training-parity tabular X_54, 12ch X_seq, 4ch depth_feat, and cb_trig at decision bar t = W.

    Inputs O, H, L, C, TV must contain strictly completed bars [0 .. t-1] of shape (ns, W) with W >= 1500
    (providing full 1440-bar causal history for every one of the trailing SEQ_LEN=60 sequence bars).
    """
    ns, W = O.shape
    if W < 1500:
        return None, None, None, False

    valid = np.isfinite(O) & (O > 0.0) & (H >= L) & (L > 0.0) & (C > 0.0)
    lc = np.log(np.where(valid, C.astype(np.float64), np.nan))
    hl_bps = np.where(valid, 1e4 * (H - L) / np.maximum(O, 1e-12), np.nan)
    c_last = C[:, -1].astype(np.float64)

    r_h = lambda k: 1e4 * (lc[:, -1] - lc[:, -1 - k])
    r1m, r5m, r15m, r60m, r240m, r1440m = r_h(1), r_h(5), r_h(15), r_h(60), r_h(240), r_h(1440)
    atr15 = np.nanmean(hl_bps[:, -15:], axis=1)
    atr60 = np.nanmean(hl_bps[:, -60:], axis=1)
    atr240 = np.nanmean(hl_bps[:, -240:], axis=1)
    atr1440 = np.nanmean(hl_bps[:, -1440:], axis=1)
    z60 = np.clip((c_last - np.nanmean(C[:, -60:], axis=1)) / np.maximum(np.nanstd(C[:, -60:], axis=1), 1e-8), -10.0, 10.0)
    z240 = np.clip((c_last - np.nanmean(C[:, -240:], axis=1)) / np.maximum(np.nanstd(C[:, -240:], axis=1), 1e-8), -10.0, 10.0)
    hi240, lo240 = np.nanmax(H[:, -240:], axis=1), np.nanmin(L[:, -240:], axis=1)
    dd240 = np.where(hi240 > 0.0, 1e4 * (c_last - hi240) / hi240, np.nan)
    rl240 = np.where(lo240 > 0.0, 1e4 * (c_last - lo240) / lo240, np.nan)

    # Exact consecutive signed bar streak ending at bar W-1 (matches _consec_signed_bars)
    consec = np.zeros(ns, np.float64)
    for s in range(ns):
        j = W - 1
        if C[s, j] > O[s, j]:
            st = 1.0
            j -= 1
            while j >= 1 and C[s, j] > O[s, j]:
                st += 1.0
                j -= 1
            consec[s] = st
        elif C[s, j] < O[s, j]:
            st = -1.0
            j -= 1
            while j >= 1 and C[s, j] < O[s, j]:
                st -= 1.0
                j -= 1
            consec[s] = st

    tv_safe = np.where(valid & np.isfinite(TV) & (TV >= 0.0), TV.astype(np.float64), np.nan)
    tv5, tv15, tv60, tv240, tv1440 = (np.nanmean(tv_safe[:, -k:], axis=1) for k in (5, 15, 60, 240, 1440))
    ord_tv = np.argsort(np.nan_to_num(tv1440, nan=-1.0))
    tv_rank = np.empty(ns, np.float64)
    tv_rank[ord_tv] = np.arange(ns, dtype=np.float64) / max(ns - 1, 1)

    btc = btc_idx
    btc_r15_v, btc_r60_v = float(r15m[btc]), float(r60m[btc])
    cs_fd15_v = float(np.nanmean((r15m < 0).astype(np.float64)))
    cs_med15_v = float(np.nanmedian(r15m))
    wick120 = (
        valid[:, -60:] & (
            ((O[:, -60:] - L[:, -60:]) / np.maximum(O[:, -60:], 1e-12) >= 0.012) |
            ((H[:, -60:] - O[:, -60:]) / np.maximum(O[:, -60:], 1e-12) >= 0.012)
        )
    ).sum(axis=0)
    rw5_v, rw15_v, rw60_v = float(wick120[-5:].sum()), float(wick120[-15:].sum()), float(wick120.sum())
    cb_trig = (rw15_v >= 8.0) or (btc_r15_v <= -150.0) or (btc_r60_v <= -250.0) or (cs_fd15_v >= 0.90 and cs_med15_v <= -80.0)

    ts_sec = ts_ms // 1000
    hr = (ts_sec % 86400) / 3600.0
    dow = ((ts_sec // 86400) + 3) % 7
    sd_f = np.ones(ns, np.float64)
    dp = np.full(ns, float(depth_bps), np.float64)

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
        np.full(ns, r5m[btc]), np.full(ns, btc_r15_v), np.full(ns, btc_r60_v), np.full(ns, r240m[btc]),
        np.full(ns, abs(btc_r15_v)), np.full(ns, atr60[btc]),
        np.full(ns, atr15[btc] / max(atr240[btc], 1.0)), np.full(ns, btc_r15_v),
        np.full(ns, float(np.nanmean((r5m < 0).astype(np.float64)))), np.full(ns, cs_fd15_v), np.full(ns, float(np.nanmean((r60m < 0).astype(np.float64)))),
        np.full(ns, cs_med15_v), np.full(ns, float(np.nanstd(r15m))),
        r15m - btc_r15_v, r60m - btc_r60_v,
        np.full(ns, rw5_v), np.full(ns, rw15_v), np.full(ns, rw60_v),
        np.full(ns, math.sin(2.0 * math.pi * hr / 24.0)), np.full(ns, math.cos(2.0 * math.pi * hr / 24.0)),
        np.full(ns, math.sin(2.0 * math.pi * dow / 7.0)), np.full(ns, math.cos(2.0 * math.pi * dow / 7.0)),
        dp, np.log(np.maximum(dp, 1.0)), dp / np.maximum(atr15, 1.0), dp / np.maximum(atr60[btc], 1.0),
    ]).astype(np.float32)
    X_54 = np.nan_to_num(X_54, nan=0.0, posinf=0.0, neginf=0.0)

    # Exact 12ch raw sequence tensor over trailing SEQ_LEN=60 bars (j = W - 60 .. W - 1),
    # bit-aligned with precompute_panel_cache + build_raw_sequence_tensor_12ch!
    M = SEQ_LEN + 60
    Os = O[:, -M:].astype(np.float32)
    Hs = H[:, -M:].astype(np.float32)
    Ls = L[:, -M:].astype(np.float32)
    Cs = C[:, -M:].astype(np.float32)
    TVs = TV[:, -M:].astype(np.float32)

    ret1_s = np.zeros((ns, M), np.float32)
    vc = (Cs[:, 1:] > 0) & (Cs[:, :-1] > 0)
    ret1_s[:, 1:] = np.where(vc, np.clip(np.log(np.maximum(Cs[:, 1:], 1e-12) / np.maximum(Cs[:, :-1], 1e-12)) * 100.0, -15.0, 15.0), 0.0).astype(np.float32)
    os_safe = np.maximum(Os, 1e-12)
    hl_s = np.clip((Hs - Ls) / os_safe * 100.0, 0.0, 20.0).astype(np.float32)
    uw_s = np.clip((Hs - np.maximum(Os, Cs)) / os_safe * 100.0, 0.0, 15.0).astype(np.float32)
    lw_s = np.clip((np.minimum(Os, Cs) - Ls) / os_safe * 100.0, 0.0, 15.0).astype(np.float32)

    ltv = np.log1p(np.maximum(np.nan_to_num(TVs, nan=0.0), 0.0)).astype(np.float32)
    cs_ltv = np.cumsum(ltv, axis=1, dtype=np.float64)
    ltv_ma60 = np.zeros_like(ltv)
    ltv_ma60[:, 60:] = ((cs_ltv[:, 60:] - cs_ltv[:, :-60]) / 60.0).astype(np.float32)
    vol_sh = np.clip(ltv - ltv_ma60, -5.0, 8.0).astype(np.float32)

    btc_r1_s = np.broadcast_to(ret1_s[btc:btc + 1, :], (ns, M))
    cs_med_s = np.broadcast_to(np.median(ret1_s, axis=0, keepdims=True), (ns, M))
    cs_dn_s = np.broadcast_to((ret1_s < 0).mean(axis=0, keepdims=True).astype(np.float32), (ns, M))

    # Strictly causal per-timestep ATR15 / ATR240 ending at bar j-1 for every j in [W - SEQ_LEN .. W - 1]
    hl_valid = np.isfinite(hl_bps)
    cs_hl = np.concatenate([np.zeros((ns, 1), np.float64), np.cumsum(np.where(hl_valid, hl_bps, 0.0), axis=1)], axis=1)
    cc_hl = np.concatenate([np.zeros((ns, 1), np.int32), np.cumsum(hl_valid.astype(np.int32), axis=1)], axis=1)
    j_lo = W - SEQ_LEN
    j_hi = W  # exclusive: covers indices j = W - SEQ_LEN .. W - 1
    cnt15 = cc_hl[:, j_lo:j_hi] - cc_hl[:, j_lo - 15:j_hi - 15]
    sm15 = cs_hl[:, j_lo:j_hi] - cs_hl[:, j_lo - 15:j_hi - 15]
    a15_seq = np.where(cnt15 >= max(1, int(0.6 * 15)), sm15 / np.maximum(cnt15, 1), np.nan).astype(np.float32)
    cnt240 = cc_hl[:, j_lo:j_hi] - cc_hl[:, j_lo - 240:j_hi - 240]
    sm240 = cs_hl[:, j_lo:j_hi] - cs_hl[:, j_lo - 240:j_hi - 240]
    a240_seq = np.where(cnt240 >= max(1, int(0.6 * 240)), sm240 / np.maximum(cnt240, 1), np.nan).astype(np.float32)
    vr_seq = np.clip(np.nan_to_num(a15_seq / np.maximum(a240_seq, 1.0), nan=1.0), 0.0, 6.0).astype(np.float32)

    # Strictly causal per-timestep 1440-bar turnover rank ending at bar j-1 for every j in [W - SEQ_LEN .. W - 1]
    tv_valid = np.isfinite(tv_safe)
    cs_tv = np.concatenate([np.zeros((ns, 1), np.float64), np.cumsum(np.where(tv_valid, tv_safe, 0.0), axis=1)], axis=1)
    cc_tv = np.concatenate([np.zeros((ns, 1), np.int32), np.cumsum(tv_valid.astype(np.int32), axis=1)], axis=1)
    cnt1440 = cc_tv[:, j_lo:j_hi] - cc_tv[:, j_lo - 1440:j_hi - 1440]
    sm1440 = cs_tv[:, j_lo:j_hi] - cs_tv[:, j_lo - 1440:j_hi - 1440]
    tv1440_seq = np.where(cnt1440 >= max(1, int(0.6 * 1440)), sm1440 / np.maximum(cnt1440, 1), np.nan).astype(np.float32)
    ord_seq = np.argsort(np.nan_to_num(tv1440_seq, nan=-1.0), axis=0)
    tv_rk_seq = np.empty((ns, SEQ_LEN), dtype=np.float32)
    tv_rk_seq[ord_seq, np.arange(SEQ_LEN)[None, :]] = np.arange(ns, dtype=np.float32)[:, None] / max(ns - 1, 1)

    btc_lc_s = np.log(np.maximum(Cs[btc].astype(np.float64), 1e-12))
    btc_r60_seq = np.clip((btc_lc_s[60:] - btc_lc_s[:-60]) * 100.0, -25.0, 25.0).astype(np.float32)
    btc_r60_2d = np.broadcast_to(btc_r60_seq[None, :], (ns, SEQ_LEN))

    wb_s = ((Os > 0) & (Ls > 0) & ((Os - Ls) / os_safe >= 0.010)).sum(axis=0).astype(np.float32)
    cs_wb = np.cumsum(wb_s, dtype=np.float64)
    w15_seq = np.log1p(np.maximum(cs_wb[60:] - cs_wb[45:M - 15], 0.0)).astype(np.float32)
    w15_2d = np.broadcast_to(w15_seq[None, :], (ns, SEQ_LEN))

    raw_60 = np.stack([
        ret1_s[:, -SEQ_LEN:], hl_s[:, -SEQ_LEN:], uw_s[:, -SEQ_LEN:], lw_s[:, -SEQ_LEN:], vol_sh[:, -SEQ_LEN:],
        btc_r1_s[:, -SEQ_LEN:], cs_med_s[:, -SEQ_LEN:], cs_dn_s[:, -SEQ_LEN:], vr_seq, tv_rk_seq,
        btc_r60_2d, w15_2d,
    ], axis=-1)
    raw_60 = np.nan_to_num(raw_60, nan=0.0, posinf=0.0, neginf=0.0)
    norm_60 = np.clip((raw_60 - norm_mu) / norm_sd, -6.0, 6.0).astype(np.float32)
    X_seq = np.transpose(norm_60, (0, 2, 1)).copy()

    depth_feat = np.clip(np.nan_to_num(np.column_stack([
        np.full(ns, depth_bps / 100.0, np.float32),
        np.full(ns, math.log(depth_bps / 100.0), np.float32),
        (depth_bps / np.maximum(atr60, 1.0)).astype(np.float32),
        (depth_bps / np.maximum(atr240, 1.0)).astype(np.float32),
    ]), nan=0.0), -10.0, 20.0).astype(np.float32)

    return X_54, X_seq, depth_feat, cb_trig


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
        g1_seed_list = [float(x) for x in l3.get("rolling_seed_scores_seed42", lgb_seed_list)[-self.rolling_window:]]
        self.seed_buf_g1 = deque(g1_seed_list, maxlen=self.rolling_window)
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


class TakerFlowRing:
    """Bounded O(1)-update rolling 1m / 5m / 15m Taker Buy/Sell CVD & large-print tracker (1s buckets)."""

    def __init__(self, n_symbols: int, window_secs: int = TAKER_RING_SECS):
        self.ns = int(n_symbols)
        self.W = int(window_secs)
        self.bucket_sec = np.full((self.ns, self.W), -1, dtype=np.int64)
        self.buy_usd = np.zeros((self.ns, self.W), dtype=np.float64)
        self.sell_usd = np.zeros((self.ns, self.W), dtype=np.float64)
        self.buy_cnt = np.zeros((self.ns, self.W), dtype=np.int32)
        self.sell_cnt = np.zeros((self.ns, self.W), dtype=np.int32)
        self.large_buy_usd = np.zeros((self.ns, self.W), dtype=np.float64)
        self.large_sell_usd = np.zeros((self.ns, self.W), dtype=np.float64)

    def clear(self):
        self.bucket_sec.fill(-1)
        self.buy_usd.fill(0.0)
        self.sell_usd.fill(0.0)
        self.buy_cnt.fill(0)
        self.sell_cnt.fill(0)
        self.large_buy_usd.fill(0.0)
        self.large_sell_usd.fill(0.0)

    def record(self, s: int, rx_ms: int, px: float, qty: float, side: str):
        if not (math.isfinite(px) and math.isfinite(qty) and px > 0.0 and qty > 0.0):
            return
        sec = int(rx_ms // 1000)
        idx = sec % self.W
        prev = int(self.bucket_sec[s, idx])
        if sec < prev:
            return
        if prev != sec:
            self.bucket_sec[s, idx] = sec
            self.buy_usd[s, idx] = 0.0
            self.sell_usd[s, idx] = 0.0
            self.buy_cnt[s, idx] = 0
            self.sell_cnt[s, idx] = 0
            self.large_buy_usd[s, idx] = 0.0
            self.large_sell_usd[s, idx] = 0.0
        notional = px * qty
        if side == "Buy":
            self.buy_usd[s, idx] += notional
            self.buy_cnt[s, idx] += 1
            if notional >= LARGE_TRADE_USD:
                self.large_buy_usd[s, idx] += notional
        elif side == "Sell":
            self.sell_usd[s, idx] += notional
            self.sell_cnt[s, idx] += 1
            if notional >= LARGE_TRADE_USD:
                self.large_sell_usd[s, idx] += notional

    def snapshot_symbol(self, s: int, now_ms: int) -> dict:
        now_sec = int(now_ms // 1000)
        bsec = self.bucket_sec[s]
        out = {}
        for label, span in (("1m", 60), ("5m", 300), ("15m", 900)):
            lo = now_sec - span + 1
            mask = (bsec >= lo) & (bsec <= now_sec)
            bu = float(self.buy_usd[s, mask].sum())
            su = float(self.sell_usd[s, mask].sum())
            tot = bu + su
            out[f"taker_buy_{label}_usd"] = round(bu, 2)
            out[f"taker_sell_{label}_usd"] = round(su, 2)
            out[f"taker_cvd_{label}_usd"] = round(bu - su, 2)
            out[f"taker_imb_{label}"] = round((bu - su) / tot, 4) if tot > 0.0 else 0.0
            if label == "1m":
                out["trades_1m_cnt"] = int(self.buy_cnt[s, mask].sum() + self.sell_cnt[s, mask].sum())
            elif label == "5m":
                out["large_buy_5m_usd"] = round(float(self.large_buy_usd[s, mask].sum()), 2)
                out["large_sell_5m_usd"] = round(float(self.large_sell_usd[s, mask].sum()), 2)
        return out

    def aggregate_5m(self, now_ms: int) -> tuple:
        now_sec = int(now_ms // 1000)
        lo = now_sec - 299
        mask = (self.bucket_sec >= lo) & (self.bucket_sec <= now_sec)
        bu = float(self.buy_usd[mask].sum())
        su = float(self.sell_usd[mask].sum())
        tot = bu + su
        imb = round((bu - su) / tot, 4) if tot > 0.0 else 0.0
        return round(bu - su, 2), imb


class ShadowBook:
    """One independent zero-capital shadow book with exact rolling_causal_mask candidate tracking."""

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
        self.rejected_candidate_touches = 0
        self.sym_idx = {sym: idx for idx, sym in enumerate(symbols)}
        self.sym_counts = {}
        self._load_persisted()

    def _persist_open_positions(self):
        tmp = self.state_dir / f"open_positions_{self.arm}.json.tmp"
        dst = self.state_dir / f"open_positions_{self.arm}.json"
        payload = {str(s): pos for s, pos in self.open_positions.items()}
        tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
        tmp.replace(dst)

    def _load_persisted(self):
        closed_keys = set()
        p = self.state_dir / f"trades_{self.arm}.jsonl"
        if p.exists():
            for line in p.read_text().splitlines():
                if not line.strip():
                    continue
                r = json.loads(line)
                closed_keys.add((r.get("symbol"), r.get("entry_utc")))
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

        # Recover outstanding open positions from atomic snapshot first, then reconcile against l2_fills.jsonl
        op_file = self.state_dir / f"open_positions_{self.arm}.json"
        if op_file.exists():
            try:
                saved = json.loads(op_file.read_text())
                for _k, pos in saved.items():
                    sym = pos.get("symbol")
                    s = self.sym_idx.get(sym)
                    if s is not None and (sym, pos.get("entry_utc")) not in closed_keys:
                        self.open_positions[s] = pos
                        self.last_fill_ms_by_sym[s] = max(self.last_fill_ms_by_sym.get(s, 0), int(pos.get("entry_ms", 0)))
            except Exception:
                pass

        fills_file = self.state_dir / "l2_fills.jsonl"
        if fills_file.exists():
            for line in fills_file.read_text().splitlines():
                if not line.strip():
                    continue
                rec = json.loads(line)
                if rec.get("arm") != self.arm:
                    continue
                sym = rec.get("symbol")
                s = self.sym_idx.get(sym)
                if s is None:
                    continue
                self.last_fill_ms_by_sym[s] = max(self.last_fill_ms_by_sym.get(s, 0), int(rec.get("entry_ms", 0)))
                if (sym, rec.get("entry_utc")) not in closed_keys and s not in self.open_positions:
                    pos = {k: v for k, v in rec.items() if k != "arm"}
                    self.open_positions[s] = pos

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
            return {"n_armed": 0, "n_candidates": 0, "thr": round(self.current_threshold(), 4)}

        thr = self.current_threshold()
        df = DEPTH_BPS * 1e-4
        n_armed = 0
        n_candidates = 0
        for s in range(self.ns):
            if s in self.open_positions:
                continue
            bb, aa = bid1[s], ask1[s]
            if not (np.isfinite(bb) and np.isfinite(aa) and bb > 0 and aa >= bb):
                continue
            admitted = (not self.use_q50) or (float(scores[s]) >= thr)
            mid = 0.5 * (bb + aa)
            bid_px = mid * (1.0 - df)
            q_ahead_qty, q_ahead_usd, covered, low_l2 = l2_snapshot_fn(s, bid_px)
            self.armed_quotes[s].append({
                "depth_bps": DEPTH_BPS,
                "bid_px": bid_px,
                "anchor_mid": mid,
                "score": float(scores[s]),
                "thr": float(thr),
                "admitted": bool(admitted),
                "active_from_ms": now_ms + LATENCY_MS,
                "cancel_at_ms": None,
                "queue_ahead_qty": q_ahead_qty,
                "queue_ahead_usd": q_ahead_usd,
                "l2_covered_to_bid": covered,
                "l2_lowest_bid_px": low_l2,
                "cum_sell_qty_le_bid": 0.0,
            })
            n_candidates += 1
            if admitted:
                n_armed += 1
        return {"n_armed": n_armed, "n_candidates": n_candidates, "thr": round(thr, 4)}

    def on_trade(self, s: int, rx_ms: int, px: float, qty: float, side: str, bid1_px: float, micro_fn=None):
        pos = self.open_positions.get(s)
        if pos is not None:
            if px <= pos["sl_px"]:
                ex_px = min(px, bid1_px, pos["sl_px"]) if (np.isfinite(bid1_px) and bid1_px > 0) else min(px, pos["sl_px"])
                exit_micro = micro_fn(s, rx_ms) if micro_fn is not None else None
                self._close(s, rx_ms, ex_px, reason="CATASTROPHIC_SL", half_spread_bps=0.0, exit_micro=exit_micro)
                return
            if rx_ms >= pos["deadline_ms"] + LATENCY_MS:
                ex_px = bid1_px if (np.isfinite(bid1_px) and bid1_px > 0) else px
                exit_micro = micro_fn(s, rx_ms) if micro_fn is not None else None
                self._close(s, rx_ms, ex_px, reason="TTL_60M_TAKER", half_spread_bps=0.0, exit_micro=exit_micro)
                return
            if rx_ms >= pos["tp_active_ms"] and px > pos["tp_px"]:
                exit_micro = micro_fn(s, rx_ms) if micro_fn is not None else None
                self._close(s, rx_ms, pos["tp_px"], reason="TP_PASSIVE", half_spread_bps=0.0, exit_micro=exit_micro)
                return

        qs = self.armed_quotes[s]
        if not qs:
            return
        alive = [q for q in qs if q["cancel_at_ms"] is None or rx_ms < q["cancel_at_ms"]]
        self.armed_quotes[s] = alive
        if not alive or s in self.open_positions:
            return

        for q in alive:
            if rx_ms < q["active_from_ms"]:
                continue
            if px <= q["bid_px"] and side == "Sell":
                q["cum_sell_qty_le_bid"] += qty
            if px < q["bid_px"]:
                # Exact rolling_causal_mask parity: ALWAYS record the candidate score into the rolling buffer
                # (including rejected candidates!) so lower-scoring regimes can lower the rolling median.
                if self.use_q50:
                    self.score_buf.append(q["score"])
                if q["admitted"] and len(self.open_positions) < MAX_CONCURRENT:
                    l2_q_ok = (not q["l2_covered_to_bid"]) or (q["cum_sell_qty_le_bid"] >= q["queue_ahead_qty"]) or (px < q["bid_px"] * 0.9999)
                    entry_micro = micro_fn(s, rx_ms) if micro_fn is not None else None
                    self._open(s, rx_ms, q, px, l2_q_ok, entry_micro=entry_micro)
                    # Evaluate the entry-triggering trade immediately against the catastrophic stop
                    # (matches _extract_long_events_fixed immediate stop-out when entry print <= sl_px).
                    new_pos = self.open_positions.get(s)
                    if new_pos is not None and px <= new_pos["sl_px"]:
                        ex_px = min(px, bid1_px, new_pos["sl_px"]) if (np.isfinite(bid1_px) and bid1_px > 0) else min(px, new_pos["sl_px"])
                        self._close(s, rx_ms, ex_px, reason="CATASTROPHIC_SL", half_spread_bps=0.0, exit_micro=entry_micro)
                elif not q["admitted"]:
                    self.rejected_candidate_touches += 1
                self.armed_quotes[s] = []
                break

    def _open(self, s: int, rx_ms: int, q: dict, trig_px: float, l2_q_ok: bool, entry_micro=None):
        slot_usd = self.equity_usd / float(MAX_CONCURRENT)
        sl_px = q["bid_px"] * (1.0 - CATASTROPHIC_SL_BPS * 1e-4)
        prev_ms = self.last_fill_ms_by_sym.get(s, 0)
        same_60m = (prev_ms > 0) and ((rx_ms - prev_ms) < 3600_000)
        self.last_fill_ms_by_sym[s] = rx_ms
        pos = {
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
        if entry_micro is not None:
            pos["entry_micro"] = entry_micro
        self.open_positions[s] = pos
        with open(self.state_dir / "l2_fills.jsonl", "a") as fp:
            fp.write(json.dumps({"arm": self.arm, **pos}) + "\n")
        self._persist_open_positions()
        tf_str = ""
        if entry_micro is not None:
            tf_str = f" imb5m={entry_micro.get('taker_imb_5m', 0):+.2f} b200=${entry_micro.get('bid_depth_200bp_usd', 0):.0f}"
        print(
            f"[{utc_now_iso()}] SHADOW FILL [{self.arm}] {self.symbols[s]} "
            f"px={q['bid_px']:.6g} sc={q['score']:.4f} q_ahead=${q['queue_ahead_usd']:.0f} "
            f"l2_cov={q['l2_covered_to_bid']} l2_q_ok={l2_q_ok} cr={q['cancel_at_ms'] is not None}{tf_str}",
            flush=True,
        )

    def _close(self, s: int, rx_ms: int, exit_px: float, reason: str, half_spread_bps: float, exit_micro=None):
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
        if pos.get("entry_micro") is not None:
            rec["entry_micro"] = pos["entry_micro"]
        if exit_micro is not None:
            rec["exit_micro"] = exit_micro
        with open(self.state_dir / f"trades_{self.arm}.jsonl", "a") as fp:
            fp.write(json.dumps(rec) + "\n")
        self._persist_open_positions()
        print(f"[{utc_now_iso()}] SHADOW CLOSE [{self.arm}] {sym} ({reason}) net={net_bps:+.2f}bp eq=${self.equity_usd:.2f}", flush=True)

    def check_timeouts(self, now_ms: int, bid1: np.ndarray, ask1: np.ndarray, last_px: np.ndarray, micro_fn=None):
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
                exit_micro = micro_fn(s, now_ms) if micro_fn is not None else None
                self._close(s, now_ms, ex_px, reason="TTL_60M_TAKER", half_spread_bps=hs, exit_micro=exit_micro)

    def summary_dict(self) -> dict:
        n_armed = sum(len([q for q in qs if q["cancel_at_ms"] is None and q["admitted"]]) for qs in self.armed_quotes.values())
        top_sym = sorted(self.sym_counts.items(), key=lambda kv: -kv[1])[0] if self.sym_counts else None
        return {
            "armed_quotes": n_armed,
            "open_positions": len(self.open_positions),
            "thr": round(self.current_threshold(), 4) if self.use_q50 else None,
            "rejected_candidate_touches": self.rejected_candidate_touches,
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
        self.bar_ts = np.zeros((self.ns, RING_LEN), np.int64)
        self.bar_len = np.zeros(self.ns, np.int64)
        self.last_bar_ms = np.zeros(self.ns, np.int64)
        self.needs_backfill = False

        self.l2_bids = [{} for _ in range(self.ns)]
        self.l2_asks = [{} for _ in range(self.ns)]
        self.l2_ready = np.zeros(self.ns, np.bool_)
        self.bid1 = np.full(self.ns, np.nan, np.float64)
        self.ask1 = np.full(self.ns, np.nan, np.float64)
        self.last_px = np.full(self.ns, np.nan, np.float64)
        self.oi_usd = np.full(self.ns, np.nan, np.float64)
        self.funding_rate = np.full(self.ns, np.nan, np.float64)
        self.mark_px = np.full(self.ns, np.nan, np.float64)
        self.ticker_ready = np.zeros(self.ns, np.bool_)
        self.oi_hist = [deque(maxlen=96) for _ in range(self.ns)]
        self.taker_flow = TakerFlowRing(self.ns, TAKER_RING_SECS)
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
        if self.last_bar_ms[s] > 0 and (ts_ms - self.last_bar_ms[s]) != 60_000:
            self.needs_backfill = True
        n = int(self.bar_len[s])
        if n >= RING_LEN:
            for arr in (self.O, self.H, self.L, self.C, self.TV, self.bar_ts):
                arr[s, :-1] = arr[s, 1:]
            n = RING_LEN - 1
        self.O[s, n], self.H[s, n], self.L[s, n], self.C[s, n], self.TV[s, n] = o, h, l, c, tv
        self.bar_ts[s, n] = ts_ms
        self.bar_len[s] = n + 1
        self.last_bar_ms[s] = ts_ms

    def _replace_symbol_bars(self, s: int, rows_sorted: list):
        self.O[s, :] = np.nan
        self.H[s, :] = np.nan
        self.L[s, :] = np.nan
        self.C[s, :] = np.nan
        self.TV[s, :] = np.nan
        self.bar_ts[s, :] = 0
        self.bar_len[s] = 0
        self.last_bar_ms[s] = 0
        for ts, vals in rows_sorted[-WARMUP_BARS:]:
            n = int(self.bar_len[s])
            self.O[s, n], self.H[s, n], self.L[s, n], self.C[s, n], self.TV[s, n] = vals
            self.bar_ts[s, n] = ts
            self.bar_len[s] = n + 1
            self.last_bar_ms[s] = ts

    def has_contiguous_aligned_grid(self, W: int = 1500) -> bool:
        if int(self.bar_len.min()) < W:
            return False
        ref_last = int(self.last_bar_ms[0])
        if ref_last <= 0 or not np.all(self.last_bar_ms == ref_last):
            return False
        for s in range(self.ns):
            n = int(self.bar_len[s])
            ts_slice = self.bar_ts[s, n - W:n]
            if not np.all(np.diff(ts_slice) == 60_000):
                return False
        return True

    def _fetch_bars_from_rest(self) -> dict:
        """Fetch trailing completed 1m candles from public Bybit REST (pure I/O, thread-safe)."""
        sess = requests.Session()
        now_min_ms = (int(time.time() * 1000) // 60_000) * 60_000
        start_ms = now_min_ms - (WARMUP_BARS + 20) * 60_000
        rows_by_sym = {}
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
            rows_by_sym[s] = rows_all
            time.sleep(0.03)
        return rows_by_sym

    def _apply_backfilled_bars(self, rows_by_sym: dict):
        """Merge REST bars with any already-confirmed WS bars on the event loop and restore contiguous grid."""
        for s, fetched in rows_by_sym.items():
            merged = dict(fetched)
            n = int(self.bar_len[s])
            for idx in range(n):
                ts = int(self.bar_ts[s, idx])
                if ts > 0 and ts not in merged:
                    merged[ts] = (
                        float(self.O[s, idx]), float(self.H[s, idx]), float(self.L[s, idx]),
                        float(self.C[s, idx]), float(self.TV[s, idx]),
                    )
            self._replace_symbol_bars(s, sorted(merged.items()))
        self.needs_backfill = not self.has_contiguous_aligned_grid(WARMUP_BARS)
        print(
            f"[{utc_now_iso()}] Backfill complete: min_bars={int(self.bar_len.min())} "
            f"contiguous_aligned={not self.needs_backfill}",
            flush=True,
        )

    def backfill_missing_bars_from_rest(self):
        """Recover any missed completed 1m candles from public Bybit REST to restore a contiguous aligned grid."""
        print(f"[{utc_now_iso()}] Backfilling completed 1m candles across {self.ns} symbols to restore contiguous grid...", flush=True)
        rows_by_sym = self._fetch_bars_from_rest()
        self._apply_backfilled_bars(rows_by_sym)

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
            if self.bar_len[s] < WARMUP_BARS:
                print(f"[{utc_now_iso()}] WARN warmup low bars for {sym}: {int(self.bar_len[s])}", flush=True)
            time.sleep(0.03)
        r = sess.get("https://api.bybit.com/v5/market/tickers", params={"category": "linear"}, timeout=15)
        r.raise_for_status()
        now_warm_ms = int(time.time() * 1000)
        for it in (r.json().get("result") or {}).get("list") or []:
            s = self.sym_idx.get(it.get("symbol"))
            if s is not None:
                try:
                    self.bid1[s] = float(it.get("bid1Price") or 0)
                    self.ask1[s] = float(it.get("ask1Price") or 0)
                    self.last_px[s] = float(it.get("lastPrice") or 0)
                    if it.get("openInterestValue"):
                        self.oi_usd[s] = float(it["openInterestValue"])
                        self._record_oi_sample(s, now_warm_ms, self.oi_usd[s])
                    if it.get("fundingRate"):
                        self.funding_rate[s] = float(it["fundingRate"])
                    if it.get("markPrice"):
                        self.mark_px[s] = float(it["markPrice"])
                    self.ticker_ready[s] = True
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

    def _record_oi_sample(self, s: int, ts_ms: int, oi_usd: float):
        if not (math.isfinite(oi_usd) and oi_usd > 0.0):
            return
        hist = self.oi_hist[s]
        if hist and (ts_ms - hist[-1][0]) < OI_SAMPLE_INTERVAL_MS:
            return
        hist.append((int(ts_ms), float(oi_usd)))
        cutoff = int(ts_ms) - (OI_DELTA_WINDOW_MS + 2 * OI_DELTA_TOLERANCE_MS)
        while len(hist) > 1 and hist[0][0] < cutoff:
            hist.popleft()

    def _compute_oi_delta_15m_pct(self, s: int, now_ms: int, oi_now: float):
        if not (math.isfinite(oi_now) and oi_now > 0.0):
            return None
        hist = self.oi_hist[s]
        if not hist:
            return None
        target_ms = int(now_ms) - OI_DELTA_WINDOW_MS
        best_err = None
        best_val = None
        for ts_ms, val in hist:
            err = abs(ts_ms - target_ms)
            if err <= OI_DELTA_TOLERANCE_MS and (best_err is None or err < best_err):
                best_err = err
                best_val = val
        if best_val is None or best_val <= 0.0:
            return None
        return round(100.0 * (oi_now - best_val) / best_val, 4)

    def on_ticker(self, s: int, rx_ms: int, data: dict):
        """Ingest Bybit V5 linear `tickers.{sym}` snapshot or partial delta (OI, funding, mark)."""
        updated = False
        oi_updated = False
        mp_raw = data.get("markPrice")
        if mp_raw not in (None, ""):
            try:
                mp = float(mp_raw)
                if math.isfinite(mp) and mp > 0.0:
                    self.mark_px[s] = mp
                    updated = True
            except Exception:
                pass
        oiv_raw = data.get("openInterestValue")
        if oiv_raw not in (None, ""):
            try:
                oiv = float(oiv_raw)
                if math.isfinite(oiv) and oiv >= 0.0:
                    self.oi_usd[s] = oiv
                    updated = True
                    oi_updated = True
            except Exception:
                pass
        elif data.get("openInterest") not in (None, "") and np.isfinite(self.mark_px[s]) and self.mark_px[s] > 0.0:
            try:
                oi_qty = float(data["openInterest"])
                if math.isfinite(oi_qty) and oi_qty >= 0.0:
                    self.oi_usd[s] = oi_qty * float(self.mark_px[s])
                    updated = True
                    oi_updated = True
            except Exception:
                pass
        fr_raw = data.get("fundingRate")
        if fr_raw not in (None, ""):
            try:
                fr = float(fr_raw)
                if math.isfinite(fr):
                    self.funding_rate[s] = fr
                    updated = True
            except Exception:
                pass
        if oi_updated:
            self._record_oi_sample(s, rx_ms, float(self.oi_usd[s]))
        if updated:
            self.ticker_ready[s] = True
            self.last_ws_ms = rx_ms

    def l2_microstructure_snapshot(self, s: int, now_ms: int) -> dict:
        """Compute strictly causal OB200 depth/imbalance + rolling Taker Flow CVD + OI/funding snapshot."""
        snap = self.taker_flow.snapshot_symbol(s, now_ms)
        bids, asks = self.l2_bids[s], self.l2_asks[s]
        bb, aa = float(self.bid1[s]), float(self.ask1[s])
        if bids and asks and math.isfinite(bb) and math.isfinite(aa) and bb > 0.0 and aa >= bb:
            mid = 0.5 * (bb + aa)
            b50_px, a50_px = mid * 0.995, mid * 1.005
            b200_px, a200_px = mid * 0.98, mid * 1.02
            bid_50 = sum(p * q for p, q in bids.items() if p >= b50_px)
            ask_50 = sum(p * q for p, q in asks.items() if p <= a50_px)
            bid_200 = sum(p * q for p, q in bids.items() if p >= b200_px)
            ask_200 = sum(p * q for p, q in asks.items() if p <= a200_px)
            top10_b = sum(p * q for p, q in sorted(bids.items(), key=lambda kv: -kv[0])[:10])
            top10_a = sum(p * q for p, q in sorted(asks.items(), key=lambda kv: kv[0])[:10])
            low_bid = min(bids.keys())
            snap.update({
                "spread_bps": round(1e4 * (aa - bb) / mid, 3),
                "bid_depth_50bp_usd": round(bid_50, 2),
                "ask_depth_50bp_usd": round(ask_50, 2),
                "bid_depth_200bp_usd": round(bid_200, 2),
                "ask_depth_200bp_usd": round(ask_200, 2),
                "book_imb_50bp": round((bid_50 - ask_50) / (bid_50 + ask_50), 4) if (bid_50 + ask_50) > 0.0 else 0.0,
                "book_imb_top10": round((top10_b - top10_a) / (top10_b + top10_a), 4) if (top10_b + top10_a) > 0.0 else 0.0,
                "bid_max_depth_bps": round(1e4 * (mid - low_bid) / mid, 2),
                "l2_bid_levels": len(bids),
                "l2_ask_levels": len(asks),
            })
        else:
            snap.update({
                "spread_bps": None,
                "bid_depth_50bp_usd": 0.0,
                "ask_depth_50bp_usd": 0.0,
                "bid_depth_200bp_usd": 0.0,
                "ask_depth_200bp_usd": 0.0,
                "book_imb_50bp": 0.0,
                "book_imb_top10": 0.0,
                "bid_max_depth_bps": 0.0,
                "l2_bid_levels": len(bids),
                "l2_ask_levels": len(asks),
            })
        oi_now = float(self.oi_usd[s])
        snap["oi_usd"] = round(oi_now, 2) if math.isfinite(oi_now) else None
        snap["oi_delta_15m_pct"] = self._compute_oi_delta_15m_pct(s, now_ms, oi_now)
        fr = float(self.funding_rate[s])
        snap["funding_rate"] = round(fr, 7) if math.isfinite(fr) else None
        return snap

    def count_l2_200bp_covered_syms(self) -> int:
        cnt = 0
        df = DEPTH_BPS * 1e-4
        for s in range(self.ns):
            bids = self.l2_bids[s]
            bb, aa = float(self.bid1[s]), float(self.ask1[s])
            if bids and math.isfinite(bb) and math.isfinite(aa) and bb > 0.0 and aa >= bb:
                mid = 0.5 * (bb + aa)
                if min(bids.keys()) <= mid * (1.0 - df):
                    cnt += 1
        return cnt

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
        W = 1500
        if not self.has_contiguous_aligned_grid(W):
            self.needs_backfill = True
            return None, None, None, False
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
        return compute_features_and_seq_from_ohlcv(
            O, H, L, C, TV, self.btc_idx, ts_ms, self.bundle.norm_mu, self.bundle.norm_sd, DEPTH_BPS
        )

    def on_ws_disconnect(self, now_ms: int):
        """Cancel standing quotes and invalidate order books so stale pre-outage quotes cannot fill after reconnect."""
        for book in self.books.values():
            for qs in book.armed_quotes.values():
                for q in qs:
                    if q["cancel_at_ms"] is None:
                        q["cancel_at_ms"] = now_ms + LATENCY_MS
        for s in range(self.ns):
            self.l2_bids[s].clear()
            self.l2_asks[s].clear()
        self.l2_ready[:] = False
        self.ticker_ready[:] = False
        self.bid1[:] = np.nan
        self.ask1[:] = np.nan
        self.taker_flow.clear()
        self.needs_backfill = True

    def requote_all(self, now_ms: int):
        t0 = time.perf_counter()
        if int(self.l2_ready.sum()) < self.ns:
            for book in self.books.values():
                for qs in book.armed_quotes.values():
                    for q in qs:
                        if q["cancel_at_ms"] is None:
                            q["cancel_at_ms"] = now_ms + LATENCY_MS
            self.write_status(now_ms)
            return
        X_54, X_seq, depth_feat, cb_trig = self._compute_features_and_seq(now_ms)
        if cb_trig:
            self.cb_blocked_until_ms = max(self.cb_blocked_until_ms, now_ms + CB_COOLDOWN_MS)
        cb_active = now_ms < self.cb_blocked_until_ms
        if X_54 is None:
            # Cancel standing quotes while bar grid is non-contiguous / awaiting backfill
            for book in self.books.values():
                for qs in book.armed_quotes.values():
                    for q in qs:
                        if q["cancel_at_ms"] is None:
                            q["cancel_at_ms"] = now_ms + LATENCY_MS
            self.write_status(now_ms)
            return
        scores_by_arm = self.bundle.score_all_arms(X_54, X_seq, depth_feat)
        self.last_infer_ms = round((time.perf_counter() - t0) * 1000.0, 2)

        for s in range(self.ns):
            if np.isfinite(self.oi_usd[s]) and self.oi_usd[s] > 0.0:
                self._record_oi_sample(s, now_ms, float(self.oi_usd[s]))

        sig_arms = {}
        for arm_name, book in self.books.items():
            sig_arms[arm_name] = book.requote(now_ms, scores_by_arm[arm_name], cb_active, self.bid1, self.ask1, self.l2_queue_ahead)

        tf5_net, tf5_imb = self.taker_flow.aggregate_5m(now_ms)
        watch_micro = {}
        for wsym in ("BTCUSDT", "STRKUSDT", "MEMEUSDT"):
            wi = self.sym_idx.get(wsym)
            if wi is not None:
                m = self.l2_microstructure_snapshot(wi, now_ms)
                watch_micro[wsym] = {
                    "bid_max_depth_bps": m["bid_max_depth_bps"],
                    "bid_depth_200bp_usd": m["bid_depth_200bp_usd"],
                    "taker_cvd_5m_usd": m["taker_cvd_5m_usd"],
                    "taker_imb_5m": m["taker_imb_5m"],
                    "oi_delta_15m_pct": m["oi_delta_15m_pct"],
                    "funding_rate": m["funding_rate"],
                }

        with open(self.state_dir / "signals.jsonl", "a") as fp:
            fp.write(json.dumps({
                "ts_utc": utc_now_iso(), "cb_active": cb_active,
                "l2_ready_syms": int(self.l2_ready.sum()),
                "l2_cov_200bp_syms": self.count_l2_200bp_covered_syms(),
                "tickers_ready_syms": int(self.ticker_ready.sum()),
                "taker_flow_5m_net_usd": tf5_net,
                "taker_flow_5m_imb": tf5_imb,
                "watch_micro": watch_micro,
                "infer_ms": self.last_infer_ms,
                "arms": sig_arms,
            }) + "\n")
        self.write_status(now_ms)

    def on_public_trade(self, s: int, rx_ms: int, px: float, qty: float, side: str):
        self.last_px[s] = px
        self.last_ws_ms = rx_ms
        self.taker_flow.record(s, rx_ms, px, qty, side)
        bb = self.bid1[s]
        for book in self.books.values():
            book.on_trade(s, rx_ms, px, qty, side, bb, micro_fn=self.l2_microstructure_snapshot)

    def check_timeouts(self, now_ms: int):
        for book in self.books.values():
            book.check_timeouts(now_ms, self.bid1, self.ask1, self.last_px, micro_fn=self.l2_microstructure_snapshot)

    def write_status(self, now_ms: int):
        rss_mb = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1)
        tf5_net, tf5_imb = self.taker_flow.aggregate_5m(now_ms)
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
            "l2_orderbook_depth": ORDERBOOK_DEPTH,
            "l2_orderbook200_ready_syms": int(self.l2_ready.sum()),
            "l2_cov_200bp_syms": self.count_l2_200bp_covered_syms(),
            "tickers_ready_syms": int(self.ticker_ready.sum()),
            "taker_flow_5m_net_usd": tf5_net,
            "taker_flow_5m_imb": tf5_imb,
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
        topics.extend([f"orderbook.{ORDERBOOK_DEPTH}.{sym}", f"publicTrade.{sym}", f"kline.1.{sym}", f"tickers.{sym}"])

    last_min = int(time.time()) // 60
    initial_quoted = False
    connected_once = False
    backfill_lock = asyncio.Lock()

    async def ensure_contiguous_grid():
        if engine.needs_backfill or not engine.has_contiguous_aligned_grid(WARMUP_BARS):
            async with backfill_lock:
                if engine.needs_backfill or not engine.has_contiguous_aligned_grid(WARMUP_BARS):
                    print(f"[{utc_now_iso()}] Backfilling completed 1m candles across {engine.ns} symbols to restore contiguous grid...", flush=True)
                    rows_by_sym = await asyncio.to_thread(engine._fetch_bars_from_rest)
                    engine._apply_backfilled_bars(rows_by_sym)

    async def timeout_loop():
        while True:
            await asyncio.sleep(0.5)
            engine.check_timeouts(int(time.time() * 1000))

    async def scheduler():
        nonlocal last_min, initial_quoted
        while True:
            await asyncio.sleep(0.5)
            now_ms = int(time.time() * 1000)
            if (not initial_quoted) and int(engine.l2_ready.sum()) >= engine.ns:
                await ensure_contiguous_grid()
                if int(engine.l2_ready.sum()) >= engine.ns and engine.has_contiguous_aligned_grid(WARMUP_BARS):
                    initial_quoted = True
                    engine.requote_all(int(time.time() * 1000))
            cur_min = (now_ms // 1000) // 60
            if cur_min > last_min:
                await asyncio.sleep(1.5)
                last_min = cur_min
                await ensure_contiguous_grid()
                if int(engine.l2_ready.sum()) >= engine.ns:
                    initial_quoted = True
                    engine.requote_all(int(time.time() * 1000))
                else:
                    engine.requote_all(int(time.time() * 1000))

    timeout_task = asyncio.create_task(timeout_loop())
    sched_task = asyncio.create_task(scheduler())
    try:
        while True:
            try:
                if connected_once:
                    await ensure_contiguous_grid()
                async with websockets.connect(ws_url, ping_interval=20, ping_timeout=20, max_queue=4096) as ws:
                    connected_once = True
                    print(f"[{utc_now_iso()}] Connected Bybit Public Linear WS ({len(topics)} topics incl. orderbook.{ORDERBOOK_DEPTH} + tickers)", flush=True)
                    for i in range(0, len(topics), 10):
                        await ws.send(json.dumps({"op": "subscribe", "args": topics[i:i + 10]}))
                        await asyncio.sleep(0.05)
                    ob_prefix = f"orderbook.{ORDERBOOK_DEPTH}."
                    async for raw in ws:
                        rx_ms = int(time.time() * 1000)
                        msg = json.loads(raw)
                        topic = msg.get("topic")
                        if not topic:
                            continue
                        data = msg.get("data")
                        if topic.startswith(ob_prefix):
                            s = engine.sym_idx.get(topic.split(".", 2)[2])
                            if s is not None and isinstance(data, dict):
                                engine.on_orderbook(s, rx_ms, msg.get("type", "delta"), data)
                        elif topic.startswith("publicTrade."):
                            s = engine.sym_idx.get(topic.split(".", 1)[1])
                            if s is not None and isinstance(data, list):
                                for tr in data:
                                    engine.on_public_trade(s, rx_ms, float(tr["p"]), float(tr["v"]), tr.get("S", ""))
                        elif topic.startswith("tickers."):
                            s = engine.sym_idx.get(topic.split(".", 1)[1])
                            if s is not None and isinstance(data, dict):
                                engine.on_ticker(s, rx_ms, data)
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
                engine.on_ws_disconnect(int(time.time() * 1000))
                initial_quoted = False
            except Exception as exc:
                engine.on_ws_disconnect(int(time.time() * 1000))
                initial_quoted = False
                print(f"[{utc_now_iso()}] WS reconnect after error: {exc}", flush=True)
                await asyncio.sleep(3.0)
    finally:
        timeout_task.cancel()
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
