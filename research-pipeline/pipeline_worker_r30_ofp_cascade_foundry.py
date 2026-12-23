#!/usr/bin/env python3
"""RSI-R30 Phase 2 v3: Sign-Equivariant Synchronized Market-Flush x L2 Depth20 ML/DL Worker
(`workerMode="monday_ofp_l2_cascade_v1"`, `v3.0.0`).

Directly synthesizes the controlled v1 vs v2 A/B ablation (`gov:dir:r30-v2-idiosyncratic-5m-vs-synchronized-15m30m-impact`):
  - Preserves v1's `y_raw` target so 15m/30m synchronized cross-market forced-liquidation flush rebounds
    remain intact (v2 proved subtracting `xs_median` deleted 15m/30m rebound alpha while isolating <=5m residual noise).
  - Keeps v2's exact Buy<->Sell odd-equivariance (`0.5 * (f(x) - f(reflect(x)))`) + mirror training batches
    so Bear-train drift (Dec 3-5) CANNOT create 100% Long-only bias.
  - Keeps all 34 causal channels (28 OFP/L2/Liq + 6 Episode-19 Market-Impact Decomposition inputs) so DL/ML
    can separate broad Stage-5 synchronized leverage flushes from toxic Stage-4 isolated single-coin news trends.
  - Enforces `-120bp` tail stop-loss (validated +21..+75bp in v2), `max_trades_per_sym=4` daily concentration cap,
    and val-quantile-calibrated hurdle selection anchored on `val` RankIC (15m/30m), preventing scale-shrinkage zero trades.
"""
import datetime
import hashlib
import json
import math
import os
import shutil
import sys
import tarfile
import time
import urllib.parse
from pathlib import Path

try:
    import lightgbm as lgb
except ImportError:
    lgb = None
import numpy as np
import requests
import torch
import torch.nn as nn
import torch.nn.functional as F

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from lib.weak_signal_optimizer import (
    build_general_policy_bundle_v1,
    fit_purged_ts_cv_ridge,
)

PINNED_GCS_BUCKET = os.environ.get("MONDAY_GCS_BUCKET", "monday-oi-research-2026")
PINNED_R30_PANEL_OBJECT = "microstructure-dl-v1/bybit_bn_micro_ofp_l2_5s_5d_36sym_v1.npz"
PINNED_R30_PANEL_SHA256 = "c1d30bc2af94beebe7b6552ec8ea7aac076adc6bdc88863189957a08c2111208"
SEALED_HOLDOUT_FROM = "2026-12-08T00:00:00Z"
MICRO_DAYS = ("2026-12-03", "2026-12-04", "2026-12-05", "2026-12-06", "2026-12-07")
WORKER_VERSION = "3.0.0"

BIN_MS = 5000
BINS_PER_HOUR = 720
BARS_PER_DAY = 17280
MAX_BBO_STALE_BARS = 12
SEQ_LEN = 60               # 60 * 5s = 5 minutes strictly causal history
N_CHANNELS = 34            # 28 v1 OFP/L2/Liq channels + 6 Episode-19 Market-Impact Decomposition channels
HORIZONS = (60, 180, 360)  # 5m, 15m, 30m in 5s bars
SEEDS = (42, 137, 2026)

# Strict temporal splits with 1h purge gap (720 bars >= max horizon 360 bars = 30m)
TR_LO, TR_HI = 360, 3 * BARS_PER_DAY                               # Dec 03 00:30Z .. Dec 05 23:59:55Z
VA_LO, VA_HI = 3 * BARS_PER_DAY + BINS_PER_HOUR, 4 * BARS_PER_DAY  # Dec 06 01:00Z .. Dec 06 23:59:55Z
TE_LO, TE_HI = 4 * BARS_PER_DAY + BINS_PER_HOUR, 5 * BARS_PER_DAY  # Dec 07 01:00Z .. Dec 07 23:59:55Z (BLIND INNER-DEV)

SYMBOLS_36 = [
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT", "AVAXUSDT",
    "SUIUSDT", "LINKUSDT", "LTCUSDT", "BCHUSDT", "NEARUSDT", "UNIUSDT", "AAVEUSDT", "TAOUSDT",
    "HYPEUSDT", "ENAUSDT", "WLDUSDT", "XMRUSDT", "ZECUSDT", "1000PEPEUSDT", "ARBUSDT", "INJUSDT",
    "TRUMPUSDT", "FARTCOINUSDT", "PENGUUSDT", "MEMEUSDT", "STRKUSDT", "ONDOUSDT", "TIAUSDT",
    "ETHFIUSDT", "OPUSDT", "APTUSDT", "JUPUSDT", "WIFUSDT",
]
NS = len(SYMBOLS_36)
BTC_IDX = 0

CH_NAMES_34 = (
    # 0..3: L1 & Price
    "bb_ret", "spr_log_ratio", "l1_imb", "bn_basis",
    # 4..8: Order Flow
    "bb_timb", "bn_timb", "comb_cvd_l", "comb_vol_l", "lrg_imb",
    # 9..11: Tick Persistence & Runs
    "tick_persist", "end_run_l", "max_run_asym",
    # 12..15: Multi-Scale EMA & Innovation
    "ema_15s", "ema_60s", "ema_300s", "ofp_innov",
    # 16..21: Binance L2 Depth20 (16 <-> 17 swap under Buy<->Sell reflection)
    "bid5_log_ratio", "ask5_log_ratio", "l2_imb5", "l2_imb20", "l2_refill_asym", "l2_depth_asym_ratio",
    # 22..27: Kyle Lambda, Sign-Fixed Forced Liq, OI, Mark-Index, Market Liq
    "kyle_log_ratio", "fnet_5s_l", "fnet_60s_l", "oi_ret60", "mk_basis", "mkt_fnet_60s_l",
    # 28..33: Episode-19 Market-Impact Decomposition
    "idiosync_ret_5s", "idiosync_ret_5m", "sqrt_excess_impact_5m",
    "idio_liq_share", "liq_decay_ratio", "l2_refill_vel_60s",
)
assert len(CH_NAMES_34) == N_CHANNELS

# Exact Buy<->Sell reflection parity (+1 = even/invariant, -1 = odd/sign-flip; channels 16 <-> 17 swap!)
CH_PARITY_34 = np.array([
    -1, +1, -1, -1,
    -1, -1, -1, +1, -1,
    +1, -1, -1,
    -1, -1, -1, -1,
    +1, +1, -1, -1, -1, -1,
    +1, -1, -1, +1, -1, -1,
    -1, -1, -1,
    -1, +1, -1,
], dtype=np.float32)
SWAP_PAIR = (16, 17)
_PARITY_TORCH = torch.from_numpy(CH_PARITY_34).view(1, N_CHANNELS, 1)


def reflect_seq_np(x: np.ndarray) -> np.ndarray:
    """Exact Buy<->Sell involution on (..., 34, L) or (..., 34) arrays."""
    xr = x.copy()
    if xr.ndim >= 2 and xr.shape[-2] == N_CHANNELS:
        xr *= CH_PARITY_34[None, :, None] if xr.ndim == 3 else CH_PARITY_34[:, None]
        a, b = SWAP_PAIR
        tmp = xr[..., a, :].copy()
        xr[..., a, :] = xr[..., b, :]
        xr[..., b, :] = tmp
        return xr
    raise ValueError(f"Unsupported sequence shape for reflection: {x.shape}")


def reflect_seq_torch(x: torch.Tensor) -> torch.Tensor:
    """Exact Buy<->Sell involution on (B, 34, L) torch tensor (strictly pointwise in time)."""
    xr = x * _PARITY_TORCH.to(device=x.device, dtype=x.dtype)
    a, b = SWAP_PAIR
    out = xr.clone()
    out[:, a, :] = xr[:, b, :]
    out[:, b, :] = xr[:, a, :]
    return out


def reflect_tab_np(X: np.ndarray) -> np.ndarray:
    """Exact Buy<->Sell involution on (N, 108) tabular feature matrix: [raw_34, m30s_34, m180s_34, ctx_6]."""
    assert X.shape[1] == 3 * N_CHANNELS + 6, f"Expected {3 * N_CHANNELS + 6} tabular features, got {X.shape[1]}"
    Xr = X.copy()
    a, b = SWAP_PAIR
    for blk in range(3):
        off = blk * N_CHANNELS
        Xr[:, off:off + N_CHANNELS] *= CH_PARITY_34[None, :]
        tmp = Xr[:, off + a].copy()
        Xr[:, off + a] = Xr[:, off + b]
        Xr[:, off + b] = tmp
    # ctx_6 = [shock_dir (odd), ret5m*shock (even), ret15m*shock (even), btc_ret5m*shock (even), ema15s*shock (even), ema300s*shock (even)]
    Xr[:, 3 * N_CHANNELS] *= -1.0
    return Xr


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def verify_r30_panel_digest(req_digest: str) -> str:
    if not req_digest or str(req_digest).strip() != PINNED_R30_PANEL_SHA256:
        raise ValueError(
            f"Requested datasetSnapshotDigest {req_digest!r} != pinned R30 L2+OFP panel '{PINNED_R30_PANEL_SHA256}'"
        )
    return PINNED_R30_PANEL_SHA256


def verify_splits_and_holdout():
    sealed_ms = int(datetime.datetime.fromisoformat(SEALED_HOLDOUT_FROM.replace("Z", "+00:00")).timestamp()) * 1000
    for d in MICRO_DAYS:
        d1 = int(datetime.datetime.fromisoformat(f"{d}T00:00:00+00:00").timestamp()) * 1000 + 86_400_000
        if d1 > sealed_ms:
            raise ValueError(f"Day {d} crosses sealed holdout {SEALED_HOLDOUT_FROM}")
    max_h = max(HORIZONS)
    assert VA_LO - TR_HI >= max_h, "Train->Val purge gap < max horizon"
    assert TE_LO - VA_HI >= max_h, "Val->InnerDev purge gap < max horizon"
    assert TR_LO >= SEQ_LEN, "Train warmup < SEQ_LEN"


def load_pinned_r30_panel(data_dir: Path, tok: str) -> dict:
    verify_splits_and_holdout()
    local_npz = data_dir / "bybit_bn_micro_ofp_l2_5s_5d_36sym_v1.npz"
    if not local_npz.exists() or sha256_file(local_npz) != PINNED_R30_PANEL_SHA256:
        url = f"https://storage.googleapis.com/storage/v1/b/{PINNED_GCS_BUCKET}/o/{urllib.parse.quote(PINNED_R30_PANEL_OBJECT, safe='')}?alt=media"
        r = requests.get(url, headers={"Authorization": f"Bearer {tok}"}, timeout=300)
        r.raise_for_status()
        local_npz.write_bytes(r.content)
        got = sha256_file(local_npz)
        if got != PINNED_R30_PANEL_SHA256:
            raise ValueError(f"Downloaded R30 panel SHA mismatch: {got} != {PINNED_R30_PANEL_SHA256}")
    with np.load(local_npz, allow_pickle=False) as z:
        return {k: z[k] for k in z.files}


def _signed_log1p(x: np.ndarray) -> np.ndarray:
    return (np.sign(x) * np.log1p(np.abs(x))).astype(np.float32)


def _ema_2d(x: np.ndarray, tau: float) -> np.ndarray:
    alpha = 1.0 - math.exp(-1.0 / float(tau))
    out = np.empty_like(x, dtype=np.float64)
    out[:, 0] = x[:, 0]
    for t in range(1, x.shape[1]):
        out[:, t] = (1.0 - alpha) * out[:, t - 1] + alpha * x[:, t]
    return out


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


def compute_fresh_mask(obs: np.ndarray, max_stale: int = MAX_BBO_STALE_BARS) -> np.ndarray:
    ns, nb = obs.shape
    fresh = np.zeros((ns, nb), dtype=np.bool_)
    age = np.full(ns, max_stale + 1, dtype=np.int32)
    for t in range(nb):
        o = obs[:, t] > 0
        age = np.where(o, 0, np.minimum(age + 1, max_stale + 1))
        fresh[:, t] = age <= max_stale
    return fresh


def build_r30_channels_and_events(panel: dict) -> dict:
    """Build strictly causal 34-channel 5s tensor, 108-feature multi-scale table, event masks,
    raw returns `y_raw`, and market-neutralized excess returns `y_ex`.
    Standardization stats are computed STRICTLY on train `[TR_LO : TR_HI]` and respect exact Buy<->Sell symmetry:
      - Odd channels: zero-centered (mu = 0), scaled by train RMS so reflection commutes with standardization.
      - Swap pair (bid5_log_ratio, ask5_log_ratio): pooled (mu, sd) so channel swap commutes with standardization.
      - Even channels: train (mu, sd).
    """
    bid1 = panel["bb_bid1"].astype(np.float64)
    ask1 = panel["bb_ask1"].astype(np.float64)
    bid1_sz = np.nan_to_num(panel["bb_bid1_sz"].astype(np.float64), nan=0.0)
    ask1_sz = np.nan_to_num(panel["bb_ask1_sz"].astype(np.float64), nan=0.0)
    ns, nb = bid1.shape

    fresh_bbo = compute_fresh_mask(panel["bb_ticker_obs"], MAX_BBO_STALE_BARS)
    valid_bbo = fresh_bbo & np.isfinite(bid1) & np.isfinite(ask1) & (bid1 > 0.0) & (ask1 >= bid1)
    mid = np.where(valid_bbo, 0.5 * (bid1 + ask1), np.nan)
    spread_bps = np.where(valid_bbo, np.clip(1e4 * (ask1 - bid1) / np.maximum(mid, 1e-12), 0.0, 200.0), np.nan)

    # 1. Price & volatility
    bb_ret = np.zeros((ns, nb), dtype=np.float64)
    vm = valid_bbo[:, 1:] & valid_bbo[:, :-1]
    bb_ret[:, 1:] = np.where(
        vm,
        np.clip(1e4 * np.log(np.maximum(mid[:, 1:], 1e-12) / np.maximum(mid[:, :-1], 1e-12)), -500.0, 500.0),
        0.0,
    )

    # Fail-closed liquidation sign parity check on train
    fsell_raw = (panel["bb_fsell_liq"] + panel["bn_fsell_liq"]).astype(np.float64)
    fbuy_raw = (panel["bb_fbuy_liq"] + panel["bn_fbuy_liq"]).astype(np.float64)
    r_fs = float(bb_ret[:, TR_LO:TR_HI][fsell_raw[:, TR_LO:TR_HI] > 10_000].mean())
    r_fb = float(bb_ret[:, TR_LO:TR_HI][fbuy_raw[:, TR_LO:TR_HI] > 10_000].mean())
    if not (r_fs < 0.0 and r_fb > 0.0):
        raise RuntimeError(f"Liquidation sign parity failed on train: fsell={r_fs}, fbuy={r_fb}")

    # 2. L1 + Binance Lead
    b_usd = np.where(valid_bbo, bid1 * bid1_sz, 0.0)
    a_usd = np.where(valid_bbo, ask1 * ask1_sz, 0.0)
    l1_imb = np.where((b_usd + a_usd) > 0, (b_usd - a_usd) / np.maximum(b_usd + a_usd, 1e-12), 0.0)
    bn_px = panel["bn_last"].astype(np.float64)
    bn_basis = np.where(
        valid_bbo & np.isfinite(bn_px) & (bn_px > 0),
        np.clip(1e4 * (bn_px - mid) / np.maximum(mid, 1e-12), -150.0, 150.0),
        0.0,
    )

    # 3. Order flow & Tick-level persistence (Bybit + Binance)
    bb_b = panel["bb_buy_usd"].astype(np.float64)
    bb_s = panel["bb_sell_usd"].astype(np.float64)
    bn_b = panel["bn_buy_usd"].astype(np.float64)
    bn_s = panel["bn_sell_usd"].astype(np.float64)
    bb_tot = bb_b + bb_s
    bn_tot = bn_b + bn_s
    comb_tot = bb_tot + bn_tot
    bb_timb = np.where(bb_tot > 0, (bb_b - bb_s) / np.maximum(bb_tot, 1e-12), 0.0)
    bn_timb = np.where(bn_tot > 0, (bn_b - bn_s) / np.maximum(bn_tot, 1e-12), 0.0)
    comb_timb = np.where(comb_tot > 0, (bb_b - bb_s + bn_b - bn_s) / np.maximum(comb_tot, 1e-12), 0.0)
    comb_cvd_l = _signed_log1p(bb_b - bb_s + bn_b - bn_s)
    comb_vol_l = np.log1p(np.maximum(comb_tot, 0.0))

    lrg_net = (panel["bb_lrg_buy"].astype(np.float64) - panel["bb_lrg_sell"].astype(np.float64)) + (
        panel["bn_lrg_buy"].astype(np.float64) - panel["bn_lrg_sell"].astype(np.float64)
    )
    lrg_imb = np.where(comb_tot > 0, np.clip(lrg_net / np.maximum(comb_tot, 1e-12), -1.0, 1.0), 0.0)

    tot_pairs = (panel["bb_tot_pairs"] + panel["bn_tot_pairs"]).astype(np.float64)
    same_pairs = (panel["bb_same_pairs"] + panel["bn_same_pairs"]).astype(np.float64)
    tick_persist = np.where(tot_pairs >= 5, same_pairs / np.maximum(tot_pairs, 1.0) - 0.5, 0.0)
    end_run_l = _signed_log1p(panel["bb_end_run_signed"].astype(np.float64) + panel["bn_end_run_signed"].astype(np.float64))
    max_run_asym = _signed_log1p(
        np.maximum(panel["bb_max_buy_run"], panel["bn_max_buy_run"]).astype(np.float64)
        - np.maximum(panel["bb_max_sell_run"], panel["bn_max_sell_run"]).astype(np.float64)
    )

    ema_15s = _ema_2d(comb_timb, 3.0)
    ema_60s = _ema_2d(comb_timb, 12.0)
    ema_300s = _ema_2d(comb_timb, 60.0)
    ofp_innov = ema_15s - ema_300s

    # 4. TRUE Multi-Level Binance L2 Depth20 Liquidity Depletion & Latent Refill
    has_l2 = panel["bn_depth_obs"] > 0
    b5 = np.nan_to_num(panel["bn_bid5_usd"].astype(np.float64), nan=0.0)
    a5 = np.nan_to_num(panel["bn_ask5_usd"].astype(np.float64), nan=0.0)
    b20 = np.nan_to_num(panel["bn_bid20_usd"].astype(np.float64), nan=0.0)
    a20 = np.nan_to_num(panel["bn_ask20_usd"].astype(np.float64), nan=0.0)
    b5_min = np.nan_to_num(panel["bn_bid5_min_usd"].astype(np.float64), nan=0.0)
    a5_min = np.nan_to_num(panel["bn_ask5_min_usd"].astype(np.float64), nan=0.0)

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

    # 5. Kyle's Lambda & Spread Expansion
    abs_ret_60s = _rsum_2d(np.abs(bb_ret), 12)
    vol_60s = _rsum_2d(comb_tot, 12)
    kyle_lam = abs_ret_60s / np.maximum(np.log1p(vol_60s), 1.0)
    kyle_log_ratio = np.clip(np.log((kyle_lam + 1e-4) / np.maximum(_rmean_2d(kyle_lam, 720 * 3), 1e-4)), -4.0, 4.0)
    spr_clean = np.nan_to_num(spread_bps, nan=5.0)
    spr_log_ratio = np.clip(np.log((spr_clean + 0.1) / np.maximum(_rmean_2d(spr_clean, 720 * 3), 0.25)), -3.0, 4.0)

    # 6. Sign-Verified Forced Liquidations, OI, Mark-Index, Market Stress
    fnet_5s_l = _signed_log1p(fbuy_raw - fsell_raw)
    fsell_15s = _rsum_2d(fsell_raw, 3)
    fbuy_15s = _rsum_2d(fbuy_raw, 3)
    fsell_60s = _rsum_2d(fsell_raw, 12)
    fbuy_60s = _rsum_2d(fbuy_raw, 12)
    fnet_60s_l = _signed_log1p(fbuy_60s - fsell_60s)

    oi = panel["bb_oi_usd"].astype(np.float64)
    oi_ret60 = np.zeros((ns, nb), dtype=np.float64)
    voi = np.isfinite(oi[:, 12:]) & np.isfinite(oi[:, :-12]) & (oi[:, :-12] > 0)
    oi_ret60[:, 12:] = np.where(voi, np.clip(1e4 * (oi[:, 12:] - oi[:, :-12]) / np.maximum(oi[:, :-12], 1e-12), -300.0, 300.0), 0.0)

    mk = panel["bb_mark"].astype(np.float64)
    ix = panel["bb_index"].astype(np.float64)
    mk_basis = np.where(np.isfinite(mk) & np.isfinite(ix) & (ix > 0), np.clip(1e4 * (mk - ix) / np.maximum(ix, 1e-12), -200.0, 200.0), 0.0)

    ret_5m = _rsum_2d(bb_ret, 60)
    ret_15m = _rsum_2d(bb_ret, 180)
    btc_ret_5m = np.broadcast_to(ret_5m[BTC_IDX:BTC_IDX + 1, :], (ns, nb)).copy()
    mkt_fnet_60s_l = np.broadcast_to(_signed_log1p((fbuy_60s - fsell_60s).sum(axis=0, keepdims=True)), (ns, nb)).copy()

    # 7. Episode-19 Market-Impact Decomposition Channels (strictly causal, zero future info!)
    # (28-29) Common-factor subtraction: cross-sectional median across 36 coins at time t
    xs_med_5s = np.median(bb_ret, axis=0, keepdims=True)
    xs_med_5m = np.median(ret_5m, axis=0, keepdims=True)
    idiosync_ret_5s = np.clip(bb_ret - xs_med_5s, -500.0, 500.0)
    idiosync_ret_5m = np.clip(ret_5m - xs_med_5m, -600.0, 600.0)

    # (30) Square-Root Excess Impact: actual idiosyncratic 5m move / expected sigma_5m * sqrt(V_5m / V_3h_base)
    vol_5m = _rsum_2d(comb_tot, 60)
    vol_5m_base = _rmean_2d(vol_5m, 720 * 3)
    sigma_5m = np.sqrt(np.maximum(_rmean_2d(bb_ret * bb_ret, 720 * 3) * 60.0, 25.0))
    expected_sqrt_imp = sigma_5m * np.sqrt(np.maximum(vol_5m, 1.0) / np.maximum(vol_5m_base, 1.0))
    sqrt_excess_impact_5m = np.clip(idiosync_ret_5m / np.maximum(expected_sqrt_imp, 15.0), -8.0, 8.0)

    # (31) Idiosyncratic Liquidation Dominance: distinguishes isolated Stage-5 mechanical shock from Stage-4 systemic crash
    tot_mkt_liq_60s = (fsell_60s + fbuy_60s).sum(axis=0, keepdims=True)
    idio_liq_share = np.clip((fbuy_60s - fsell_60s) / np.maximum(tot_mkt_liq_60s, 25_000.0), -1.0, 1.0)

    # (32) Forced-Liq Burst Decay Ratio (Propagator Stall): 1.0 = active burst, -> 0.0 = burst just stopped (G(l) decay starts)
    tot_coin_liq_60s = fsell_60s + fbuy_60s
    tot_coin_liq_15s = fsell_15s + fbuy_15s
    liq_decay_ratio = np.where(tot_coin_liq_60s >= 5_000.0, np.clip(tot_coin_liq_15s / np.maximum(tot_coin_liq_60s, 1.0), 0.0, 1.0), 0.5)

    # (33) 60s L2 Latent-Liquidity Refill Velocity Asymmetry (odd: >0 bids rebuilding faster than asks, <0 asks rebuilding)
    l2_refill_vel_60s = np.clip(
        (bid5_log_ratio - _rmean_2d(bid5_log_ratio, 12)) - (ask5_log_ratio - _rmean_2d(ask5_log_ratio, 12)),
        -4.0, 4.0,
    )

    raw_34 = np.stack([
        bb_ret, spr_log_ratio, l1_imb, bn_basis,
        bb_timb, bn_timb, comb_cvd_l, comb_vol_l, lrg_imb,
        tick_persist, end_run_l, max_run_asym,
        ema_15s, ema_60s, ema_300s, ofp_innov,
        bid5_log_ratio, ask5_log_ratio, l2_imb5, l2_imb20, l2_refill_asym, l2_depth_asym_ratio,
        kyle_log_ratio, fnet_5s_l, fnet_60s_l, oi_ret60, mk_basis, mkt_fnet_60s_l,
        idiosync_ret_5s, idiosync_ret_5m, sqrt_excess_impact_5m,
        idio_liq_share, liq_decay_ratio, l2_refill_vel_60s,
    ], axis=-1).astype(np.float32)
    raw_34 = np.nan_to_num(raw_34, nan=0.0, posinf=0.0, neginf=0.0)

    # Strictly TRAIN-ONLY symmetry-preserving standardization
    tr_sl = raw_34[:, TR_LO:TR_HI, :]
    mu = np.zeros((1, 1, N_CHANNELS), dtype=np.float32)
    sd = np.ones((1, 1, N_CHANNELS), dtype=np.float32)
    a, b = SWAP_PAIR
    for c in range(N_CHANNELS):
        if c in SWAP_PAIR:
            continue
        if CH_PARITY_34[c] < 0:
            # Odd channel: zero-centered RMS so reflection (-x) commutes strictly with standardization
            mu[0, 0, c] = 0.0
            sd[0, 0, c] = float(np.sqrt(np.mean(tr_sl[:, :, c].astype(np.float64) ** 2)) + 1e-5)
        else:
            # Even channel: invariant under reflection
            mu[0, 0, c] = float(np.mean(tr_sl[:, :, c].astype(np.float64)))
            sd[0, 0, c] = float(np.std(tr_sl[:, :, c].astype(np.float64)) + 1e-5)
    # Pooled stats for swap pair (bid5_log_ratio, ask5_log_ratio)
    ab_vals = np.concatenate([tr_sl[:, :, a].ravel(), tr_sl[:, :, b].ravel()]).astype(np.float64)
    mu[0, 0, a] = mu[0, 0, b] = float(np.mean(ab_vals))
    sd[0, 0, a] = sd[0, 0, b] = float(np.std(ab_vals) + 1e-5)

    norm_34 = np.clip((raw_34 - mu) / sd, -6.0, 6.0).astype(np.float32)

    # Strictly causal symmetric shock-candidate mask (identical to v1 + excess-impact shock coverage)
    bid5_ratio = np.where(has_l2 & (b5_base > 100.0), b5 / np.maximum(b5_base, 1.0), 1.0)
    ask5_ratio = np.where(has_l2 & (a5_base > 100.0), a5 / np.maximum(a5_base, 1.0), 1.0)
    kyle_ratio = kyle_lam / np.maximum(_rmean_2d(kyle_lam, 720 * 3), 1e-6)

    sell_shock = (
        ((fsell_60s >= 15_000.0) & (fsell_60s > 2.5 * fbuy_60s))
        | (has_l2 & (ema_60s < -0.30) & (bid5_ratio < 0.65) & (vol_60s >= 50_000.0))
        | ((ret_5m <= -50.0) & (kyle_ratio >= 1.6) & (vol_60s >= 50_000.0))
    )
    buy_shock = (
        ((fbuy_60s >= 15_000.0) & (fbuy_60s > 2.5 * fsell_60s))
        | (has_l2 & (ema_60s > 0.30) & (ask5_ratio < 0.65) & (vol_60s >= 50_000.0))
        | ((ret_5m >= 50.0) & (kyle_ratio >= 1.6) & (vol_60s >= 50_000.0))
    )
    shock_dir = np.where(
        sell_shock & ~buy_shock, -1,
        np.where(buy_shock & ~sell_shock, 1,
        np.where(sell_shock & buy_shock, np.where(ema_60s >= 0, 1, -1), 0)),
    ).astype(np.int8)

    # Synchronized cross-market forced-liq exhaustion fade control (v3: excludes isolated single-coin news spikes via |idio_liq_share| <= 0.45)
    sync_sell_flush = (ret_5m <= -60.0) & (fsell_60s >= 20_000.0) & (np.abs(idio_liq_share) <= 0.45) & ((liq_decay_ratio <= 0.40) | (ema_15s > -0.05))
    sync_buy_flush = (ret_5m >= 60.0) & (fbuy_60s >= 20_000.0) & (np.abs(idio_liq_share) <= 0.45) & ((liq_decay_ratio <= 0.40) | (ema_15s < 0.05))
    fade_trigger = np.where(sync_sell_flush & ~sync_buy_flush, 1, np.where(sync_buy_flush & ~sync_sell_flush, -1, 0)).astype(np.int8)

    # Multi-scale 108 tabular features (34 instant + 34 30s-mean + 34 180s-mean + 6 shock-context scalars)
    ms30 = np.stack([_rmean_2d(raw_34[:, :, c].astype(np.float64), 6).astype(np.float32) for c in range(N_CHANNELS)], axis=-1)
    ms180 = np.stack([_rmean_2d(raw_34[:, :, c].astype(np.float64), 36).astype(np.float32) for c in range(N_CHANNELS)], axis=-1)
    ctx_6 = np.stack([
        shock_dir.astype(np.float32),
        (ret_5m * shock_dir).astype(np.float32),
        (ret_15m * shock_dir).astype(np.float32),
        (btc_ret_5m * shock_dir).astype(np.float32),
        (ema_15s * shock_dir).astype(np.float32),
        (ema_300s * shock_dir).astype(np.float32),
    ], axis=-1).astype(np.float32)
    tab_108 = np.concatenate([raw_34, ms30, ms180, ctx_6], axis=-1).astype(np.float32)
    tab_108 = np.nan_to_num(tab_108, nan=0.0, posinf=0.0, neginf=0.0)

    # Multi-horizon raw returns `y_raw` AND market-neutralized excess returns `y_ex` (Episode 19 benchmark subtraction)
    y_raw = np.full((ns, nb, 3), np.nan, dtype=np.float32)
    y_ex = np.full((ns, nb, 3), np.nan, dtype=np.float32)
    for hi_i, h in enumerate(HORIZONS):
        if nb <= h:
            continue
        vh = valid_bbo[:, :-h] & valid_bbo[:, h:]
        yr = np.where(
            vh,
            np.clip(1e4 * (mid[:, h:] - mid[:, :-h]) / np.maximum(mid[:, :-h], 1e-12), -600.0, 600.0),
            np.nan,
        ).astype(np.float32)
        y_raw[:, :-h, hi_i] = yr
        with np.errstate(all="ignore"):
            xs_med = np.nanmedian(yr, axis=0, keepdims=True)
        y_ex[:, :-h, hi_i] = np.where(np.isfinite(yr) & np.isfinite(xs_med), yr - xs_med, np.nan).astype(np.float32)

    return {
        "norm_34": norm_34,
        "tab_108": tab_108,
        "shock_dir": shock_dir,
        "fade_trigger": fade_trigger,
        "y_raw": y_raw,
        "y_ex": y_ex,
        "mid": mid.astype(np.float32),
        "bid1": bid1.astype(np.float32),
        "ask1": ask1.astype(np.float32),
        "spread_bps": np.nan_to_num(spread_bps, nan=50.0).astype(np.float32),
        "tr_hi": panel["bb_tr_hi"].astype(np.float32),
        "tr_lo": panel["bb_tr_lo"].astype(np.float32),
        "valid_bbo": valid_bbo,
        "norm_mu": mu,
        "norm_sd": sd,
        "liq_sign_parity_train": {"fsell_ret5_bp": round(r_fs, 3), "fbuy_ret5_bp": round(r_fb, 3)},
    }


def extract_event_indices(shock_dir: np.ndarray, valid_bbo: np.ndarray, y_target: np.ndarray, lo: int, hi: int, stride_bars: int = 12) -> tuple:
    max_h = max(HORIZONS)
    t_end = hi - max_h
    ss, tt = [], []
    for s in range(shock_dir.shape[0]):
        t = max(lo, SEQ_LEN)
        while t < t_end:
            if shock_dir[s, t] != 0 and valid_bbo[s, t] and np.all(np.isfinite(y_target[s, t])):
                ss.append(s)
                tt.append(t)
                t += stride_bars
            else:
                t += 1
    return np.array(ss, dtype=np.int16), np.array(tt, dtype=np.int32)


def _gather_seq_batch(norm_34: np.ndarray, s_idx: np.ndarray, t_idx: np.ndarray) -> np.ndarray:
    offsets = np.arange(-SEQ_LEN + 1, 1, dtype=np.int32)[None, :]
    idx_t = t_idx[:, None] + offsets
    idx_s = s_idx[:, None]
    return np.transpose(norm_34[idx_s, idx_t], (0, 2, 1)).astype(np.float32, copy=False)


class CausalTCNNet(nn.Module):
    """Strictly causal 1D Dilated Temporal Convolutional Network over raw (34 x 60) L2+OFP sequences."""

    def __init__(self, in_ch: int = N_CHANNELS, d: int = 64, dropout: float = 0.25):
        super().__init__()
        self.stem = nn.Sequential(nn.Conv1d(in_ch, d, kernel_size=1), nn.BatchNorm1d(d), nn.SiLU())
        self.dilations = (1, 2, 4, 8, 16)
        self.blocks = nn.ModuleList([
            nn.Sequential(
                nn.Conv1d(d, d, kernel_size=3, dilation=dil),
                nn.BatchNorm1d(d),
                nn.SiLU(),
                nn.Dropout(dropout),
                nn.Conv1d(d, d, kernel_size=1),
                nn.BatchNorm1d(d),
            )
            for dil in self.dilations
        ])
        self.head = nn.Sequential(
            nn.Linear(d * 2, 64), nn.LayerNorm(64), nn.SiLU(), nn.Dropout(dropout),
            nn.Linear(64, 3),  # [y_5m, y_15m, y_30m] in 20bp units
        )

    def forward(self, x):
        h = self.stem(x)
        for dil, blk in zip(self.dilations, self.blocks):
            hp = F.pad(h, (2 * dil, 0))
            h = F.silu(h + blk(hp))
        pooled = torch.cat([h[:, :, -1], h.mean(dim=2)], dim=-1)
        return self.head(pooled)


class MicroTransformerOFPNet(nn.Module):
    """Patch/Temporal Transformer Encoder (Pre-LN MHSA) on raw (34 x 60) L2+OFP sequences."""

    def __init__(self, in_ch: int = N_CHANNELS, patch_len: int = 5, d_model: int = 64, nhead: int = 4, dropout: float = 0.25):
        super().__init__()
        self.patch_len = patch_len
        self.n_patches = SEQ_LEN // patch_len  # 12 causal 25s patches
        self.patch_proj = nn.Sequential(
            nn.Linear(in_ch * patch_len, d_model),
            nn.LayerNorm(d_model),
            nn.SiLU(),
        )
        self.pos_emb = nn.Parameter(torch.zeros(1, self.n_patches, d_model))
        enc_layer = nn.TransformerEncoderLayer(
            d_model=d_model, nhead=nhead, dim_feedforward=d_model * 2,
            dropout=dropout, activation="gelu", batch_first=True, norm_first=True,
        )
        self.encoder = nn.TransformerEncoder(enc_layer, num_layers=2, enable_nested_tensor=False)
        self.attn_pool = nn.Linear(d_model, 1)
        self.head = nn.Sequential(
            nn.Linear(d_model * 2, 64), nn.LayerNorm(64), nn.SiLU(), nn.Dropout(dropout),
            nn.Linear(64, 3),
        )

    def forward(self, x):
        B, C, L = x.shape
        xp = x.transpose(1, 2).reshape(B, self.n_patches, self.patch_len * C)
        h = self.patch_proj(xp) + self.pos_emb
        h = self.encoder(h)
        w = torch.softmax(self.attn_pool(h), dim=1)
        pooled = torch.cat([(h * w).sum(dim=1), h[:, -1, :]], dim=-1)
        return self.head(pooled)


class EquivariantSeqWrapper(nn.Module):
    """Enforces exact Buy<->Sell odd equivariance: f_eq(x) = 0.5 * (f(x) - f(reflect(x)))."""

    def __init__(self, base: nn.Module):
        super().__init__()
        self.base = base

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return 0.5 * (self.base(x) - self.base(reflect_seq_torch(x)))


def train_dl_seed(model_cls, norm_34, y_target, tr_s, tr_t, va_s, va_t, seed: int, device, epochs: int = 15, batch_size: int = 384):
    torch.manual_seed(seed)
    np.random.seed(seed)
    model = EquivariantSeqWrapper(model_cls()).to(device)
    opt = torch.optim.AdamW(model.parameters(), lr=1e-3, weight_decay=3e-2)
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=epochs)
    scaler = torch.amp.GradScaler("cuda", enabled=(device.type == "cuda"))

    y_tr = np.clip(y_target[tr_s, tr_t], -250.0, 250.0) / 20.0
    y_va = np.clip(y_target[va_s, va_t], -250.0, 250.0) / 20.0

    rng = np.random.default_rng(seed)
    best_vl, best_st = 1e9, None
    N = len(tr_t)

    for _ in range(epochs):
        model.train()
        perm = rng.permutation(N)
        for i in range(0, N, batch_size):
            idx = perm[i:i + batch_size]
            xb_raw = torch.from_numpy(_gather_seq_batch(norm_34, tr_s[idx], tr_t[idx])).to(device, non_blocking=True)
            yb_raw = torch.from_numpy(y_tr[idx]).to(device, non_blocking=True)
            # Paired mirror batch keeps BatchNorm stats 100% zero-centered on odd channels & 50/50 L/S balanced!
            xb = torch.cat([xb_raw, reflect_seq_torch(xb_raw)], dim=0)
            yb = torch.cat([yb_raw, -yb_raw], dim=0)
            opt.zero_grad(set_to_none=True)
            with torch.amp.autocast("cuda", dtype=torch.float16, enabled=(device.type == "cuda")):
                pr = model(xb)
                loss = (
                    0.20 * F.huber_loss(pr[:, 0], yb[:, 0], delta=1.5)
                    + 0.45 * F.huber_loss(pr[:, 1], yb[:, 1], delta=2.0)
                    + 0.35 * F.huber_loss(pr[:, 2], yb[:, 2], delta=2.5)
                )
            scaler.scale(loss).backward()
            scaler.unscale_(opt)
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            scaler.step(opt)
            scaler.update()
        sched.step()

        model.eval()
        vls = []
        with torch.no_grad():
            for i in range(0, len(va_t), 1024):
                xb = torch.from_numpy(_gather_seq_batch(norm_34, va_s[i:i + 1024], va_t[i:i + 1024])).to(device, non_blocking=True)
                yb = torch.from_numpy(y_va[i:i + 1024]).to(device, non_blocking=True)
                with torch.amp.autocast("cuda", dtype=torch.float16, enabled=(device.type == "cuda")):
                    pr = model(xb)
                    vl = (
                        0.20 * F.huber_loss(pr[:, 0], yb[:, 0], delta=1.5)
                        + 0.45 * F.huber_loss(pr[:, 1], yb[:, 1], delta=2.0)
                        + 0.35 * F.huber_loss(pr[:, 2], yb[:, 2], delta=2.5)
                    )
                vls.append(float(vl.item()))
        mvl = float(np.mean(vls))
        if mvl < best_vl:
            best_vl = mvl
            best_st = {k: v.cpu().clone() for k, v in model.state_dict().items()}

    model.load_state_dict({k: v.to(device) for k, v in best_st.items()})
    model.eval()
    return model, best_vl


def predict_dl_on_events(models: list, norm_34: np.ndarray, shock_dir: np.ndarray, valid_bbo: np.ndarray, lo: int, hi: int, device) -> np.ndarray:
    ns = norm_34.shape[0]
    L = hi - lo
    out = np.zeros((ns, L, 3), dtype=np.float32)
    m_ev = (shock_dir[:, lo:hi] != 0) & valid_bbo[:, lo:hi]
    sf, tf_rel = np.where(m_ev)
    if len(sf) == 0:
        return out
    tf = tf_rel + lo
    acc = np.zeros((len(sf), 3), dtype=np.float64)
    for model in models:
        model.eval()
        preds = np.empty((len(sf), 3), dtype=np.float32)
        with torch.no_grad():
            for i in range(0, len(sf), 1024):
                xb = torch.from_numpy(_gather_seq_batch(norm_34, sf[i:i + 1024], tf[i:i + 1024])).to(device, non_blocking=True)
                with torch.amp.autocast("cuda", dtype=torch.float16, enabled=(device.type == "cuda")):
                    pr = model(xb).float().cpu().numpy()
                preds[i:i + 1024] = pr * 20.0
        acc += preds
    out[sf, tf_rel] = (acc / len(models)).astype(np.float32)
    return out


def compute_event_ic(pred_bps: np.ndarray, actual_bps: np.ndarray, mask: np.ndarray) -> dict:
    m = mask & np.isfinite(pred_bps) & np.isfinite(actual_bps)
    p = pred_bps[m].astype(np.float64)
    a = actual_bps[m].astype(np.float64)
    if len(p) < 30:
        return {"n": int(len(p)), "ic": 0.0, "rank_ic": 0.0, "top10_ls_bps": 0.0, "hit_top10": 0.0}
    pc = p - p.mean()
    ac = a - a.mean()
    den = math.sqrt(float((pc @ pc) * (ac @ ac)))
    ic = float((pc @ ac) / den) if den > 1e-12 else 0.0
    rp = np.argsort(np.argsort(p)).astype(np.float64)
    ra = np.argsort(np.argsort(a)).astype(np.float64)
    rp -= rp.mean()
    ra -= ra.mean()
    rden = math.sqrt(float((rp @ rp) * (ra @ ra)))
    ric = float((rp @ ra) / rden) if rden > 1e-12 else 0.0
    q90, q10 = np.quantile(p, [0.90, 0.10])
    top_l = float(a[p >= q90].mean()) if np.any(p >= q90) else 0.0
    bot_s = float((-a[p <= q10]).mean()) if np.any(p <= q10) else 0.0
    hit10 = float(0.5 * (np.mean(a[p >= q90] > 0) + np.mean(a[p <= q10] < 0)))
    return {
        "n": int(len(p)),
        "ic": round(ic, 4),
        "rank_ic": round(ric, 4),
        "top10_ls_bps": round(0.5 * (top_l + bot_s), 2),
        "hit_top10": round(hit10, 4),
    }


def simulate_event_portfolio(
    score_bps: np.ndarray,
    shock_dir: np.ndarray,
    bid1: np.ndarray,
    ask1: np.ndarray,
    tr_hi: np.ndarray,
    tr_lo: np.ndarray,
    valid_bbo: np.ndarray,
    hurdle_bps: float,
    hold_bars: int,
    mode: str,
    fee_rt_bps: float,
    max_concurrent: int = 4,
    stop_loss_bps: float = 120.0,
    cooldown_bars: int = 180,
    max_trades_per_sym: int = 4,
) -> dict:
    """Strictly causal portfolio simulator on untouched live Bybit L1 bid/ask quotes."""
    ns, L = score_bps.shape
    equity = 1000.0
    peak = 1000.0
    max_dd = 0.0
    open_pos = {}
    pending_limit = {}
    blocked_until = {}
    sym_trade_cnt = {}

    trades = []
    hourly_pnl = np.zeros(max(1, (L + BINS_PER_HOUR - 1) // BINS_PER_HOUR), dtype=np.float64)

    for t in range(L):
        # 1. Exact trade-through fills for resting passive entry orders placed at t-1
        if pending_limit:
            for s, ord_d in list(pending_limit.items()):
                pending_limit.pop(s, None)
                if s in open_pos or len(open_pos) >= max_concurrent:
                    continue
                lim_px = ord_d["lim_px"]
                sd = ord_d["side"]
                filled = False
                if sd == 1 and np.isfinite(tr_lo[s, t]) and tr_lo[s, t] < lim_px:
                    filled = True
                elif sd == -1 and np.isfinite(tr_hi[s, t]) and tr_hi[s, t] > lim_px:
                    filled = True
                if filled:
                    open_pos[s] = {
                        "side": sd,
                        "shock_dir": ord_d["shock_dir"],
                        "entry_px": lim_px,
                        "entry_t": t,
                        "notional": ord_d["notional"],
                    }
                    sym_trade_cnt[s] = sym_trade_cnt.get(s, 0) + 1

        # 2. Exits (stop-loss / TTL / EOF)
        for s in list(open_pos.keys()):
            pos = open_pos[s]
            if not valid_bbo[s, t]:
                continue
            sd = pos["side"]
            exit_px = float(bid1[s, t]) if sd == 1 else float(ask1[s, t])
            gross_bp = sd * 1e4 * (exit_px - pos["entry_px"]) / pos["entry_px"]
            hit_sl = gross_bp <= -stop_loss_bps
            hit_ttl = (t - pos["entry_t"]) >= hold_bars
            hit_eof = (t == L - 1)
            if hit_sl or hit_ttl or hit_eof:
                net_bp = gross_bp - fee_rt_bps
                pnl_usd = pos["notional"] * (net_bp / 1e4)
                equity += pnl_usd
                peak = max(peak, equity)
                dd = (peak - equity) / max(peak, 1e-9)
                max_dd = max(max_dd, dd)
                hourly_pnl[min(t // BINS_PER_HOUR, len(hourly_pnl) - 1)] += pnl_usd
                trades.append({
                    "sym": s,
                    "side": sd,
                    "is_cont": (sd == pos["shock_dir"]),
                    "gross_bp": float(gross_bp),
                    "net_bp": float(net_bp),
                    "reason": "sl" if hit_sl else ("ttl" if hit_ttl else "eof"),
                })
                del open_pos[s]
                blocked_until[s] = t + cooldown_bars

        # 3. Entries (never open in final 10m of slice)
        if t < L - 120 and (len(open_pos) + len(pending_limit)) < max_concurrent:
            cands = []
            for s in range(ns):
                if s in open_pos or s in pending_limit:
                    continue
                if t < blocked_until.get(s, 0):
                    continue
                if max_trades_per_sym > 0 and sym_trade_cnt.get(s, 0) >= max_trades_per_sym:
                    continue
                if not valid_bbo[s, t]:
                    continue
                sc = float(score_bps[s, t])
                if abs(sc) >= hurdle_bps:
                    sh_d = int(shock_dir[s, t])
                    if sh_d == 0:
                        sh_d = -1 if sc > 0 else 1
                    cands.append((abs(sc), s, 1 if sc > 0 else -1, sh_d))
            cands.sort(key=lambda x: -x[0])
            for _, s, sd, sh_d in cands:
                if (len(open_pos) + len(pending_limit)) >= max_concurrent:
                    break
                notional = equity / float(max_concurrent)
                if mode == "taker":
                    entry_px = float(ask1[s, t]) if sd == 1 else float(bid1[s, t])
                    open_pos[s] = {
                        "side": sd,
                        "shock_dir": sh_d,
                        "entry_px": entry_px,
                        "entry_t": t,
                        "notional": notional,
                    }
                    sym_trade_cnt[s] = sym_trade_cnt.get(s, 0) + 1
                else:
                    lim_px = float(bid1[s, t]) if sd == 1 else float(ask1[s, t])
                    pending_limit[s] = {
                        "side": sd,
                        "shock_dir": sh_d,
                        "lim_px": lim_px,
                        "notional": notional,
                    }

    n = len(trades)
    if n == 0:
        return {"n": 0, "n_long": 0, "n_short": 0, "ret_pct": 0.0, "mean_net_bps": 0.0, "mean_gross_bps": 0.0, "max_dd_pct": 0.0}
    net_a = np.array([tr["net_bp"] for tr in trades], dtype=np.float64)
    gross_a = np.array([tr["gross_bp"] for tr in trades], dtype=np.float64)
    syms = np.array([tr["sym"] for tr in trades], dtype=np.int32)
    uniq, cnts = np.unique(syms, return_counts=True)
    order = np.argsort(-cnts)
    top2 = set(uniq[order[:2]].tolist()) if len(uniq) > 2 else set()
    ex_m = np.array([tr["sym"] not in top2 for tr in trades], dtype=np.bool_)
    ex_net = float(net_a[ex_m].mean()) if np.any(ex_m) else None

    cont_nets = [tr["net_bp"] for tr in trades if tr["is_cont"]]
    fade_nets = [tr["net_bp"] for tr in trades if not tr["is_cont"]]
    long_nets = [tr["net_bp"] for tr in trades if tr["side"] == 1]
    short_nets = [tr["net_bp"] for tr in trades if tr["side"] == -1]

    pos_sum = float(net_a[net_a > 0].sum())
    neg_sum = float(-net_a[net_a < 0].sum())
    pf = pos_sum / neg_sum if neg_sum > 1e-9 else (99.9 if pos_sum > 0 else 0.0)
    h_std = float(np.std(hourly_pnl))
    sharpe = float((np.mean(hourly_pnl) / h_std) * math.sqrt(8760.0)) if h_std > 1e-12 else 0.0
    t_stat = float(net_a.mean() / (net_a.std(ddof=1) / math.sqrt(n))) if n > 1 and net_a.std(ddof=1) > 1e-12 else 0.0

    return {
        "n": n,
        "n_long": len(long_nets),
        "n_short": len(short_nets),
        "long_mean_net_bps": round(float(np.mean(long_nets)), 2) if long_nets else None,
        "short_mean_net_bps": round(float(np.mean(short_nets)), 2) if short_nets else None,
        "n_cont": len(cont_nets),
        "n_fade": len(fade_nets),
        "n_sl": sum(1 for tr in trades if tr["reason"] == "sl"),
        "n_syms": int(len(uniq)),
        "top_sym": f"{SYMBOLS_36[int(uniq[order[0]])]}({int(cnts[order[0]])}/{n})",
        "wr": round(float(np.mean(net_a > 0)), 4),
        "pf": round(min(pf, 99.9), 3),
        "mean_gross_bps": round(float(gross_a.mean()), 2),
        "mean_net_bps": round(float(net_a.mean()), 2),
        "median_net_bps": round(float(np.median(net_a)), 2),
        "ex_top2_net_bps": round(ex_net, 2) if ex_net is not None else None,
        "cont_mean_net_bps": round(float(np.mean(cont_nets)), 2) if cont_nets else None,
        "fade_mean_net_bps": round(float(np.mean(fade_nets)), 2) if fade_nets else None,
        "t_stat_net": round(t_stat, 2),
        "ret_pct": round(float((equity - 1000.0) / 10.0), 3),
        "max_dd_pct": round(float(max_dd * 100.0), 3),
        "ann_sharpe": round(sharpe, 2),
    }


def select_val_horizon_and_hurdle_v2(
    val_preds: np.ndarray,
    val_ic_raw: dict,
    data: dict,
    mode: str,
    fee_rt: float,
    stop_loss_bps: float = 120.0,
    va_lo: int = VA_LO,
    va_hi: int = VA_HI,
) -> tuple:
    """Strictly on the validation tuning slice `[va_lo, va_hi)` ONLY:
    1. Anchor holding horizon by cost-aware val statistical edge `rank_ic * max(top10_ls_bps - 8, 0)`
       (prevents noisy 1-day return from overfitting to 5m!).
    2. Select hurdle_bps from (6, 9, 12, 16, 20) requiring sufficient two-sided trade count (`n >= 20`,
       `min(n_long, n_short) >= 4`, falling back gracefully if sparse).
    """
    h_labels = ("5m", "15m", "30m")
    # Step 1: Horizon anchored by val RankIC x cost-cleared Top10% spread
    best_hi = 1  # default 15m
    best_h_score = -1e9
    for hi_i, h_label in enumerate(h_labels):
        st = val_ic_raw[h_label]
        score = max(float(st["rank_ic"]), 0.0) * max(float(st["top10_ls_bps"]) - 8.0, 0.0)
        if score > best_h_score:
            best_h_score = score
            best_hi = hi_i
    if best_h_score <= 0.0:
        # Fallback to highest rank_ic among 15m/30m
        best_hi = 1 if val_ic_raw["15m"]["rank_ic"] >= val_ic_raw["30m"]["rank_ic"] else 2

    # Step 2: Calibrated hurdle strictly on `[va_lo, va_hi)` using |score| quantiles
    sh_va = data["shock_dir"][:, va_lo:va_hi]
    b1, a1 = data["bid1"][:, va_lo:va_hi], data["ask1"][:, va_lo:va_hi]
    thi, tlo = data["tr_hi"][:, va_lo:va_hi], data["tr_lo"][:, va_lo:va_hi]
    vb = data["valid_bbo"][:, va_lo:va_hi]
    sc = val_preds[:, :, best_hi]

    ev_scores = np.abs(sc[(sh_va != 0) & vb])
    ev_scores = ev_scores[np.isfinite(ev_scores) & (ev_scores > 0.0)]
    if len(ev_scores) >= 50:
        q_grid = sorted({round(float(np.quantile(ev_scores, q)), 2) for q in (0.55, 0.70, 0.80, 0.88, 0.94) if float(np.quantile(ev_scores, q)) >= 2.0})
    else:
        q_grid = []
    grid = sorted(set(q_grid) | {6.0, 9.0, 12.0, 16.0})
    results = [(h, simulate_event_portfolio(sc, sh_va, b1, a1, thi, tlo, vb, h, HORIZONS[best_hi], mode, fee_rt, stop_loss_bps=stop_loss_bps)) for h in grid]
    # Tier 1: well-populated two-sided (n >= 20, both sides >= 4)
    eligible = [(h, r) for h, r in results if r["n"] >= 20 and min(r["n_long"], r["n_short"]) >= 4]
    if not eligible:
        eligible = [(h, r) for h, r in results if r["n"] >= 12 and min(r["n_long"], r["n_short"]) >= 2]
    if not eligible:
        eligible = [(h, r) for h, r in results if r["n"] >= 8]
    if not eligible:
        return best_hi, (q_grid[0] if q_grid else 6.0)

    best_h, best_obj = eligible[0][0], -1e9
    for h, r in eligible:
        obj = r["mean_net_bps"] * math.sqrt(float(r["n"])) - 50.0 * r["max_dd_pct"]
        if obj > best_obj:
            best_obj = obj
            best_h = h
    return best_hi, best_h


def main():
    t0 = time.time()
    verify_splits_and_holdout()
    if lgb is None:
        raise RuntimeError("lightgbm is required for R30 Phase 2 v2 training")
    job_in = None
    if len(sys.argv) > 1 and Path(sys.argv[1]).exists():
        job_in = json.loads(Path(sys.argv[1]).read_text())
        req_digest = (job_in.get("input") or {}).get("datasetSnapshotDigest", "")
        if req_digest:
            verify_r30_panel_digest(req_digest)
    tok_file = os.environ.get("GCS_TOKEN_FILE", "")
    tok = Path(tok_file).read_text().strip() if tok_file and Path(tok_file).exists() else ""
    if not tok:
        raise RuntimeError("Missing GCS_TOKEN_FILE")

    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    print(f"[R30-v3] Starting Phase 2 v3 ({WORKER_VERSION}) on device={device} ({torch.cuda.get_device_name(0) if device.type == 'cuda' else 'cpu'})", flush=True)

    data_dir = Path("/content/r30_data")
    data_dir.mkdir(parents=True, exist_ok=True)
    panel = load_pinned_r30_panel(data_dir, tok)
    data = build_r30_channels_and_events(panel)
    print("[R30-v3] Liquidation sign parity verified:", data["liq_sign_parity_train"], flush=True)

    # Partition VAL into `[VA_LO, va_tune_hi)` (early stopping, DL checkpoint selection, hurdle tuning)
    # and disjoint `[va_gate_lo, VA_HI)` (promotion gate, separated by `>= max(HORIZONS) = 360` bars = 30m purge gap)!
    va_len = VA_HI - VA_LO
    va_gate_rel = max(max(HORIZONS) * 2, va_len // 2)
    va_tune_end_rel = max(max(HORIZONS), va_gate_rel - max(HORIZONS))
    va_tune_hi = VA_LO + va_tune_end_rel
    va_gate_lo = VA_LO + va_gate_rel

    # Train on y_raw (preserving 15m/30m synchronized cross-market leverage-flush rebounds!) with exact Buy<->Sell equivariance!
    tr_s, tr_t = extract_event_indices(data["shock_dir"], data["valid_bbo"], data["y_raw"], TR_LO, TR_HI, stride_bars=12)
    va_s, va_t = extract_event_indices(data["shock_dir"], data["valid_bbo"], data["y_raw"], VA_LO, va_tune_hi, stride_bars=12)
    te_s, te_t = extract_event_indices(data["shock_dir"], data["valid_bbo"], data["y_raw"], TE_LO, TE_HI, stride_bars=12)
    print(f"[R30-v3] Event samples (60s stride): train={len(tr_t)}, val_tune={len(va_t)}, blind_dec7={len(te_t)}", flush=True)

    X_tr_raw = data["tab_108"][tr_s, tr_t].astype(np.float64)
    X_va_raw = data["tab_108"][va_s, va_t].astype(np.float64)
    y_tr_tgt = np.clip(data["y_raw"][tr_s, tr_t].astype(np.float64), -250.0, 250.0)
    y_va_tgt = np.clip(data["y_raw"][va_s, va_t].astype(np.float64), -250.0, 250.0)

    # Exact Buy<->Sell sign-symmetric training set for tabular baselines (apples-to-apples with DL!)
    X_tr_sym = np.concatenate([X_tr_raw, reflect_tab_np(X_tr_raw)], axis=0)
    y_tr_sym = np.concatenate([y_tr_tgt, -y_tr_tgt], axis=0)
    X_va_sym = np.concatenate([X_va_raw, reflect_tab_np(X_va_raw)], axis=0)
    y_va_sym = np.concatenate([y_va_tgt, -y_va_tgt], axis=0)

    t_mu = X_tr_sym.mean(axis=0, keepdims=True)
    t_sd = X_tr_sym.std(axis=0, keepdims=True) + 1e-6
    X_tr_z = np.clip((X_tr_sym - t_mu) / t_sd, -6.0, 6.0)

    def dense_tab_predict_equiv(predict_fn, lo: int, hi: int) -> np.ndarray:
        L = hi - lo
        out = np.zeros((NS, L, 3), dtype=np.float32)
        m_ev = (data["shock_dir"][:, lo:hi] != 0) & data["valid_bbo"][:, lo:hi]
        sf, tf_rel = np.where(m_ev)
        if len(sf) == 0:
            return out
        X_ev = data["tab_108"][sf, tf_rel + lo].astype(np.float64)
        p_pos = predict_fn(X_ev)
        p_neg = predict_fn(reflect_tab_np(X_ev))
        out[sf, tf_rel] = (0.5 * (p_pos - p_neg)).astype(np.float32)
        return out

    # --- Arm 0 & Arm 1: Zero-Fit Physics Controls ---
    pred_va, pred_te = {}, {}
    pred_va["arm0_zerofit_continuation"] = np.repeat((data["shock_dir"][:, VA_LO:VA_HI].astype(np.float32) * 20.0)[:, :, None], 3, axis=-1)
    pred_te["arm0_zerofit_continuation"] = np.repeat((data["shock_dir"][:, TE_LO:TE_HI].astype(np.float32) * 20.0)[:, :, None], 3, axis=-1)
    pred_va["arm1_zerofit_sync_flush_fade"] = np.repeat((data["fade_trigger"][:, VA_LO:VA_HI].astype(np.float32) * 20.0)[:, :, None], 3, axis=-1)
    pred_te["arm1_zerofit_sync_flush_fade"] = np.repeat((data["fade_trigger"][:, TE_LO:TE_HI].astype(np.float32) * 20.0)[:, :, None], 3, axis=-1)

    # --- Arm 2: Sign-Equivariant L2 Ridge Control (fixed lambda=2000.0 reference) ---
    print("[R30-v2] Fitting Arm 2 & Arm 2b: Sign-Equivariant Fixed + Purged Inner-CV Ridge (108 features)...", flush=True)
    XtX = X_tr_z.T @ X_tr_z + 2000.0 * np.eye(X_tr_z.shape[1])
    ridge_w = np.zeros((X_tr_z.shape[1], 3), dtype=np.float64)
    for hi_i in range(3):
        ridge_w[:, hi_i] = np.linalg.solve(XtX, X_tr_z.T @ y_tr_sym[:, hi_i])

    def ridge_pred(X_ev):
        Xz = np.clip((X_ev - t_mu) / t_sd, -6.0, 6.0)
        return Xz @ ridge_w

    pred_va["arm2_ridge_sym_ofp_l2"] = dense_tab_predict_equiv(ridge_pred, VA_LO, VA_HI)
    pred_te["arm2_ridge_sym_ofp_l2"] = dense_tab_predict_equiv(ridge_pred, TE_LO, TE_HI)

    # --- Arm 2b: Dynamic Purged Time-Series Inner-CV Sign-Equivariant Ridge (purge >= 30m = 360 bars) ---
    tr_t_sym = np.concatenate([tr_t, tr_t], axis=0)
    cv_ridge_30 = fit_purged_ts_cv_ridge(
        X_tr_z,
        y_tr_sym,
        tr_t_sym,
        purge_bars=max(HORIZONS),
        fit_intercept=False,
    )
    ridge_w_cv = np.asarray(cv_ridge_30["weights"], dtype=np.float64)

    def ridge_cv_pred(X_ev):
        Xz = np.clip((X_ev - t_mu) / t_sd, -6.0, 6.0)
        return Xz @ ridge_w_cv

    pred_va["arm2b_purged_cv_ridge_sym_ofp_l2"] = dense_tab_predict_equiv(ridge_cv_pred, VA_LO, VA_HI)
    pred_te["arm2b_purged_cv_ridge_sym_ofp_l2"] = dense_tab_predict_equiv(ridge_cv_pred, TE_LO, TE_HI)

    # --- Arm 3: Sign-Equivariant 3-Seed LightGBM ---
    print("[R30-v2] Fitting Arm 3: Sign-Equivariant 3-Seed LightGBM (108 features)...", flush=True)
    lgb_models = [[], [], []]
    for hi_i in range(3):
        for seed in SEEDS:
            params = {
                "objective": "huber",
                "alpha": 30.0,
                "learning_rate": 0.03,
                "num_leaves": 31,
                "min_child_samples": 100,
                "subsample": 0.8,
                "subsample_freq": 1,
                "colsample_bytree": 0.7,
                "reg_alpha": 5.0,
                "reg_lambda": 10.0,
                "seed": seed,
                "verbose": -1,
                "n_jobs": -1,
            }
            dtr = lgb.Dataset(X_tr_sym, label=y_tr_sym[:, hi_i])
            dva = lgb.Dataset(X_va_sym, label=y_va_sym[:, hi_i], reference=dtr)
            m = lgb.train(
                params, dtr, num_boost_round=400, valid_sets=[dva],
                callbacks=[lgb.early_stopping(40, verbose=False)],
            )
            lgb_models[hi_i].append(m)

    def lgb_pred(X_ev):
        out = np.zeros((len(X_ev), 3), dtype=np.float64)
        for hi_i in range(3):
            for m in lgb_models[hi_i]:
                out[:, hi_i] += m.predict(X_ev)
            out[:, hi_i] /= len(lgb_models[hi_i])
        return out

    pred_va["arm3_lgbm_sym_ofp_l2_3seed"] = dense_tab_predict_equiv(lgb_pred, VA_LO, VA_HI)
    pred_te["arm3_lgbm_sym_ofp_l2_3seed"] = dense_tab_predict_equiv(lgb_pred, TE_LO, TE_HI)

    # --- Arm 4: Sign-Equivariant 3-Seed PyTorch GPU Causal TCN (on y_raw!) ---
    print("[R30-v3] Training Arm 4: Sign-Equivariant 3-Seed Causal TCN on (34x60, y_raw)...", flush=True)
    tcn_models = []
    for seed in SEEDS:
        m, vl = train_dl_seed(CausalTCNNet, data["norm_34"], data["y_raw"], tr_s, tr_t, va_s, va_t, seed, device)
        print(f"  Equiv-TCN(y_raw) seed={seed} best_val_loss={vl:.4f}", flush=True)
        tcn_models.append(m)
    pred_va["arm4_tcn_sym_ofp_l2_3seed"] = predict_dl_on_events(tcn_models, data["norm_34"], data["shock_dir"], data["valid_bbo"], VA_LO, VA_HI, device)
    pred_te["arm4_tcn_sym_ofp_l2_3seed"] = predict_dl_on_events(tcn_models, data["norm_34"], data["shock_dir"], data["valid_bbo"], TE_LO, TE_HI, device)

    # --- Arm 5: Sign-Equivariant 3-Seed PyTorch GPU Patch MicroTransformer (on y_raw!) ---
    print("[R30-v3] Training Arm 5: Sign-Equivariant 3-Seed MicroTransformer on (34x60, y_raw)...", flush=True)
    tfm_models = []
    for seed in SEEDS:
        m, vl = train_dl_seed(MicroTransformerOFPNet, data["norm_34"], data["y_raw"], tr_s, tr_t, va_s, va_t, seed, device)
        print(f"  Equiv-MicroTransformer(y_raw) seed={seed} best_val_loss={vl:.4f}", flush=True)
        tfm_models.append(m)
    pred_va["arm5_micro_transformer_sym_ofp_l2_3seed"] = predict_dl_on_events(tfm_models, data["norm_34"], data["shock_dir"], data["valid_bbo"], VA_LO, VA_HI, device)
    pred_te["arm5_micro_transformer_sym_ofp_l2_3seed"] = predict_dl_on_events(tfm_models, data["norm_34"], data["shock_dir"], data["valid_bbo"], TE_LO, TE_HI, device)

    # --- Arm 6: Pure Sequence DL Ensemble (50% Causal TCN + 50% Patch MicroTransformer) ---
    pred_va["arm6_pure_dl_tcn_tfm_ensemble"] = 0.50 * pred_va["arm4_tcn_sym_ofp_l2_3seed"] + 0.50 * pred_va["arm5_micro_transformer_sym_ofp_l2_3seed"]
    pred_te["arm6_pure_dl_tcn_tfm_ensemble"] = 0.50 * pred_te["arm4_tcn_sym_ofp_l2_3seed"] + 0.50 * pred_te["arm5_micro_transformer_sym_ofp_l2_3seed"]

    # Evaluate every arm on Val (Dec 6) and BLIND Inner-Dev OOS (Dec 7)
    sh_te = data["shock_dir"][:, TE_LO:TE_HI]
    b1_te, a1_te = data["bid1"][:, TE_LO:TE_HI], data["ask1"][:, TE_LO:TE_HI]
    thi_te, tlo_te = data["tr_hi"][:, TE_LO:TE_HI], data["tr_lo"][:, TE_LO:TE_HI]
    vb_te = data["valid_bbo"][:, TE_LO:TE_HI]

    ev_mask_va = (data["shock_dir"][:, VA_LO:VA_HI] != 0) & data["valid_bbo"][:, VA_LO:VA_HI]
    ev_mask_te = (data["shock_dir"][:, TE_LO:TE_HI] != 0) & data["valid_bbo"][:, TE_LO:TE_HI]

    btc_dec7 = float(1e4 * (data["mid"][0, TE_HI - 1] - data["mid"][0, TE_LO]) / data["mid"][0, TE_LO])
    alt_dec7 = float(np.median([1e4 * (data["mid"][s, TE_HI - 1] - data["mid"][s, TE_LO]) / data["mid"][s, TE_LO] for s in range(NS) if np.isfinite(data["mid"][s, TE_LO]) and np.isfinite(data["mid"][s, TE_HI - 1])]))

    h_names = ("5m", "15m", "30m")
    all_arm_names = (
        "arm0_zerofit_continuation",
        "arm1_zerofit_sync_flush_fade",
        "arm2_ridge_sym_ofp_l2",
        "arm2b_purged_cv_ridge_sym_ofp_l2",
        "arm3_lgbm_sym_ofp_l2_3seed",
        "arm4_tcn_sym_ofp_l2_3seed",
        "arm5_micro_transformer_sym_ofp_l2_3seed",
        "arm6_pure_dl_tcn_tfm_ensemble",
    )
    arm_families = {
        "arm0_zerofit_continuation": "zerofit_physics_continuation",
        "arm1_zerofit_sync_flush_fade": "zerofit_physics_sync_flush_fade",
        "arm2_ridge_sym_ofp_l2": "equivariant_ridge_fixed_l2",
        "arm2b_purged_cv_ridge_sym_ofp_l2": "equivariant_ridge_purged_inner_cv",
        "arm3_lgbm_sym_ofp_l2_3seed": "equivariant_lightgbm_3seed",
        "arm4_tcn_sym_ofp_l2_3seed": "equivariant_causal_tcn_3seed",
        "arm5_micro_transformer_sym_ofp_l2_3seed": "equivariant_micro_transformer_3seed",
        "arm6_pure_dl_tcn_tfm_ensemble": "equivariant_tcn_tfm_ensemble",
    }
    ev_mask_va_tune = ev_mask_va[:, :va_tune_end_rel]

    arms_out = {}
    candidate_evaluations = {}
    for arm_name in all_arm_names:
        p_va = pred_va[arm_name]
        p_te = pred_te[arm_name]
        val_ic_raw, val_ic_ex = {}, {}
        val_tune_ic_raw = {}
        te_ic_raw, te_ic_ex = {}, {}
        for hi_i, h_label in enumerate(h_names):
            val_ic_raw[h_label] = compute_event_ic(p_va[:, :, hi_i], data["y_raw"][:, VA_LO:VA_HI, hi_i], ev_mask_va)
            val_ic_ex[h_label] = compute_event_ic(p_va[:, :, hi_i], data["y_ex"][:, VA_LO:VA_HI, hi_i], ev_mask_va)
            val_tune_ic_raw[h_label] = compute_event_ic(p_va[:, :va_tune_end_rel, hi_i], data["y_raw"][:, VA_LO:va_tune_hi, hi_i], ev_mask_va_tune)
            te_ic_raw[h_label] = compute_event_ic(p_te[:, :, hi_i], data["y_raw"][:, TE_LO:TE_HI, hi_i], ev_mask_te)
            te_ic_ex[h_label] = compute_event_ic(p_te[:, :, hi_i], data["y_ex"][:, TE_LO:TE_HI, hi_i], ev_mask_te)

        if arm_name in ("arm0_zerofit_continuation", "arm1_zerofit_sync_flush_fade"):
            hi_t, h_t = 2, 15.0  # fixed 30m zero-fit reference
            hi_m, h_m = 2, 15.0
        else:
            hi_t, h_t = select_val_horizon_and_hurdle_v2(
                p_va[:, :va_tune_end_rel, :], val_tune_ic_raw, data, "taker", 11.0, stop_loss_bps=120.0, va_lo=VA_LO, va_hi=va_tune_hi,
            )
            hi_m, h_m = select_val_horizon_and_hurdle_v2(
                p_va[:, :va_tune_end_rel, :], val_tune_ic_raw, data, "passive_entry", 7.5, stop_loss_bps=120.0, va_lo=VA_LO, va_hi=va_tune_hi,
            )

        val_gate_passive_7p5 = simulate_event_portfolio(
            p_va[:, va_gate_rel:, hi_m],
            data["shock_dir"][:, va_gate_lo:VA_HI],
            data["bid1"][:, va_gate_lo:VA_HI],
            data["ask1"][:, va_gate_lo:VA_HI],
            data["tr_hi"][:, va_gate_lo:VA_HI],
            data["tr_lo"][:, va_gate_lo:VA_HI],
            data["valid_bbo"][:, va_gate_lo:VA_HI],
            h_m,
            HORIZONS[hi_m],
            "passive_entry",
            7.5,
            stop_loss_bps=120.0,
        )
        te_passive_7p5 = simulate_event_portfolio(p_te[:, :, hi_m], sh_te, b1_te, a1_te, thi_te, tlo_te, vb_te, h_m, HORIZONS[hi_m], "passive_entry", 7.5, stop_loss_bps=120.0)

        arms_out[arm_name] = {
            "val_event_ic": val_ic_raw,
            "val_event_ic_excess": val_ic_ex,
            "blind_dec7_event_ic": te_ic_raw,
            "blind_dec7_event_ic_excess": te_ic_ex,
            "val_selected_taker": {"horizon": h_names[hi_t], "horizon_idx": int(hi_t), "hold_bars": int(HORIZONS[hi_t]), "hurdle_bps": float(h_t)},
            "val_selected_passive": {"horizon": h_names[hi_m], "horizon_idx": int(hi_m), "hold_bars": int(HORIZONS[hi_m]), "hurdle_bps": float(h_m)},
            "val_gate_passive_mt_7p5bp": val_gate_passive_7p5,
            "blind_dec7_taker_0fee": simulate_event_portfolio(p_te[:, :, hi_t], sh_te, b1_te, a1_te, thi_te, tlo_te, vb_te, h_t, HORIZONS[hi_t], "taker", 0.0, stop_loss_bps=120.0),
            "blind_dec7_taker_vip0_11bp": simulate_event_portfolio(p_te[:, :, hi_t], sh_te, b1_te, a1_te, thi_te, tlo_te, vb_te, h_t, HORIZONS[hi_t], "taker", 11.0, stop_loss_bps=120.0),
            "blind_dec7_taker_vip0_11bp_sl250": simulate_event_portfolio(p_te[:, :, hi_t], sh_te, b1_te, a1_te, thi_te, tlo_te, vb_te, h_t, HORIZONS[hi_t], "taker", 11.0, stop_loss_bps=250.0),
            "blind_dec7_passive_mt_7p5bp": te_passive_7p5,
            "blind_dec7_passive_mm_4bp": simulate_event_portfolio(p_te[:, :, hi_m], sh_te, b1_te, a1_te, thi_te, tlo_te, vb_te, h_m, HORIZONS[hi_m], "passive_entry", 4.0, stop_loss_bps=120.0),
        }
        candidate_evaluations[arm_name] = {
            "model_family": arm_families[arm_name],
            "val_gate_metrics": {
                "ret_pct": float(val_gate_passive_7p5["ret_pct"]),
                "max_dd_pct": float(val_gate_passive_7p5["max_dd_pct"]),
                "n_trades": int(val_gate_passive_7p5["n"]),
                "mean_net_bps": float(val_gate_passive_7p5["mean_net_bps"]),
            },
            "blind_oos_metrics": {
                "ret_pct": float(te_passive_7p5["ret_pct"]),
                "max_dd_pct": float(te_passive_7p5["max_dd_pct"]),
                "n_trades": int(te_passive_7p5["n"]),
                "mean_net_bps": float(te_passive_7p5["mean_net_bps"]),
            },
            "execution_policy": {
                "passive": dict(arms_out[arm_name]["val_selected_passive"]),
                "taker": dict(arms_out[arm_name]["val_selected_taker"]),
            },
        }

    feat_names_108 = (
        [f"inst_{c}" for c in CH_NAMES_34]
        + [f"m30s_{c}" for c in CH_NAMES_34]
        + [f"m180s_{c}" for c in CH_NAMES_34]
        + ["ctx_shock_dir", "ctx_ret5m_signed", "ctx_ret15m_signed", "ctx_btc_ret5m_signed", "ctx_ema15s_signed", "ctx_ema300s_signed"]
    )
    imp = lgb_models[1][0].feature_importance(importance_type="gain")
    top_feats = sorted(zip(feat_names_108, imp.tolist()), key=lambda x: -x[1])[:15]

    # Export consistent winning-model PolicyBundleV1 (or fail-closed NO_PROMOTION when no arm clears net-of-cost val gate)
    bundle_dir = Path("/content/shadow_bundle_r30")
    if bundle_dir.exists():
        shutil.rmtree(bundle_dir)
    bundle_dir.mkdir(parents=True, exist_ok=True)

    def _materialize_r30_arm(arm_name: str) -> dict:
        written = {}
        norm_p = bundle_dir / "norm_stats_r30_v3.npz"
        if not norm_p.exists():
            np.savez_compressed(norm_p, norm_mu=data["norm_mu"], norm_sd=data["norm_sd"], ch_parity=CH_PARITY_34, tab_mu=t_mu, tab_sd=t_sd)
        written[norm_p.name] = {"sha256": sha256_file(norm_p), "bytes": norm_p.stat().st_size}
        if arm_name in ("arm0_zerofit_continuation", "arm1_zerofit_sync_flush_fade"):
            fp = bundle_dir / f"r30_{arm_name}_rule.json"
            fp.write_text(json.dumps({"arm": arm_name, "scale_bps": 20.0}, sort_keys=True) + "\n")
            written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name in ("arm2_ridge_sym_ofp_l2", "arm2b_purged_cv_ridge_sym_ofp_l2"):
            w_m = ridge_w if arm_name == "arm2_ridge_sym_ofp_l2" else ridge_w_cv
            lams = [2000.0] * 3 if arm_name == "arm2_ridge_sym_ofp_l2" else cv_ridge_30["selected_lambdas"]
            fp = bundle_dir / f"r30_{arm_name}.npz"
            np.savez_compressed(fp, weights=w_m, tab_mu=t_mu, tab_sd=t_sd, selected_lambdas=np.asarray(lams, np.float64))
            written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name == "arm3_lgbm_sym_ofp_l2_3seed":
            for hi_i, h_label in enumerate(h_names):
                for si, m in enumerate(lgb_models[hi_i]):
                    fp = bundle_dir / f"lgbm_v3_{h_label}_s{SEEDS[si]}.txt"
                    m.save_model(str(fp))
                    written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name == "arm4_tcn_sym_ofp_l2_3seed":
            fp = bundle_dir / "causal_tcn_r30_v3_equiv_3seed.pt"
            torch.save([m.state_dict() for m in tcn_models], fp)
            written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name == "arm5_micro_transformer_sym_ofp_l2_3seed":
            fp = bundle_dir / "micro_transformer_r30_v3_equiv_3seed.pt"
            torch.save([m.state_dict() for m in tfm_models], fp)
            written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name == "arm6_pure_dl_tcn_tfm_ensemble":
            for sub in ("arm4_tcn_sym_ofp_l2_3seed", "arm5_micro_transformer_sym_ofp_l2_3seed"):
                written.update(_materialize_r30_arm(sub))
        return written

    r30_study_id = "gov:study:micro-ofp-cascade-202612"
    r30_feature_spec = {"feature_version": "r30_ofp_l2_34ch_108tab_v3", "channels_34": list(CH_NAMES_34), "horizons_bars": list(HORIZONS)}
    r30_cost_model = {"venue": "bybit", "market": "linear", "primary_gate_tier": "passive_entry_mt_7p5bp", "fee_rt_bps": 7.5, "stop_loss_bps": 120.0}
    r30_risk_spec = {"max_val_dd_pct_gate": 15.0, "min_val_trades": 5}
    probe_30 = {nm: {"available": {"present": True}} for nm in candidate_evaluations}
    pre_30 = build_general_policy_bundle_v1(
        study_id=r30_study_id,
        dataset_snapshot_digest=PINNED_R30_PANEL_SHA256,
        sealed_holdout_from=SEALED_HOLDOUT_FROM,
        data_window=[MICRO_DAYS[0], MICRO_DAYS[-1]],
        symbols=SYMBOLS_36,
        selection_basis="purged_validation_passive_entry_7p5bp",
        cost_model=r30_cost_model,
        risk_constraints=r30_risk_spec,
        feature_spec=r30_feature_spec,
        candidate_evaluations=candidate_evaluations,
        artifact_files_by_arm=probe_30,
    )
    mat_30 = {}
    if pre_30["promotable"] and pre_30["winning_arm"]:
        mat_30[pre_30["winning_arm"]] = _materialize_r30_arm(pre_30["winning_arm"])
    policy_bundle = build_general_policy_bundle_v1(
        study_id=r30_study_id,
        dataset_snapshot_digest=PINNED_R30_PANEL_SHA256,
        sealed_holdout_from=SEALED_HOLDOUT_FROM,
        data_window=[MICRO_DAYS[0], MICRO_DAYS[-1]],
        symbols=SYMBOLS_36,
        selection_basis="purged_validation_passive_entry_7p5bp",
        cost_model=r30_cost_model,
        risk_constraints=r30_risk_spec,
        feature_spec=r30_feature_spec,
        candidate_evaluations=candidate_evaluations,
        artifact_files_by_arm=mat_30,
    )
    pb_path = bundle_dir / "policy_bundle_v1.json"
    pb_path.write_text(json.dumps(policy_bundle, indent=2, sort_keys=True) + "\n")

    selected_policy = (
        {
            policy_bundle["winning_arm"]: {
                "passive": dict(arms_out[policy_bundle["winning_arm"]]["val_selected_passive"]),
                "taker": dict(arms_out[policy_bundle["winning_arm"]]["val_selected_taker"]),
            }
        }
        if policy_bundle["promotable"] and policy_bundle["winning_arm"]
        else {}
    )
    all_files = {
        pb_path.name: {"sha256": sha256_file(pb_path), "bytes": pb_path.stat().st_size},
        **policy_bundle["winning_artifact_files"],
    }
    manifest = {
        "schema": "monday.r30_ofp_l2_bundle.v4",
        "worker_version": WORKER_VERSION,
        "study_id": r30_study_id,
        "model_id": f"r30_{policy_bundle['winning_arm']}" if policy_bundle["promotable"] else "NO_PROMOTION",
        "promotion_status": policy_bundle["promotion_status"],
        "promotable": policy_bundle["promotable"],
        "winning_arm": policy_bundle["winning_arm"],
        "model_family": policy_bundle["model_family"],
        "policy_bundle_sha256": policy_bundle["policy_bundle_sha256"],
        "dataset_sha256": PINNED_R30_PANEL_SHA256,
        "sealed_holdout_from": SEALED_HOLDOUT_FROM,
        "channels_34": list(CH_NAMES_34),
        "parity_34": [int(x) for x in CH_PARITY_34.tolist()],
        "swap_pair": list(SWAP_PAIR),
        "seeds": list(SEEDS),
        "horizons_bars": list(HORIZONS),
        "ridge_cv_selected_lambdas": cv_ridge_30["selected_lambdas"],
        "selected_policy": selected_policy,
        "files": all_files,
    }
    manifest_path = bundle_dir / "shadow_manifest_r30.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    manifest_sha = sha256_file(manifest_path)

    tar_path = Path("/content/shadow_bundle_r30.tar.gz")
    with tarfile.open(tar_path, "w:gz") as tf:
        tf.add(bundle_dir, arcname="shadow_bundle_r30")
    tar_sha = sha256_file(tar_path)

    result = {
        "study_id": r30_study_id,
        "workerMode": "monday_ofp_l2_cascade_v1",
        "workerVersion": WORKER_VERSION,
        "datasetSnapshotDigest": PINNED_R30_PANEL_SHA256,
        "sealedHoldoutFrom": SEALED_HOLDOUT_FROM,
        "gpuDevice": torch.cuda.get_device_name(0) if device.type == "cuda" else "cpu",
        "torchVersion": torch.__version__,
        "trainEventSamples": int(len(tr_t)),
        "valEventSamples": int(len(va_t)),
        "blindDec7EventSamples": int(len(te_t)),
        "blindDec7Market": {"btc_ret_bp": round(btc_dec7, 1), "median_36sym_ret_bp": round(alt_dec7, 1)},
        "liquidationSignParityTrain": data["liq_sign_parity_train"],
        "ridgeCvSelectedLambdas": cv_ridge_30["selected_lambdas"],
        "promotionStatus": policy_bundle["promotion_status"],
        "promotable": policy_bundle["promotable"],
        "winningArm": policy_bundle["winning_arm"],
        "policyBundleSha256": policy_bundle["policy_bundle_sha256"],
        "topLgbmFeatures15m": [[k, round(v, 2)] for k, v in top_feats],
        "arms": arms_out,
        "manifestSha256": manifest_sha,
        "bundleTarSha256": tar_sha,
        "bundleTarBytes": tar_path.stat().st_size,
        "elapsedSec": round(time.time() - t0, 2),
    }
    out_path = Path("/content/r30_phase2_output.json")
    out_path.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    if job_in is not None:
        Path("/content/aip_job_output.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")

    print(f"\n=== RSI-R30 Phase 2 v3 Complete ({result['elapsedSec']}s, Dec 7 BTC={btc_dec7:+.1f}bp, med36={alt_dec7:+.1f}bp) ===", flush=True)
    for arm_name, a in arms_out.items():
        ic15 = a["blind_dec7_event_ic"]["15m"]
        ic15x = a["blind_dec7_event_ic_excess"]["15m"]
        ic30 = a["blind_dec7_event_ic"]["30m"]
        tk = a["blind_dec7_taker_vip0_11bp"]
        pm = a["blind_dec7_passive_mt_7p5bp"]
        mm = a["blind_dec7_passive_mm_4bp"]
        sel = a["val_selected_taker"]
        print(
            f"  {arm_name:40s} | sel={sel['horizon']}/{sel['hurdle_bps']:.0f}bp"
            f" | IC15={ic15['ic']:+.3f}(ric={ic15['rank_ic']:+.3f},exRic={ic15x['rank_ic']:+.3f},LS={ic15['top10_ls_bps']:+.1f}) IC30={ic30['ic']:+.3f}(LS={ic30['top10_ls_bps']:+.1f})"
            f" | Taker11: n={tk['n']}({tk.get('n_long',0)}L/{tk.get('n_short',0)}S,{tk.get('n_cont',0)}C/{tk.get('n_fade',0)}F,sl={tk.get('n_sl',0)}) net={tk['mean_net_bps']:+.1f}bp(ex2={tk.get('ex_top2_net_bps')}) ret={tk['ret_pct']:+.2f}%"
            f" | Pas7.5: n={pm['n']} net={pm['mean_net_bps']:+.1f}bp(ex2={pm.get('ex_top2_net_bps')}) ret={pm['ret_pct']:+.2f}% | Pas4: ret={mm['ret_pct']:+.2f}%",
            flush=True,
        )


if __name__ == "__main__":
    main()
