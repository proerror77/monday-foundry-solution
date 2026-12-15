"""RSI-R26 Foundry-Invoked Colab Tesla T4 GPU Worker (`workerMode="monday_deep_wick_r26_cql_v1"`).

Directly addresses the two primary live 8-day Tokyo forward-trading attribution findings:
  1. Exit pathology: 100% of live losses came from `TTL_60M_TAKER` (mean bleed through 60m), while all
     `TP_PASSIVE` wins resolved in 2.8–7.9 minutes -> introduces strictly causal Post-Fill Dynamic Exit
     over checkpoints `h in {3, 5, 10, 15, 25, 40}` minutes with discrete action space:
       * a=0 HOLD            (keep original passive TP at O[t], 4bp maker-maker RT)
       * a=1 EARLY_CUT_TAKER (close immediately at C[t+h], paying 7.5bp VIP0 + 3.0bp conservative slip = 10.5bp RT)
       * a=2 TIGHTEN_TP_HALF (lower passive TP to max(C[t+h]*1.001, fill_px + 0.5*(tp_px - fill_px)), 4bp RT)
     Trained via BOTH 3-Seed PyTorch GPU Conservative Q-Learning (Offline RL `PostFillCQLNet`) AND
     3-Seed Supervised LightGBM Exit Regressor on `train` (2026-06-01..2026-11-15), tuned strictly on
     `val` (2026-11-16..2026-11-30), and evaluated frozen on `dec1_7` (2026-12-01..2026-12-07).
  2. Single-symbol concentration (`STRKUSDT 62%` from static -200bp) -> introduces strictly causal
     Volatility-Adaptive Depth `clip(round_10(max(120, k * atr60_bps)), 120, 350)` + 60m per-symbol cooldown.

Fail-Closed Scientific Invariants:
  - Strictly enforces `SEALED_HOLDOUT_FROM == "2026-12-08T00:00:00Z"`: ZERO access to data >= Dec 8.
  - Verifies `datasetSnapshotDigest == PINNED_DATASET_SHA256` before compute.
  - Exports folded pure-NumPy 3-seed ResNet + pure-NumPy 3-seed CQL exit weights, verifies `< 1e-4` parity
    against PyTorch GPU eval, emits verified `shadow_manifest_r26.json`, and packs `shadow_bundle_r26.tar.gz`.
"""
import datetime
import hashlib
import json
import math
import os
import sys
import tarfile
import time
import urllib.parse
from pathlib import Path

import lightgbm as lgb
import numpy as np
import requests
import torch
import torch.nn as nn
import torch.nn.functional as F

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from lib.dataset import load_pinned_dataset
from lib.events_and_features import _eval_exit_path, precompute_panel_cache
from lib.numpy_resnet_infer import NumpyMultiDepthASNet, export_pytorch_model_to_dict
from lib.stats_gates import evaluate_trade_metrics, simulate_portfolio
from pipeline_worker_r25_foundry import (
    MultiDepthASNet200,
    PINNED_DATASET_SHA256,
    SEALED_HOLDOUT_FROM,
    build_raw_sequence_tensor_12ch,
    build_tabular_54,
    compute_waterfall_breaker_mask,
    extract_events,
    extract_sequences,
    fit_gbdt_seed,
    iso_bar,
    load_gcs_panel,
    rolling_causal_mask,
    score_dl_events,
    score_gbdt,
    sha256_file,
    train_dl_seed,
    verify_requested_snapshot_digest,
)

POST_FILL_CHECKPOINTS = (3, 5, 10, 15, 25, 40)
POST_STATE_DIM = 20
FEE_MAKER_RT_BPS = 4.0
FEE_TAKER_RT_BPS = 7.5
EARLY_CUT_EXTRA_SLIP_BPS = 3.0
SL_EXTRA_SLIP_BPS = 15.0
CATASTROPHIC_SL_BPS = 800.0
TTL_BARS = 60


def adaptive_depth_bps_from_atr60(atr60_bps: float, k: float = 6.0, d_min: float = 120.0, d_max: float = 350.0) -> float:
    """Strictly causal volatility-adaptive bid depth rounded to 10 bps increments."""
    if not (math.isfinite(atr60_bps) and atr60_bps > 0.0):
        return 200.0
    raw = max(d_min, k * float(atr60_bps))
    rounded = round(raw / 10.0) * 10.0
    return float(min(d_max, max(d_min, rounded)))


def extract_adaptive_events(
    ds: dict,
    cache: dict,
    split_ranges: list,
    k_atr: float = 6.0,
    d_min: float = 120.0,
    d_max: float = 350.0,
) -> dict:
    """Extract strictly causal long wick candidate fills using per-bar volatility-adaptive depth.

    Per-symbol cooldown is enforced strictly at portfolio admission time (only on actually filled trades,
    never on circuit-breaker-blocked or rolling-q50-rejected candidate touches).
    """
    O, H, L, C = ds["O"], ds["H"], ds["L"], ds["C"]
    ns, nbar = O.shape
    btc = ds["btc_idx"]
    warm_ok = cache["warm_ok"]
    atr60 = cache["atr60"]
    all_t, all_s, all_d, all_ex, all_v, all_sp = [], [], [], [], [], []
    for sp_id, (lo_raw, hi) in enumerate(split_ranges):
        lo = max(int(lo_raw), 1505)
        if lo >= hi:
            continue
        for s in range(ns):
            ot, od, oex, ov = [], [], [], []
            t = lo
            while t < hi:
                if not warm_ok[s, t]:
                    t += 1
                    continue
                o0, h0, l0, c0 = float(O[s, t]), float(H[s, t]), float(L[s, t]), float(C[s, t])
                if not (o0 > 0.0 and h0 >= l0 and l0 > 0.0 and c0 > 0.0):
                    t += 1
                    continue
                if t + TTL_BARS + 2 >= nbar:
                    break
                dbps = adaptive_depth_bps_from_atr60(float(atr60[s, t]), k_atr, d_min, d_max)
                lim = o0 * (1.0 - dbps * 1e-4)
                if l0 < lim:
                    sl_px = lim * (1.0 - CATASTROPHIC_SL_BPS * 1e-4)
                    if l0 <= sl_px:
                        net_bp = -CATASTROPHIC_SL_BPS - FEE_TAKER_RT_BPS - SL_EXTRA_SLIP_BPS
                        ex_b = t
                    else:
                        net_bp, ex_b, hit = _eval_exit_path(
                            t, 1, lim, o0, TTL_BARS, CATASTROPHIC_SL_BPS, H[s], L[s], C[s], FEE_MAKER_RT_BPS, FEE_TAKER_RT_BPS
                        )
                        if hit == -1:
                            net_bp -= SL_EXTRA_SLIP_BPS
                    ot.append(t)
                    od.append(dbps)
                    oex.append(int(ex_b))
                    ov.append(float(net_bp))
                    t = int(ex_b) + 1
                else:
                    t += 1
            if ot:
                all_t.append(np.array(ot, np.int32))
                all_s.append(np.full(len(ot), s, np.int16))
                all_d.append(np.array(od, np.float32))
                all_ex.append(np.array(oex, np.int32))
                all_v.append(np.array(ov, np.float32))
                all_sp.append(np.full(len(ot), sp_id, np.int8))
    if not all_t:
        return {
            "t": np.zeros(0, np.int32), "sym": np.zeros(0, np.int16), "depth": np.zeros(0, np.float32),
            "ex": np.zeros(0, np.int32), "v": np.zeros(0, np.float32), "split_id": np.zeros(0, np.int8),
            "X_54": np.zeros((0, 54), np.float32), "X_51": np.zeros((0, 51), np.float32),
            "depth_feat": np.zeros((0, 4), np.float32),
        }
    ev_t = np.concatenate(all_t)
    ev_s = np.concatenate(all_s)
    ev_d = np.concatenate(all_d)
    ev_ex = np.concatenate(all_ex)
    ev_v = np.concatenate(all_v)
    ev_sp = np.concatenate(all_sp)
    order = np.lexsort((ev_d, ev_s, ev_t))
    ev_t, ev_s, ev_d, ev_ex, ev_v, ev_sp = ev_t[order], ev_s[order], ev_d[order], ev_ex[order], ev_v[order], ev_sp[order]
    X_54 = build_tabular_54(cache, btc, ev_s, ev_t, ev_d)
    a60 = cache["atr60"][ev_s, ev_t].astype(np.float32)
    a240 = cache["atr240"][ev_s, ev_t].astype(np.float32)
    df_feat = np.clip(np.nan_to_num(np.column_stack([
        ev_d / 100.0, np.log(np.maximum(ev_d, 1.0) / 100.0), ev_d / np.maximum(a60, 1.0), ev_d / np.maximum(a240, 1.0),
    ]).astype(np.float32), nan=0.0), -10.0, 20.0)
    return {
        "t": ev_t, "sym": ev_s, "depth": ev_d, "ex": ev_ex, "v": ev_v, "split_id": ev_sp,
        "X_54": X_54, "X_51": X_54[:, :51].copy(), "depth_feat": df_feat,
    }


def _step_hold_segment(s_H, s_L, s_C, fill_px: float, tp_px: float, sl_px: float, j_from: int, j_to: int):
    """Advance passive-TP / hard-SL hold strictly on bars [j_from .. j_to] (inclusive)."""
    for j in range(j_from, j_to + 1):
        if float(s_L[j]) <= sl_px:
            return True, -CATASTROPHIC_SL_BPS - FEE_TAKER_RT_BPS - SL_EXTRA_SLIP_BPS, j, "CATASTROPHIC_SL"
        if float(s_H[j]) > tp_px:
            gross = 1e4 * (tp_px - fill_px) / fill_px
            return True, gross - FEE_MAKER_RT_BPS, j, "TP_PASSIVE"
    return False, 0.0, j_to, "OPEN"


def build_postfill_state(
    ds: dict,
    cache: dict,
    s: int,
    t: int,
    h: int,
    prev_h: int,
    depth_bps: float,
    fill_px: float,
    tp_px: float,
    entry_score: float,
) -> np.ndarray:
    """Construct strictly causal 20-dim post-fill state observed at close of bar `j = t + h` (ONLY bars <= t + h)."""
    O, H, L, C = ds["O"], ds["H"], ds["L"], ds["C"]
    btc = ds["btc_idx"]
    j = t + h
    cj = float(C[s, j])
    c_prev = float(C[s, t + prev_h])
    c_m1 = float(C[s, max(t, j - 1)])
    c_m3 = float(C[s, max(t, j - 3)])
    mfe_hi = float(np.max(H[s, t + 1:j + 1]))
    mae_lo = float(np.min(L[s, t + 1:j + 1]))
    min_all_lo = min(float(L[s, t]), mae_lo)
    unrl = 1e4 * (cj - fill_px) / fill_px
    mfe = 1e4 * (mfe_hi - fill_px) / fill_px
    mae = 1e4 * (mae_lo - fill_px) / fill_px
    reb_lo = 1e4 * (cj - min_all_lo) / fill_px
    dist_tp = 1e4 * (tp_px - cj) / fill_px
    r_seg = 1e4 * (cj - c_prev) / max(c_prev, 1e-12)
    r_1m = 1e4 * (cj - c_m1) / max(c_m1, 1e-12)
    r_3m = 1e4 * (cj - c_m3) / max(c_m3, 1e-12)
    fb_reb = 1e4 * (float(C[s, t]) - fill_px) / fill_px
    fb_ovr = 1e4 * (fill_px - float(L[s, t])) / fill_px
    btc_post = 1e4 * (float(C[btc, j]) - float(C[btc, t])) / max(float(C[btc, t]), 1e-12)
    c_t_all = C[:, t].astype(np.float64)
    c_j_all = C[:, j].astype(np.float64)
    valid_cs = (c_t_all > 0.0) & (c_j_all > 0.0)
    cs_med_post = float(np.median(1e4 * (c_j_all[valid_cs] - c_t_all[valid_cs]) / c_t_all[valid_cs])) if np.any(valid_cs) else 0.0
    a60 = max(float(cache["atr60"][s, t]), 1.0)
    post_hl = float(np.mean(1e4 * (H[s, t + 1:j + 1] - L[s, t + 1:j + 1]) / np.maximum(O[s, t + 1:j + 1], 1e-12)))
    post_hl_ratio = min(10.0, post_hl / a60)
    r15 = float(cache["r15m"][s, t]) if math.isfinite(float(cache["r15m"][s, t])) else 0.0
    r60 = float(cache["r60m"][s, t]) if math.isfinite(float(cache["r60m"][s, t])) else 0.0
    btc_r15 = float(cache["r15m"][btc, t]) if math.isfinite(float(cache["r15m"][btc, t])) else 0.0
    vec = np.array([
        h / float(TTL_BARS),
        unrl / 100.0,
        mfe / 100.0,
        mae / 100.0,
        reb_lo / 100.0,
        dist_tp / 100.0,
        r_seg / 100.0,
        r_1m / 100.0,
        r_3m / 100.0,
        fb_reb / 100.0,
        fb_ovr / 100.0,
        btc_post / 100.0,
        cs_med_post / 100.0,
        post_hl_ratio,
        depth_bps / 100.0,
        depth_bps / a60,
        r15 / 100.0,
        r60 / 100.0,
        btc_r15 / 100.0,
        float(entry_score),
    ], dtype=np.float32)
    return np.clip(np.nan_to_num(vec, nan=0.0, posinf=0.0, neginf=0.0), -20.0, 20.0)


def _eval_tightened_tp_from_ckpt(s_H, s_L, s_C, t: int, h: int, fill_px: float, tp_px: float, sl_px: float):
    """Evaluate action a=2 (TIGHTEN_TP_HALF) starting strictly at bar j = t + h + 1."""
    j_now = t + h
    c_now = float(s_C[j_now])
    # Strictly above current close so passive limit can never fill instantaneously on bar j_now
    new_tp = max(c_now * 1.001, fill_px + 0.50 * (tp_px - fill_px))
    new_tp = min(new_tp, tp_px)
    end_j = t + TTL_BARS
    for j in range(j_now + 1, end_j + 1):
        if float(s_L[j]) <= sl_px:
            return -CATASTROPHIC_SL_BPS - FEE_TAKER_RT_BPS - SL_EXTRA_SLIP_BPS, j, "CATASTROPHIC_SL"
        if float(s_H[j]) > new_tp:
            gross = 1e4 * (new_tp - fill_px) / fill_px
            return gross - FEE_MAKER_RT_BPS, j, "TP_TIGHTENED"
    ex_px = float(s_C[end_j])
    gross = 1e4 * (ex_px - fill_px) / fill_px
    return gross - FEE_TAKER_RT_BPS, end_j, "TTL_60M_TAKER"


def build_offline_rl_dataset(ds: dict, cache: dict, ed: dict, entry_scores: np.ndarray, mask: np.ndarray) -> dict:
    """Build exact sequential post-fill transitions (s_k, r_cut, r_tight, r_hold_full, s_next, done_hold, r_hold_term)."""
    O, H, L, C = ds["O"], ds["H"], ds["L"], ds["C"]
    idxs = np.nonzero(mask)[0]
    states, next_states = [], []
    r_cut_l, r_tight_l, r_hold_full_l, r_hold_step_l, done_hold_l = [], [], [], [], []
    for idx in idxs:
        s = int(ed["sym"][idx])
        t = int(ed["t"][idx])
        dbps = float(ed["depth"][idx])
        sc = float(entry_scores[idx])
        o0 = float(O[s, t])
        fill_px = o0 * (1.0 - dbps * 1e-4)
        tp_px = o0
        sl_px = fill_px * (1.0 - CATASTROPHIC_SL_BPS * 1e-4)
        if float(L[s, t]) <= sl_px:
            continue
        r_hold_full = float(ed["v"][idx])
        s_H, s_L, s_C = H[s], L[s], C[s]

        # Walk through surviving checkpoints for this fill episode
        ep_states = []
        ep_rcut, ep_rtight = [], []
        ep_hold_done, ep_hold_r = [], []
        prev_h = 0
        for ci, h in enumerate(POST_FILL_CHECKPOINTS):
            done, term_r, _ex, _rsn = _step_hold_segment(s_H, s_L, s_C, fill_px, tp_px, sl_px, t + prev_h + 1, t + h)
            if done:
                if ep_states:
                    ep_hold_done[-1] = 1.0
                    ep_hold_r[-1] = float(term_r)
                break
            st = build_postfill_state(ds, cache, s, t, h, prev_h, dbps, fill_px, tp_px, sc)
            c_now = float(s_C[t + h])
            rcut = 1e4 * (c_now - fill_px) / fill_px - (FEE_TAKER_RT_BPS + EARLY_CUT_EXTRA_SLIP_BPS)
            rtight, _, _ = _eval_tightened_tp_from_ckpt(s_H, s_L, s_C, t, h, fill_px, tp_px, sl_px)
            if ep_states:
                ep_hold_done[-1] = 0.0
                ep_hold_r[-1] = 0.0
            ep_states.append(st)
            ep_rcut.append(float(rcut))
            ep_rtight.append(float(rtight))
            ep_hold_done.append(1.0)
            ep_hold_r.append(0.0)
            prev_h = h
        else:
            # Survived past last checkpoint (h=40): advance to TTL=60
            if ep_states:
                done, term_r, _ex, _rsn = _step_hold_segment(s_H, s_L, s_C, fill_px, tp_px, sl_px, t + prev_h + 1, t + TTL_BARS)
                if done:
                    ep_hold_r[-1] = float(term_r)
                else:
                    ex_px = float(s_C[t + TTL_BARS])
                    ep_hold_r[-1] = float(1e4 * (ex_px - fill_px) / fill_px - FEE_TAKER_RT_BPS)
                ep_hold_done[-1] = 1.0

        for k in range(len(ep_states)):
            states.append(ep_states[k])
            next_states.append(ep_states[k + 1] if (k + 1 < len(ep_states) and ep_hold_done[k] < 0.5) else np.zeros(POST_STATE_DIM, np.float32))
            r_cut_l.append(ep_rcut[k])
            r_tight_l.append(ep_rtight[k])
            r_hold_full_l.append(r_hold_full)
            r_hold_step_l.append(ep_hold_r[k])
            done_hold_l.append(ep_hold_done[k])

    return {
        "S": np.array(states, dtype=np.float32) if states else np.zeros((0, POST_STATE_DIM), np.float32),
        "S_next": np.array(next_states, dtype=np.float32) if next_states else np.zeros((0, POST_STATE_DIM), np.float32),
        "r_cut": np.array(r_cut_l, dtype=np.float32),
        "r_tight": np.array(r_tight_l, dtype=np.float32),
        "r_hold_full": np.array(r_hold_full_l, dtype=np.float32),
        "r_hold_step": np.array(r_hold_step_l, dtype=np.float32),
        "done_hold": np.array(done_hold_l, dtype=np.float32),
    }


class PostFillCQLNet(nn.Module):
    """3-Action Discrete Q-Network for Post-Fill Exit: [Q(HOLD), Q(EARLY_CUT), Q(TIGHTEN_TP)]."""

    def __init__(self, in_dim: int = POST_STATE_DIM, hidden: int = 64, dropout: float = 0.20):
        super().__init__()
        self.fc1 = nn.Linear(in_dim, hidden)
        self.ln1 = nn.LayerNorm(hidden)
        self.drop1 = nn.Dropout(dropout)
        self.fc2 = nn.Linear(hidden, hidden)
        self.ln2 = nn.LayerNorm(hidden)
        self.drop2 = nn.Dropout(dropout)
        self.out = nn.Linear(hidden, 3)

    def forward(self, x):
        h = self.drop1(F.silu(self.ln1(self.fc1(x))))
        h = self.drop2(F.silu(self.ln2(self.fc2(h))))
        return self.out(h)


def export_cql_to_numpy_dict(model: PostFillCQLNet, prefix: str) -> dict:
    st = {k: v.detach().cpu().numpy().astype(np.float32) for k, v in model.state_dict().items()}
    return {f"{prefix}_{k.replace('.', '_')}": v for k, v in st.items()}


def numpy_cql_forward(w: dict, prefix: str, x: np.ndarray) -> np.ndarray:
    """Exact pure-NumPy forward pass for PostFillCQLNet (LayerNorm + SiLU, zero PyTorch)."""
    def _ln(z, g, b):
        mu = z.mean(axis=-1, keepdims=True)
        var = ((z - mu) ** 2).mean(axis=-1, keepdims=True)
        return (z - mu) / np.sqrt(var + 1e-5) * g + b

    def _silu(z):
        zc = np.clip(z, -30.0, 30.0)
        return z / (1.0 + np.exp(-zc))

    h = x.astype(np.float32) @ w[f"{prefix}_fc1_weight"].T + w[f"{prefix}_fc1_bias"]
    h = _silu(_ln(h, w[f"{prefix}_ln1_weight"], w[f"{prefix}_ln1_bias"]))
    h = h @ w[f"{prefix}_fc2_weight"].T + w[f"{prefix}_fc2_bias"]
    h = _silu(_ln(h, w[f"{prefix}_ln2_weight"], w[f"{prefix}_ln2_bias"]))
    return (h @ w[f"{prefix}_out_weight"].T + w[f"{prefix}_out_bias"]).astype(np.float32)


def train_cql_exit_seed(
    tr_rl: dict,
    va_rl: dict,
    s_mu: np.ndarray,
    s_sd: np.ndarray,
    seed: int,
    device,
    epochs: int = 45,
    cql_alpha: float = 0.08,
):
    """Train 1 seed of Offline Conservative Q-Learning (Fitted Q-Iteration + CQL penalty) on GPU."""
    torch.manual_seed(seed)
    np.random.seed(seed)
    net = PostFillCQLNet(POST_STATE_DIM, 64, 0.20).to(device)
    target = PostFillCQLNet(POST_STATE_DIM, 64, 0.20).to(device)
    target.load_state_dict(net.state_dict())
    target.eval()
    opt = torch.optim.AdamW(net.parameters(), lr=1.5e-3, weight_decay=2e-2)
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=epochs)

    S_tr = np.clip((tr_rl["S"] - s_mu) / s_sd, -6.0, 6.0).astype(np.float32)
    Sn_tr = np.clip((tr_rl["S_next"] - s_mu) / s_sd, -6.0, 6.0).astype(np.float32)
    rc_tr = np.clip(tr_rl["r_cut"], -850.0, 400.0).astype(np.float32) / 100.0
    rt_tr = np.clip(tr_rl["r_tight"], -850.0, 400.0).astype(np.float32) / 100.0
    rh_step_tr = np.clip(tr_rl["r_hold_step"], -850.0, 400.0).astype(np.float32) / 100.0
    dn_tr = tr_rl["done_hold"].astype(np.float32)

    S_va = np.clip((va_rl["S"] - s_mu) / s_sd, -6.0, 6.0).astype(np.float32)
    Sn_va = np.clip((va_rl["S_next"] - s_mu) / s_sd, -6.0, 6.0).astype(np.float32)
    rc_va = np.clip(va_rl["r_cut"], -850.0, 400.0).astype(np.float32) / 100.0
    rt_va = np.clip(va_rl["r_tight"], -850.0, 400.0).astype(np.float32) / 100.0
    rh_step_va = np.clip(va_rl["r_hold_step"], -850.0, 400.0).astype(np.float32) / 100.0
    dn_va = va_rl["done_hold"].astype(np.float32)

    N = len(S_tr)
    if N == 0 or len(S_va) == 0:
        raise ValueError(f"Empty post-fill RL transition split: train={N}, val={len(S_va)}")
    rng = np.random.default_rng(seed)
    best_vl, best_st = 1e9, None

    for _ep in range(epochs):
        net.train()
        perm = rng.permutation(N)
        for i in range(0, N, 128):
            idx = perm[i:i + 128]
            sb = torch.from_numpy(S_tr[idx]).to(device)
            snb = torch.from_numpy(Sn_tr[idx]).to(device)
            rcb = torch.from_numpy(rc_tr[idx]).to(device)
            rtb = torch.from_numpy(rt_tr[idx]).to(device)
            rhs = torch.from_numpy(rh_step_tr[idx]).to(device)
            dnb = torch.from_numpy(dn_tr[idx]).to(device)

            with torch.no_grad():
                q_next = target(snb)
                v_next = torch.max(q_next, dim=1).values
                y_hold = torch.where(dnb > 0.5, rhs, v_next)

            q = net(sb)
            td_loss = (
                F.huber_loss(q[:, 0], y_hold, delta=1.0)
                + F.huber_loss(q[:, 1], rcb, delta=1.0)
                + F.huber_loss(q[:, 2], rtb, delta=1.0)
            )
            # CQL conservative regularizer anchored to baseline HOLD behavior policy (prevents over-optimistic OOD cuts)
            cql_pen = (torch.logsumexp(q, dim=1) - q[:, 0]).mean()
            loss = td_loss + cql_alpha * cql_pen
            opt.zero_grad()
            loss.backward()
            torch.nn.utils.clip_grad_norm_(net.parameters(), 1.0)
            opt.step()

            # Soft Polyak target update
            with torch.no_grad():
                for pt, pn in zip(target.parameters(), net.parameters()):
                    pt.data.mul_(0.95).add_(pn.data, alpha=0.05)
        sched.step()

        net.eval()
        with torch.no_grad():
            qv = net(torch.from_numpy(S_va).to(device))
            q_next_v = target(torch.from_numpy(Sn_va).to(device))
            v_next_v = torch.max(q_next_v, dim=1).values
            y_hold_v = torch.where(
                torch.from_numpy(dn_va).to(device) > 0.5,
                torch.from_numpy(rh_step_va).to(device),
                v_next_v,
            )
            vl = float((
                F.huber_loss(qv[:, 0], y_hold_v, delta=1.0)
                + F.huber_loss(qv[:, 1], torch.from_numpy(rc_va).to(device), delta=1.0)
                + F.huber_loss(qv[:, 2], torch.from_numpy(rt_va).to(device), delta=1.0)
            ).item())
        if vl < best_vl:
            best_vl = vl
            best_st = {k: v.cpu().clone() for k, v in net.state_dict().items()}

    net.load_state_dict({k: v.to(device) for k, v in best_st.items()})
    net.eval()
    return net, best_vl


def fit_lgbm_exit_models(tr_rl: dict, seeds: list) -> dict:
    """Supervised 3-seed LightGBM post-fill exit regressors predicting advantage over HOLD (bps)."""
    X = tr_rl["S"]
    y_cut_adv = np.clip(tr_rl["r_cut"] - tr_rl["r_hold_full"], -600.0, 600.0)
    y_tight_adv = np.clip(tr_rl["r_tight"] - tr_rl["r_hold_full"], -600.0, 600.0)
    min_leaf = max(25, min(70, len(X) // 50))
    models = {}
    for sd in seeds:
        mc = lgb.LGBMRegressor(
            objective="huber", alpha=80.0, n_estimators=200, learning_rate=0.03,
            max_depth=4, num_leaves=15, min_child_samples=min_leaf,
            subsample=0.8, subsample_freq=1, colsample_bytree=0.8,
            reg_alpha=2.0, reg_lambda=10.0, random_state=sd, verbose=-1, n_jobs=4,
        ).fit(X, y_cut_adv)
        mt = lgb.LGBMRegressor(
            objective="huber", alpha=80.0, n_estimators=200, learning_rate=0.03,
            max_depth=4, num_leaves=15, min_child_samples=min_leaf,
            subsample=0.8, subsample_freq=1, colsample_bytree=0.8,
            reg_alpha=2.0, reg_lambda=10.0, random_state=sd + 19, verbose=-1, n_jobs=4,
        ).fit(X, y_tight_adv)
        models[sd] = {"cut_adv": mc, "tight_adv": mt}
    return models


def rollout_policy_on_events(
    ds: dict,
    cache: dict,
    ed: dict,
    entry_scores: np.ndarray,
    policy_fn,
) -> tuple:
    """Strictly causal bar-by-bar rollout of any post-fill exit policy on every candidate event."""
    O, H, L, C = ds["O"], ds["H"], ds["L"], ds["C"]
    n = len(ed["t"])
    out_v = np.empty(n, np.float32)
    out_ex = np.empty(n, np.int32)
    out_rsn = []
    for i in range(n):
        s = int(ed["sym"][i])
        t = int(ed["t"][i])
        dbps = float(ed["depth"][i])
        sc = float(entry_scores[i])
        o0 = float(O[s, t])
        fill_px = o0 * (1.0 - dbps * 1e-4)
        tp_px = o0
        sl_px = fill_px * (1.0 - CATASTROPHIC_SL_BPS * 1e-4)
        if float(L[s, t]) <= sl_px:
            out_v[i] = -CATASTROPHIC_SL_BPS - FEE_TAKER_RT_BPS - SL_EXTRA_SLIP_BPS
            out_ex[i] = t
            out_rsn.append("CATASTROPHIC_SL")
            continue
        s_H, s_L, s_C = H[s], L[s], C[s]
        if policy_fn is None:
            done, term_r, ex_b, rsn = _step_hold_segment(s_H, s_L, s_C, fill_px, tp_px, sl_px, t + 1, t + TTL_BARS)
            if done:
                out_v[i] = float(term_r)
                out_ex[i] = int(ex_b)
                out_rsn.append(rsn)
            else:
                ex_px = float(s_C[t + TTL_BARS])
                out_v[i] = float(1e4 * (ex_px - fill_px) / fill_px - FEE_TAKER_RT_BPS)
                out_ex[i] = t + TTL_BARS
                out_rsn.append("TTL_60M_TAKER")
            continue

        prev_h = 0
        closed = False
        for h in POST_FILL_CHECKPOINTS:
            done, term_r, ex_b, rsn = _step_hold_segment(s_H, s_L, s_C, fill_px, tp_px, sl_px, t + prev_h + 1, t + h)
            if done:
                out_v[i] = float(term_r)
                out_ex[i] = int(ex_b)
                out_rsn.append(rsn)
                closed = True
                break
            st = build_postfill_state(ds, cache, s, t, h, prev_h, dbps, fill_px, tp_px, sc)
            act = int(policy_fn(st))
            if act == 1:  # EARLY_CUT_TAKER
                c_now = float(s_C[t + h])
                out_v[i] = float(1e4 * (c_now - fill_px) / fill_px - (FEE_TAKER_RT_BPS + EARLY_CUT_EXTRA_SLIP_BPS))
                out_ex[i] = t + h
                out_rsn.append("EARLY_CUT_TAKER")
                closed = True
                break
            if act == 2:  # TIGHTEN_TP_HALF
                r_t, ex_t, rsn_t = _eval_tightened_tp_from_ckpt(s_H, s_L, s_C, t, h, fill_px, tp_px, sl_px)
                out_v[i] = float(r_t)
                out_ex[i] = int(ex_t)
                out_rsn.append(rsn_t)
                closed = True
                break
            prev_h = h
        if not closed:
            done, term_r, ex_b, rsn = _step_hold_segment(s_H, s_L, s_C, fill_px, tp_px, sl_px, t + prev_h + 1, t + TTL_BARS)
            if done:
                out_v[i] = float(term_r)
                out_ex[i] = int(ex_b)
                out_rsn.append(rsn)
            else:
                ex_px = float(s_C[t + TTL_BARS])
                out_v[i] = float(1e4 * (ex_px - fill_px) / fill_px - FEE_TAKER_RT_BPS)
                out_ex[i] = t + TTL_BARS
                out_rsn.append("TTL_60M_TAKER")
    return out_v, out_ex, out_rsn


def filter_admitted_with_sym_cooldown(
    t: np.ndarray,
    ex: np.ndarray,
    sym: np.ndarray,
    sc: np.ndarray,
    max_concurrent: int = 4,
    sym_cooldown_bars: int = 0,
) -> np.ndarray:
    """Apply chronological portfolio concurrency + per-symbol post-exit cooldown strictly on admitted fills."""
    n = len(t)
    keep = np.zeros(n, np.bool_)
    if n == 0:
        return keep
    if sym_cooldown_bars <= 0:
        return np.ones(n, np.bool_)
    order = np.lexsort((-sc, t))
    active = []  # list of (exit_bar, symbol)
    sym_unlock = {}
    for idx in order:
        ti = int(t[idx])
        si = int(sym[idx])
        # Match simulate_portfolio exit-bar semantics: settle positions with exit_bar <= entry_bar before admitting new trades
        active = [(eb, es) for (eb, es) in active if eb > ti]
        if len(active) >= max_concurrent:
            continue
        if any(es == si for (_, es) in active):
            continue
        if ti < sym_unlock.get(si, -1):
            continue
        keep[idx] = True
        exi = int(ex[idx])
        active.append((exi, si))
        sym_unlock[si] = exi + 1 + int(sym_cooldown_bars)
    return keep


def eval_arm_with_attribution(
    symbols: list,
    ed: dict,
    cb_mask: np.ndarray,
    split_id_val,
    lo: int,
    hi: int,
    scores_all: np.ndarray,
    v_all: np.ndarray,
    ex_all: np.ndarray,
    rsn_all: list,
    use_q50: bool,
    seed_scores: np.ndarray,
    sym_cooldown_bars: int = 0,
) -> tuple:
    m = (ed["split_id"] == split_id_val) if split_id_val is not None else np.ones(len(ed["t"]), np.bool_)
    idx_m = np.nonzero(m)[0]
    ok_sub = ~cb_mask[ed["t"][idx_m]]
    idx_ok = idx_m[ok_sub]
    t = ed["t"][idx_ok]
    sym = ed["sym"][idx_ok]
    ex = ex_all[idx_ok]
    v = v_all[idx_ok]
    sc = scores_all[idx_ok]
    rsn = [rsn_all[i] for i in idx_ok]

    sel = rolling_causal_mask(sc, seed_scores, 200, 0.50) if use_q50 else np.ones(len(t), np.bool_)
    t_s, ex_s, sym_s, v_s, sc_s = t[sel], ex[sel], sym[sel], v[sel], sc[sel]
    rsn_s = [r for r, s_ok in zip(rsn, sel) if s_ok]
    if sym_cooldown_bars > 0:
        cd_keep = filter_admitted_with_sym_cooldown(t_s, ex_s, sym_s, sc_s, max_concurrent=4, sym_cooldown_bars=sym_cooldown_bars)
        t_s, ex_s, sym_s, v_s, sc_s = t_s[cd_keep], ex_s[cd_keep], sym_s[cd_keep], v_s[cd_keep], sc_s[cd_keep]
        rsn_s = [r for r, c_ok in zip(rsn_s, cd_keep) if c_ok]

    pf = simulate_portfolio(t_s, ex_s, sym_s, v_s, sc_s, lo, hi, max_concurrent=4, leverage=1.0)
    adm = pf.pop("admitted_mask")
    va = v_s[adm]
    syma = sym_s[adm]
    rsna = [r for r, flag in zip(rsn_s, adm) if flag]

    gw, gl = float(va[va > 0].sum()), float(-va[va < 0].sum())
    pf_ratio = round(gw / gl, 3) if gl > 1e-9 else (99.9 if gw > 0 else 0.0)
    tm = evaluate_trade_metrics(t_s[adm], syma, va, [], n_boot=1000)
    pf_5 = simulate_portfolio(t_s, ex_s, sym_s, v_s - 5.0, sc_s, lo, hi, max_concurrent=4, leverage=1.0)
    pf_5.pop("admitted_mask", None)

    sym_counts = {}
    for si in syma:
        nm = symbols[int(si)]
        sym_counts[nm] = sym_counts.get(nm, 0) + 1
    top_sym = max(sym_counts.items(), key=lambda kv: kv[1]) if sym_counts else (None, 0)
    n_tr = int(tm["n_trades"])
    ttl_loss = float(sum(val for val, rr in zip(va, rsna) if rr == "TTL_60M_TAKER" and val < 0.0))

    return {
        "n": n_tr,
        "wr": round(float(tm["win_rate"]), 4),
        "pf": pf_ratio,
        "ret_pct": round(float(pf["total_return_pct"]), 3),
        "sharpe": round(float(pf["ann_sharpe"]), 3),
        "max_dd_pct": round(float(pf["max_dd_pct"]), 3),
        "daily_p": round(float(pf["daily_p_le_0"]), 4),
        "drag5bp_ret_pct": round(float(pf_5["total_return_pct"]), 3),
        "worst_trade_bps": round(float(np.min(va)), 2) if len(va) else 0.0,
        "ttl_loss_bps": round(ttl_loss, 2),
        "n_early_cut": int(sum(1 for rr in rsna if rr == "EARLY_CUT_TAKER")),
        "n_tighten_tp": int(sum(1 for rr in rsna if rr == "TP_TIGHTENED")),
        "n_unique_symbols": len(sym_counts),
        "top_symbol": f"{top_sym[0]}({top_sym[1]}/{n_tr})" if top_sym[0] else None,
        "top_symbol_share": round(top_sym[1] / max(n_tr, 1), 4) if top_sym[0] else 0.0,
    }, sc


def build_shadow_manifest_r26(
    bdir: Path,
    study_id: str,
    dataset_snapshot_digest: str,
    symbols: list,
    seeds: list,
    resnet_max_diff: float,
    cql_max_diff: float,
    cql_tau_bps: float,
    k_atr: float,
    sym_cooldown_bars: int,
    training_run_id: str = "",
    invocation_id: str = "",
) -> dict:
    files = {}
    for fname in (
        "r26_entry_lgbm_3seed.json",
        "r26_entry_resnet_3seed_numpy.npz",
        "r26_cql_exit_3seed_numpy.npz",
    ):
        fp = bdir / fname
        files[fname] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
    return {
        "schema_version": "monday.shadow_bundle_r26_manifest.v1",
        "study_id": study_id,
        "model_id": "r26_cql_exit_adaptive_depth_v1",
        "dataset_snapshot_digest": dataset_snapshot_digest,
        "sealed_holdout_from": SEALED_HOLDOUT_FROM,
        "foundry_training_run_id": training_run_id,
        "foundry_invocation_id": invocation_id,
        "verified": True,
        "resnet_numpy_vs_pytorch_max_abs_diff": float(resnet_max_diff),
        "cql_numpy_vs_pytorch_max_abs_diff": float(cql_max_diff),
        "post_fill_checkpoints_min": list(POST_FILL_CHECKPOINTS),
        "cql_action_margin_bps": float(cql_tau_bps),
        "adaptive_depth_k_atr60": float(k_atr),
        "sym_cooldown_bars": int(sym_cooldown_bars),
        "symbols": list(symbols),
        "seeds": [int(s) for s in seeds],
        "rolling_window": 200,
        "rolling_q": 0.50,
        "files": files,
    }


def main():
    t0 = time.time()
    job = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    inp = job.get("input") or {}
    verified_ds_digest = verify_requested_snapshot_digest(inp.get("datasetSnapshotDigest", ""))

    hp = inp.get("hyperparameters") or {}
    seeds = [int(x) for x in hp.get("seeds", [42, 137, 2026])]
    train_depths = [float(x) for x in hp.get("train_depths_bps", [120.0, 160.0, 200.0, 250.0, 300.0])]
    k_atr = float(hp.get("adaptive_depth_k_atr60", 6.0))
    sym_cooldown_bars = int(hp.get("sym_cooldown_bars", 60))
    d_hid = int(hp.get("dl_hidden", 48))
    drop = float(hp.get("dl_dropout", 0.30))
    epochs = int(hp.get("dl_epochs", 22))
    cql_epochs = int(hp.get("cql_epochs", 45))
    cql_alpha = float(hp.get("cql_alpha", 0.08))
    study_id = str(inp.get("targetVersion") or "foundry-r26-cql-exit-adaptive")

    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    assert torch.cuda.is_available(), "CUDA Tesla T4 GPU required on Colab!"
    gpu_name = torch.cuda.get_device_name(0)
    print(f"[R26] GPU={gpu_name} seeds={seeds} k_atr={k_atr} sym_cd={sym_cooldown_bars}m cql_alpha={cql_alpha}", flush=True)

    data_dir = Path("/content/rsi_pipeline/data")
    data_dir.mkdir(parents=True, exist_ok=True)
    cfg_ds = {
        "dataset": {
            "bucket": "monday-oi-research-2026",
            "object": "rsi-r3-wick-180d/bybit_1m_183d_48sym.npz",
            "meta_object": "rsi-r3-wick-180d/dataset_meta_180d.json",
            "generation": "1796626707231021",
            "sha256": PINNED_DATASET_SHA256,
            "sealed_holdout_from": SEALED_HOLDOUT_FROM,
        },
        "universe": {"excluded_cohorts": ["WideSpread_NewAlts"], "warmup_days": 14},
        "splits": {
            "train": ["2026-06-01T00:00:00Z", "2026-11-15T00:00:00Z"],
            "val": ["2026-11-16T00:00:00Z", "2026-11-30T00:00:00Z"],
            "test": ["2026-12-01T00:00:00Z", "2026-12-01T00:00:00Z"],
            "end_safety_bars": 245, "purge_hours": 24,
        },
    }
    ds = load_pinned_dataset(cfg_ds, data_dir, log_fn=lambda m: print(m, flush=True))
    cache = precompute_panel_cache(ds, cfg_ds, log_fn=lambda m: print(m, flush=True))
    cb_main = compute_waterfall_breaker_mask(cache)

    tr_lo = max(iso_bar(ds["t0_ms"], "2026-06-01T00:00:00Z"), 1505)
    tr_hi = iso_bar(ds["t0_ms"], "2026-11-15T00:00:00Z")
    va_lo = iso_bar(ds["t0_ms"], "2026-11-16T00:00:00Z")
    va_hi = min(iso_bar(ds["t0_ms"], "2026-11-30T00:00:00Z"), ds["nbar"] - 245)
    raw_seq, norm_stats = build_raw_sequence_tensor_12ch(ds, cache, tr_lo, tr_hi)

    # Independent pre-Dec-8 inner_development panel (strictly < SEALED_HOLDOUT_FROM = 2026-12-08T00:00:00Z)
    ds_d17 = load_gcs_panel(
        "monday-oi-research-2026",
        "rsi-r7-sealed-1207/bybit_1m_sealed_dec1_dec7_36sym.npz",
        "1796653750111297",
        "9273d1e251dbd07ad7bda671f3275c6b7e2221bbdaf1b870c04f798bd9e37731",
        "2026-12-01T00:00:00Z",
        "2026-12-02T01:05:00Z",
        "2026-12-07T12:55:00Z",
        data_dir,
        ds["symbols"],
        sealed_holdout_from=SEALED_HOLDOUT_FROM,
    )
    cache_d17 = precompute_panel_cache(ds_d17, {"universe": {"warmup_days": 0}}, log_fn=lambda m: None)
    cb_d17 = compute_waterfall_breaker_mask(cache_d17)
    raw_d17, _ = build_raw_sequence_tensor_12ch(ds_d17, cache_d17, 0, 1, norm_stats=norm_stats)

    # 1. Entry Event Extraction (Multi-depth training + Static 200bp + Volatility-Adaptive Depth w/ 60m cooldown)
    ed_train_all = extract_events(ds, cache, train_depths, [(tr_lo, tr_hi), (va_lo, va_hi)])
    m_tr = ed_train_all["split_id"] == 0
    m_va = ed_train_all["split_id"] == 1

    ed_200_m = extract_events(ds, cache, [200.0], [(tr_lo, tr_hi), (va_lo, va_hi)])
    ed_200_17 = extract_events(ds_d17, cache_d17, [200.0], [ds_d17["eval_range"]])
    ed_adp_m = extract_adaptive_events(ds, cache, [(tr_lo, tr_hi), (va_lo, va_hi)], k_atr=k_atr)
    ed_adp_17 = extract_adaptive_events(ds_d17, cache_d17, [ds_d17["eval_range"]], k_atr=k_atr)

    # 2. Train Entry 3-Seed LightGBM + 3-Seed 1D Dilated ResNet on GPU (strictly train split)
    lgb_models = {}
    for sd in seeds:
        lgb_models[sd] = fit_gbdt_seed(ed_train_all["X_51"][m_tr], ed_train_all["v"][m_tr], seed=sd)

    X_tr_seq = extract_sequences(raw_seq, ed_train_all["sym"][m_tr], ed_train_all["t"][m_tr], 60)
    X_va_seq = extract_sequences(raw_seq, ed_train_all["sym"][m_va], ed_train_all["t"][m_va], 60)
    dl_models = {}
    resnet_np_weights = {}
    resnet_max_diff = 0.0
    v_n = min(128, len(X_va_seq))
    X_ver, D_ver = X_va_seq[:v_n].copy(), ed_train_all["depth_feat"][m_va][:v_n].copy()
    for sd in seeds:
        mdl_d, _ = train_dl_seed(
            X_tr_seq, ed_train_all["depth_feat"][m_tr], ed_train_all["v"][m_tr],
            X_va_seq, ed_train_all["depth_feat"][m_va], ed_train_all["v"][m_va],
            d_hid, drop, epochs, sd, device,
        )
        dl_models[sd] = mdl_d
        w_d = export_pytorch_model_to_dict(mdl_d, f"s{sd}")
        resnet_np_weights.update(w_d)
        np_net = NumpyMultiDepthASNet(w_d, f"s{sd}")
        with torch.no_grad():
            pr_pt = mdl_d(torch.from_numpy(X_ver).to(device), torch.from_numpy(D_ver).to(device)).cpu().numpy()
        en_np, pw_np, pt_np, _ = np_net.predict_calibrated(X_ver, D_ver)
        pr_np_sc = 0.45 * pw_np + 0.35 * (1.0 - pt_np) + 0.20 * (1.0 / (1.0 + np.exp(-np.clip(en_np / 150.0, -20.0, 20.0))))
        pr_pt_sc = (
            0.45 * (1.0 / (1.0 + np.exp(-np.clip(pr_pt[:, 1], -20.0, 20.0))))
            + 0.35 * (1.0 - 1.0 / (1.0 + np.exp(-np.clip(pr_pt[:, 2], -20.0, 20.0))))
            + 0.20 * (1.0 / (1.0 + np.exp(-np.clip((pr_pt[:, 0] * 100.0) / 150.0, -20.0, 20.0))))
        )
        resnet_max_diff = max(resnet_max_diff, float(np.max(np.abs(pr_pt_sc - pr_np_sc))) if v_n else 0.0)
    assert resnet_max_diff < 1e-4, f"ResNet NumPy parity failed: {resnet_max_diff}"

    def score_hetero(ed_x, raw_x):
        sc_l = np.mean([score_gbdt(lgb_models[sd], ed_x["X_51"]) for sd in seeds], axis=0)
        sc_d = np.mean([score_dl_events(dl_models[sd], raw_x, ed_x, device) for sd in seeds], axis=0)
        return 0.5 * sc_l + 0.5 * sc_d

    sc_tr_all = score_hetero(ed_train_all, raw_seq)
    sc_200_m = score_hetero(ed_200_m, raw_seq)
    sc_200_17 = score_hetero(ed_200_17, raw_d17)
    sc_adp_m = score_hetero(ed_adp_m, raw_seq)
    sc_adp_17 = score_hetero(ed_adp_17, raw_d17)

    # 3. Build Offline RL & Supervised Post-Fill Exit Dataset (strictly train & val splits ONLY!)
    tr_rl = build_offline_rl_dataset(ds, cache, ed_train_all, sc_tr_all, m_tr)
    va_rl = build_offline_rl_dataset(ds, cache, ed_train_all, sc_tr_all, m_va)
    print(f"[R26] Post-fill RL transitions: train={len(tr_rl['S'])} val={len(va_rl['S'])}", flush=True)
    s_mu = tr_rl["S"].mean(axis=0, keepdims=True).astype(np.float32)
    s_sd = (tr_rl["S"].std(axis=0, keepdims=True) + 1e-5).astype(np.float32)

    # 3a. Supervised 3-Seed LightGBM Post-Fill Exit Benchmark
    lgbm_exit = fit_lgbm_exit_models(tr_rl, seeds)

    # 3b. 3-Seed PyTorch GPU Conservative Q-Learning (Offline RL) Exit Ensemble + Pure-NumPy Parity
    cql_models = {}
    cql_np_weights = {}
    cql_max_diff = 0.0
    S_ver_norm = np.clip((va_rl["S"][:128] - s_mu) / s_sd, -6.0, 6.0).astype(np.float32)
    for sd in seeds:
        cnet, _vl = train_cql_exit_seed(tr_rl, va_rl, s_mu, s_sd, sd, device, epochs=cql_epochs, cql_alpha=cql_alpha)
        cql_models[sd] = cnet
        wc = export_cql_to_numpy_dict(cnet, f"cql_s{sd}")
        cql_np_weights.update(wc)
        with torch.no_grad():
            q_pt = cnet(torch.from_numpy(S_ver_norm).to(device)).cpu().numpy()
        q_np = numpy_cql_forward(wc, f"cql_s{sd}", S_ver_norm)
        cql_max_diff = max(cql_max_diff, float(np.max(np.abs(q_pt - q_np))) if len(S_ver_norm) else 0.0)
    assert cql_max_diff < 1e-4, f"CQL NumPy parity failed: {cql_max_diff}"

    def predict_cql_q_bps(st_1d: np.ndarray) -> np.ndarray:
        xn = np.clip((st_1d[None, :] - s_mu) / s_sd, -6.0, 6.0).astype(np.float32)
        qs = [numpy_cql_forward(cql_np_weights, f"cql_s{sd}", xn)[0] for sd in seeds]
        return np.mean(qs, axis=0) * 100.0  # [Q_hold, Q_cut, Q_tight] in bps

    def make_cql_policy(tau_bps: float):
        def _pol(st_1d: np.ndarray) -> int:
            q = predict_cql_q_bps(st_1d)
            best_alt = 1 if q[1] >= q[2] else 2
            if q[best_alt] > q[0] + tau_bps:
                return best_alt
            return 0
        return _pol

    def make_lgbm_exit_policy(tau_bps: float):
        def _pol(st_1d: np.ndarray) -> int:
            x2 = st_1d[None, :]
            cut_adv = float(np.mean([lgbm_exit[sd]["cut_adv"].predict(x2)[0] for sd in seeds]))
            tight_adv = float(np.mean([lgbm_exit[sd]["tight_adv"].predict(x2)[0] for sd in seeds]))
            if cut_adv >= tight_adv and cut_adv > tau_bps:
                return 1
            if tight_adv > tau_bps:
                return 2
            return 0
        return _pol

    # 4. Select conservative action margin tau_bps STRICTLY on VAL (2026-11-16..2026-11-30) — NEVER touching dec1_7!
    s_tr_200 = sc_200_m[(ed_200_m["split_id"] == 0) & (~cb_main[ed_200_m["t"]])]
    s_tr_adp = sc_adp_m[(ed_adp_m["split_id"] == 0) & (~cb_main[ed_adp_m["t"]])]

    def tune_tau_on_val(make_pol_fn):
        best_tau, best_obj = 25.0, -1e9
        for tau in (10.0, 20.0, 35.0, 50.0, 75.0):
            v_m, ex_m, rsn_m = rollout_policy_on_events(ds, cache, ed_200_m, sc_200_m, make_pol_fn(tau))
            rva, _ = eval_arm_with_attribution(ds["symbols"], ed_200_m, cb_main, 1, va_lo, va_hi, sc_200_m, v_m, ex_m, rsn_m, True, s_tr_200)
            obj = rva["drag5bp_ret_pct"] - 0.35 * rva["max_dd_pct"]
            if obj > best_obj:
                best_obj = obj
                best_tau = tau
        return best_tau

    best_cql_tau = tune_tau_on_val(make_cql_policy)
    best_lgbm_tau = tune_tau_on_val(make_lgbm_exit_policy)
    print(f"[R26] Val-selected action margins: CQL tau={best_cql_tau}bp | LGBM-Exit tau={best_lgbm_tau}bp", flush=True)

    cql_pol = make_cql_policy(best_cql_tau)
    lgb_pol = make_lgbm_exit_policy(best_lgbm_tau)

    # 5. Controlled 5-Arm Evaluation on VAL (Nov 16–30) and Independent Inner-Dev (Dec 1–7, strictly < Dec 8)
    arm_specs = [
        ("arm0_r25_static200_ttl60", ed_200_m, ed_200_17, sc_200_m, sc_200_17, s_tr_200, None, 0),
        ("arm1_adaptive_depth_cooldown", ed_adp_m, ed_adp_17, sc_adp_m, sc_adp_17, s_tr_adp, None, sym_cooldown_bars),
        ("arm2_r25_plus_lgbm_postfill_exit", ed_200_m, ed_200_17, sc_200_m, sc_200_17, s_tr_200, lgb_pol, 0),
        ("arm3_r25_plus_cql_rl_exit", ed_200_m, ed_200_17, sc_200_m, sc_200_17, s_tr_200, cql_pol, 0),
        ("arm4_adaptive_cooldown_plus_cql_rl", ed_adp_m, ed_adp_17, sc_adp_m, sc_adp_17, s_tr_adp, cql_pol, sym_cooldown_bars),
    ]
    arms = {}
    for nm, edm, ed17, scm, sc17, s_tr, pol, cd_bars in arm_specs:
        vm, exm, rsnm = rollout_policy_on_events(ds, cache, edm, scm, pol)
        v17, ex17, rsn17 = rollout_policy_on_events(ds_d17, cache_d17, ed17, sc17, pol)
        rva, va_s = eval_arm_with_attribution(ds["symbols"], edm, cb_main, 1, va_lo, va_hi, scm, vm, exm, rsnm, True, s_tr, sym_cooldown_bars=cd_bars)
        sp17 = np.concatenate([s_tr[-200:], va_s])[-200:]
        r17, _ = eval_arm_with_attribution(
            ds_d17["symbols"], ed17, cb_d17, 0, ds_d17["eval_range"][0], ds_d17["eval_range"][1],
            sc17, v17, ex17, rsn17, True, sp17, sym_cooldown_bars=cd_bars,
        )
        arms[nm] = {"val": rva, "dec1_7": r17}
        print(
            f"  [{nm:36s}] VAL={rva['ret_pct']:+5.2f}% (n={rva['n']:2d}, DD={rva['max_dd_pct']:.2f}%, cut={rva['n_early_cut']}, ttp={rva['n_tighten_tp']}) | "
            f"DEC1-7={r17['ret_pct']:+5.2f}% drag5={r17['drag5bp_ret_pct']:+5.2f}% Sh={r17['sharpe']:+5.2f} PF={r17['pf']:5.2f} "
            f"WR={100*r17['wr']:4.1f}% DD={r17['max_dd_pct']:.2f}% worst={r17['worst_trade_bps']:+.0f}bp "
            f"ttlLoss={r17['ttl_loss_bps']:+.0f}bp syms={r17['n_unique_symbols']} top={r17['top_symbol']} "
            f"cut={r17['n_early_cut']} ttp={r17['n_tighten_tp']} (n={r17['n']:2d})",
            flush=True,
        )

    # 6. Pack immutable R26 shadow bundle WITH verified shadow_manifest_r26.json
    bdir = Path("/content/shadow_bundle_r26")
    bdir.mkdir(parents=True, exist_ok=True)
    (bdir / "r26_entry_lgbm_3seed.json").write_text(json.dumps({
        "symbols": ds["symbols"], "seeds": seeds,
        "models": {
            str(sd): {
                "clf_std_str": lgb_models[sd]["clf_std"].booster_.model_to_string(),
                "clf_et_str": lgb_models[sd]["clf_et"].booster_.model_to_string(),
                "reg_str": lgb_models[sd]["reg"].booster_.model_to_string(),
            }
            for sd in seeds
        },
    }))
    np.savez_compressed(
        bdir / "r26_entry_resnet_3seed_numpy.npz",
        norm_mu=norm_stats[0].astype(np.float32), norm_sd=norm_stats[1].astype(np.float32),
        seeds=np.array(seeds, dtype=np.int32),
        **resnet_np_weights,
    )
    np.savez_compressed(
        bdir / "r26_cql_exit_3seed_numpy.npz",
        s_mu=s_mu.astype(np.float32), s_sd=s_sd.astype(np.float32),
        seeds=np.array(seeds, dtype=np.int32),
        checkpoints=np.array(POST_FILL_CHECKPOINTS, dtype=np.int32),
        cql_tau_bps=np.array([best_cql_tau], dtype=np.float32),
        **cql_np_weights,
    )
    manifest = build_shadow_manifest_r26(
        bdir=bdir,
        study_id=study_id,
        dataset_snapshot_digest=verified_ds_digest,
        symbols=ds["symbols"],
        seeds=seeds,
        resnet_max_diff=resnet_max_diff,
        cql_max_diff=cql_max_diff,
        cql_tau_bps=best_cql_tau,
        k_atr=k_atr,
        sym_cooldown_bars=sym_cooldown_bars,
        training_run_id=str(inp.get("trainingRunId") or ""),
        invocation_id=str(job.get("invocationId") or ""),
    )
    man_path = bdir / "shadow_manifest_r26.json"
    man_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    man_sha = sha256_file(man_path)

    tar_path = Path("/content/shadow_bundle_r26.tar.gz")
    with tarfile.open(tar_path, "w:gz") as tf:
        tf.add(bdir, arcname="shadow_bundle_r26")
    tar_sha = sha256_file(tar_path)

    out = {
        "workerMode": "monday_deep_wick_r26_cql_v1",
        "datasetSnapshotDigest": verified_ds_digest,
        "sealedHoldoutFrom": SEALED_HOLDOUT_FROM,
        "gpuDevice": gpu_name,
        "torchVersion": torch.__version__,
        "cudaVersion": torch.version.cuda,
        "trainEntrySamples": int(m_tr.sum()),
        "valEntrySamples": int(m_va.sum()),
        "trainRlTransitions": int(len(tr_rl["S"])),
        "valRlTransitions": int(len(va_rl["S"])),
        "adaptiveDepthKAtr60": k_atr,
        "symCooldownBars": sym_cooldown_bars,
        "valSelectedCqlTauBps": best_cql_tau,
        "valSelectedLgbmExitTauBps": best_lgbm_tau,
        "resnetNumpyMaxAbsDiff": resnet_max_diff,
        "cqlNumpyMaxAbsDiff": cql_max_diff,
        "manifestSha256": man_sha,
        "bundleTarSha256": tar_sha,
        "bundleTarBytes": tar_path.stat().st_size,
        "arms": arms,
        "elapsedSec": round(time.time() - t0, 2),
    }
    Path("/content/aip_job_output.json").write_text(json.dumps(out, indent=2, sort_keys=True) + "\n")
    print(f"FOUNDRY_R26_CQL_COLAB_OK {gpu_name} sha={tar_sha[:16]} cql_diff={cql_max_diff:.2e} elapsed={out['elapsedSec']}s", flush=True)


if __name__ == "__main__":
    main()
