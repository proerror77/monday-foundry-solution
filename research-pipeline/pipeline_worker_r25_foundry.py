"""RSI-R25 Foundry-Invoked Colab Tesla T4 GPU Worker (`workerMode="monday_deep_wick_v1"`).

Invoked natively by MDN Foundry (`MondayV2`) via `invoke_compute_endpoint` -> `monday-aip-colab-gpu-train`.
Single-variable fix from RSI-R24:
  - Keeps strictly deep-wick training {160, 200, 250, 300} bps (ZERO 40..120bp shallow dilution).
  - Restores full deep crash+rebound negative examples (`include_cb_negatives=True` by default, matching GBDT v2)
    instead of stripping `cb_mask` crash bars, while retaining `cb_moderate` + `-800bp SL` at runtime.
  - Strictly enforces the sealed holdout boundary (`2026-12-08T00:00:00Z`): never downloads, reads, or seeds
    thresholds from any data >= `2026-12-08T00:00:00Z`. Authorized holdout evaluation belongs strictly to Monday.
  - Verifies the requested `datasetSnapshotDigest` against the pinned dataset SHA-256 fail-closed before compute.
  - Trains 3-Seed Deep LightGBM + 3-Seed Deep PyTorch 12ch 1D Dilated ResNet + 50/50 Deep Hetero Ensemble,
    verifies folded pure-NumPy ResNet export (< 1e-4 max abs diff vs PyTorch eval), emits verified
    `shadow_manifest_r25.json`, and packs `shadow_bundle_r25.tar.gz`.
"""
import datetime
import hashlib
import json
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
from numba import njit

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from lib.dataset import load_pinned_dataset
from lib.events_and_features import _eval_exit_path, precompute_panel_cache
from lib.numpy_resnet_infer import NumpyMultiDepthASNet, export_pytorch_model_to_dict
from lib.stats_gates import evaluate_trade_metrics, simulate_portfolio

PINNED_DATASET_SHA256 = "c8cabbfe884d77549344a7fab4f7a5085f969f4a51d1eae9a632affcd65d4e96"
SEALED_HOLDOUT_FROM = "2026-12-08T00:00:00Z"


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def _parse_utc_ms(iso: str) -> int:
    return int(datetime.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()) * 1000


def _sigmoid_np(x: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-np.clip(x, -20.0, 20.0)))


def compute_waterfall_breaker_mask(cache: dict, cooldown_bars: int = 60) -> np.ndarray:
    btc = cache["btc_idx"]
    nbar = cache["O"].shape[1]
    rw15 = cache["recent_w15"]
    btc_r15 = np.nan_to_num(cache["r15m"][btc], nan=0.0)
    btc_r60 = np.nan_to_num(cache["r60m"][btc], nan=0.0)
    cs_fd15 = np.nan_to_num(cache["cs_frac_down_15m"], nan=0.0)
    cs_med15 = np.nan_to_num(cache["cs_med_r15m"], nan=0.0)
    trig = (rw15 >= 8.0) | (btc_r15 <= -150.0) | (btc_r60 <= -250.0) | ((cs_fd15 >= 0.90) & (cs_med15 <= -80.0))
    blocked = np.zeros(nbar, np.bool_)
    for i in np.nonzero(trig)[0]:
        blocked[i:min(nbar, i + cooldown_bars)] = True
    return blocked


def rolling_causal_mask(scores: np.ndarray, seed_scores: np.ndarray, window: int = 200, q: float = 0.50) -> np.ndarray:
    n = len(scores)
    if n == 0:
        return np.zeros(0, np.bool_)
    buf = list(seed_scores[-window:]) if len(seed_scores) else []
    mask = np.zeros(n, np.bool_)
    for i in range(n):
        sc = float(scores[i])
        mask[i] = (sc >= float(np.quantile(buf[-window:], q))) if len(buf) >= 20 else True
        buf.append(sc)
    return mask


def build_raw_sequence_tensor_12ch(ds: dict, cache: dict, train_lo: int, train_hi: int, norm_stats=None):
    O, H, L, C, TV = ds["O"], ds["H"], ds["L"], ds["C"], ds["TV"]
    ns, nbar = O.shape
    btc = ds["btc_idx"]
    ret1 = np.zeros((ns, nbar), dtype=np.float32)
    vc = (C[:, 1:] > 0) & (C[:, :-1] > 0)
    ret1[:, 1:] = np.where(vc, np.clip(np.log(np.maximum(C[:, 1:], 1e-12) / np.maximum(C[:, :-1], 1e-12)) * 100.0, -15.0, 15.0), 0.0).astype(np.float32)
    o_safe = np.maximum(O, 1e-12)
    hl_pct = np.clip((H - L) / o_safe * 100.0, 0.0, 20.0).astype(np.float32)
    uw_pct = np.clip((H - np.maximum(O, C)) / o_safe * 100.0, 0.0, 15.0).astype(np.float32)
    lw_pct = np.clip((np.minimum(O, C) - L) / o_safe * 100.0, 0.0, 15.0).astype(np.float32)
    ltv = np.log1p(np.maximum(np.nan_to_num(TV, nan=0.0), 0.0)).astype(np.float32)
    cs_ltv = np.cumsum(ltv, axis=1, dtype=np.float64)
    ltv_ma60 = np.zeros_like(ltv)
    ltv_ma60[:, 60:] = ((cs_ltv[:, 60:] - cs_ltv[:, :-60]) / 60.0).astype(np.float32)
    vol_shock = np.clip(ltv - ltv_ma60, -5.0, 8.0).astype(np.float32)
    btc_r1 = np.broadcast_to(ret1[btc:btc + 1, :], (ns, nbar)).copy()
    cs_med1 = np.broadcast_to(np.median(ret1, axis=0, keepdims=True), (ns, nbar)).copy()
    cs_dn1 = np.broadcast_to((ret1 < 0).mean(axis=0, keepdims=True).astype(np.float32), (ns, nbar)).copy()
    vol_ratio = np.clip(np.nan_to_num(cache["atr15"] / np.maximum(cache["atr240"], 1.0), nan=1.0), 0.0, 6.0).astype(np.float32)
    tv_rk = np.nan_to_num(cache["tv_rank"], nan=0.5).astype(np.float32)
    btc_lc = np.log(np.maximum(C[btc].astype(np.float64), 1e-12))
    btc_r60_1d = np.zeros(nbar, dtype=np.float32)
    btc_r60_1d[60:] = np.clip((btc_lc[60:] - btc_lc[:-60]) * 100.0, -25.0, 25.0).astype(np.float32)
    btc_r60 = np.broadcast_to(btc_r60_1d[None, :], (ns, nbar)).copy()
    wick_bar = ((O > 0) & (L > 0) & ((O - L) / o_safe >= 0.010)).sum(axis=0).astype(np.float32)
    cs_w = np.cumsum(wick_bar, dtype=np.float64)
    w15_1d = np.zeros(nbar, dtype=np.float32)
    w15_1d[15:] = np.log1p(np.maximum(cs_w[15:] - cs_w[:-15], 0.0)).astype(np.float32)
    w15 = np.broadcast_to(w15_1d[None, :], (ns, nbar)).copy()
    raw = np.nan_to_num(np.stack([ret1, hl_pct, uw_pct, lw_pct, vol_shock, btc_r1, cs_med1, cs_dn1, vol_ratio, tv_rk, btc_r60, w15], axis=-1), nan=0.0, posinf=0.0, neginf=0.0)
    if norm_stats is None:
        sl = raw[:, max(train_lo, 1440):train_hi, :]
        mu = sl.mean(axis=(0, 1), keepdims=True).astype(np.float32)
        sd = (sl.std(axis=(0, 1), keepdims=True) + 1e-6).astype(np.float32)
        norm_stats = (mu, sd)
    else:
        mu, sd = norm_stats
    return np.clip((raw - mu) / sd, -6.0, 6.0).astype(np.float32), norm_stats


def build_tabular_54(cache: dict, btc: int, s_idx: np.ndarray, t_idx: np.ndarray, depth_bps: np.ndarray) -> np.ndarray:
    sd_f = np.ones(len(t_idx), np.float32)
    g2 = lambda nm: cache[nm][s_idx, t_idx].astype(np.float32)
    g1 = lambda nm: cache[nm][t_idx].astype(np.float32)
    gbtc = lambda nm: cache[nm][btc, t_idx].astype(np.float32)
    r1m, r5m, r15m, r60m, r240m, r1440m = g2("r1m"), g2("r5m"), g2("r15m"), g2("r60m"), g2("r240m"), g2("r1440m")
    atr15, atr60, atr240, atr1440 = g2("atr15"), g2("atr60"), g2("atr240"), g2("atr1440")
    tv5, tv15, tv60, tv240, tv1440 = g2("tv5"), g2("tv15"), g2("tv60"), g2("tv240"), g2("tv1440")
    btc_r5, btc_r15, btc_r60, btc_r240 = gbtc("r5m"), gbtc("r15m"), gbtc("r60m"), gbtc("r240m")
    btc_atr15, btc_atr60, btc_atr240 = gbtc("atr15"), gbtc("atr60"), gbtc("atr240")
    dp = depth_bps.astype(np.float32)
    X = np.column_stack([
        sd_f, r1m, r5m, r15m, r60m, r240m, r1440m, r5m, r15m, r60m, r240m,
        atr15, atr60, atr240, atr15 / np.maximum(atr240, 1.0), atr60 / np.maximum(atr1440, 1.0),
        dp / np.maximum(atr60, 1.0), dp / np.maximum(atr240, 1.0),
        g2("z60"), g2("z240"), g2("dd240"), g2("rl240"), g2("consec"),
        np.log1p(np.maximum(tv60, 0.0)), np.log1p(np.maximum(tv1440, 0.0)),
        np.log1p(np.maximum(tv5, 0.0)) - np.log1p(np.maximum(tv60, 0.0)),
        np.log1p(np.maximum(tv15, 0.0)) - np.log1p(np.maximum(tv240, 0.0)),
        g2("tv_rank"), btc_r5, btc_r15, btc_r60, btc_r240,
        np.abs(btc_r15), btc_atr60, btc_atr15 / np.maximum(btc_atr240, 1.0), btc_r15,
        g1("cs_frac_down_5m"), g1("cs_frac_down_15m"), g1("cs_frac_down_60m"),
        g1("cs_med_r15m"), g1("cs_disp_15m"), r15m - btc_r15, r60m - btc_r60,
        g1("recent_w5"), g1("recent_w15"), g1("recent_w60"),
        g1("hour_sin"), g1("hour_cos"), g1("dow_sin"), g1("dow_cos"),
        dp, np.log(np.maximum(dp, 1.0)), dp / np.maximum(atr15, 1.0), dp / np.maximum(btc_atr60, 1.0),
    ]).astype(np.float32)
    return np.nan_to_num(X, nan=0.0, posinf=0.0, neginf=0.0)


@njit
def _extract_long_events_fixed(lo, hi, O, H, L, C, warm_ok, depth_bps):
    nbar = O.shape[0]
    out_t = np.empty((hi - lo) + 1, np.int32)
    out_ex = np.empty((hi - lo) + 1, np.int32)
    out_v = np.empty((hi - lo) + 1, np.float32)
    n = 0
    t = lo
    df = depth_bps * 1e-4
    while t < hi:
        if not warm_ok[t]:
            t += 1
            continue
        o0, h0, l0, c0 = O[t], H[t], L[t], C[t]
        if not (o0 > 0.0 and h0 >= l0 and l0 > 0.0 and c0 > 0.0):
            t += 1
            continue
        if t + 62 >= nbar:
            break
        lim = o0 * (1.0 - df)
        if l0 < lim:
            sl_px = lim * (1.0 - 800.0 * 1e-4)
            tp_px = o0
            if l0 <= sl_px:
                net_bp = -800.0 - 7.5 - 15.0
                ex_b = t
            else:
                net_bp, ex_b, hit = _eval_exit_path(t, 1, lim, tp_px, 60, 800.0, H, L, C, 4.0, 7.5)
                if hit == -1:
                    net_bp -= 15.0
            out_t[n] = t
            out_ex[n] = ex_b
            out_v[n] = net_bp
            n += 1
            t = int(ex_b) + 1
        else:
            t += 1
    return out_t[:n], out_ex[:n], out_v[:n]


def extract_events(ds, cache, depths, split_ranges):
    O, H, L, C = ds["O"], ds["H"], ds["L"], ds["C"]
    ns, btc, warm_ok = O.shape[0], ds["btc_idx"], cache["warm_ok"]
    all_t, all_s, all_d, all_ex, all_v, all_sp = [], [], [], [], [], []
    for dbps in depths:
        for sp_id, (lo_raw, hi) in enumerate(split_ranges):
            lo = max(lo_raw, 1505)
            if lo >= hi:
                continue
            for s in range(ns):
                ot, oex, ov = _extract_long_events_fixed(lo, hi, O[s], H[s], L[s], C[s], warm_ok[s], float(dbps))
                if len(ot) == 0:
                    continue
                all_t.append(ot)
                all_s.append(np.full(len(ot), s, np.int16))
                all_d.append(np.full(len(ot), float(dbps), np.float32))
                all_ex.append(oex)
                all_v.append(ov)
                all_sp.append(np.full(len(ot), sp_id, np.int8))
    ev_t = np.concatenate(all_t)
    ev_s = np.concatenate(all_s)
    ev_d = np.concatenate(all_d)
    ev_ex = np.concatenate(all_ex)
    ev_v = np.concatenate(all_v)
    ev_sp = np.concatenate(all_sp)
    order = np.lexsort((ev_d, ev_s, ev_t))
    ev_t, ev_s, ev_d, ev_ex, ev_v, ev_sp = ev_t[order], ev_s[order], ev_d[order], ev_ex[order], ev_v[order], ev_sp[order]
    X_54 = build_tabular_54(cache, btc, ev_s, ev_t, ev_d)
    atr60 = cache["atr60"][ev_s, ev_t].astype(np.float32)
    atr240 = cache["atr240"][ev_s, ev_t].astype(np.float32)
    df_feat = np.clip(np.nan_to_num(np.column_stack([
        ev_d / 100.0, np.log(np.maximum(ev_d, 1.0) / 100.0), ev_d / np.maximum(atr60, 1.0), ev_d / np.maximum(atr240, 1.0),
    ]).astype(np.float32), nan=0.0), -10.0, 20.0)
    return {"t": ev_t, "sym": ev_s, "depth": ev_d, "ex": ev_ex, "v": ev_v, "split_id": ev_sp, "X_54": X_54, "X_51": X_54[:, :51].copy(), "depth_feat": df_feat}


def extract_sequences(raw_seq, syms, ts, seq_len=60):
    out = np.empty((len(ts), raw_seq.shape[2], seq_len), dtype=np.float32)
    for i in range(len(ts)):
        t = int(ts[i])
        s = int(syms[i])
        out[i] = raw_seq[s, t - seq_len:t, :].T
    return out


class MultiDepthASNet200(nn.Module):
    def __init__(self, in_ch=12, d=48, dropout=0.30):
        super().__init__()
        self.stem = nn.Sequential(nn.Conv1d(in_ch, d, kernel_size=3, padding=1), nn.BatchNorm1d(d), nn.GELU())
        self.blocks = nn.ModuleList([
            nn.Sequential(
                nn.Conv1d(d, d, kernel_size=3, padding=dil, dilation=dil), nn.BatchNorm1d(d), nn.GELU(), nn.Dropout(dropout),
                nn.Conv1d(d, d, kernel_size=3, padding=dil, dilation=dil), nn.BatchNorm1d(d),
            )
            for dil in (1, 2, 4, 8)
        ])
        self.attn_pool = nn.Linear(d, 1)
        self.head = nn.Sequential(nn.Linear(d * 2 + 4, 72), nn.LayerNorm(72), nn.GELU(), nn.Dropout(dropout), nn.Linear(72, 36), nn.GELU(), nn.Linear(36, 3))
        self.fill_head = nn.Sequential(nn.Linear(d * 2, 48), nn.LayerNorm(48), nn.GELU(), nn.Dropout(dropout), nn.Linear(48, 3))

    def encode(self, x_seq):
        h = self.stem(x_seq)
        for blk in self.blocks:
            h = F.gelu(h + blk(h))
        w = torch.softmax(self.attn_pool(h.transpose(1, 2)), dim=1)
        return torch.cat([(h.transpose(1, 2) * w).sum(dim=1), h[:, :, -1]], dim=-1)

    def forward(self, x_seq, depth_feat):
        return self.head(torch.cat([self.encode(x_seq), depth_feat], dim=-1))


def fit_gbdt_seed(X_tr, y_tr, seed=42):
    y_b = (y_tr > 0.0).astype(np.int32)
    y_r = np.clip(y_tr, -600.0, 400.0)
    min_leaf = max(30, min(80, len(X_tr) // 45))
    c1 = lgb.LGBMClassifier(n_estimators=220, learning_rate=0.03, max_depth=4, num_leaves=15, min_child_samples=min_leaf, subsample=0.8, subsample_freq=1, colsample_bytree=0.7, reg_alpha=1.5, reg_lambda=8.0, random_state=seed, verbose=-1, n_jobs=4).fit(X_tr, y_b)
    c2 = lgb.LGBMClassifier(extra_trees=True, n_estimators=240, learning_rate=0.03, max_depth=4, num_leaves=15, min_child_samples=min_leaf, subsample=0.8, subsample_freq=1, colsample_bytree=0.7, reg_alpha=1.5, reg_lambda=8.0, random_state=seed + 17, verbose=-1, n_jobs=4).fit(X_tr, y_b)
    rg = lgb.LGBMRegressor(objective="huber", alpha=100.0, n_estimators=220, learning_rate=0.03, max_depth=4, num_leaves=15, min_child_samples=min_leaf, subsample=0.8, subsample_freq=1, colsample_bytree=0.7, reg_alpha=1.5, reg_lambda=8.0, random_state=seed + 31, verbose=-1, n_jobs=4).fit(X_tr, y_r)
    return {"clf_std": c1, "clf_et": c2, "reg": rg}


def score_gbdt(mdl, X):
    if len(X) == 0:
        return np.zeros(0, np.float64)
    return 0.45 * mdl["clf_std"].predict_proba(X)[:, 1] + 0.35 * mdl["clf_et"].predict_proba(X)[:, 1] + 0.20 * _sigmoid_np(mdl["reg"].predict(X) / 150.0)


def train_dl_seed(X_tr, D_tr, y_tr, X_va, D_va, y_va, d_hid, drop, epochs, seed, device):
    torch.manual_seed(seed)
    np.random.seed(seed)
    model = MultiDepthASNet200(12, d_hid, drop).to(device)
    opt = torch.optim.AdamW(model.parameters(), lr=1e-3, weight_decay=3e-2)
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=epochs)
    yn_tr = np.clip(y_tr, -600.0, 400.0).astype(np.float32) / 100.0
    yw_tr = (y_tr > 0.0).astype(np.float32)
    yt_tr = (y_tr <= -250.0).astype(np.float32)
    yn_va = np.clip(y_va, -600.0, 400.0).astype(np.float32) / 100.0
    yw_va = (y_va > 0.0).astype(np.float32)
    yt_va = (y_va <= -250.0).astype(np.float32)
    best_vl, best_st = 1e9, None
    rng = np.random.default_rng(seed)
    N = len(y_tr)
    for _ in range(epochs):
        model.train()
        perm = rng.permutation(N)
        for i in range(0, N, 128):
            idx = perm[i:i + 128]
            xb = torch.from_numpy(X_tr[idx]).to(device)
            db = torch.from_numpy(D_tr[idx]).to(device)
            opt.zero_grad()
            pr = model(xb, db)
            loss = (
                0.6 * F.huber_loss(pr[:, 0], torch.from_numpy(yn_tr[idx]).to(device), delta=1.0)
                + 1.0 * F.binary_cross_entropy_with_logits(pr[:, 1], torch.from_numpy(yw_tr[idx]).to(device))
                + 0.8 * F.binary_cross_entropy_with_logits(pr[:, 2], torch.from_numpy(yt_tr[idx]).to(device))
            )
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            opt.step()
        sched.step()
        model.eval()
        with torch.no_grad():
            pr_v = model(torch.from_numpy(X_va).to(device), torch.from_numpy(D_va).to(device))
            vl = float((
                0.6 * F.huber_loss(pr_v[:, 0], torch.from_numpy(yn_va).to(device), delta=1.0)
                + F.binary_cross_entropy_with_logits(pr_v[:, 1], torch.from_numpy(yw_va).to(device))
                + 0.8 * F.binary_cross_entropy_with_logits(pr_v[:, 2], torch.from_numpy(yt_va).to(device))
            ).item())
        if vl < best_vl:
            best_vl = vl
            best_st = {k: v.cpu().clone() for k, v in model.state_dict().items()}
    model.load_state_dict({k: v.to(device) for k, v in best_st.items()})
    model.eval()
    return model, best_vl


def score_dl_events(model, raw_seq, ed, device):
    if len(ed["t"]) == 0:
        return np.zeros(0, np.float64)
    X_s = extract_sequences(raw_seq, ed["sym"], ed["t"], 60)
    out = np.zeros(len(ed["t"]), np.float64)
    model.eval()
    with torch.no_grad():
        for i in range(0, len(ed["t"]), 1024):
            pr = model(torch.from_numpy(X_s[i:i + 1024]).to(device), torch.from_numpy(ed["depth_feat"][i:i + 1024]).to(device)).cpu().numpy()
            e_net = pr[:, 0] * 100.0
            p_win = _sigmoid_np(pr[:, 1])
            p_tail = _sigmoid_np(pr[:, 2])
            out[i:i + 1024] = 0.45 * p_win + 0.35 * (1.0 - p_tail) + 0.20 * _sigmoid_np(e_net / 150.0)
    return out


def eval_200_panel(ed, cb_mask, split_id_val, lo, hi, scores_all, use_q50, seed_scores):
    m = (ed["split_id"] == split_id_val) if split_id_val is not None else np.ones(len(ed["t"]), np.bool_)
    t, sym, ex, v, sc = ed["t"][m], ed["sym"][m], ed["ex"][m], ed["v"][m], scores_all[m]
    ok = ~cb_mask[t]
    t, sym, ex, v, sc = t[ok], sym[ok], ex[ok], v[ok], sc[ok]
    sel = rolling_causal_mask(sc, seed_scores, 200, 0.50) if use_q50 else np.ones(len(t), np.bool_)
    pf = simulate_portfolio(t[sel], ex[sel], sym[sel], v[sel], sc[sel], lo, hi, max_concurrent=4, leverage=1.0)
    adm = pf.pop("admitted_mask")
    va = v[sel][adm]
    gw, gl = float(va[va > 0].sum()), float(-va[va < 0].sum())
    pf_ratio = round(gw / gl, 3) if gl > 1e-9 else (99.9 if gw > 0 else 0.0)
    tm = evaluate_trade_metrics(t[sel][adm], sym[sel][adm], va, [], n_boot=1000)
    pf_5 = simulate_portfolio(t[sel], ex[sel], sym[sel], v[sel] - 5.0, sc[sel], lo, hi, max_concurrent=4, leverage=1.0)
    pf_5.pop("admitted_mask", None)
    return {
        "n": int(tm["n_trades"]), "wr": round(float(tm["win_rate"]), 4), "pf": pf_ratio,
        "ret_pct": round(float(pf["total_return_pct"]), 3), "sharpe": round(float(pf["ann_sharpe"]), 3),
        "max_dd_pct": round(float(pf["max_dd_pct"]), 3), "daily_p": round(float(pf["daily_p_le_0"]), 4),
        "drag5bp_ret_pct": round(float(pf_5["total_return_pct"]), 3),
    }, sc


def load_gcs_panel(bucket, obj, gen, sha_exp, t0_utc, eval_t0_utc, eval_t1_utc, data_dir, active_syms, sealed_holdout_from=SEALED_HOLDOUT_FROM):
    sealed_ms = _parse_utc_ms(sealed_holdout_from)
    t0_ms = _parse_utc_ms(t0_utc)
    eval_t0_ms = _parse_utc_ms(eval_t0_utc)
    eval_t1_ms = _parse_utc_ms(eval_t1_utc)
    if eval_t0_ms >= sealed_ms or eval_t1_ms > sealed_ms:
        raise ValueError(f"Holdout boundary violation: eval window [{eval_t0_utc}, {eval_t1_utc}] crosses sealed_holdout_from={sealed_holdout_from}")

    dst = data_dir / Path(obj).name
    tok = Path(os.environ["GCS_TOKEN_FILE"]).read_text().strip()
    if not dst.exists():
        url = f"https://storage.googleapis.com/storage/v1/b/{bucket}/o/{urllib.parse.quote(obj, safe='')}?alt=media&generation={gen}"
        r = requests.get(url, headers={"Authorization": f"Bearer {tok}"}, timeout=300)
        r.raise_for_status()
        dst.write_bytes(r.content)
    if sha256_file(dst) != sha_exp:
        raise ValueError(f"SHA mismatch on {obj}")
    z = np.load(dst)
    nbar = int(z["open"].shape[1])
    panel_end_ms = t0_ms + nbar * 60_000
    if panel_end_ms > sealed_ms:
        raise ValueError(f"Holdout boundary violation: panel {obj} ends past sealed_holdout_from={sealed_holdout_from}")
    lo = (eval_t0_ms - t0_ms) // 60_000
    hi = min((eval_t1_ms - t0_ms) // 60_000, nbar - 65)
    return {
        "O": np.ascontiguousarray(z["open"], np.float32), "H": np.ascontiguousarray(z["high"], np.float32),
        "L": np.ascontiguousarray(z["low"], np.float32), "C": np.ascontiguousarray(z["close"], np.float32),
        "TV": np.ascontiguousarray(z["turnover"], np.float32),
        "symbols": active_syms, "btc_idx": active_syms.index("BTCUSDT"), "t0_ms": t0_ms, "nbar": nbar, "eval_range": (lo, hi),
    }


def iso_bar(t0_ms, iso):
    return (_parse_utc_ms(iso) - t0_ms) // 60_000


def build_shadow_manifest(
    bdir: Path,
    study_id: str,
    dataset_snapshot_digest: str,
    symbols: list,
    seeds: list,
    include_cb_neg: bool,
    max_diff: float,
    training_run_id: str = "",
    invocation_id: str = "",
) -> dict:
    lgb_path = bdir / "r25_deep_allneg_lgbm_3seed.json"
    dl_path = bdir / "r25_deep_allneg_resnet_3seed_numpy.npz"
    manifest = {
        "schema_version": "monday.shadow_bundle_manifest.v1",
        "study_id": study_id,
        "model_id": "r25_deep_allneg_5book_l2_shadow",
        "dataset_snapshot_digest": dataset_snapshot_digest,
        "sealed_holdout_from": SEALED_HOLDOUT_FROM,
        "foundry_training_run_id": training_run_id,
        "foundry_invocation_id": invocation_id,
        "verified": True,
        "include_cb_negatives": bool(include_cb_neg),
        "numpy_vs_pytorch_max_abs_diff": float(max_diff),
        "symbols": list(symbols),
        "seeds": [int(s) for s in seeds],
        "rolling_window": 200,
        "rolling_q": 0.50,
        "files": {
            lgb_path.name: {
                "sha256": sha256_file(lgb_path),
                "bytes": lgb_path.stat().st_size,
            },
            dl_path.name: {
                "sha256": sha256_file(dl_path),
                "bytes": dl_path.stat().st_size,
            },
        },
    }
    return manifest


def verify_requested_snapshot_digest(req_digest: str) -> str:
    if not req_digest or str(req_digest).strip() != PINNED_DATASET_SHA256:
        raise ValueError(
            f"Requested datasetSnapshotDigest '{req_digest}' does not match pinned dataset SHA-256 '{PINNED_DATASET_SHA256}'"
        )
    return PINNED_DATASET_SHA256


def main():
    t0 = time.time()
    job = json.loads(Path(sys.argv[1]).read_text())
    inp = job.get("input") or {}
    verified_ds_digest = verify_requested_snapshot_digest(inp.get("datasetSnapshotDigest", ""))

    hp = inp.get("hyperparameters") or {}
    include_cb_neg = bool(hp.get("include_cb_negatives", True))
    seeds = [int(x) for x in hp.get("seeds", [42, 137, 2026])]
    train_depths = [float(x) for x in hp.get("train_depths_bps", [160.0, 200.0, 250.0, 300.0])]
    d_hid = int(hp.get("dl_hidden", 48))
    drop = float(hp.get("dl_dropout", 0.30))
    epochs = int(hp.get("dl_epochs", 22))
    study_id = str(inp.get("targetVersion") or "foundry-r25-deep-allneg")

    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    assert torch.cuda.is_available(), "CUDA Tesla T4 GPU required on Colab!"
    gpu_name = torch.cuda.get_device_name(0)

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

    # Historical pre-Dec-8 diagnostic stress panel ONLY (strictly < SEALED_HOLDOUT_FROM = 2026-12-08T00:00:00Z)
    cfg_nw = {"universe": {"warmup_days": 0}}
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
    cache_d17 = precompute_panel_cache(ds_d17, cfg_nw, log_fn=lambda m: None)
    cb_d17 = compute_waterfall_breaker_mask(cache_d17)
    raw_d17, _ = build_raw_sequence_tensor_12ch(ds_d17, cache_d17, 0, 1, norm_stats=norm_stats)

    ed_deep = extract_events(ds, cache, train_depths, [(tr_lo, tr_hi), (va_lo, va_hi)])
    m_tr = (ed_deep["split_id"] == 0) if include_cb_neg else ((ed_deep["split_id"] == 0) & (~cb_main[ed_deep["t"]]))
    m_va = (ed_deep["split_id"] == 1) if include_cb_neg else ((ed_deep["split_id"] == 1) & (~cb_main[ed_deep["t"]]))

    ed_200_m = extract_events(ds, cache, [200.0], [(tr_lo, tr_hi), (va_lo, va_hi)])
    ed_200_17 = extract_events(ds_d17, cache_d17, [200.0], [ds_d17["eval_range"]])

    # 3-Seed Deep LightGBM (51 features, full deep crash+rebound negatives)
    lgb_models = {}
    sc_l_m, sc_l_17 = [], []
    for sd in seeds:
        mdl = fit_gbdt_seed(ed_deep["X_51"][m_tr], ed_deep["v"][m_tr], seed=sd)
        lgb_models[sd] = mdl
        sc_l_m.append(score_gbdt(mdl, ed_200_m["X_51"]))
        sc_l_17.append(score_gbdt(mdl, ed_200_17["X_51"]))
    sc_l_m = np.mean(sc_l_m, axis=0)
    sc_l_17 = np.mean(sc_l_17, axis=0)

    # 3-Seed Deep PyTorch 1D ResNet + Folded Pure-NumPy Verification
    X_tr_seq = extract_sequences(raw_seq, ed_deep["sym"][m_tr], ed_deep["t"][m_tr], 60)
    X_va_seq = extract_sequences(raw_seq, ed_deep["sym"][m_va], ed_deep["t"][m_va], 60)
    sc_d_m, sc_d_17 = [], []
    np_weights = {}
    max_diff = 0.0
    v_n = min(128, len(X_va_seq))
    X_ver, D_ver = X_va_seq[:v_n].copy(), ed_deep["depth_feat"][m_va][:v_n].copy()
    for sd in seeds:
        mdl_d, _vl = train_dl_seed(X_tr_seq, ed_deep["depth_feat"][m_tr], ed_deep["v"][m_tr], X_va_seq, ed_deep["depth_feat"][m_va], ed_deep["v"][m_va], d_hid, drop, epochs, sd, device)
        w_d = export_pytorch_model_to_dict(mdl_d, f"s{sd}")
        np_weights.update(w_d)
        np_net = NumpyMultiDepthASNet(w_d, f"s{sd}")
        with torch.no_grad():
            pr_pt = mdl_d(torch.from_numpy(X_ver).to(device), torch.from_numpy(D_ver).to(device)).cpu().numpy()
            sc_pt = 0.45 * _sigmoid_np(pr_pt[:, 1]) + 0.35 * (1.0 - _sigmoid_np(pr_pt[:, 2])) + 0.20 * _sigmoid_np((pr_pt[:, 0] * 100.0) / 150.0)
        en_np, pw_np, pt_np, _ = np_net.predict_calibrated(X_ver, D_ver)
        sc_np = 0.45 * pw_np + 0.35 * (1.0 - pt_np) + 0.20 * _sigmoid_np(en_np / 150.0)
        max_diff = max(max_diff, float(np.max(np.abs(sc_pt - sc_np))) if v_n else 0.0)
        sc_d_m.append(score_dl_events(mdl_d, raw_seq, ed_200_m, device))
        sc_d_17.append(score_dl_events(mdl_d, raw_d17, ed_200_17, device))
    assert max_diff < 1e-4, f"NumPy diff exceeded threshold: {max_diff}"
    sc_d_m = np.mean(sc_d_m, axis=0)
    sc_d_17 = np.mean(sc_d_17, axis=0)

    sc_h_m, sc_h_17 = 0.5 * sc_l_m + 0.5 * sc_d_m, 0.5 * sc_l_17 + 0.5 * sc_d_17
    sc_g1_m = score_gbdt(lgb_models[seeds[0]], ed_200_m["X_51"])
    sc_g1_17 = score_gbdt(lgb_models[seeds[0]], ed_200_17["X_51"])

    arms = {}
    live_seeds = {}
    for nm, use_q, sm, s17 in [
        ("arm0_zerofit_200bp_cb", False, np.zeros(len(ed_200_m["t"])), np.zeros(len(ed_200_17["t"]))),
        ("arm1_r25_gbdt_v2_seed42", True, sc_g1_m, sc_g1_17),
        ("arm2_r25_deep_allneg_lgbm_3seed", True, sc_l_m, sc_l_17),
        ("arm3_r25_deep_allneg_dl_resnet_3seed", True, sc_d_m, sc_d_17),
        ("arm4_r25_deep_allneg_hetero_lgb_dl", True, sc_h_m, sc_h_17),
    ]:
        s_tr = sm[(ed_200_m["split_id"] == 0) & (~cb_main[ed_200_m["t"]])]
        rva, va_s = eval_200_panel(ed_200_m, cb_main, 1, va_lo, va_hi, sm, use_q, s_tr)
        sp17 = np.concatenate([s_tr[-200:], va_s])[-200:]
        r17, d17_s = eval_200_panel(ed_200_17, cb_d17, 0, ds_d17["eval_range"][0], ds_d17["eval_range"][1], s17, use_q, sp17)
        arms[nm] = {"val": rva, "dec1_7": r17}
        # Seed rolling buffers strictly from pre-sealed-holdout history (< 2026-12-08T00:00:00Z)
        live_seeds[nm] = np.concatenate([sp17, d17_s])[-200:].tolist()
        print(f"  [{nm:38s}] VAL={rva['ret_pct']:+5.2f}% (n={rva['n']:2d}) | DEC1-7={r17['ret_pct']:+5.2f}% Sh={r17['sharpe']:+5.2f} PF={r17['pf']:5.2f} WR={100*r17['wr']:4.1f}% DD={r17['max_dd_pct']:.2f}% (n={r17['n']:2d})", flush=True)

    # Pack immutable shadow bundle tarball WITH verified shadow_manifest_r25.json!
    bdir = Path("/content/shadow_bundle_r25")
    bdir.mkdir(parents=True, exist_ok=True)
    (bdir / "r25_deep_allneg_lgbm_3seed.json").write_text(json.dumps({
        "symbols": ds["symbols"], "seeds": seeds, "include_cb_negatives": include_cb_neg,
        "models": {str(sd): {"clf_std_str": lgb_models[sd]["clf_std"].booster_.model_to_string(), "clf_et_str": lgb_models[sd]["clf_et"].booster_.model_to_string(), "reg_str": lgb_models[sd]["reg"].booster_.model_to_string()} for sd in seeds},
        "rolling_seed_scores_seed42": live_seeds["arm1_r25_gbdt_v2_seed42"],
        "rolling_seed_scores": live_seeds["arm2_r25_deep_allneg_lgbm_3seed"],
    }))
    np.savez_compressed(
        bdir / "r25_deep_allneg_resnet_3seed_numpy.npz",
        norm_mu=norm_stats[0].astype(np.float32), norm_sd=norm_stats[1].astype(np.float32),
        seeds=np.array(seeds, dtype=np.int32),
        rolling_seed_scores_dl=np.array(live_seeds["arm3_r25_deep_allneg_dl_resnet_3seed"], dtype=np.float64),
        rolling_seed_scores_hetero=np.array(live_seeds["arm4_r25_deep_allneg_hetero_lgb_dl"], dtype=np.float64),
        **np_weights,
    )
    manifest = build_shadow_manifest(
        bdir=bdir,
        study_id=study_id,
        dataset_snapshot_digest=verified_ds_digest,
        symbols=ds["symbols"],
        seeds=seeds,
        include_cb_neg=include_cb_neg,
        max_diff=max_diff,
        training_run_id=str(inp.get("trainingRunId") or ""),
        invocation_id=str(job.get("invocationId") or ""),
    )
    man_path = bdir / "shadow_manifest_r25.json"
    man_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    man_sha = sha256_file(man_path)

    tar_path = Path("/content/shadow_bundle_r25.tar.gz")
    with tarfile.open(tar_path, "w:gz") as tf:
        tf.add(bdir, arcname="shadow_bundle_r25")
    tar_sha = sha256_file(tar_path)

    out = {
        "workerMode": "monday_deep_wick_v1",
        "datasetSnapshotDigest": verified_ds_digest,
        "sealedHoldoutFrom": SEALED_HOLDOUT_FROM,
        "gpuDevice": gpu_name,
        "torchVersion": torch.__version__,
        "cudaVersion": torch.version.cuda,
        "trainSamples": int(m_tr.sum()),
        "valSamples": int(m_va.sum()),
        "includeCbNegatives": include_cb_neg,
        "numpyVsPytorchMaxAbsDiff": max_diff,
        "manifestSha256": man_sha,
        "bundleTarSha256": tar_sha,
        "bundleTarBytes": tar_path.stat().st_size,
        "arms": arms,
        "elapsedSec": round(time.time() - t0, 2),
    }
    Path("/content/aip_job_output.json").write_text(json.dumps(out, indent=2, sort_keys=True) + "\n")
    print("FOUNDRY_R25_COLAB_OK", gpu_name, f"sha={tar_sha[:16]}", f"man={man_sha[:12]}", f"diff={max_diff:.2e}", flush=True)


if __name__ == "__main__":
    main()
