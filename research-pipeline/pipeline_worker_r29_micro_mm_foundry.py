"""RSI-R29 Pure DL MicroTransformer Passive Market-Making & Adverse-Selection Worker (`workerMode="monday_micro_mm_v1"`).

Builds directly on the verified RSI-R27 finding that pure PyTorch `MicroTransformer` discovers strong
short-horizon multi-exchange fair-price alpha (`30s RankIC +0.0956`, `2m IC +0.0269 / +4.36bp`) while the
5-minute head carries negative IC and VIP0 Taker fees (`11bp`) exceed short-horizon gross magnitude:
  - Strips the noisy 5m head entirely; trains strictly on `[y_30s, y_2m, log_vol_2m]` over the pinned
    immutable 5-day 5-second multi-exchange panel (`2026-12-03..2026-12-07`, strictly `< 2026-12-08T00:00:00Z`,
    `SHA-256 = 88681d3d6d2611af0819eeedcfea2da95a8d90d4912929525275392bd2a4d994`).
  - Evaluates a non-rigid continuous two-sided Avellaneda-Stoikov passive market-making & toxic-side pull
    engine across 5 controlled arms on blind Dec 7 (36 symbols x 24h):
      * `arm0_blind_as_mm`               — Zero-alpha Avellaneda-Stoikov passive quoting baseline (inventory skew only)
      * `arm1_ridge_skew_mm`             — Instantaneous Ridge 30s+2m fair-price quote skew & toxic pull
      * `arm2_lgbm_skew_mm`              — 3-Seed LightGBM 30s+2m fair-price quote skew & toxic pull
      * `arm3_micro_transformer_skew_mm` — 3-Seed GPU MicroTransformer 30s+2m fair-price quote skew & toxic pull
      * `arm4_hetero_tfm_lgbm_skew_mm`   — 50% MicroTransformer + 50% LightGBM heterogeneous fair-price skew
  - Institutional Accounting:
      * Strict post-only passive quotes (never cross live touch at time `t`); strict trade-through fill
        verification during `t + 1`; time-`t` gross-exposure clip reservation BEFORE inspecting `t + 1` fills.
      * Exact cash + signed coin-quantity tracking, aggregated end-of-bar MTM equity/drawdown, explicit
        end-of-slice cross-spread liquidation at `5.5bp` taker exit fee, exact 30s & 2m post-fill markout
        (adverse-selection reduction in bps/fill), and 4 Bybit fee tiers (`-0.5bp` MM rebate, `0bp`, `+1bp` VIP3,
        `+2bp` VIP0 Maker).
"""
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

import lightgbm as lgb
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

from pipeline_worker_r27_micro_dl_foundry import (
    BIN_MS,
    BINS_PER_HOUR,
    MICRO_DAYS,
    N_CHANNELS,
    PINNED_GCS_BUCKET,
    SEALED_HOLDOUT_FROM,
    SEQ_LEN,
    SYMBOLS_36,
    _gather_seq_batch,
    _sample_window_indices,
    build_causal_channels_and_targets,
    compute_ic_metrics,
    sha256_file,
    verify_days_before_sealed_holdout,
)

PINNED_MICRO_PANEL_OBJECT = "microstructure-dl-v1/bybit_bn_micro_5s_5d_36sym.npz"
PINNED_MICRO_PANEL_SHA256 = "88681d3d6d2611af0819eeedcfea2da95a8d90d4912929525275392bd2a4d994"


def verify_requested_r29_digest(req_digest: str) -> str:
    if not req_digest or str(req_digest).strip() != PINNED_MICRO_PANEL_SHA256:
        raise ValueError(
            f"Requested datasetSnapshotDigest {req_digest!r} does not match pinned 5d micro panel '{PINNED_MICRO_PANEL_SHA256}'"
        )
    return PINNED_MICRO_PANEL_SHA256


def load_pinned_micro_panel(data_dir: Path, tok: str) -> dict:
    verify_days_before_sealed_holdout(MICRO_DAYS, SEALED_HOLDOUT_FROM)
    local_npz = data_dir / "bybit_bn_micro_5s_5d_36sym.npz"
    if not local_npz.exists() or sha256_file(local_npz) != PINNED_MICRO_PANEL_SHA256:
        url = f"https://storage.googleapis.com/storage/v1/b/{PINNED_GCS_BUCKET}/o/{urllib.parse.quote(PINNED_MICRO_PANEL_OBJECT, safe='')}?alt=media"
        r = requests.get(url, headers={"Authorization": f"Bearer {tok}"}, timeout=300)
        r.raise_for_status()
        local_npz.write_bytes(r.content)
        got = sha256_file(local_npz)
        if got != PINNED_MICRO_PANEL_SHA256:
            raise ValueError(f"Downloaded micro panel SHA mismatch: {got} != {PINNED_MICRO_PANEL_SHA256}")
    with np.load(local_npz, allow_pickle=False) as z:
        return {k: z[k] for k in z.files}


class MicroTransformer30s2mNet(nn.Module):
    """Pure Patch/Temporal Transformer Encoder (Pre-LN MHSA) predicting [alpha_30s, alpha_2m, log_vol_2m] only."""

    def __init__(self, in_ch: int = N_CHANNELS, patch_len: int = 5, d_model: int = 64, nhead: int = 4, dropout: float = 0.20):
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
        self.encoder = nn.TransformerEncoder(enc_layer, num_layers=2)
        self.attn_pool = nn.Linear(d_model, 1)
        self.head = nn.Sequential(
            nn.Linear(d_model * 2, 64), nn.LayerNorm(64), nn.SiLU(), nn.Dropout(dropout),
            nn.Linear(64, 3),  # [y_30s, y_2m, log_vol_2m] — zero 5m noise head!
        )

    def forward(self, x):
        B, C, L = x.shape
        xp = x.transpose(1, 2).reshape(B, self.n_patches, self.patch_len * C)
        h = self.patch_proj(xp) + self.pos_emb
        h = self.encoder(h)
        w = torch.softmax(self.attn_pool(h), dim=1)
        pooled = torch.cat([(h * w).sum(dim=1), h[:, -1, :]], dim=-1)
        return self.head(pooled)


def train_tfm_30s2m_seed(norm_18: np.ndarray, y_all: np.ndarray, tr_s: np.ndarray, tr_t: np.ndarray, va_s: np.ndarray, va_t: np.ndarray, seed: int, device, epochs: int = 8, batch_size: int = 1024):
    torch.manual_seed(seed)
    np.random.seed(seed)
    model = MicroTransformer30s2mNet().to(device)
    opt = torch.optim.AdamW(model.parameters(), lr=1.2e-3, weight_decay=2e-2)
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=epochs)
    scaler = torch.amp.GradScaler("cuda")

    # Targets from R27 y_all: idx 0 = y_30s, idx 1 = y_2m, idx 3 = log_vol_2m (strictly excluding idx 2 = y_5m!)
    y_tr = np.stack([y_all[tr_s, tr_t, 0] / 10.0, y_all[tr_s, tr_t, 1] / 10.0, y_all[tr_s, tr_t, 3]], axis=-1).astype(np.float32)
    y_va = np.stack([y_all[va_s, va_t, 0] / 10.0, y_all[va_s, va_t, 1] / 10.0, y_all[va_s, va_t, 3]], axis=-1).astype(np.float32)

    N = len(tr_t)
    rng = np.random.default_rng(seed)
    best_vl, best_st = 1e9, None
    for _ in range(epochs):
        model.train()
        perm = rng.permutation(N)
        for i in range(0, N, batch_size):
            idx = perm[i:i + batch_size]
            xb = torch.from_numpy(_gather_seq_batch(norm_18, tr_s[idx], tr_t[idx])).to(device, non_blocking=True)
            yb = torch.from_numpy(y_tr[idx]).to(device, non_blocking=True)
            opt.zero_grad(set_to_none=True)
            with torch.amp.autocast("cuda", dtype=torch.float16):
                pr = model(xb)
                loss = (
                    0.50 * F.huber_loss(pr[:, 0], yb[:, 0], delta=1.5)
                    + 0.40 * F.huber_loss(pr[:, 1], yb[:, 1], delta=2.0)
                    + 0.10 * F.huber_loss(pr[:, 2], yb[:, 2], delta=1.0)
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
            for i in range(0, len(va_t), 2048):
                xb = torch.from_numpy(_gather_seq_batch(norm_18, va_s[i:i + 2048], va_t[i:i + 2048])).to(device, non_blocking=True)
                yb = torch.from_numpy(y_va[i:i + 2048]).to(device, non_blocking=True)
                with torch.amp.autocast("cuda", dtype=torch.float16):
                    pr = model(xb)
                    vl = 0.55 * F.huber_loss(pr[:, 0], yb[:, 0], delta=1.5) + 0.45 * F.huber_loss(pr[:, 1], yb[:, 1], delta=2.0)
                vls.append(float(vl.item()))
        mean_vl = float(np.mean(vls))
        if mean_vl < best_vl:
            best_vl = mean_vl
            best_st = {k: v.cpu().clone() for k, v in model.state_dict().items()}

    if best_st is None:
        raise RuntimeError(f"Non-finite validation loss during MicroTransformer30s2m training (seed={seed})")
    model.load_state_dict({k: v.to(device) for k, v in best_st.items()})
    model.eval()
    return model, best_vl


def predict_tfm_30s2m_slice(model, norm_18: np.ndarray, lo: int, hi: int, device) -> np.ndarray:
    ns = norm_18.shape[0]
    L = hi - lo
    out = np.zeros((ns, L, 3), np.float32)
    s_grid, t_grid = np.meshgrid(np.arange(ns, dtype=np.int16), np.arange(lo, hi, dtype=np.int32), indexing="ij")
    sf, tf = s_grid.ravel(), t_grid.ravel()
    preds = np.empty((len(tf), 3), np.float32)
    model.eval()
    with torch.no_grad():
        for i in range(0, len(tf), 2048):
            xb = torch.from_numpy(_gather_seq_batch(norm_18, sf[i:i + 2048], tf[i:i + 2048])).to(device, non_blocking=True)
            with torch.amp.autocast("cuda", dtype=torch.float16):
                pr = model(xb).float().cpu().numpy()
            pr[:, :2] *= 10.0  # back to bps
            preds[i:i + 2048] = pr
    out[sf, tf - lo] = preds
    return out


def simulate_passive_mm(
    alpha_bps: np.ndarray,
    vol_hat: np.ndarray,
    bid1: np.ndarray,
    ask1: np.ndarray,
    spread_bps: np.ndarray,
    tr_hi: np.ndarray,
    tr_lo: np.ndarray,
    valid_bbo: np.ndarray,
    maker_fee_one_way_bps: float,
    base_half_spr_bps: float = 2.0,
    k_alpha: float = 0.8,
    gamma_inv_bps: float = 6.0,
    pull_thr_bps: float = 4.0,
    clip_usd: float = 25.0,
    max_inv_usd: float = 100.0,
    max_gross_usd: float = 1000.0,
    taker_exit_fee_one_way_bps: float = 5.5,
) -> dict:
    """Strictly causal two-sided post-only passive market-making simulator with exact cash/qty & markout accounting.

    Contracts:
      - Zero lookahead: quotes and per-symbol worst-case risk-increasing gross exposure are reserved strictly
        using time-`t` quotes, inventory, and alpha BEFORE inspecting bar `t + 1` trade-through fills.
      - Strict post-only clamp: `bid_q <= bid1[s, t]` and `ask_q >= ask1[s, t]` (never crosses live touch).
      - Strict trade-through fills: bid fills iff `tr_lo[s, t + 1] < bid_q`; ask fills iff `tr_hi[s, t + 1] > ask_q`.
      - Exact cash + signed coin-quantity tracking; equity/drawdown updated ONCE per bar `t + 1` after all
        simultaneous fills settle; end-of-slice inventory flattened at final valid L1 cross-spread paying
        `taker_exit_fee_one_way_bps`.
    """
    ns, L = alpha_bps.shape
    start_capital = 1000.0
    cash = start_capital
    qty = [0.0] * ns
    last_mid = [math.nan] * ns
    fee_rate = maker_fee_one_way_bps * 1e-4

    peak = start_capital
    max_dd = 0.0
    prev_eq = start_capital
    n_hours = max(1, (L + BINS_PER_HOUR - 1) // BINS_PER_HOUR)
    hourly_pnl = [0.0] * n_hours

    n_buy_fills = 0
    n_sell_fills = 0
    tot_vol_usd = 0.0
    tot_fee_usd = 0.0
    sum_gross_obs = 0.0
    max_gross_obs = 0.0
    markout_30s_sum = 0.0
    markout_30s_cnt = 0
    markout_2m_sum = 0.0
    markout_2m_cnt = 0
    sym_fills = {}
    last_fill_bar = [-1] * ns

    bid1_f = np.asarray(bid1, dtype=np.float64)
    ask1_f = np.asarray(ask1, dtype=np.float64)
    valid = (
        np.asarray(valid_bbo, dtype=np.bool_)
        & np.isfinite(bid1_f)
        & np.isfinite(ask1_f)
        & (bid1_f > 0.0)
        & (ask1_f >= bid1_f)
    )
    mid_all = np.where(valid, 0.5 * (bid1_f + ask1_f), np.nan)

    # Pre-transpose into Python row lists for ~15x faster deterministic inner-loop execution on (36 x 17k) panels
    bid1_T = bid1_f.T.tolist()
    ask1_T = ask1_f.T.tolist()
    mid_T = mid_all.T.tolist()
    val_T = valid.T.tolist()
    spr_T = np.asarray(spread_bps, dtype=np.float64).T.tolist()
    al_T = np.asarray(alpha_bps, dtype=np.float64).T.tolist()
    vol_T = np.asarray(vol_hat, dtype=np.float64).T.tolist()
    thi_T = np.asarray(tr_hi, dtype=np.float64).T.tolist()
    tlo_T = np.asarray(tr_lo, dtype=np.float64).T.tolist()

    isfinite = math.isfinite

    for t in range(L - 1):
        v_t = val_T[t]
        m_row = mid_T[t]
        b_row = bid1_T[t]
        a_row = ask1_T[t]
        s_row = spr_T[t]
        al_row = al_T[t]
        vh_row = vol_T[t]

        cur_notional = [0.0] * ns
        cur_gross = 0.0
        for s in range(ns):
            if v_t[s]:
                last_mid[s] = m_row[s]
            lm = last_mid[s]
            if isfinite(lm):
                cn = qty[s] * lm
                cur_notional[s] = cn
                cur_gross += abs(cn)

        rem_gross_budget = max(0.0, max_gross_usd - cur_gross)

        # 1. Decide passive quotes & reserve per-symbol worst-case gross exposure strictly at time t!
        reducing_orders = []      # (s, side, quote_px) — strictly reduces |cur_notional[s]|, always permitted
        increasing_sym_cands = [] # (priority, tie_break, sym_inc_usd, sym_orders) — capped by rem_gross_budget

        for s in range(ns):
            if not v_t[s]:
                continue
            spr = s_row[s]
            al_raw = al_row[s]
            vh_raw = vh_row[s]
            if not (isfinite(spr) and spr <= 25.0 and isfinite(al_raw) and isfinite(vh_raw)):
                continue
            b1 = b_row[s]
            a1 = a_row[s]
            m_t = m_row[s]
            al = -30.0 if al_raw < -30.0 else (30.0 if al_raw > 30.0 else al_raw)
            vh = vh_raw if vh_raw > 5.0 else 5.0
            cn = cur_notional[s]
            cur_abs = abs(cn)
            q_frac = cn / max_inv_usd
            if q_frac < -1.5:
                q_frac = -1.5
            elif q_frac > 1.5:
                q_frac = 1.5

            skew_bps = k_alpha * al - gamma_inv_bps * q_frac
            half_spr = 0.5 * spr + 0.05 * vh
            if base_half_spr_bps > half_spr:
                half_spr = base_half_spr_bps

            inc_orders = []
            inc_bid = 0.0
            inc_ask = 0.0
            dn_bid_inc = None
            dn_ask_inc = None

            # Bid quote: compute actual quoted fill exposure (clip_usd * m_t / bid_q) before checking caps;
            # strictly inventory-reducing quotes remain allowed even if price drift pushed |cn| > max_inv_usd
            if al >= -pull_thr_bps:
                bid_q = m_t * (1.0 + (skew_bps - half_spr) * 1e-4)
                if b1 < bid_q:
                    bid_q = b1
                if bid_q > 0.0:
                    dn_bid = clip_usd * m_t / bid_q
                    new_abs_bid = abs(cn + dn_bid)
                    d_bid = new_abs_bid - cur_abs
                    if d_bid <= 1e-6:
                        reducing_orders.append((s, 1, bid_q))
                    elif new_abs_bid <= max_inv_usd + 1e-6:
                        inc_bid = d_bid
                        dn_bid_inc = dn_bid
                        inc_orders.append((s, 1, bid_q))

            # Ask quote: compute actual quoted fill exposure (clip_usd * m_t / ask_q) before checking caps;
            # strictly inventory-reducing quotes remain allowed even if price drift pushed |cn| > max_inv_usd
            if al <= pull_thr_bps:
                ask_q = m_t * (1.0 + (skew_bps + half_spr) * 1e-4)
                if a1 > ask_q:
                    ask_q = a1
                if ask_q > 0.0:
                    dn_ask = clip_usd * m_t / ask_q
                    new_abs_ask = abs(cn - dn_ask)
                    d_ask = new_abs_ask - cur_abs
                    if d_ask <= 1e-6:
                        reducing_orders.append((s, -1, ask_q))
                    elif new_abs_ask <= max_inv_usd + 1e-6:
                        inc_ask = d_ask
                        dn_ask_inc = dn_ask
                        inc_orders.append((s, -1, ask_q))

            if inc_orders:
                sym_inc = inc_bid if inc_bid >= inc_ask else inc_ask
                if dn_bid_inc is not None and dn_ask_inc is not None:
                    both_delta = abs(cn + dn_bid_inc - dn_ask_inc) - cur_abs
                    if both_delta > sym_inc:
                        sym_inc = both_delta
                    prio = abs(al)
                else:
                    prio = al if inc_orders[0][1] == 1 else -al
                increasing_sym_cands.append((prio, (s + t) % ns, sym_inc, inc_orders))

        # Reserve worst-case risk-increasing gross exposure strictly BEFORE inspecting bar t + 1 fills!
        increasing_sym_cands.sort(key=lambda x: (-x[0], x[1]))
        submitted = list(reducing_orders)
        for _, _, sym_inc, sym_orders in increasing_sym_cands:
            if sym_inc <= rem_gross_budget + 1e-6:
                rem_gross_budget -= sym_inc
                submitted.extend(sym_orders)

        # 2. Resolve strict trade-through fills during bar t + 1
        fill_bar = t + 1
        tlo_next = tlo_T[fill_bar]
        thi_next = thi_T[fill_bar]
        has_m30 = fill_bar + 6 < L
        has_m2m = fill_bar + 24 < L
        v_m30 = val_T[fill_bar + 6] if has_m30 else None
        mid_m30 = mid_T[fill_bar + 6] if has_m30 else None
        v_m2m = val_T[fill_bar + 24] if has_m2m else None
        mid_m2m = mid_T[fill_bar + 24] if has_m2m else None

        for s, sd, qpx in submitted:
            if sd == 1:
                tl = tlo_next[s]
                if isfinite(tl) and tl < qpx:
                    dq = clip_usd / qpx
                    fee = fee_rate * clip_usd
                    qty[s] += dq
                    cash -= (clip_usd + fee)
                    tot_fee_usd += fee
                    tot_vol_usd += clip_usd
                    n_buy_fills += 1
                    last_fill_bar[s] = fill_bar
                    sym_fills[s] = sym_fills.get(s, 0) + 1
                    if has_m30 and v_m30[s]:
                        markout_30s_sum += 1e4 * (mid_m30[s] - qpx) / qpx
                        markout_30s_cnt += 1
                    if has_m2m and v_m2m[s]:
                        markout_2m_sum += 1e4 * (mid_m2m[s] - qpx) / qpx
                        markout_2m_cnt += 1
            else:
                th = thi_next[s]
                if isfinite(th) and th > qpx:
                    dq = clip_usd / qpx
                    fee = fee_rate * clip_usd
                    qty[s] -= dq
                    cash += (clip_usd - fee)
                    tot_fee_usd += fee
                    tot_vol_usd += clip_usd
                    n_sell_fills += 1
                    last_fill_bar[s] = fill_bar
                    sym_fills[s] = sym_fills.get(s, 0) + 1
                    if has_m30 and v_m30[s]:
                        markout_30s_sum += 1e4 * (qpx - mid_m30[s]) / qpx
                        markout_30s_cnt += 1
                    if has_m2m and v_m2m[s]:
                        markout_2m_sum += 1e4 * (qpx - mid_m2m[s]) / qpx
                        markout_2m_cnt += 1

        # 3. Aggregated end-of-bar MTM equity & drawdown ONCE per bar t + 1
        v_next = val_T[fill_bar]
        m_next = mid_T[fill_bar]
        mtm_val = 0.0
        bar_gross = 0.0
        for s in range(ns):
            if v_next[s]:
                last_mid[s] = m_next[s]
            lm = last_mid[s]
            if isfinite(lm):
                nv = qty[s] * lm
                mtm_val += nv
                bar_gross += abs(nv)
        sum_gross_obs += bar_gross
        if bar_gross > max_gross_obs:
            max_gross_obs = bar_gross

        eq = cash + mtm_val
        h_idx = fill_bar // BINS_PER_HOUR
        if h_idx >= n_hours:
            h_idx = n_hours - 1
        hourly_pnl[h_idx] += (eq - prev_eq)
        prev_eq = eq
        if eq > peak:
            peak = eq
        dd = 100.0 * (peak - (eq if eq > 0.0 else 0.0)) / (peak if peak > 1.0 else 1.0)
        if dd > max_dd:
            max_dd = dd

    # 4. Liquidate remaining inventory strictly at a valid L1 quote AT OR AFTER the symbol's last fill;
    #    never liquidate retrospectively using a pre-fill quote (leave unliquidated at MTM if slice ends in outage)
    liq_fee_rate = taker_exit_fee_one_way_bps * 1e-4
    n_unliquidated_symbols = 0
    unliquidated_notional_usd = 0.0
    unliq_mtm = 0.0
    for s in range(ns):
        if abs(qty[s]) <= 1e-12:
            continue
        min_liq_bar = last_fill_bar[s] if last_fill_bar[s] >= 0 else 0
        t_liq = None
        for tc in range(L - 1, min_liq_bar - 1, -1):
            if val_T[tc][s]:
                t_liq = tc
                break
        if t_liq is None:
            n_unliquidated_symbols += 1
            if isfinite(last_mid[s]):
                nv = qty[s] * last_mid[s]
                unliq_mtm += nv
                unliquidated_notional_usd += abs(nv)
            continue
        if qty[s] > 0.0:
            ex_px = bid1_T[t_liq][s]
            proceeds = qty[s] * ex_px
            fee = liq_fee_rate * proceeds
            cash += (proceeds - fee)
            tot_fee_usd += fee
            tot_vol_usd += proceeds
        else:
            ex_px = ask1_T[t_liq][s]
            cost = (-qty[s]) * ex_px
            fee = liq_fee_rate * cost
            cash -= (cost + fee)
            tot_fee_usd += fee
            tot_vol_usd += cost
        qty[s] = 0.0

    final_eq = cash + unliq_mtm
    hourly_pnl[-1] += (final_eq - prev_eq)
    if final_eq > peak:
        peak = final_eq
    dd = 100.0 * (peak - (final_eq if final_eq > 0.0 else 0.0)) / (peak if peak > 1.0 else 1.0)
    if dd > max_dd:
        max_dd = dd

    net_pnl_usd = final_eq - start_capital
    gross_pnl_usd = net_pnl_usd + tot_fee_usd
    h_arr = np.asarray(hourly_pnl, dtype=np.float64)
    h_sd = float(np.std(h_arr))
    ann_sh = round(float(np.mean(h_arr)) / h_sd * math.sqrt(8760.0), 3) if h_sd > 1e-9 else 0.0
    n_fills = n_buy_fills + n_sell_fills
    top_s = max(sym_fills.items(), key=lambda kv: kv[1]) if sym_fills else (None, 0)
    top_name = (
        f"{SYMBOLS_36[top_s[0]] if top_s[0] < len(SYMBOLS_36) else f'SYM{top_s[0]}'}({top_s[1]}/{n_fills})"
        if top_s[0] is not None
        else None
    )
    return {
        "n_fills": n_fills,
        "n_buy_fills": n_buy_fills,
        "n_sell_fills": n_sell_fills,
        "volume_usd": round(tot_vol_usd, 2),
        "gross_pnl_usd": round(gross_pnl_usd, 3),
        "fee_usd": round(tot_fee_usd, 3),
        "net_pnl_usd": round(net_pnl_usd, 3),
        "ret_pct": round(100.0 * net_pnl_usd / start_capital, 3),
        "pnl_bps_per_vol": round(1e4 * net_pnl_usd / tot_vol_usd, 3) if tot_vol_usd > 1e-6 else 0.0,
        "gross_bps_per_vol": round(1e4 * gross_pnl_usd / tot_vol_usd, 3) if tot_vol_usd > 1e-6 else 0.0,
        "markout_30s_bps": round(markout_30s_sum / markout_30s_cnt, 3) if markout_30s_cnt else 0.0,
        "markout_2m_bps": round(markout_2m_sum / markout_2m_cnt, 3) if markout_2m_cnt else 0.0,
        "avg_gross_usd": round(sum_gross_obs / max(L - 1, 1), 2),
        "max_gross_usd_obs": round(max_gross_obs, 2),
        "n_unliquidated_symbols": n_unliquidated_symbols,
        "unliquidated_notional_usd": round(unliquidated_notional_usd, 2),
        "ann_sharpe": ann_sh,
        "max_dd_pct": round(max_dd, 3),
        "n_unique_symbols": len(sym_fills),
        "top_symbol": top_name,
    }


def select_mm_params_on_val(alpha_va, vol_va, bid1_va, ask1_va, spr_va, tr_hi_va, tr_lo_va, valid_va, is_blind: bool) -> dict:
    """Select MM quoting geometry strictly on Val (Dec 6) optimizing zero-fee PnL minus drawdown."""
    best = {"base_half_spr_bps": 2.5, "k_alpha": 0.0 if is_blind else 0.8, "pull_thr_bps": 999.0 if is_blind else 4.0}
    best_obj = -1e18
    k_grid = (0.0,) if is_blind else (0.6, 1.2)
    p_grid = (999.0,) if is_blind else (3.0, 6.0)
    for hs in (1.5, 2.5, 4.0, 6.0):
        for ka in k_grid:
            for pt in p_grid:
                sim = simulate_passive_mm(
                    alpha_va, vol_va, bid1_va, ask1_va, spr_va, tr_hi_va, tr_lo_va, valid_va,
                    maker_fee_one_way_bps=0.0, base_half_spr_bps=hs, k_alpha=ka, pull_thr_bps=pt,
                )
                obj = (sim["net_pnl_usd"] - 2.0 * sim["max_dd_pct"]) if sim["n_fills"] >= 200 else (-1e6 + sim["net_pnl_usd"])
                if obj > best_obj:
                    best_obj = obj
                    best = {
                        "base_half_spr_bps": hs, "k_alpha": ka, "pull_thr_bps": pt,
                        "val_0bp_pnl_usd": sim["net_pnl_usd"], "val_markout_30s_bps": sim["markout_30s_bps"],
                    }
    return best


def main():
    t0 = time.time()
    job = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    inp = job.get("input") or {}
    verified_panel = verify_requested_r29_digest(inp.get("datasetSnapshotDigest", ""))
    verify_days_before_sealed_holdout(MICRO_DAYS, SEALED_HOLDOUT_FROM)

    hp = inp.get("hyperparameters") or {}
    seeds = [int(x) for x in hp.get("seeds", [42, 137, 2026])]
    dl_epochs = int(hp.get("dl_epochs", 8))
    train_stride = int(hp.get("train_stride", 4))
    study_id = str(inp.get("targetVersion") or "foundry-r29-micro-mm-v1")

    assert torch.cuda.is_available(), "CUDA Tesla T4 GPU required on Colab!"
    device = torch.device("cuda")
    gpu_name = torch.cuda.get_device_name(0)
    print(f"[R29] GPU={gpu_name} seeds={seeds} epochs={dl_epochs} stride={train_stride}", flush=True)

    tok = Path(os.environ["GCS_TOKEN_FILE"]).read_text(encoding="utf-8").strip()
    data_dir = Path("/content/rsi_pipeline/data_micro")
    data_dir.mkdir(parents=True, exist_ok=True)
    panel = load_pinned_micro_panel(data_dir, tok)

    # Strict temporal splits identical to R27 (< 2026-12-08T00:00:00Z, 1h purge gaps):
    tr_lo, tr_hi = 300, 71 * BINS_PER_HOUR
    va_lo, va_hi = 72 * BINS_PER_HOUR, 95 * BINS_PER_HOUR
    te_lo, te_hi = 96 * BINS_PER_HOUR, 120 * BINS_PER_HOUR - 65

    feats = build_causal_channels_and_targets(panel, train_end=tr_hi)
    valid_y = feats["valid_bbo"] & np.isfinite(feats["y"][:, :, 0]) & np.isfinite(feats["y"][:, :, 1]) & np.isfinite(feats["y"][:, :, 3])
    va_len = va_hi - va_lo
    va_gate_rel = max(96, va_len // 2)
    va_tune_end_rel = max(48, va_gate_rel - 36)
    va_tune_hi = va_lo + va_tune_end_rel
    tr_s, tr_t = _sample_window_indices(valid_y, tr_lo, tr_hi, stride=train_stride)
    # Restrict DL checkpoint selection strictly to `[va_lo, va_tune_hi)` so `[va_lo + va_gate_rel, va_hi)` remains blind for promotion gating!
    va_s, va_t = _sample_window_indices(valid_y, va_lo, va_tune_hi, stride=train_stride)
    ns = len(SYMBOLS_36)
    print(f"[R29] Loaded cached panel in {time.time() - t0:.1f}s | train={len(tr_t):,} val_tune={len(va_t):,}", flush=True)

    # --- Arm 1: Instantaneous Ridge Control (fixed lambda=100.0 unguided reference) ---
    X_tr_lin = feats["norm_18"][tr_s, tr_t].astype(np.float64)
    Y_tr_3 = np.stack([feats["y"][tr_s, tr_t, 0], feats["y"][tr_s, tr_t, 1], feats["y"][tr_s, tr_t, 3]], axis=-1).astype(np.float64)
    mu_x = X_tr_lin.mean(axis=0, keepdims=True)
    mu_y = Y_tr_3.mean(axis=0, keepdims=True)
    Xc = X_tr_lin - mu_x
    Yc = Y_tr_3 - mu_y
    XtX = Xc.T @ Xc + 100.0 * np.eye(N_CHANNELS, dtype=np.float64)
    W_ridge = np.linalg.solve(XtX, Xc.T @ Yc).astype(np.float32)
    b_ridge = (mu_y - mu_x @ W_ridge.astype(np.float64)).reshape(-1).astype(np.float32)
    pr_ridge_va = (feats["norm_18"][:, va_lo:va_hi, :] @ W_ridge + b_ridge).astype(np.float32)
    pr_ridge_te = (feats["norm_18"][:, te_lo:te_hi, :] @ W_ridge + b_ridge).astype(np.float32)

    # --- Arm 1b: Dynamic Purged Time-Series Inner-CV Ridge (purge >= 2m = 36 bars strictly inside [tr_lo, tr_hi)) ---
    cv_ridge_29 = fit_purged_ts_cv_ridge(X_tr_lin, Y_tr_3, tr_t, purge_bars=36, fit_intercept=True)
    W_ridge_cv = np.asarray(cv_ridge_29["weights"], dtype=np.float32)
    b_ridge_cv = np.asarray(cv_ridge_29["intercept"], dtype=np.float32)
    pr_ridgecv_va = (feats["norm_18"][:, va_lo:va_hi, :] @ W_ridge_cv + b_ridge_cv).astype(np.float32)
    pr_ridgecv_te = (feats["norm_18"][:, te_lo:te_hi, :] @ W_ridge_cv + b_ridge_cv).astype(np.float32)

    # --- Arm 2: 3-Seed LightGBM (54 multi-scale features, strictly 30s + 2m + vol) ---
    X_tr_tab = feats["tab_54"][tr_s, tr_t]
    X_va_tab = feats["tab_54"][:, va_lo:va_hi, :].reshape(-1, 54)
    X_te_tab = feats["tab_54"][:, te_lo:te_hi, :].reshape(-1, 54)
    pr_lgb_va = np.zeros((ns, va_hi - va_lo, 3), np.float32)
    pr_lgb_te = np.zeros((ns, te_hi - te_lo, 3), np.float32)
    lgbm_model_strs = {}
    for sd in seeds:
        for t_i in range(3):
            mdl = lgb.LGBMRegressor(
                objective="huber", alpha=20.0 if t_i < 2 else 1.0,
                n_estimators=220, learning_rate=0.04, max_depth=5, num_leaves=31,
                min_child_samples=200, subsample=0.8, subsample_freq=1, colsample_bytree=0.75,
                reg_alpha=2.0, reg_lambda=10.0, random_state=sd + t_i * 7, verbose=-1, n_jobs=max(4, os.cpu_count() or 4),
            ).fit(X_tr_tab, Y_tr_3[:, t_i])
            pr_lgb_va[:, :, t_i] += mdl.predict(X_va_tab).reshape(ns, va_hi - va_lo) / len(seeds)
            pr_lgb_te[:, :, t_i] += mdl.predict(X_te_tab).reshape(ns, te_hi - te_lo) / len(seeds)
            lgbm_model_strs[f"s{sd}_t{t_i}"] = mdl.booster_.model_to_string()
    print(f"[R29] Trained Ridge (cv_lambdas={cv_ridge_29['selected_lambdas']}) + 3-Seed LightGBM ({time.time() - t0:.1f}s)", flush=True)

    # --- Arm 3: 3-Seed GPU MicroTransformer (30s + 2m + vol ONLY — 5m noise head removed!) ---
    pr_tfm_va = np.zeros_like(pr_lgb_va)
    pr_tfm_te = np.zeros_like(pr_lgb_te)
    tfm_state_dicts = {}
    for sd in seeds:
        mdl_tfm, vl = train_tfm_30s2m_seed(feats["norm_18"], feats["y"], tr_s, tr_t, va_s, va_t, sd, device, epochs=dl_epochs)
        pr_tfm_va += predict_tfm_30s2m_slice(mdl_tfm, feats["norm_18"], va_lo, va_hi, device) / len(seeds)
        pr_tfm_te += predict_tfm_30s2m_slice(mdl_tfm, feats["norm_18"], te_lo, te_hi, device) / len(seeds)
        tfm_state_dicts[f"tfm_s{sd}"] = {k: v.detach().cpu().numpy() for k, v in mdl_tfm.state_dict().items()}
        print(f"  MicroTransformer30s2m seed={sd} best_val_loss={vl:.4f} ({time.time() - t0:.1f}s)", flush=True)

    # --- Arm 4: Heterogeneous 50% MicroTransformer + 50% LightGBM ---
    pr_het_va = 0.50 * pr_tfm_va + 0.50 * pr_lgb_va
    pr_het_te = 0.50 * pr_tfm_te + 0.50 * pr_lgb_te

    # --- Arm 0: Blind Avellaneda-Stoikov MM baseline (zero alpha, uses purged-CV Ridge vol forecast) ---
    pr_blind_va = np.stack([np.zeros_like(pr_ridgecv_va[:, :, 0]), np.zeros_like(pr_ridgecv_va[:, :, 1]), pr_ridgecv_va[:, :, 2]], axis=-1)
    pr_blind_te = np.stack([np.zeros_like(pr_ridgecv_te[:, :, 0]), np.zeros_like(pr_ridgecv_te[:, :, 1]), pr_ridgecv_te[:, :, 2]], axis=-1)

    arms_spec = [
        ("arm0_blind_as_mm", pr_blind_va, pr_blind_te, True),
        ("arm1_ridge_skew_mm", pr_ridge_va, pr_ridge_te, False),
        ("arm1b_purged_cv_ridge_skew_mm", pr_ridgecv_va, pr_ridgecv_te, False),
        ("arm2_lgbm_skew_mm", pr_lgb_va, pr_lgb_te, False),
        ("arm3_micro_transformer_skew_mm", pr_tfm_va, pr_tfm_te, False),
        ("arm4_hetero_tfm_lgbm_skew_mm", pr_het_va, pr_het_te, False),
    ]
    arm_families = {
        "arm0_blind_as_mm": "blind_avellaneda_stoikov_mm",
        "arm1_ridge_skew_mm": "ridge_fixed_l2_mm",
        "arm1b_purged_cv_ridge_skew_mm": "ridge_purged_inner_cv_mm",
        "arm2_lgbm_skew_mm": "lightgbm_3seed_mm",
        "arm3_micro_transformer_skew_mm": "micro_transformer_30s2m_3seed_mm",
        "arm4_hetero_tfm_lgbm_skew_mm": "hetero_tfm_lgbm_mm",
    }

    fee_tiers = (
        ("mm_rebate_m0p5bp", -0.5),
        ("zero_fee_0bp", 0.0),
        ("vip3_maker_1bp", 1.0),
        ("vip0_maker_2bp", 2.0),
    )

    va_valid = valid_y[:, va_lo:va_hi]
    te_valid = valid_y[:, te_lo:te_hi]
    results = {}
    candidate_evaluations = {}

    for nm, p_va, p_te, is_blind in arms_spec:
        ic_te = {
            "30s": compute_ic_metrics(p_te[:, :, 0], feats["y"][:, te_lo:te_hi, 0], te_valid),
            "2m": compute_ic_metrics(p_te[:, :, 1], feats["y"][:, te_lo:te_hi, 1], te_valid),
        }
        al_va = 0.60 * p_va[:, :, 0] + 0.40 * p_va[:, :, 1]
        al_te = 0.60 * p_te[:, :, 0] + 0.40 * p_te[:, :, 1]
        vol_va = np.expm1(np.clip(p_va[:, :, 2], 0.0, 6.0))
        vol_te = np.expm1(np.clip(p_te[:, :, 2], 0.0, 6.0))

        # Tune MM geometry strictly on [0, va_tune_end_rel) of VAL; evaluate promotion gate on disjoint [va_gate_rel, va_len)!
        cfg = select_mm_params_on_val(
            al_va[:, :va_tune_end_rel], vol_va[:, :va_tune_end_rel],
            feats["bid1"][:, va_lo : va_lo + va_tune_end_rel], feats["ask1"][:, va_lo : va_lo + va_tune_end_rel],
            feats["spread_bps"][:, va_lo : va_lo + va_tune_end_rel], feats["tr_hi"][:, va_lo : va_lo + va_tune_end_rel],
            feats["tr_lo"][:, va_lo : va_lo + va_tune_end_rel], feats["valid_bbo"][:, va_lo : va_lo + va_tune_end_rel],
            is_blind=is_blind,
        )
        val_gate_vip0_maker = simulate_passive_mm(
            al_va[:, va_gate_rel:], vol_va[:, va_gate_rel:],
            feats["bid1"][:, va_lo + va_gate_rel : va_hi], feats["ask1"][:, va_lo + va_gate_rel : va_hi],
            feats["spread_bps"][:, va_lo + va_gate_rel : va_hi], feats["tr_hi"][:, va_lo + va_gate_rel : va_hi],
            feats["tr_lo"][:, va_lo + va_gate_rel : va_hi], feats["valid_bbo"][:, va_lo + va_gate_rel : va_hi],
            maker_fee_one_way_bps=2.0,
            base_half_spr_bps=cfg["base_half_spr_bps"],
            k_alpha=cfg["k_alpha"],
            pull_thr_bps=cfg["pull_thr_bps"],
        )

        te_tiers_val_cfg = {}
        te_tiers_matched = {}
        for t_nm, f_1w in fee_tiers:
            te_tiers_val_cfg[t_nm] = simulate_passive_mm(
                al_te, vol_te,
                feats["bid1"][:, te_lo:te_hi], feats["ask1"][:, te_lo:te_hi], feats["spread_bps"][:, te_lo:te_hi],
                feats["tr_hi"][:, te_lo:te_hi], feats["tr_lo"][:, te_lo:te_hi], feats["valid_bbo"][:, te_lo:te_hi],
                maker_fee_one_way_bps=f_1w,
                base_half_spr_bps=cfg["base_half_spr_bps"],
                k_alpha=cfg["k_alpha"],
                pull_thr_bps=cfg["pull_thr_bps"],
            )
            te_tiers_matched[t_nm] = simulate_passive_mm(
                al_te, vol_te,
                feats["bid1"][:, te_lo:te_hi], feats["ask1"][:, te_lo:te_hi], feats["spread_bps"][:, te_lo:te_hi],
                feats["tr_hi"][:, te_lo:te_hi], feats["tr_lo"][:, te_lo:te_hi], feats["valid_bbo"][:, te_lo:te_hi],
                maker_fee_one_way_bps=f_1w,
                base_half_spr_bps=2.5,
                k_alpha=0.0 if is_blind else 1.0,
                pull_thr_bps=999.0 if is_blind else 4.0,
            )

        results[nm] = {
            "blind_dec7_ic": ic_te,
            "val_selected_mm_cfg": cfg,
            "val_gate_vip0_maker_2bp": val_gate_vip0_maker,
            "blind_dec7_val_cfg": te_tiers_val_cfg,
            "blind_dec7_matched_spr2p5": te_tiers_matched,
        }
        m2_te = te_tiers_val_cfg["vip0_maker_2bp"]
        candidate_evaluations[nm] = {
            "model_family": arm_families[nm],
            "val_gate_metrics": {
                "ret_pct": float(val_gate_vip0_maker["ret_pct"]),
                "max_dd_pct": float(val_gate_vip0_maker["max_dd_pct"]),
                "n_trades": int(val_gate_vip0_maker["n_fills"]),
                "sharpe": float(val_gate_vip0_maker["ann_sharpe"]),
            },
            "blind_oos_metrics": {
                "ret_pct": float(m2_te["ret_pct"]),
                "max_dd_pct": float(m2_te["max_dd_pct"]),
                "n_trades": int(m2_te["n_fills"]),
                "sharpe": float(m2_te["ann_sharpe"]),
            },
            "execution_policy": dict(cfg),
        }
        m0 = te_tiers_matched["zero_fee_0bp"]
        mr = te_tiers_matched["mm_rebate_m0p5bp"]
        m2 = te_tiers_matched["vip0_maker_2bp"]
        print(
            f"  [{nm:31s}] Dec7 IC(30s/2m)=({ic_te['30s']['rank_ic']:+.4f}/{ic_te['2m']['rank_ic']:+.4f}) | "
            f"Matched(2.5bp) fills={m0['n_fills']:5d} mk30s={m0['markout_30s_bps']:+.2f}bp mk2m={m0['markout_2m_bps']:+.2f}bp | "
            f"Reb-0.5={mr['ret_pct']:+.2f}% 0bp={m0['ret_pct']:+.2f}%(Sh={m0['ann_sharpe']:+.1f}) VIP0+2={m2['ret_pct']:+.2f}%",
            flush=True,
        )

    # Export consistent winning-model PolicyBundleV1 (or fail-closed NO_PROMOTION when no arm clears net-of-cost val gate)
    bdir = Path("/content/shadow_bundle_r29")
    if bdir.exists():
        shutil.rmtree(bdir)
    bdir.mkdir(parents=True, exist_ok=True)
    seed_arr = np.array(seeds, np.int32)

    def _materialize_r29_arm(arm_name: str) -> dict:
        written = {}
        norm_path = bdir / "r29_norm_stats.npz"
        if not norm_path.exists():
            np.savez_compressed(norm_path, norm_mu=feats["norm_mu"], norm_sd=feats["norm_sd"])
        written[norm_path.name] = {"sha256": sha256_file(norm_path), "bytes": norm_path.stat().st_size}
        if arm_name in ("arm0_blind_as_mm", "arm1_ridge_skew_mm", "arm1b_purged_cv_ridge_skew_mm"):
            use_cv = arm_name != "arm1_ridge_skew_mm"
            w_m = W_ridge_cv if use_cv else W_ridge
            b_m = b_ridge_cv if use_cv else b_ridge
            lams = cv_ridge_29["selected_lambdas"] if use_cv else [100.0, 100.0, 100.0]
            fp = bdir / f"r29_{arm_name}.npz"
            np.savez_compressed(fp, weights=w_m, intercept=b_m, selected_lambdas=np.asarray(lams, np.float64), zero_alpha=(arm_name == "arm0_blind_as_mm"))
            written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name == "arm2_lgbm_skew_mm":
            fp = bdir / "r29_arm2_lgbm_30s2m_3seed.json"
            fp.write_text(json.dumps({"seeds": list(seeds), "models": lgbm_model_strs}, sort_keys=True) + "\n")
            written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name == "arm3_micro_transformer_skew_mm":
            fp = bdir / "r29_micro_transformer_30s2m_3seed.npz"
            flat_tfm = {f"{k}_{pk.replace('.', '_')}": v for k, sd_d in tfm_state_dicts.items() for pk, v in sd_d.items()}
            np.savez_compressed(fp, seeds=seed_arr, **flat_tfm)
            written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name == "arm4_hetero_tfm_lgbm_skew_mm":
            for sub in ("arm2_lgbm_skew_mm", "arm3_micro_transformer_skew_mm"):
                written.update(_materialize_r29_arm(sub))
        return written

    r29_feature_spec = {"feature_version": "r29_micro_mm_18ch_54tab_v2", "n_channels": N_CHANNELS, "seq_len": SEQ_LEN, "bin_ms": BIN_MS}
    r29_cost_model = {"venue": "bybit", "market": "linear", "primary_gate_tier": "vip0_maker_2bp_one_way", "maker_fee_one_way_bps": 2.0, "taker_exit_fee_one_way_bps": 5.5}
    r29_risk_spec = {"max_val_dd_pct_gate": 15.0, "min_val_trades": 5}
    probe_29 = {nm: {"available": {"present": True}} for nm in candidate_evaluations}
    pre_29 = build_general_policy_bundle_v1(
        study_id=study_id,
        dataset_snapshot_digest=verified_panel,
        sealed_holdout_from=SEALED_HOLDOUT_FROM,
        data_window=[MICRO_DAYS[0], MICRO_DAYS[-1]],
        symbols=SYMBOLS_36,
        selection_basis="purged_validation_vip0_maker_2bp",
        cost_model=r29_cost_model,
        risk_constraints=r29_risk_spec,
        feature_spec=r29_feature_spec,
        candidate_evaluations=candidate_evaluations,
        artifact_files_by_arm=probe_29,
    )
    mat_29 = {}
    if pre_29["promotable"] and pre_29["winning_arm"]:
        mat_29[pre_29["winning_arm"]] = _materialize_r29_arm(pre_29["winning_arm"])
    policy_bundle = build_general_policy_bundle_v1(
        study_id=study_id,
        dataset_snapshot_digest=verified_panel,
        sealed_holdout_from=SEALED_HOLDOUT_FROM,
        data_window=[MICRO_DAYS[0], MICRO_DAYS[-1]],
        symbols=SYMBOLS_36,
        selection_basis="purged_validation_vip0_maker_2bp",
        cost_model=r29_cost_model,
        risk_constraints=r29_risk_spec,
        feature_spec=r29_feature_spec,
        candidate_evaluations=candidate_evaluations,
        artifact_files_by_arm=mat_29,
    )
    pb_path = bdir / "policy_bundle_v1.json"
    pb_path.write_text(json.dumps(policy_bundle, indent=2, sort_keys=True) + "\n")
    all_files = {
        pb_path.name: {"sha256": sha256_file(pb_path), "bytes": pb_path.stat().st_size},
        **policy_bundle["winning_artifact_files"],
    }
    manifest = {
        "schema_version": "monday.shadow_bundle_r29_micro_mm_manifest.v2",
        "study_id": study_id,
        "model_id": f"r29_{policy_bundle['winning_arm']}" if policy_bundle["promotable"] else "NO_PROMOTION",
        "promotion_status": policy_bundle["promotion_status"],
        "promotable": policy_bundle["promotable"],
        "winning_arm": policy_bundle["winning_arm"],
        "model_family": policy_bundle["model_family"],
        "policy_bundle_sha256": policy_bundle["policy_bundle_sha256"],
        "dataset_snapshot_digest": verified_panel,
        "sealed_holdout_from": SEALED_HOLDOUT_FROM,
        "days": list(MICRO_DAYS),
        "bin_ms": BIN_MS,
        "seq_len": SEQ_LEN,
        "n_channels": N_CHANNELS,
        "symbols": SYMBOLS_36,
        "seeds": seeds,
        "ridge_cv_selected_lambdas": cv_ridge_29["selected_lambdas"],
        "verified": True,
        "files": all_files,
    }
    man_path = bdir / "shadow_manifest_r29.json"
    man_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    tar_path = Path("/content/shadow_bundle_r29.tar.gz")
    with tarfile.open(tar_path, "w:gz") as tf:
        tf.add(bdir, arcname="shadow_bundle_r29")
    tar_sha = sha256_file(tar_path)

    out = {
        "workerMode": "monday_micro_mm_v1",
        "datasetSnapshotDigest": verified_panel,
        "sealedHoldoutFrom": SEALED_HOLDOUT_FROM,
        "gpuDevice": gpu_name,
        "torchVersion": torch.__version__,
        "cudaVersion": torch.version.cuda,
        "days": list(MICRO_DAYS),
        "binMs": BIN_MS,
        "trainSamples": int(len(tr_t)),
        "valSamples": int(len(va_t)),
        "ridgeCvSelectedLambdas": cv_ridge_29["selected_lambdas"],
        "promotionStatus": policy_bundle["promotion_status"],
        "promotable": policy_bundle["promotable"],
        "winningArm": policy_bundle["winning_arm"],
        "policyBundleSha256": policy_bundle["policy_bundle_sha256"],
        "manifestSha256": sha256_file(man_path),
        "bundleTarSha256": tar_sha,
        "bundleTarBytes": tar_path.stat().st_size,
        "arms": results,
        "elapsedSec": round(time.time() - t0, 2),
    }
    Path("/content/aip_job_output.json").write_text(json.dumps(out, indent=2, sort_keys=True) + "\n")
    print(f"FOUNDRY_R29_MICRO_MM_OK {gpu_name} sha={tar_sha[:16]} elapsed={out['elapsedSec']}s", flush=True)


if __name__ == "__main__":
    main()
