#!/usr/bin/env python3
"""RSI-R30 Phase 1A: Zero-Fit Order-Flow Persistence x Liquidity Collapse Structural Audit.

Strictly causal, zero fitted parameters, operating ONLY on the authorized development split
(`train`: 2026-12-03..2026-12-05, or optionally `val`: 2026-12-06 with 1h purge) of the pinned
immutable venue-separated, sign-verified 5-day 5-second multi-exchange panel
(`bybit_bn_micro_ofp_l2_5s_5d_36sym_v1.npz`,
SHA-256 = c1d30bc2af94beebe7b6552ec8ea7aac076adc6bdc88863189957a08c2111208).
NEVER touches blind inner_dev (Dec 7) or sealed holdout (>= 2026-12-08T00:00:00Z).

Measures:
  1. Order-flow persistence physics (sign/imbalance AC, Hurst/variance-ratio, run-length hazard,
     non-overlapping window flow->flow vs flow->same_ret vs flow->next_ret correlations).
  2. Non-overlapping event-triggered conditional forward returns (30s, 2m, 5m, 15m, 30m, 60m)
     and MFE/MAE across pre-declared zero-fit microstructure regimes:
       - H0: Pure persistent taker flow (no liquidity filter)
       - H1: Order-flow innovation spike (fast flow minus slow expected flow)
       - H2: Persistent flow x Kyle's Lambda expansion + spread widening (liquidity withdrawal)
       - H3: Persistent flow x forced liquidation surge + OI drop (forced inelastic cascade)
       - H4: Cross-venue resonance (Bybit + Binance persistent flow + Binance lead + liquidity thinning)
       - H5: Extreme cascade (H2 + H3 + H4 combined)
       - H6: Exhaustion / deceleration after large 15m move (testing continuation vs fade boundary)
     Evaluated separately for ALL, SELL-ONLY (short cascades), and BUY-ONLY (short squeezes),
     including real L1 spread, VIP0 Taker (11bp RT), VIP0 Maker-Taker (7.5bp RT), and Ex-Top2 symbols.
"""
import argparse
import hashlib
import json
import math
from pathlib import Path

import numpy as np

PINNED_PANEL_SHA256 = "c1d30bc2af94beebe7b6552ec8ea7aac076adc6bdc88863189957a08c2111208"
SYMBOLS_36 = [
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT", "AVAXUSDT",
    "SUIUSDT", "LINKUSDT", "LTCUSDT", "BCHUSDT", "NEARUSDT", "UNIUSDT", "AAVEUSDT", "TAOUSDT",
    "HYPEUSDT", "ENAUSDT", "WLDUSDT", "XMRUSDT", "ZECUSDT", "1000PEPEUSDT", "ARBUSDT", "INJUSDT",
    "TRUMPUSDT", "FARTCOINUSDT", "PENGUUSDT", "MEMEUSDT", "STRKUSDT", "ONDOUSDT", "TIAUSDT",
    "ETHFIUSDT", "OPUSDT", "APTUSDT", "JUPUSDT", "WIFUSDT",
]
BIN_MS = 5000
BARS_PER_HOUR = 720
BARS_PER_DAY = 17280
# Strictly separated splits on 5-day panel (2026-12-03..2026-12-07):
#   train:     bars [360, 51840)  = Dec 03 00:30Z .. Dec 05 23:59:55Z (warmup 30m)
#   val:       bars [52560, 69120) = Dec 06 01:00Z .. Dec 06 23:59:55Z (1h purge)
#   inner_dev: bars [69840, 86400) = Dec 07 01:00Z .. Dec 07 23:59:55Z (FORBIDDEN in zero-fit)
ALLOWED_SPLITS = {
    "train": (360, 3 * BARS_PER_DAY),
    "val": (3 * BARS_PER_DAY + BARS_PER_HOUR, 4 * BARS_PER_DAY),
}
HORIZONS = [
    ("30s", 6),
    ("2m", 24),
    ("5m", 60),
    ("15m", 180),
    ("30m", 360),
    ("60m", 720),
]


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def causal_ema_2d(x: np.ndarray, tau_bars: float) -> np.ndarray:
    """Strictly causal exponential moving average with decay exp(-1/tau_bars)."""
    ns, nb = x.shape
    alpha = 1.0 - math.exp(-1.0 / float(tau_bars))
    out = np.empty((ns, nb), dtype=np.float64)
    out[:, 0] = x[:, 0]
    for t in range(1, nb):
        out[:, t] = (1.0 - alpha) * out[:, t - 1] + alpha * x[:, t]
    return out


def causal_rolling_sum_2d(x: np.ndarray, w: int) -> np.ndarray:
    ns, nb = x.shape
    cs = np.concatenate([np.zeros((ns, 1), dtype=np.float64), np.cumsum(x, axis=1)], axis=1)
    out = np.zeros((ns, nb), dtype=np.float64)
    out[:, w - 1:] = cs[:, w:] - cs[:, :nb - w + 1]
    for t in range(min(w - 1, nb)):
        out[:, t] = cs[:, t + 1]
    return out


def causal_rolling_mean_2d(x: np.ndarray, w: int) -> np.ndarray:
    nb = x.shape[1]
    denom = np.minimum(np.arange(1, nb + 1, dtype=np.float64), float(w))[None, :]
    return causal_rolling_sum_2d(x, w) / denom


def causal_run_length_signed(x: np.ndarray, thr: float = 0.15) -> np.ndarray:
    """Strictly causal consecutive same-sign streak length (+L for buy streak, -L for sell streak)."""
    ns, nb = x.shape
    out = np.zeros((ns, nb), dtype=np.int32)
    cur = np.zeros(ns, dtype=np.int32)
    for t in range(nb):
        v = x[:, t]
        pos = v > thr
        neg = v < -thr
        nxt = np.zeros(ns, dtype=np.int32)
        nxt[pos] = np.where(cur[pos] > 0, cur[pos] + 1, 1)
        nxt[neg] = np.where(cur[neg] < 0, cur[neg] - 1, -1)
        cur = nxt
        out[:, t] = cur
    return out


def compute_persistence_physics(panel: dict, lo: int, hi: int) -> dict:
    """Replicate video BV1ngCQzzE2P persistence diagnostics on 36 perpetuals (train split)."""
    bid1 = panel["bb_bid1"][:, lo:hi].astype(np.float64)
    ask1 = panel["bb_ask1"][:, lo:hi].astype(np.float64)
    mid = 0.5 * (bid1 + ask1)
    valid = np.isfinite(mid) & (mid > 0) & (ask1 >= bid1)
    ret_5s = np.zeros_like(mid)
    vm = valid[:, 1:] & valid[:, :-1]
    ret_5s[:, 1:] = np.where(vm, 1e4 * np.log(np.maximum(mid[:, 1:], 1e-12) / np.maximum(mid[:, :-1], 1e-12)), 0.0)

    bu = panel["bb_buy_usd"][:, lo:hi].astype(np.float64)
    su = panel["bb_sell_usd"][:, lo:hi].astype(np.float64)
    tot = bu + su
    timb = np.where(tot > 0, (bu - su) / np.maximum(tot, 1e-12), 0.0)
    sign_flow = np.sign(bu - su)

    bnb = panel["bn_buy_usd"][:, lo:hi].astype(np.float64)
    bns = panel["bn_sell_usd"][:, lo:hi].astype(np.float64)
    bn_tot = bnb + bns
    bn_timb = np.where(bn_tot > 0, (bnb - bns) / np.maximum(bn_tot, 1e-12), 0.0)
    bn_sign = np.sign(bnb - bns)

    lags = [1, 2, 3, 6, 12, 36, 60, 120]

    def ac_summary(arr):
        res = {}
        for lag in lags:
            vals = []
            for s in range(arr.shape[0]):
                a = arr[s, :-lag]
                b = arr[s, lag:]
                am = a - a.mean()
                bm = b - b.mean()
                den = math.sqrt(float((am @ am) * (bm @ bm)))
                if den > 1e-12:
                    vals.append(float((am @ bm) / den))
            res[f"lag_{lag}({lag*5}s)"] = {
                "median": round(float(np.median(vals)), 4),
                "btc": round(vals[0], 4),
                "sol": round(vals[2], 4),
            }
        return res

    # Variance-ratio & implied Hurst on sign_flow and mid return
    vr_summary = {}
    for N in [12, 60, 180, 360]:
        vrs_flow, vrs_ret, h_flow = [], [], []
        for s in range(sign_flow.shape[0]):
            sf = sign_flow[s] - sign_flow[s].mean()
            v1 = float(np.var(sf))
            if v1 > 1e-12:
                # Non-overlapping blocks of length N
                m = (len(sf) // N) * N
                blk = sf[:m].reshape(-1, N).sum(axis=1)
                vr = float(np.var(blk) / (N * v1))
                vrs_flow.append(vr)
                if vr > 0:
                    h_flow.append(0.5 + math.log(vr) / (2.0 * math.log(N)))
            rf = ret_5s[s]
            vr1 = float(np.var(rf))
            if vr1 > 1e-12:
                m = (len(rf) // N) * N
                blk = rf[:m].reshape(-1, N).sum(axis=1)
                vrs_ret.append(float(np.var(blk) / (N * vr1)))
        vr_summary[f"N_{N}({N*5}s)"] = {
            "flow_vr_median": round(float(np.median(vrs_flow)), 3),
            "flow_hurst_median": round(float(np.median(h_flow)), 3),
            "price_vr_median": round(float(np.median(vrs_ret)), 3),
        }

    # Non-overlapping window correlations: flow_t vs flow_{t+1}, flow_t vs ret_t, flow_t vs ret_{t+1}
    win_corrs = {}
    for wname, w in [("1m", 12), ("5m", 60), ("15m", 180), ("30m", 360)]:
        ff, fr_same, fr_next = [], [], []
        for s in range(sign_flow.shape[0]):
            m = (sign_flow.shape[1] // w) * w
            # Net normalized order flow per window (sum of signed imbalance)
            f_blk = timb[s, :m].reshape(-1, w).mean(axis=1)
            r_blk = ret_5s[s, :m].reshape(-1, w).sum(axis=1)
            if len(f_blk) < 10:
                continue
            c_ff = np.corrcoef(f_blk[:-1], f_blk[1:])[0, 1]
            c_same = np.corrcoef(f_blk, r_blk)[0, 1]
            c_next = np.corrcoef(f_blk[:-1], r_blk[1:])[0, 1]
            if np.isfinite(c_ff):
                ff.append(float(c_ff))
            if np.isfinite(c_same):
                fr_same.append(float(c_same))
            if np.isfinite(c_next):
                fr_next.append(float(c_next))
        win_corrs[wname] = {
            "corr_flow_next_flow_med": round(float(np.median(ff)), 4),
            "corr_flow_same_ret_med": round(float(np.median(fr_same)), 4),
            "corr_flow_next_ret_med": round(float(np.median(fr_next)), 4),
            "corr_flow_next_ret_p90": round(float(np.quantile(fr_next, 0.90)), 4),
        }

    # Discrete hazard rate h(L) of consecutive same-sign 5s taker bars (|timb| > 0.20)
    run_lengths = []
    for s in range(timb.shape[0]):
        sgn = np.where(timb[s] > 0.20, 1, np.where(timb[s] < -0.20, -1, 0))
        cur_s, cur_l = 0, 0
        for v in sgn:
            if v != 0 and v == cur_s:
                cur_l += 1
            else:
                if cur_l > 0:
                    run_lengths.append(cur_l)
                cur_s = v
                cur_l = 1 if v != 0 else 0
        if cur_l > 0:
            run_lengths.append(cur_l)
    rl = np.array(run_lengths, dtype=np.int32)
    hazard = {}
    for L in [1, 2, 3, 6, 12, 24]:
        at_least = int(np.sum(rl >= L))
        exact = int(np.sum(rl == L))
        hazard[f"L_{L}({L*5}s)"] = {
            "count_ge_L": at_least,
            "hazard_end_at_L": round(exact / at_least, 4) if at_least > 0 else None,
        }

    return {
        "bybit_sign_ac": ac_summary(sign_flow),
        "binance_sign_ac": ac_summary(bn_sign),
        "bybit_imbalance_ac": ac_summary(timb),
        "price_5s_ret_ac": ac_summary(ret_5s),
        "variance_ratio_and_hurst": vr_summary,
        "non_overlapping_window_corrs": win_corrs,
        "run_length_hazard": hazard,
    }


def evaluate_event_regime(
    trigger_dir: np.ndarray,  # (ns, nb) int8 in {-1, 0, +1}
    mid: np.ndarray,
    spread_bps: np.ndarray,
    valid_bbo: np.ndarray,
    lo: int,
    hi: int,
    side_filter: str = "all",  # "all", "sell", "buy"
) -> dict:
    """Strictly non-overlapping (per-symbol cooldown = horizon) zero-fit conditional audit."""
    ns = mid.shape[0]
    out = {}
    for h_name, h_bars in HORIZONS:
        gross_list = []
        net11_list = []
        net7p5_list = []
        mfe_list = []
        mae_list = []
        spr_list = []
        sym_ids = []
        # Ensure label matures strictly before `hi`
        t_max = hi - h_bars
        for s in range(ns):
            t = lo
            while t < t_max:
                d = int(trigger_dir[s, t])
                if d == 0:
                    t += 1
                    continue
                if side_filter == "sell" and d != -1:
                    t += 1
                    continue
                if side_filter == "buy" and d != 1:
                    t += 1
                    continue
                if not (valid_bbo[s, t] and valid_bbo[s, t + h_bars]):
                    t += 1
                    continue
                p0 = float(mid[s, t])
                p1 = float(mid[s, t + h_bars])
                spr = float(spread_bps[s, t])
                if not (np.isfinite(p0) and np.isfinite(p1) and p0 > 0 and np.isfinite(spr)):
                    t += 1
                    continue
                # Signed continuation return in direction `d`
                path_rets = d * 1e4 * (mid[s, t + 1:t + h_bars + 1] - p0) / p0
                gross = float(d * 1e4 * (p1 - p0) / p0)
                if not np.isfinite(gross):
                    t += 1
                    continue
                mfe = float(np.nanmax(path_rets)) if np.any(np.isfinite(path_rets)) else gross
                mae = float(np.nanmin(path_rets)) if np.any(np.isfinite(path_rets)) else gross
                # Taker-Taker entry + exit pays full spread (half in + half out) + 11bp VIP0 fee
                spr_exit = float(spread_bps[s, t + h_bars]) if np.isfinite(spread_bps[s, t + h_bars]) else spr
                eff_spr = 0.5 * (spr + spr_exit)
                net11 = gross - eff_spr - 11.0
                net7p5 = gross - 0.5 * spr_exit - 7.5
                gross_list.append(gross)
                net11_list.append(net11)
                net7p5_list.append(net7p5)
                mfe_list.append(mfe)
                mae_list.append(mae)
                spr_list.append(eff_spr)
                sym_ids.append(s)
                # Strict non-overlapping jump by full horizon
                t += h_bars

        n = len(gross_list)
        if n == 0:
            out[h_name] = {"n": 0}
            continue
        g = np.array(gross_list, dtype=np.float64)
        n11 = np.array(net11_list, dtype=np.float64)
        n75 = np.array(net7p5_list, dtype=np.float64)
        mfe_a = np.array(mfe_list, dtype=np.float64)
        mae_a = np.array(mae_list, dtype=np.float64)
        sym_a = np.array(sym_ids, dtype=np.int32)
        uniq, cnts = np.unique(sym_a, return_counts=True)
        order = np.argsort(-cnts)
        top2 = set(uniq[order[:2]].tolist()) if len(uniq) > 2 else set()
        ex_mask = np.array([si not in top2 for si in sym_a], dtype=np.bool_)
        ex_gross = float(g[ex_mask].mean()) if np.any(ex_mask) else None
        ex_net11 = float(n11[ex_mask].mean()) if np.any(ex_mask) else None
        t_stat = float(g.mean() / (g.std(ddof=1) / math.sqrt(n))) if n > 1 and g.std(ddof=1) > 1e-12 else 0.0
        out[h_name] = {
            "n": n,
            "n_syms": int(len(uniq)),
            "top_sym": f"{SYMBOLS_36[int(uniq[order[0]])]}({int(cnts[order[0]])}/{n})",
            "mean_gross_bps": round(float(g.mean()), 2),
            "median_gross_bps": round(float(np.median(g)), 2),
            "p75_gross_bps": round(float(np.quantile(g, 0.75)), 2),
            "p90_gross_bps": round(float(np.quantile(g, 0.90)), 2),
            "t_stat_gross": round(t_stat, 2),
            "hit_rate": round(float(np.mean(g > 0)), 4),
            "mean_spread_bps": round(float(np.mean(spr_list)), 2),
            "net_taker_11bp": round(float(n11.mean()), 2),
            "net_maker_taker_7p5bp": round(float(n75.mean()), 2),
            "ex_top2_gross_bps": round(ex_gross, 2) if ex_gross is not None else None,
            "ex_top2_net11_bps": round(ex_net11, 2) if ex_net11 is not None else None,
            "mean_mfe_bps": round(float(mfe_a.mean()), 2),
            "mean_mae_bps": round(float(mae_a.mean()), 2),
            "pct_mfe_ge_30bp": round(float(np.mean(mfe_a >= 30.0)), 4),
            "pct_mfe_ge_50bp": round(float(np.mean(mfe_a >= 50.0)), 4),
        }
    return out


def run_zero_fit_audit(panel_path: Path, split: str) -> dict:
    if split not in ALLOWED_SPLITS:
        raise ValueError(f"Split {split!r} is forbidden for zero-fit audit (allowed: {sorted(ALLOWED_SPLITS)})")
    got_sha = sha256_file(panel_path)
    if got_sha != PINNED_PANEL_SHA256:
        raise ValueError(f"Panel SHA mismatch: {got_sha} != {PINNED_PANEL_SHA256}")

    z = np.load(panel_path, allow_pickle=False)
    panel = {k: z[k] for k in z.files}
    lo, hi = ALLOWED_SPLITS[split]

    # Build strictly causal features across [0 .. hi) only — zero access to anything >= hi!
    bid1 = panel["bb_bid1"][:, :hi].astype(np.float64)
    ask1 = panel["bb_ask1"][:, :hi].astype(np.float64)
    bid1_sz = np.nan_to_num(panel["bb_bid1_sz"][:, :hi].astype(np.float64), nan=0.0)
    ask1_sz = np.nan_to_num(panel["bb_ask1_sz"][:, :hi].astype(np.float64), nan=0.0)
    valid_bbo = np.isfinite(bid1) & np.isfinite(ask1) & (bid1 > 0) & (ask1 >= bid1)
    mid = np.where(valid_bbo, 0.5 * (bid1 + ask1), np.nan)
    spread_bps = np.where(valid_bbo, np.clip(1e4 * (ask1 - bid1) / np.maximum(mid, 1e-12), 0.0, 200.0), np.nan)

    ns, nb = mid.shape
    ret_5s = np.zeros((ns, nb), dtype=np.float64)
    vm = valid_bbo[:, 1:] & valid_bbo[:, :-1]
    ret_5s[:, 1:] = np.where(vm, np.clip(1e4 * np.log(np.maximum(mid[:, 1:], 1e-12) / np.maximum(mid[:, :-1], 1e-12)), -500.0, 500.0), 0.0)

    # Taker flow (Bybit + Binance)
    bb_b = panel["bb_buy_usd"][:, :hi].astype(np.float64)
    bb_s = panel["bb_sell_usd"][:, :hi].astype(np.float64)
    bb_tot = bb_b + bb_s
    bb_timb = np.where(bb_tot > 0, (bb_b - bb_s) / np.maximum(bb_tot, 1e-12), 0.0)
    bb_net = bb_b - bb_s

    bn_b = panel["bn_buy_usd"][:, :hi].astype(np.float64)
    bn_s = panel["bn_sell_usd"][:, :hi].astype(np.float64)
    bn_tot = bn_b + bn_s
    bn_timb = np.where(bn_tot > 0, (bn_b - bn_s) / np.maximum(bn_tot, 1e-12), 0.0)
    bn_net = bn_b - bn_s
    bn_px = panel["bn_last"][:, :hi].astype(np.float64)
    bn_basis = np.where(valid_bbo & np.isfinite(bn_px) & (bn_px > 0), np.clip(1e4 * (bn_px - mid) / np.maximum(mid, 1e-12), -150.0, 150.0), 0.0)

    # Combined multi-venue signed imbalance & USD volume
    comb_tot = bb_tot + bn_tot
    comb_timb = np.where(comb_tot > 0, (bb_net + bn_net) / np.maximum(comb_tot, 1e-12), 0.0)

    # Multi-scale exponential decay bank (video BV1ngCQzzE2P recursive O(1) kernel)
    ema_15s = causal_ema_2d(comb_timb, 3.0)
    ema_60s = causal_ema_2d(comb_timb, 12.0)
    ema_300s = causal_ema_2d(comb_timb, 60.0)
    ema_900s = causal_ema_2d(comb_timb, 180.0)
    # Order-flow innovation: sudden surge above slow persistent drift
    innov_60s = ema_60s - ema_900s

    # Persistence streak (consecutive 5s bars of same-sign multi-venue taker imbalance > 0.25)
    run_len = causal_run_length_signed(comb_timb, thr=0.25)

    # Kyle's Lambda proxy: 60s cumulative |return| per log-volume, normalized by trailing 6h mean
    abs_ret_60s = causal_rolling_sum_2d(np.abs(ret_5s), 12)
    log_vol_60s = np.log1p(causal_rolling_sum_2d(comb_tot, 12))
    kyle_lam = abs_ret_60s / np.maximum(log_vol_60s, 1.0)
    kyle_lam_base = causal_rolling_mean_2d(kyle_lam, 720 * 3)  # 3h causal baseline
    kyle_ratio = kyle_lam / np.maximum(kyle_lam_base, 1e-6)

    # Spread expansion & opposing L1 depth thinning
    spr_clean = np.nan_to_num(spread_bps, nan=5.0)
    spr_base = causal_rolling_mean_2d(spr_clean, 720 * 3)
    spr_ratio = spr_clean / np.maximum(spr_base, 0.25)

    bid1_usd = np.where(valid_bbo, bid1 * bid1_sz, 0.0)
    ask1_usd = np.where(valid_bbo, ask1 * ask1_sz, 0.0)
    bid1_base = causal_rolling_mean_2d(bid1_usd, 720)
    ask1_base = causal_rolling_mean_2d(ask1_usd, 720)
    bid_thin = bid1_usd < 0.5 * np.maximum(bid1_base, 1.0)
    ask_thin = ask1_usd < 0.5 * np.maximum(ask1_base, 1.0)

    # Forced liquidations & OI collapse (strictly require venue-separated, sign-verified arrays!)
    req_liq_keys = ("bb_fbuy_liq", "bb_fsell_liq", "bn_fbuy_liq", "bn_fsell_liq")
    missing_liq = [k for k in req_liq_keys if k not in panel]
    if missing_liq:
        raise RuntimeError(
            f"Refusing mixed/legacy liquidation panel missing venue-separated keys {missing_liq}; "
            "use sign-corrected R30 panel (Bybit S==Buy and Binance S==SELL -> forced SELL)."
        )
    liq_b = panel["bb_fbuy_liq"][:, :hi].astype(np.float64) + panel["bn_fbuy_liq"][:, :hi].astype(np.float64)
    liq_s = panel["bb_fsell_liq"][:, :hi].astype(np.float64) + panel["bn_fsell_liq"][:, :hi].astype(np.float64)
    # Fail-closed contemporaneous liquidation sign parity verification
    m_fs = liq_s[:, lo:hi] > 0
    m_fb = liq_b[:, lo:hi] > 0
    if int(m_fs.sum()) > 0 and float(ret_5s[:, lo:hi][m_fs].mean()) >= 0.0:
        raise RuntimeError(f"Liquidation sign parity failed: forced SELL mean ret_5s={float(ret_5s[:, lo:hi][m_fs].mean()):.3f}bp >= 0")
    if int(m_fb.sum()) > 0 and float(ret_5s[:, lo:hi][m_fb].mean()) <= 0.0:
        raise RuntimeError(f"Liquidation sign parity failed: forced BUY mean ret_5s={float(ret_5s[:, lo:hi][m_fb].mean()):.3f}bp <= 0")
    liq_net_60s = causal_rolling_sum_2d(liq_b - liq_s, 12)
    liq_tot_60s = causal_rolling_sum_2d(liq_b + liq_s, 12)
    vol_60s_usd = causal_rolling_sum_2d(comb_tot, 12)
    vol_base_60s = causal_rolling_mean_2d(vol_60s_usd, 720 * 3)
    vol_surge = vol_60s_usd / np.maximum(vol_base_60s, 1000.0)

    oi = panel["bb_oi_usd"][:, :hi].astype(np.float64)
    oi_ret300 = np.zeros((ns, nb), dtype=np.float64)
    voi = np.isfinite(oi[:, 60:]) & np.isfinite(oi[:, :-60]) & (oi[:, :-60] > 0)
    oi_ret300[:, 60:] = np.where(voi, 1e4 * (oi[:, 60:] - oi[:, :-60]) / np.maximum(oi[:, :-60], 1e-12), 0.0)

    ret_5m = causal_rolling_sum_2d(ret_5s, 60)
    ret_15m = causal_rolling_sum_2d(ret_5s, 180)

    # Pre-declared Zero-Fit Physics Regimes (NO grid search, NO fitted weights)
    regimes = {}

    # H0: Pure persistent flow (ema_60s & ema_300s strong same sign, no liquidity filter)
    h0 = np.where((ema_60s > 0.35) & (ema_300s > 0.20) & (vol_60s_usd > 50_000), 1,
         np.where((ema_60s < -0.35) & (ema_300s < -0.20) & (vol_60s_usd > 50_000), -1, 0)).astype(np.int8)
    regimes["H0_pure_persistent_flow"] = h0

    # H1: Strong run-length persistence (>= 6 consecutive 5s bars = 30s same-sign multi-venue flow)
    h1 = np.where((run_len >= 6) & (vol_60s_usd > 50_000), 1,
         np.where((run_len <= -6) & (vol_60s_usd > 50_000), -1, 0)).astype(np.int8)
    regimes["H1_run_length_ge_30s"] = h1

    # H2: Order-flow innovation surge (fast flow unexpectedly jumps far above slow 15m drift + volume surge)
    h2 = np.where((innov_60s > 0.45) & (vol_surge > 2.5) & (vol_60s_usd > 100_000), 1,
         np.where((innov_60s < -0.45) & (vol_surge > 2.5) & (vol_60s_usd > 100_000), -1, 0)).astype(np.int8)
    regimes["H2_orderflow_innovation_surge"] = h2

    # H3: Persistent flow x Liquidity withdrawal (Kyle's Lambda >= 2.0x + spread widening >= 1.4x or opposing L1 thin)
    liq_stress_buy = (kyle_ratio >= 2.0) & ((spr_ratio >= 1.4) | ask_thin)
    liq_stress_sell = (kyle_ratio >= 2.0) & ((spr_ratio >= 1.4) | bid_thin)
    h3 = np.where((ema_60s > 0.35) & (ema_300s > 0.15) & liq_stress_buy & (vol_60s_usd > 100_000), 1,
         np.where((ema_60s < -0.35) & (ema_300s < -0.15) & liq_stress_sell & (vol_60s_usd > 100_000), -1, 0)).astype(np.int8)
    regimes["H3_persistent_flow_x_liquidity_stress"] = h3

    # H4: Forced Inelastic Cascade (Persistent flow + Forced Liquidations >= $25k in 60s + OI dropping)
    h4 = np.where((ema_60s > 0.25) & (liq_net_60s >= 25_000) & (oi_ret300 < -5.0), 1,
         np.where((ema_60s < -0.25) & (liq_net_60s <= -25_000) & (oi_ret300 < -5.0), -1, 0)).astype(np.int8)
    regimes["H4_forced_liquidation_oi_cascade"] = h4

    # H5: Cross-Venue Resonance + Liquidity Withdrawal (Binance leading Bybit + both persistent + Kyle >= 2.0 + vol surge)
    h5 = np.where((bb_timb > 0.3) & (bn_timb > 0.3) & (ema_60s > 0.35) & (bn_basis > 2.0) & (kyle_ratio >= 2.0) & (vol_surge >= 2.5), 1,
         np.where((bb_timb < -0.3) & (bn_timb < -0.3) & (ema_60s < -0.35) & (bn_basis < -2.0) & (kyle_ratio >= 2.0) & (vol_surge >= 2.5), -1, 0)).astype(np.int8)
    regimes["H5_cross_venue_lead_x_liquidity_stress"] = h5

    # H6: Extreme Forced Cascade (High Kyle + Forced Liq + Persistent flow + already moving >= 30bp in 5m)
    h6 = np.where((ema_60s > 0.30) & (liq_net_60s >= 15_000) & (kyle_ratio >= 2.0) & (ret_5m >= 30.0), 1,
         np.where((ema_60s < -0.30) & (liq_net_60s <= -15_000) & (kyle_ratio >= 2.0) & (ret_5m <= -30.0), -1, 0)).astype(np.int8)
    regimes["H6_extreme_forced_cascade_breakout"] = h6

    # H7: Stretched move (>= 120bp in 15m) where fast flow is STILL pushing (continuation vs reversal test!)
    h7 = np.where((ret_15m >= 120.0) & (ema_60s > 0.25), 1,
         np.where((ret_15m <= -120.0) & (ema_60s < -0.25), -1, 0)).astype(np.int8)
    regimes["H7_stretched_15m_still_pushing"] = h7

    # H8: Stretched move (>= 120bp in 15m) where fast flow DECELERATES / flips (exhaustion test!)
    # Note: direction here is STILL original move direction so negative gross = mean reversion!
    h8 = np.where((ret_15m >= 120.0) & (ema_15s < 0.0) & (ema_300s > 0.15), 1,
         np.where((ret_15m <= -120.0) & (ema_15s > 0.0) & (ema_300s < -0.15), -1, 0)).astype(np.int8)
    regimes["H8_stretched_15m_flow_decelerating"] = h8

    results = {
        "study_id": "gov:study:micro-ofp-cascade-202612",
        "phase": "phase1a_zerofit_5s_panel",
        "panel_sha256": got_sha,
        "split": split,
        "bar_range": [lo, hi],
        "sealed_holdout_from": "2026-12-08T00:00:00Z",
        "persistence_physics": compute_persistence_physics(panel, lo, hi),
        "regimes_all": {},
        "regimes_sell_only": {},
        "regimes_buy_only": {},
    }

    for rname, trig in regimes.items():
        results["regimes_all"][rname] = evaluate_event_regime(trig, mid, spread_bps, valid_bbo, lo, hi, "all")
        results["regimes_sell_only"][rname] = evaluate_event_regime(trig, mid, spread_bps, valid_bbo, lo, hi, "sell")
        results["regimes_buy_only"][rname] = evaluate_event_regime(trig, mid, spread_bps, valid_bbo, lo, hi, "buy")

    return results


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--panel", required=True, type=Path)
    ap.add_argument("--split", default="train", choices=sorted(ALLOWED_SPLITS))
    ap.add_argument("--out", required=True, type=Path)
    args = ap.parse_args()

    res = run_zero_fit_audit(args.panel, args.split)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(res, indent=2, sort_keys=True) + "\n")
    out_sha = sha256_file(args.out)

    print(f"=== RSI-R30 Phase 1A Zero-Fit Audit ({args.split}) ===")
    print(f"Output: {args.out} (sha256={out_sha})")
    print("\n--- 1. Persistence Physics (36 Perps) ---")
    pp = res["persistence_physics"]
    print("  Bybit sign AC:", {k: v["median"] for k, v in pp["bybit_sign_ac"].items()})
    print("  Price 5s AC:  ", {k: v["median"] for k, v in pp["price_5s_ret_ac"].items()})
    print("  VR & Hurst:   ", pp["variance_ratio_and_hurst"])
    print("  Window Corrs: ", pp["non_overlapping_window_corrs"])
    print("  Run Hazard:   ", {k: v["hazard_end_at_L"] for k, v in pp["run_length_hazard"].items()})

    for sec_label, sec_key in [("2. ALL SIDES (Continuation signed)", "regimes_all"), ("3. SELL-ONLY (Short cascade continuation signed)", "regimes_sell_only")]:
        print(f"\n--- {sec_label} ---")
        for rname, hdict in res[sec_key].items():
            line_parts = []
            for h_name, _ in HORIZONS:
                m = hdict.get(h_name, {})
                if m.get("n", 0) == 0:
                    line_parts.append(f"{h_name}:n=0")
                else:
                    line_parts.append(
                        f"{h_name}:n={m['n']}(s={m['n_syms']}) g={m['mean_gross_bps']:+.1f}bp(ex2={m['ex_top2_gross_bps']}) net11={m['net_taker_11bp']:+.1f} t={m['t_stat_gross']:+.1f}"
                    )
            print(f"  {rname:42s} | " + " | ".join(line_parts[:4]))
            print(f"  {'':42s} | " + " | ".join(line_parts[4:]))


if __name__ == "__main__":
    main()
