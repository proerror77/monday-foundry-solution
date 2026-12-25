#!/usr/bin/env python3
"""Versioned, fixed Funding Outer-Loop IndependentEvaluator scorer (v3.6 pre_all_costs).

Replaces unversioned host `/opt/monday-foundry/compute/funding-outerloop-holdout-eval.py`:
  - Uses shared `funding_cost_accounting.py` as single source of truth (zero double-deduction,
    exact mid-price baseline `pre_cost_gross_bps`, exact realized OB spread / adverse selection
    `realizedSlippageBps`, never hardcoded 4.0 / 2.0).
  - Enforces runtime accounting identity assertions on every trade and every arm summary.
"""
from __future__ import annotations

import bisect
import glob
import gzip
import hashlib
import json
import math
import os
import statistics
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from funding_cost_accounting import (
    compute_leg_trade_accounting,
    summarize_trades_accounting,
    verify_summary_accounting_identity,
)

TAKER_BPS = {"binance": 5.0, "bybit": 5.5, "okx": 5.0, "bitget": 6.0, "hyperliquid": 4.5}
MAKER_BPS = {"binance": 2.0, "bybit": 2.0, "okx": 2.0, "bitget": 2.0, "hyperliquid": 1.5}
SYNTHETIC_EQUITY_DENY = {
    "SQQQ", "TQQQ", "NVDA", "TSLA", "AAPL", "COIN", "MSTR", "SPY", "QQQ",
    "SOXL", "ARK", "AMZN", "GOOGL", "META", "MSFT", "HOOD", "PLTR", "AMD", "INTC",
}


def parse_ts(s: Optional[str]) -> Optional[float]:
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    return datetime.fromisoformat(s).timestamp()


def silu(x: float) -> float:
    return x / (1.0 + math.exp(-max(-40.0, min(40.0, x))))


def layer_norm(vec: List[float], weight: List[float], bias: List[float], eps: float = 1e-5) -> List[float]:
    m = sum(vec) / len(vec)
    var = sum((v - m) ** 2 for v in vec) / len(vec)
    inv = 1.0 / math.sqrt(var + eps)
    return [(vec[i] - m) * inv * weight[i] + bias[i] for i in range(len(vec))]


def linear(vec: List[float], weight: List[List[float]], bias: List[float]) -> List[float]:
    return [bias[r] + sum(weight[r][c] * vec[c] for c in range(len(vec))) for r in range(len(weight))]


def mlp_predict_one(x_norm: List[float], state_dict: Dict[str, Any]) -> float:
    h1 = [silu(v) for v in layer_norm(linear(x_norm, state_dict["fc1.weight"], state_dict["fc1.bias"]), state_dict["ln1.weight"], state_dict["ln1.bias"])]
    h2 = [silu(v) for v in layer_norm(linear(h1, state_dict["fc2.weight"], state_dict["fc2.bias"]), state_dict["ln2.weight"], state_dict["ln2.bias"])]
    sk = linear(x_norm, state_dict["skip.weight"], state_dict["skip.bias"])
    return float(linear([h2[i] + sk[i] for i in range(len(h2))], state_dict["out.weight"], state_dict["out.bias"])[0])


def load_holdout_buckets(lake_dir: str, start_ts: float, end_ts: float) -> Tuple[int, Dict[int, Dict[str, Dict[str, tuple]]]]:
    bucket_by_u: Dict[int, Dict[str, Dict[str, tuple]]] = {}
    rows = 0
    start_day = datetime.fromtimestamp(start_ts - 3600, tz=timezone.utc).strftime("%Y-%m-%d")
    end_day = datetime.fromtimestamp(end_ts + 3600, tz=timezone.utc).strftime("%Y-%m-%d")
    for fn in sorted(glob.glob(os.path.join(lake_dir, "*.ndjson.gz"))):
        base = os.path.basename(fn).replace(".ndjson.gz", "")
        if len(base) == 10 and (base < start_day or base > end_day):
            continue
        with gzip.open(fn, "rt", encoding="utf-8") as gz:
            for line in gz:
                s = line.strip()
                if not s:
                    continue
                r = json.loads(s)
                t = parse_ts(r.get("ts"))
                if t is None or t < start_ts or t > end_ts:
                    continue
                bid = float(r.get("bid") or 0)
                ask = float(r.get("ask") or 0)
                mid = float(r.get("mid") or 0)
                if mid <= 0 or bid <= 0 or ask <= 0 or ask < bid:
                    continue
                rows += 1
                b = int(t // 300) * 300
                u = str(r.get("u") or "")
                v = str(r.get("v") or "")
                mark = float(r.get("mark") or mid)
                idx_px = float(r.get("idx") or mid)
                frH = float(r.get("frH") or 0)
                frBps = float(r.get("frBps") or 0)
                intH = float(r.get("intH") or 8)
                vol24 = float(r.get("vol24") or 0)
                nxt = parse_ts(r.get("nxt"))
                bucket_by_u.setdefault(b, {}).setdefault(u, {})[v] = (
                    bid, ask, mid, mark, idx_px, frH, frBps, intH, vol24, nxt, t
                )
    return rows, bucket_by_u


def extract_candidates(
    bucket_by_u: Dict[int, Dict[str, Dict[str, tuple]]],
    sorted_buckets: List[int],
    bucket_index: Dict[int, int],
    start_ts: float,
    end_ts: float,
) -> List[Dict[str, Any]]:
    entry_buckets = [b for b in sorted_buckets[::3] if start_ts <= b <= end_ts]
    cands: List[Dict[str, Any]] = []
    for b0 in entry_buckets:
        idx0 = bucket_index[b0]
        by_u = bucket_by_u[b0]
        b_next5 = sorted_buckets[idx0 + 1] if (idx0 + 1) < len(sorted_buckets) and (sorted_buckets[idx0 + 1] - b0) <= 600 else None
        horizon_idx: Dict[int, Tuple[int, int]] = {}
        for h in (1, 2, 4, 8):
            target = b0 + h * 3600
            if target > end_ts:
                continue
            pos = bisect.bisect_left(sorted_buckets, target)
            if pos < len(sorted_buckets) and sorted_buckets[pos] <= end_ts + 900 and (sorted_buckets[pos] - target) <= 900:
                horizon_idx[h] = (pos, sorted_buckets[pos])
        if not horizon_idx:
            continue

        for u, vmap in by_u.items():
            if len(vmap) < 2:
                continue
            valid = []
            all_frH = []
            for v, rec in vmap.items():
                bid, ask, mid, mark, idx_px, frH, frBps, intH, vol24, nxt, t0 = rec
                all_frH.append(frH)
                if vol24 < 1_000_000.0:
                    continue
                half_sp = ((ask - bid) / mid) * 10000.0 * 0.5
                if half_sp > 40.0:
                    continue
                valid.append((v, rec, half_sp))
            if len(valid) < 2:
                continue
            valid.sort(key=lambda x: x[1][5])
            v_l, r_l, sp_l = valid[0]
            v_s, r_s, sp_s = valid[-1]
            if v_l == v_s:
                continue

            gross_frH = r_s[5] - r_l[5]
            gross24 = gross_frH * 24.0
            if gross24 < 15.0:
                continue
            fee_taker_rt = 2.0 * (TAKER_BPS.get(v_l, 5.5) + TAKER_BPS.get(v_s, 5.5))
            fee_maker_rt = 2.0 * (MAKER_BPS.get(v_l, 2.0) + MAKER_BPS.get(v_s, 2.0))
            fee_hybrid_rt = 2.0 * (TAKER_BPS.get(v_l, 5.5) + MAKER_BPS.get(v_s, 2.0))
            sum_half_sp = sp_l + sp_s
            est_net24_taker = gross24 - (fee_taker_rt + 2.0 * sum_half_sp)

            avg_mid = 0.5 * (r_s[2] + r_l[2])
            mid_basis_bps = ((r_s[2] - r_l[2]) / avg_mid) * 10000.0
            taker_entry_basis_bps = ((r_s[0] - r_l[1]) / (0.5 * (r_s[0] + r_l[1]))) * 10000.0
            hrs_s = max(0.0, min(12.0, ((r_s[9] - b0) / 3600.0))) if r_s[9] and r_s[9] > b0 else 8.0
            hrs_l = max(0.0, min(12.0, ((r_l[9] - b0) / 3600.0))) if r_l[9] and r_l[9] > b0 else 8.0
            disp = statistics.pstdev(all_frH) if len(all_frH) >= 2 else 0.0
            asym_settle = 1.0 if (0.05 < hrs_s <= 2.0 and (hrs_l > hrs_s + 0.25 or r_l[6] <= 1.0)) else 0.0
            log_vol = math.log10(max(1.0, min(r_l[8], r_s[8])))

            maker_fillable = False
            short_maker_fillable = False
            if b_next5 is not None:
                nu = bucket_by_u[b_next5].get(u)
                if nu and v_l in nu and v_s in nu:
                    nl, ns = nu[v_l], nu[v_s]
                    s_runaway = ((r_s[2] - ns[2]) / r_s[2]) * 10000.0 > 15.0
                    l_runaway = ((nl[2] - r_l[2]) / r_l[2]) * 10000.0 > 15.0
                    short_maker_fillable = not s_runaway
                    maker_fillable = (not s_runaway) and (not l_runaway)

            feats = [
                gross_frH, r_s[6], r_l[6], r_s[7] - r_l[7],
                hrs_s, hrs_l, mid_basis_bps, taker_entry_basis_bps,
                sum_half_sp, log_vol, disp, asym_settle,
            ]

            outcomes: Dict[int, Dict[str, Any]] = {}
            for h, (idx_end, b_end) in horizon_idx.items():
                eu = bucket_by_u[b_end].get(u)
                if not eu or v_l not in eu or v_s not in eu:
                    continue
                rl_e, rs_e = eu[v_l], eu[v_s]
                acc_disc = 0.0
                seen_l, seen_s = set(), set()
                for ip in range(idx0, idx_end):
                    ba, bb = sorted_buckets[ip], sorted_buckets[ip + 1]
                    ua = bucket_by_u[ba].get(u)
                    if ua and v_l in ua and v_s in ua:
                        rla, rsa = ua[v_l], ua[v_s]
                        if rla[9] and ba < rla[9] <= bb and int(rla[9]) not in seen_l:
                            seen_l.add(int(rla[9]))
                            acc_disc -= rla[6]
                        if rsa[9] and ba < rsa[9] <= bb and int(rsa[9]) not in seen_s:
                            seen_s.add(int(rsa[9]))
                            acc_disc += rsa[6]

                taker_acc = compute_leg_trade_accounting(
                    mode="taker",
                    acc_disc_bps=acc_disc,
                    mid_l_0=r_l[2], mid_l_end=rl_e[2],
                    mid_s_0=r_s[2], mid_s_end=rs_e[2],
                    ask_l_0=r_l[1], bid_l_end=rl_e[0],
                    bid_s_0=r_s[0], ask_s_end=rs_e[1],
                    venue_fee_rt_bps=fee_taker_rt,
                    sum_half_sp_bps=sum_half_sp,
                )
                maker_acc = compute_leg_trade_accounting(
                    mode="maker",
                    acc_disc_bps=acc_disc,
                    mid_l_0=r_l[2], mid_l_end=rl_e[2],
                    mid_s_0=r_s[2], mid_s_end=rs_e[2],
                    venue_fee_rt_bps=fee_maker_rt,
                )
                hybrid_acc = compute_leg_trade_accounting(
                    mode="hybrid",
                    acc_disc_bps=acc_disc,
                    mid_l_0=r_l[2], mid_l_end=rl_e[2],
                    mid_s_0=r_s[2], mid_s_end=rs_e[2],
                    ask_l_0=r_l[1], bid_l_end=rl_e[0],
                    venue_fee_rt_bps=fee_hybrid_rt,
                    sp_l_bps=sp_l,
                )
                outcomes[h] = {
                    "b_end": b_end,
                    "acc_disc": acc_disc,
                    "taker": taker_acc,
                    "maker": maker_acc,
                    "hybrid": hybrid_acc,
                }

            if outcomes:
                cands.append({
                    "b0": b0, "u": u, "is_synth": u.upper() in SYNTHETIC_EQUITY_DENY,
                    "v_l": v_l, "v_s": v_s, "est_net24_taker": est_net24_taker,
                    "short_frBps": r_s[6], "hrs_s": hrs_s, "mid_basis_bps": mid_basis_bps,
                    "taker_entry_basis_bps": taker_entry_basis_bps, "sum_half_sp": sum_half_sp,
                    "maker_fillable": maker_fillable, "short_maker_fillable": short_maker_fillable,
                    "feats": feats, "outcomes": outcomes,
                })
    return cands


def evaluate_arm(cands: List[Dict[str, Any]], arm_name: str, model_bundle: Dict[str, Any]) -> Dict[str, Any]:
    by_b0: Dict[int, List[Dict[str, Any]]] = {}
    for c in cands:
        by_b0.setdefault(c["b0"], []).append(c)

    mean = model_bundle["scalerMean"]
    std = model_bundle["scalerStd"]
    ridge_w = model_bundle["ridge"]["weights"]
    ridge_b = model_bundle["ridge"]["bias"]
    mlp_m2 = model_bundle["mlpEnsemble"]
    mlp_hyb = model_bundle.get("mlpHybridEnsemble", mlp_m2)
    mlp_m1 = model_bundle.get("mlpFast1hEnsemble", mlp_m2)
    arm_cfg = model_bundle.get("armConfigs", {}).get(arm_name, {})

    trade_records: List[Dict[str, Any]] = []
    locked_until: Dict[str, int] = {}
    mode = "taker"
    h = 8

    for b0 in sorted(by_b0.keys()):
        cohort = by_b0[b0]
        scored = []
        for c in cohort:
            u = c["u"]
            if locked_until.get(u, 0) > b0:
                continue
            if arm_name == "Arm0_Unguided_Taker_8h":
                h, mode = 8, "taker"
                if 8 in c["outcomes"] and c["est_net24_taker"] >= 30.0:
                    scored.append((c["est_net24_taker"], c))
            elif arm_name == "H1_PreSettle_BasisGated_Taker_2h":
                h, mode = 2, "taker"
                if not c["is_synth"] and 2 in c["outcomes"] and 0.15 <= c["hrs_s"] <= 1.75 and c["short_frBps"] >= 18.0 and c["taker_entry_basis_bps"] >= -12.0:
                    scored.append((c["short_frBps"] + 0.5 * c["taker_entry_basis_bps"], c))
            elif arm_name == "H2_PreSettle_PostOnly_Maker_2h":
                h, mode = 2, "maker"
                if not c["is_synth"] and 2 in c["outcomes"] and c["maker_fillable"] and 0.15 <= c["hrs_s"] <= 2.0 and c["short_frBps"] >= 12.0 and c["mid_basis_bps"] >= -8.0 and c["sum_half_sp"] <= 20.0:
                    scored.append((c["short_frBps"] + 0.3 * c["mid_basis_bps"] - c["sum_half_sp"], c))
            elif arm_name == "H4_Ridge_Calibrated_Maker_2h":
                h, mode = 2, "maker"
                if not c["is_synth"] and 2 in c["outcomes"] and c["maker_fillable"] and c["sum_half_sp"] <= 22.0:
                    xn = [(c["feats"][i] - mean[i]) / std[i] for i in range(len(mean))]
                    pred = sum(xn[i] * ridge_w[i] for i in range(len(xn))) + ridge_b
                    if pred >= float(arm_cfg.get("predThresholdBps", 3.0)):
                        scored.append((pred, c))
            elif arm_name == "H5_PyTorch_GatedMLP_CUDA_Maker_2h":
                h, mode = 2, "maker"
                if not c["is_synth"] and 2 in c["outcomes"] and c["maker_fillable"] and c["sum_half_sp"] <= 24.0:
                    xn = [(c["feats"][i] - mean[i]) / std[i] for i in range(len(mean))]
                    preds = [mlp_predict_one(xn, sd) for sd in mlp_m2]
                    pm = sum(preds) / len(preds)
                    ps = statistics.pstdev(preds) if len(preds) > 1 else 0.0
                    if pm >= float(arm_cfg.get("predThresholdBps", 3.0)) and ps <= float(arm_cfg.get("maxEnsembleStdBps", 14.0)):
                        scored.append((pm - 0.25 * ps, c))
            elif arm_name == "H6_PyTorch_GatedMLP_Hybrid_1Maker1Taker_2h":
                h, mode = 2, "hybrid"
                if not c["is_synth"] and 2 in c["outcomes"] and c["short_maker_fillable"] and c["sum_half_sp"] <= 24.0:
                    xn = [(c["feats"][i] - mean[i]) / std[i] for i in range(len(mean))]
                    preds = [mlp_predict_one(xn, sd) for sd in mlp_hyb]
                    pm = sum(preds) / len(preds)
                    ps = statistics.pstdev(preds) if len(preds) > 1 else 0.0
                    if pm >= float(arm_cfg.get("predThresholdBps", 3.0)) and ps <= float(arm_cfg.get("maxEnsembleStdBps", 14.0)):
                        scored.append((pm - 0.25 * ps, c))
            elif arm_name == "H7_PyTorch_GatedMLP_FastSettle_Maker_1h":
                h, mode = 1, "maker"
                if not c["is_synth"] and 1 in c["outcomes"] and c["maker_fillable"] and 0.10 <= c["hrs_s"] <= 0.95 and c["sum_half_sp"] <= 24.0:
                    xn = [(c["feats"][i] - mean[i]) / std[i] for i in range(len(mean))]
                    preds = [mlp_predict_one(xn, sd) for sd in mlp_m1]
                    pm = sum(preds) / len(preds)
                    ps = statistics.pstdev(preds) if len(preds) > 1 else 0.0
                    if pm >= float(arm_cfg.get("predThresholdBps", 2.0)) and ps <= float(arm_cfg.get("maxEnsembleStdBps", 14.0)):
                        scored.append((pm - 0.25 * ps, c))

        scored.sort(key=lambda x: x[0], reverse=True)
        top_k = int(arm_cfg.get("topKPerCohort", 3))
        for _, c in scored[:top_k]:
            out = c["outcomes"][h]
            acc = dict(out[mode])
            acc["symbol"] = c["u"]
            trade_records.append(acc)
            locked_until[c["u"]] = int(out["b_end"])

    summary = summarize_trades_accounting(trade_records, symbol_key="symbol")
    verify_summary_accounting_identity(summary)
    return summary


def main() -> None:
    req = json.loads(sys.stdin.read())
    start_ts = parse_ts(req["holdoutStart"])
    end_ts = parse_ts(req["holdoutEnd"])
    if start_ts is None or end_ts is None or start_ts >= end_ts:
        raise ValueError("Invalid holdoutStart / holdoutEnd")

    with open(req["modelJsonPath"], "r", encoding="utf-8") as f:
        model_bundle = json.load(f)

    rows, bucket_by_u = load_holdout_buckets(req["lakeDir"], start_ts, end_ts)
    sorted_buckets = sorted(bucket_by_u.keys())
    bucket_index = {b: i for i, b in enumerate(sorted_buckets)}
    cands = extract_candidates(bucket_by_u, sorted_buckets, bucket_index, start_ts, end_ts)

    selected_arm = model_bundle["selectedWinnerArm"]
    ctrl = evaluate_arm(cands, "Arm0_Unguided_Taker_8h", model_bundle)
    win = evaluate_arm(cands, selected_arm, model_bundle)

    target_thr = float(req.get("targetThresholdBps", 5.0))
    min_trades = int(req.get("minHoldoutTrades", 10))
    beats_ctrl = win["meanNetBps"] > ctrl["meanNetBps"]
    passes = win["tradeCount"] >= min_trades and win["meanNetBps"] >= target_thr and beats_ctrl
    conclusion = "meets_objectives" if passes else ("inconclusive" if win["tradeCount"] < min_trades else "does_not_meet")

    verdict_core = {
        "protocolVersion": "monday.eval.v3.6",
        "grossAccountingBasis": "pre_all_costs",
        "selectedArm": selected_arm,
        "holdoutStart": req["holdoutStart"],
        "holdoutEnd": req["holdoutEnd"],
        "rowsRead": rows,
        "candidates": len(cands),
        "controlArm0": ctrl,
        "winnerArm": win,
        "beatsUnguidedControl": beats_ctrl,
        "deltaVsControlBps": round(win["meanNetBps"] - ctrl["meanNetBps"], 4),
        "conclusion": conclusion,
    }
    verdict_core["sealedEvaluationHash"] = hashlib.sha256(
        json.dumps(verdict_core, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    print(json.dumps(verdict_core))


if __name__ == "__main__":
    main()
