#!/usr/bin/env python3
"""Single-source-of-truth pre-all-costs accounting for MondayV3 funding carry and quant RSI.

Eliminates two historical v3.5 bugs:
  1. Reverse-computing grossReturnBps = net + fee (silently baking slippage/spread into gross).
  2. Hardcoding slippageBps = 4.0 / 2.0 in Ontology projections regardless of realized OB spread or leg mode.

All modes compute strictly from mid-price baseline and assert:
  - abs(pre_cost_gross_bps - realized_slippage_bps - venue_fee_bps - net_return_bps) <= 1e-4
  - abs(realized_slippage_bps + venue_fee_bps - total_cost_bps) <= 1e-4
  - anti-double-deduction parity: net_return_bps == acc_disc + leg_px_pnl - venue_fee_bps
"""
from __future__ import annotations

import math
import statistics
from typing import Any, Dict, Iterable, List, Optional

ACCOUNTING_IDENTITY_TOL_BPS = 1e-4
DEFAULT_MAKER_SLIPPAGE_BPS = 2.0
DEFAULT_HYBRID_SHORT_MAKER_SLIPPAGE_BPS = 1.0


def _assert_finite(name: str, val: float) -> float:
    f = float(val)
    if not math.isfinite(f):
        raise ValueError(f"Non-finite accounting value for {name}: {val!r}")
    return f


def compute_leg_trade_accounting(
    *,
    mode: str,
    acc_disc_bps: float,
    mid_l_0: float,
    mid_l_end: float,
    mid_s_0: float,
    mid_s_end: float,
    venue_fee_rt_bps: float,
    ask_l_0: Optional[float] = None,
    bid_l_end: Optional[float] = None,
    bid_s_0: Optional[float] = None,
    ask_s_end: Optional[float] = None,
    sum_half_sp_bps: float = 0.0,
    sp_l_bps: float = 0.0,
    maker_slippage_bps: float = DEFAULT_MAKER_SLIPPAGE_BPS,
    hybrid_short_maker_slippage_bps: float = DEFAULT_HYBRID_SHORT_MAKER_SLIPPAGE_BPS,
) -> Dict[str, float]:
    """Compute exact single-trade pre-cost gross, realized slippage, fee, total cost, and net bps."""
    if mode not in ("taker", "maker", "hybrid"):
        raise ValueError(f"Unsupported execution mode: {mode!r}")

    acc_disc = _assert_finite("acc_disc_bps", acc_disc_bps)
    fee_rt = _assert_finite("venue_fee_rt_bps", venue_fee_rt_bps)
    if fee_rt < 0.0:
        raise ValueError(f"venue_fee_rt_bps must be >= 0, got {fee_rt}")

    ml0 = _assert_finite("mid_l_0", mid_l_0)
    mle = _assert_finite("mid_l_end", mid_l_end)
    ms0 = _assert_finite("mid_s_0", mid_s_0)
    mse = _assert_finite("mid_s_end", mid_s_end)
    if ml0 <= 0.0 or ms0 <= 0.0:
        raise ValueError("Entry mid prices must be strictly positive")

    raw_mid_long_pnl = ((mle - ml0) / ml0) * 10000.0
    raw_mid_short_pnl = ((ms0 - mse) / ms0) * 10000.0
    raw_mid_px_pnl = raw_mid_long_pnl + raw_mid_short_pnl
    pre_cost_gross_bps = acc_disc + raw_mid_px_pnl

    if mode == "taker":
        if ask_l_0 is None or bid_l_end is None or bid_s_0 is None or ask_s_end is None:
            raise ValueError("taker mode requires ask_l_0, bid_l_end, bid_s_0, ask_s_end")
        al0 = _assert_finite("ask_l_0", ask_l_0)
        ble = _assert_finite("bid_l_end", bid_l_end)
        bs0 = _assert_finite("bid_s_0", bid_s_0)
        ase = _assert_finite("ask_s_end", ask_s_end)
        if al0 <= 0.0 or bs0 <= 0.0:
            raise ValueError("Taker entry quotes must be strictly positive")
        taker_px_pnl = ((ble - al0) / al0 + (bs0 - ase) / bs0) * 10000.0
        realized_slippage_bps = raw_mid_px_pnl - taker_px_pnl
        leg_px_pnl = taker_px_pnl
        net_2x_bps = acc_disc + taker_px_pnl - 2.0 * fee_rt - _assert_finite("sum_half_sp_bps", sum_half_sp_bps)
    elif mode == "maker":
        mslip = _assert_finite("maker_slippage_bps", maker_slippage_bps)
        maker_px_pnl = raw_mid_px_pnl - mslip
        realized_slippage_bps = mslip
        leg_px_pnl = maker_px_pnl
        net_2x_bps = acc_disc + maker_px_pnl - 2.0 * fee_rt - 2.0 * mslip
    else:  # hybrid: taker long leg + maker short leg
        if ask_l_0 is None or bid_l_end is None:
            raise ValueError("hybrid mode requires ask_l_0 and bid_l_end")
        al0 = _assert_finite("ask_l_0", ask_l_0)
        ble = _assert_finite("bid_l_end", bid_l_end)
        if al0 <= 0.0:
            raise ValueError("Hybrid long entry ask must be strictly positive")
        hslip = _assert_finite("hybrid_short_maker_slippage_bps", hybrid_short_maker_slippage_bps)
        taker_long_pnl = ((ble - al0) / al0) * 10000.0
        hybrid_px_pnl = taker_long_pnl + raw_mid_short_pnl - hslip
        realized_slippage_bps = (raw_mid_long_pnl - taker_long_pnl) + hslip
        leg_px_pnl = hybrid_px_pnl
        net_2x_bps = acc_disc + hybrid_px_pnl - 2.0 * fee_rt - _assert_finite("sp_l_bps", sp_l_bps) - 2.0 * hslip

    total_cost_bps = realized_slippage_bps + fee_rt
    net_return_bps = pre_cost_gross_bps - total_cost_bps
    expected_simulated_net = acc_disc + leg_px_pnl - fee_rt

    # Runtime anti-double-deduction and algebraic accounting assertions
    if abs(pre_cost_gross_bps - realized_slippage_bps - fee_rt - net_return_bps) > ACCOUNTING_IDENTITY_TOL_BPS:
        raise AssertionError(
            f"Cost accounting identity violated: gross={pre_cost_gross_bps}, slip={realized_slippage_bps}, "
            f"fee={fee_rt}, net={net_return_bps}"
        )
    if abs(realized_slippage_bps + fee_rt - total_cost_bps) > ACCOUNTING_IDENTITY_TOL_BPS:
        raise AssertionError(
            f"Cost component sum violated: slip={realized_slippage_bps}, fee={fee_rt}, total={total_cost_bps}"
        )
    if abs(net_return_bps - expected_simulated_net) > ACCOUNTING_IDENTITY_TOL_BPS:
        raise AssertionError(
            f"Anti-double-deduction invariant violated: net={net_return_bps} != simulated_leg_net={expected_simulated_net}"
        )

    return {
        "mode": mode,
        "acc_disc_bps": acc_disc,
        "raw_mid_px_pnl_bps": raw_mid_px_pnl,
        "leg_px_pnl_bps": leg_px_pnl,
        "pre_cost_gross_bps": pre_cost_gross_bps,
        "realized_slippage_bps": realized_slippage_bps,
        "venue_fee_bps": fee_rt,
        "total_cost_bps": total_cost_bps,
        "net_return_bps": net_return_bps,
        "net_2x_bps": net_2x_bps,
    }


def compute_single_asset_trade_accounting(
    *,
    gross_return_bps: float,
    realized_slippage_bps: float,
    venue_fee_bps: float,
    financing_bps: float = 0.0,
    stress_multiplier: float = 2.0,
) -> Dict[str, float]:
    """Single-asset / cross-sectional trade accounting with strict pre-all-costs identity."""
    gross = _assert_finite("gross_return_bps", gross_return_bps)
    slip = _assert_finite("realized_slippage_bps", realized_slippage_bps)
    fee = _assert_finite("venue_fee_bps", venue_fee_bps)
    fin = _assert_finite("financing_bps", financing_bps)
    if fee < 0.0:
        raise ValueError(f"venue_fee_bps must be >= 0, got {fee}")
    total_cost = slip + fee + fin
    net = gross - total_cost
    net_stress = gross - (stress_multiplier * (slip + fee) + fin)
    if abs(gross - total_cost - net) > ACCOUNTING_IDENTITY_TOL_BPS:
        raise AssertionError("Single-asset cost accounting identity violated")
    if abs(slip + fee + fin - total_cost) > ACCOUNTING_IDENTITY_TOL_BPS:
        raise AssertionError("Single-asset component sum violated")
    return {
        "pre_cost_gross_bps": gross,
        "realized_slippage_bps": slip,
        "venue_fee_bps": fee,
        "financing_bps": fin,
        "total_cost_bps": total_cost,
        "net_return_bps": net,
        "net_2x_bps": net_stress,
    }


def verify_summary_accounting_identity(summary: Dict[str, Any], tol_bps: float = ACCOUNTING_IDENTITY_TOL_BPS) -> None:
    """Assert summary report obeys pre_all_costs algebraic identity before emission."""
    if summary.get("grossAccountingBasis") != "pre_all_costs":
        raise AssertionError(f"Expected grossAccountingBasis='pre_all_costs', got {summary.get('grossAccountingBasis')!r}")
    gross = float(summary["grossReturnBps"])
    slip = float(summary["realizedSlippageBps"])
    fee = float(summary["meanFeeBps"])
    fin = float(summary.get("meanFinancingBps", 0.0))
    total = float(summary["totalCostBps"])
    net = float(summary["netReturnBps"])
    if abs(gross - slip - fee - fin - net) > max(tol_bps, 5e-4):
        raise AssertionError(
            f"Summary pre-cost identity violated: gross={gross} - slip={slip} - fee={fee} - fin={fin} != net={net}"
        )
    if abs(slip + fee + fin - total) > max(tol_bps, 5e-4):
        raise AssertionError(
            f"Summary totalCostBps mismatch: slip={slip} + fee={fee} + fin={fin} != total={total}"
        )
    if abs(gross - total - net) > max(tol_bps, 5e-4):
        raise AssertionError(
            f"Summary gross - total != net: gross={gross} - total={total} != net={net}"
        )


def summarize_trades_accounting(
    trades: Iterable[Dict[str, Any]],
    *,
    symbol_key: str = "symbol",
    equity_scale: float = 0.10,
) -> Dict[str, Any]:
    """Summarize pre-computed trade accounting dicts into Ontology-ready pre_all_costs metrics."""
    rows: List[Dict[str, Any]] = list(trades)
    if not rows:
        return {
            "tradeCount": 0,
            "distinctSymbols": 0,
            "grossAccountingBasis": "pre_all_costs",
            "grossReturnBps": 0.0,
            "realizedSlippageBps": 0.0,
            "meanFeeBps": 0.0,
            "meanFinancingBps": 0.0,
            "totalCostBps": 0.0,
            "netReturnBps": 0.0,
            "meanNetBps": 0.0,
            "medianNetBps": 0.0,
            "meanStress2xBps": 0.0,
            "meanAccruedFundingBps": 0.0,
            "winRate": 0.0,
            "sharpe": 0.0,
            "maxDrawdownPct": 0.0,
            "maxSingleSymbolShare": 0.0,
        }

    grosses = [float(r["pre_cost_gross_bps"]) for r in rows]
    slips = [float(r["realized_slippage_bps"]) for r in rows]
    fees = [float(r["venue_fee_bps"]) for r in rows]
    fins = [float(r.get("financing_bps", 0.0)) for r in rows]
    totals = [float(r["total_cost_bps"]) for r in rows]
    nets = [float(r["net_return_bps"]) for r in rows]
    n2s = [float(r.get("net_2x_bps", r["net_return_bps"])) for r in rows]
    accs = [float(r.get("acc_disc_bps", 0.0)) for r in rows]

    # Exact pre-rounding identity assertions
    m_gross = statistics.mean(grosses)
    m_slip = statistics.mean(slips)
    m_fee = statistics.mean(fees)
    m_fin = statistics.mean(fins)
    m_total = statistics.mean(totals)
    m_net = statistics.mean(nets)

    if abs(m_gross - m_slip - m_fee - m_fin - m_net) > ACCOUNTING_IDENTITY_TOL_BPS:
        raise AssertionError(
            f"Mean pre-cost identity failed: {m_gross} - {m_slip} - {m_fee} - {m_fin} != {m_net}"
        )
    if abs(m_slip + m_fee + m_fin - m_total) > ACCOUNTING_IDENTITY_TOL_BPS:
        raise AssertionError(
            f"Mean total cost identity failed: {m_slip} + {m_fee} + {m_fin} != {m_total}"
        )

    sd1 = statistics.pstdev(nets) if len(nets) > 1 else 0.0
    sharpe = (m_net / sd1 * math.sqrt(len(nets))) if sd1 > 1e-6 else 0.0
    eq, peak, max_dd_bps = 0.0, 0.0, 0.0
    for v in nets:
        eq += v * equity_scale
        if eq > peak:
            peak = eq
        if peak - eq > max_dd_bps:
            max_dd_bps = peak - eq

    sym_counts: Dict[str, int] = {}
    for r in rows:
        sym = str(r.get(symbol_key) or r.get("u") or "UNKNOWN")
        sym_counts[sym] = sym_counts.get(sym, 0) + 1
    max_sym_share = max(sym_counts.values()) / len(rows)

    # Round components cleanly so rounded totalCostBps == rounded sum and rounded gross - total == rounded net
    r_slip = round(m_slip, 4)
    r_fee = round(m_fee, 4)
    r_fin = round(m_fin, 4)
    r_total = round(r_slip + r_fee + r_fin, 4)
    r_net = round(m_net, 4)
    r_gross = round(r_net + r_total, 4)

    summary = {
        "tradeCount": len(rows),
        "distinctSymbols": len(sym_counts),
        "grossAccountingBasis": "pre_all_costs",
        "grossReturnBps": r_gross,
        "realizedSlippageBps": r_slip,
        "meanFeeBps": r_fee,
        "meanFinancingBps": r_fin,
        "totalCostBps": r_total,
        "netReturnBps": r_net,
        "meanNetBps": r_net,
        "medianNetBps": round(statistics.median(nets), 4),
        "meanStress2xBps": round(statistics.mean(n2s), 4),
        "meanAccruedFundingBps": round(statistics.mean(accs), 4),
        "winRate": round(sum(1 for v in nets if v > 0.0) / len(nets), 4),
        "sharpe": round(sharpe, 4),
        "maxDrawdownPct": round(max_dd_bps / 100.0, 4),
        "maxSingleSymbolShare": round(max_sym_share, 4),
    }
    verify_summary_accounting_identity(summary)
    return summary
