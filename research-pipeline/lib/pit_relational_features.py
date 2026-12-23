"""Strict Point-in-Time (PIT) Relational Feature Pipeline over MondayV3 Ontology Topology.

Why this pipeline exists separately from `ScanCrossVenueFundingOpportunities`:
  Live triage queries tolerate +60s clock skew (`eventAt <= asOf + 60_000`), omit `ingestedAt`
  arrival checks, and filter rows by `netEdge24hBps >= minNetEdge24hBps`. Using a triage scanner
  to build historical training matrices introduces future lookahead (+30s prints), late-arrival
  leakage (events occurring before `asOf` that arrived 1h later), and post-hoc selection bias.

Strict PIT Invariants enforced here:
  1. `event_ms <= as_of_ms` (ZERO positive clock-skew allowance; +1ms future event is excluded).
  2. `ingested_ms <= as_of_ms` (mandatory arrival/observation timestamp check; late packets are
     invisible until their actual `ingestedAt` / `observedAt` timestamp).
  3. `as_of_ms - event_ms <= max_age_ms` (stale quotes expire to `NaN`, never resurrected).
  4. Zero outcome/net-edge filtering: every valid underlying/timestamp produces unbiased feature
     and constraint vectors regardless of whether 1h or 24h net edge is negative.
"""
from __future__ import annotations

import datetime
import math
import re
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

PREDICTIVE_RELATIONAL_FEATURES: Tuple[str, ...] = (
    "cross_venue_funding_spread_bps_hr",
    "cross_venue_price_deviation_bps",
    "spot_perp_basis_bps",
    "cross_venue_lead_lag_bps",
    "liquidity_imbalance_ratio",
    "synthetic_parity_deviation_bps",
)

CONSTRAINT_RELATIONAL_FEATURES: Tuple[str, ...] = (
    "settlement_mismatch_hours",
    "inventory_tradability_score",
)

_PREFIX_K_RE = re.compile(r"^k[A-Z0-9]{2,}(?:$|[-_/])")
_LEAD_MULT_RE = re.compile(r"^(1000000|100000|10000|1000)(?=[A-Z])")
_TRAIL_MULT_RE = re.compile(r"^[A-Z]+(1000000|100000|10000|1000)(?:USDT|USDC|USD|PERP|-)")


def parse_utc_ms_strict(raw: Any) -> Optional[int]:
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        return int(raw) if math.isfinite(raw) else None
    s = str(raw).strip()
    if not s:
        return None
    try:
        dt = datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    return int(dt.timestamp() * 1000)


def _unit_multiplier(
    venue_symbol: str,
    instrument_props: Dict[str, Any],
    market_props: Optional[Dict[str, Any]] = None,
) -> float:
    mkt_spec = (
        market_props.get("contractSpec")
        if isinstance(market_props, dict) and isinstance(market_props.get("contractSpec"), dict)
        else {}
    )
    mkt_mult = mkt_spec.get("contractMultiplier")
    if mkt_mult is not None:
        try:
            val = float(mkt_mult)
            if math.isfinite(val) and val > 0.0:
                return val
        except (TypeError, ValueError):
            pass

    deriv_spec = (
        instrument_props.get("derivativeSpec")
        if isinstance(instrument_props.get("derivativeSpec"), dict)
        else {}
    )
    explicit = (
        deriv_spec.get("contractMultiplier")
        if deriv_spec.get("contractMultiplier") is not None
        else (
            deriv_spec.get("unitMultiplier")
            if deriv_spec.get("unitMultiplier") is not None
            else (instrument_props.get("contractMultiplier") or instrument_props.get("unitMultiplier"))
        )
    )
    explicit_val: Optional[float] = None
    if explicit is not None:
        try:
            val = float(explicit)
            if math.isfinite(val) and val > 0.0:
                explicit_val = val
                if val > 1.0:
                    return val
        except (TypeError, ValueError):
            pass
    raw = str(venue_symbol or "").strip()
    if _PREFIX_K_RE.match(raw):
        return 1000.0
    upper = raw.upper()
    m_lead = _LEAD_MULT_RE.match(upper)
    if m_lead:
        return float(m_lead.group(1))
    m_trail = _TRAIL_MULT_RE.match(upper)
    if m_trail:
        return float(m_trail.group(1))
    if explicit_val is not None:
        return explicit_val
    return 1.0


def _prop_dict(obj: Dict[str, Any]) -> Dict[str, Any]:
    return obj.get("properties") if isinstance(obj.get("properties"), dict) else obj


def _obj_id(obj: Dict[str, Any], fallback_key: str) -> str:
    ref = obj.get("ref")
    if isinstance(ref, dict) and ref.get("id"):
        return str(ref["id"])
    p = _prop_dict(obj)
    return str(p.get(fallback_key) or obj.get("id") or "")


def _finite_float(val: Any) -> float:
    if val is None:
        return float("nan")
    try:
        f = float(val)
        return f if math.isfinite(f) else float("nan")
    except (TypeError, ValueError):
        return float("nan")


def extract_pit_relational_feature_panel(
    *,
    underlyings: Sequence[Dict[str, Any]],
    instruments: Sequence[Dict[str, Any]],
    markets: Sequence[Dict[str, Any]],
    venues: Sequence[Dict[str, Any]],
    regimes: Sequence[Dict[str, Any]],
    as_of_timestamps: Sequence[Any],
    primary_venue_code: str = "bybit",
    transfer_corridors: Sequence[Dict[str, Any]] = (),
    settlement_units: Sequence[Dict[str, Any]] = (),
    synthetic_parities: Optional[Dict[str, Sequence[Tuple[str, float]]]] = None,
    max_age_seconds: int = 1800,
    require_ingested_at: bool = True,
) -> Dict[str, Any]:
    """Compute strictly Point-in-Time relational predictors and execution constraints across timestamps.

    Returns:
      - `underlying_ids`: ordered list of `underlyingId` (`N`)
      - `underlying_symbols`: ordered list of canonical symbols (`N`)
      - `as_of_ms`: `(T,)` int64 decision grid
      - `predictive_features`: `(N, T, 6)` float32 strictly causal relational predictors
      - `constraint_features`: `(N, T, 2)` float32 execution constraint signals
      - `predictive_feature_names`: `PREDICTIVE_RELATIONAL_FEATURES`
      - `constraint_feature_names`: `CONSTRAINT_RELATIONAL_FEATURES`
      - `pit_audit`: counts of rejected future `eventAt`, rejected late `ingestedAt`, and missing arrival timestamps
    """
    max_age_ms = max(1, int(max_age_seconds)) * 1000
    t_ms_list: List[int] = []
    for ts in as_of_timestamps:
        ms = parse_utc_ms_strict(ts)
        if ms is None:
            raise ValueError(f"Invalid as_of timestamp: {ts!r}")
        t_ms_list.append(ms)
    t_grid = np.array(t_ms_list, dtype=np.int64)
    if len(t_grid) > 1 and np.any(np.diff(t_grid) <= 0):
        raise ValueError("as_of_timestamps must be strictly increasing for causal lead-lag computation")

    und_sorted = sorted(
        underlyings,
        key=lambda u: (_prop_dict(u).get("symbol") or "", _obj_id(u, "underlyingId")),
    )
    und_ids = [_obj_id(u, "underlyingId") for u in und_sorted]
    und_syms = [str(_prop_dict(u).get("symbol") or uid) for u, uid in zip(und_sorted, und_ids)]
    und_idx = {uid: i for i, uid in enumerate(und_ids)}

    inst_by_id = {_obj_id(i, "instrumentId"): _prop_dict(i) for i in instruments}
    venue_by_id = {_obj_id(v, "venueId"): _prop_dict(v) for v in venues}
    mkt_by_id = {_obj_id(m, "marketId"): _prop_dict(m) for m in markets}

    # Map SettlementUnit -> custodyVenueRef so TransferCorridor (fromUnitRef / toUnitRef) resolves to venues
    unit_venue_by_id: Dict[str, str] = {}
    for su in settlement_units:
        sup = _prop_dict(su)
        su_id = _obj_id(su, "settlementUnitId") or str(sup.get("unitId") or "")
        v_ref = sup.get("custodyVenueRef") or sup.get("venueRef")
        if su_id and v_ref:
            unit_venue_by_id[su_id] = str(v_ref)

    # Index active corridor availability per venue pair / venue
    paused_venues: set[str] = set()
    for tc in transfer_corridors:
        tp = _prop_dict(tc)
        st = str(tp.get("status") or tp.get("corridorState") or "active").lower()
        if st in ("paused", "halted", "degraded", "disabled", "suspended", "congested"):
            for unit_key in ("fromUnitRef", "toUnitRef", "sourceUnitRef", "targetUnitRef"):
                uid_ref = str(tp.get(unit_key) or "")
                if uid_ref and uid_ref in unit_venue_by_id:
                    paused_venues.add(unit_venue_by_id[uid_ref])
            for k in ("fromVenueRef", "toVenueRef", "sourceVenueRef", "targetVenueRef"):
                if tp.get(k):
                    paused_venues.add(str(tp[k]))

    # Pre-validate and parse all MarketRegime observations once
    parsed_obs_by_mkt: Dict[str, List[Tuple[int, int, Dict[str, Any]]]] = {}
    missing_ingested_count = 0
    invalid_event_count = 0

    for reg in regimes:
        rp = _prop_dict(reg)
        mkt_id = str(rp.get("marketRef") or "")
        if not mkt_id or mkt_id not in mkt_by_id:
            continue
        ev_ms = parse_utc_ms_strict(rp.get("eventAt"))
        if ev_ms is None:
            invalid_event_count += 1
            continue
        # Recognize MondayV3's canonical MarketRegime availability timestamp `knownAt` first
        raw_ing = (
            rp.get("knownAt")
            or rp.get("ingestedAt")
            or rp.get("observedAt")
            or rp.get("receivedAt")
        )
        ing_ms = parse_utc_ms_strict(raw_ing)
        if ing_ms is None:
            if require_ingested_at:
                missing_ingested_count += 1
                continue
            ing_ms = ev_ms
        # Physical causality floor: a packet cannot be ingested before its own event timestamp
        eff_visible_ms = max(ev_ms, ing_ms)
        parsed_obs_by_mkt.setdefault(mkt_id, []).append((ev_ms, eff_visible_ms, rp))

    for obs_list in parsed_obs_by_mkt.values():
        obs_list.sort(key=lambda item: (item[0], item[1]))

    n_und = len(und_ids)
    n_ts = len(t_grid)
    pred_out = np.full((n_und, n_ts, len(PREDICTIVE_RELATIONAL_FEATURES)), np.nan, dtype=np.float32)
    cons_out = np.full((n_und, n_ts, len(CONSTRAINT_RELATIONAL_FEATURES)), np.nan, dtype=np.float32)

    rejected_future_event = 0
    rejected_late_ingested = 0

    prev_primary_mid = np.full(n_und, np.nan, dtype=np.float64)
    prev_peer_mid = np.full(n_und, np.nan, dtype=np.float64)
    prev_primary_ret_bps = np.full(n_und, np.nan, dtype=np.float64)

    primary_code_norm = primary_venue_code.strip().lower()

    for ti, as_of_ms in enumerate(t_grid):
        # Gather strictly PIT-visible latest observation per market at `as_of_ms`
        perp_legs_by_und: Dict[int, List[Dict[str, Any]]] = {}
        spot_mids_by_und: Dict[int, List[Tuple[float, float]]] = {}

        for mkt_id, obs_list in parsed_obs_by_mkt.items():
            mkp = mkt_by_id[mkt_id]
            if mkp.get("status") and str(mkp.get("status")).lower() != "trading":
                continue
            inst_p = inst_by_id.get(str(mkp.get("instrumentRef") or ""))
            if not inst_p:
                continue
            und_id = str(inst_p.get("underlyingRef") or "")
            if und_id not in und_idx:
                continue
            ui = und_idx[und_id]
            venue_ref = str(mkp.get("venueRef") or "")
            vp = venue_by_id.get(venue_ref, {})
            venue_active = not vp.get("status") or str(vp.get("status")).lower() == "active"
            venue_code = str(vp.get("venueCode") or venue_ref).strip().lower()

            chosen_rp: Optional[Dict[str, Any]] = None
            chosen_ev_ms = -1
            for ev_ms, vis_ms, rp in obs_list:
                if ev_ms > as_of_ms:
                    rejected_future_event += 1
                    continue
                if vis_ms > as_of_ms:
                    rejected_late_ingested += 1
                    continue
                if (as_of_ms - ev_ms) > max_age_ms:
                    continue
                if ev_ms >= chosen_ev_ms:
                    chosen_ev_ms = ev_ms
                    chosen_rp = rp

            if chosen_rp is None:
                continue

            ps = chosen_rp.get("pricingSurface") if isinstance(chosen_rp.get("pricingSurface"), dict) else {}
            mult = _unit_multiplier(str(mkp.get("venueSymbol") or ""), inst_p, mkp)
            bid = _finite_float(chosen_rp.get("bidPrice"))
            ask = _finite_float(chosen_rp.get("askPrice"))
            mid_raw = _finite_float(chosen_rp.get("midPrice") if chosen_rp.get("midPrice") is not None else ps.get("markPrice"))
            if math.isfinite(bid) and math.isfinite(ask) and bid > 0.0 and ask >= bid:
                norm_mid = 0.5 * (bid + ask) / mult
                spread_bps = ((ask - bid) / max(0.5 * (bid + ask), 1e-12)) * 1e4
            elif math.isfinite(mid_raw) and mid_raw > 0.0:
                norm_mid = mid_raw / mult
                sp = _finite_float(chosen_rp.get("spreadBps"))
                spread_bps = max(0.0, sp) if math.isfinite(sp) else 5.0
            else:
                continue

            vol_usd = _finite_float(ps.get("volume24hUsd"))
            eff_vol = max(vol_usd, 1.0) if math.isfinite(vol_usd) and vol_usd > 0.0 else 1.0
            prod_kind = str(inst_p.get("productKind") or "").lower()

            if prod_kind == "spot":
                spot_mids_by_und.setdefault(ui, []).append((norm_mid, eff_vol))
                continue
            if prod_kind != "perpetual":
                continue

            iv_hr = _finite_float(
                chosen_rp.get("fundingIntervalHours")
                if chosen_rp.get("fundingIntervalHours") is not None
                else ps.get("fundingIntervalHours")
            )
            raw_period_bps = _finite_float(ps.get("fundingRateBps"))
            rate_hr = _finite_float(
                chosen_rp.get("fundingRateBpsPerHour")
                if chosen_rp.get("fundingRateBpsPerHour") is not None
                else ps.get("fundingRateBpsPerHour")
            )
            if not math.isfinite(rate_hr) and math.isfinite(raw_period_bps) and math.isfinite(iv_hr) and iv_hr > 0.0:
                rate_hr = raw_period_bps / iv_hr

            next_fund_ms = parse_utc_ms_strict(chosen_rp.get("nextFundingAt") or ps.get("nextFundingAt"))
            perp_legs_by_und.setdefault(ui, []).append(
                {
                    "venue_ref": venue_ref,
                    "venue_code": venue_code,
                    "venue_active": venue_active,
                    "corridor_paused": venue_ref in paused_venues,
                    "norm_mid": norm_mid,
                    "spread_bps": spread_bps,
                    "volume_usd": eff_vol,
                    "rate_hr_bps": rate_hr,
                    "interval_hr": iv_hr if math.isfinite(iv_hr) and iv_hr > 0.0 else float("nan"),
                    "next_funding_ms": next_fund_ms,
                }
            )

        cur_mid_by_und = np.full(n_und, np.nan, dtype=np.float64)

        for ui in range(n_und):
            legs = perp_legs_by_und.get(ui, [])
            if not legs:
                continue

            active_legs = [lg for lg in legs if lg["venue_active"]]
            if not active_legs:
                cons_out[ui, ti, 1] = 0.0
                continue

            prim_candidates = [lg for lg in active_legs if primary_code_norm in lg["venue_code"]]
            prim = max(prim_candidates, key=lambda x: x["volume_usd"]) if prim_candidates else max(active_legs, key=lambda x: x["volume_usd"])
            peers = [lg for lg in active_legs if lg is not prim and lg["venue_code"] != prim["venue_code"]]

            cur_mid_by_und[ui] = prim["norm_mid"]

            # 1. Cross-Venue Funding Spread (bps/hr): primary minus peer VWAP (and cross-venue range)
            rates = [lg["rate_hr_bps"] for lg in active_legs if math.isfinite(lg["rate_hr_bps"])]
            if len(rates) >= 2 and peers:
                peer_rates = [(lg["rate_hr_bps"], lg["volume_usd"]) for lg in peers if math.isfinite(lg["rate_hr_bps"])]
                if peer_rates and math.isfinite(prim["rate_hr_bps"]):
                    vw_peer_rate = sum(r * v for r, v in peer_rates) / sum(v for _, v in peer_rates)
                    # Positive when peers have higher funding demand than primary (bullish carry / demand pressure)
                    pred_out[ui, ti, 0] = float(vw_peer_rate - prim["rate_hr_bps"])
                else:
                    pred_out[ui, ti, 0] = float(max(rates) - min(rates))

            # 2. Cross-Venue Price Deviation (bps): peer VWAP mid minus primary mid
            if peers:
                peer_w = sum(lg["volume_usd"] for lg in peers)
                peer_mid = sum(lg["norm_mid"] * lg["volume_usd"] for lg in peers) / max(peer_w, 1e-12)
                avg_m = 0.5 * (peer_mid + prim["norm_mid"])
                if avg_m > 1e-12 and (max(peer_mid, prim["norm_mid"]) / min(peer_mid, prim["norm_mid"])) <= 1.25:
                    pred_out[ui, ti, 1] = float(((peer_mid - prim["norm_mid"]) / avg_m) * 1e4)

                    # 4. Causal Cross-Venue Lead-Lag (bps): current peer step return minus lagged primary step return
                    if math.isfinite(prev_peer_mid[ui]) and prev_peer_mid[ui] > 0.0 and math.isfinite(prev_primary_mid[ui]) and prev_primary_mid[ui] > 0.0:
                        peer_ret_bps = ((peer_mid - prev_peer_mid[ui]) / prev_peer_mid[ui]) * 1e4
                        prim_ret_bps = ((prim["norm_mid"] - prev_primary_mid[ui]) / prev_primary_mid[ui]) * 1e4
                        lag_ref = prev_primary_ret_bps[ui] if math.isfinite(prev_primary_ret_bps[ui]) else prim_ret_bps
                        pred_out[ui, ti, 3] = float(peer_ret_bps - 0.5 * (prim_ret_bps + lag_ref))
                        prev_primary_ret_bps[ui] = prim_ret_bps
                    prev_peer_mid[ui] = peer_mid

                # 5. Liquidity Imbalance Ratio in [-1, 1]
                prim_liq = prim["volume_usd"] / max(prim["spread_bps"], 0.5)
                peer_liq = sum(lg["volume_usd"] / max(lg["spread_bps"], 0.5) for lg in peers)
                pred_out[ui, ti, 4] = float((prim_liq - peer_liq) / max(prim_liq + peer_liq, 1e-12))

                # 7. Settlement Mismatch Constraint (hours of interval mismatch + next-settlement clock skew)
                ivs = [lg["interval_hr"] for lg in active_legs if math.isfinite(lg["interval_hr"])]
                iv_diff = (max(ivs) - min(ivs)) if len(ivs) >= 2 else 0.0
                nf_times = [lg["next_funding_ms"] for lg in active_legs if lg["next_funding_ms"] is not None]
                skew_hr = ((max(nf_times) - min(nf_times)) / 3_600_000.0) if len(nf_times) >= 2 else 0.0
                cons_out[ui, ti, 0] = float(iv_diff + skew_hr)

            prev_primary_mid[ui] = prim["norm_mid"]

            # 3. Spot-Perpetual Basis (bps): `(perp_mid - spot_mid) / spot_mid * 1e4`
            spots = spot_mids_by_und.get(ui)
            if spots:
                sw = sum(v for _, v in spots)
                spot_mid = sum(m * v for m, v in spots) / max(sw, 1e-12)
                if spot_mid > 1e-12:
                    pred_out[ui, ti, 2] = float(((prim["norm_mid"] - spot_mid) / spot_mid) * 1e4)

            # 8. Inventory & Corridor Tradability Score in [0, 1]
            paused_frac = sum(1.0 for lg in active_legs if lg["corridor_paused"]) / float(len(active_legs))
            venue_diversity = min(1.0, len(active_legs) / 2.0)
            spread_health = 1.0 / (1.0 + max(0.0, prim["spread_bps"] - 2.0) / 15.0)
            cons_out[ui, ti, 1] = float(max(0.0, min(1.0, (1.0 - 0.7 * paused_frac) * venue_diversity * spread_health)))

        # 6. Synthetic Parity Deviation (bps): compare direct underlying mid vs basket/implied mid
        if synthetic_parities:
            for target_sym_or_id, basket_legs in synthetic_parities.items():
                target_ui = und_idx.get(target_sym_or_id)
                if target_ui is None:
                    for idx_c, sym_c in enumerate(und_syms):
                        if sym_c == target_sym_or_id:
                            target_ui = idx_c
                            break
                if target_ui is None or not math.isfinite(cur_mid_by_und[target_ui]):
                    continue
                implied_log = 0.0
                ok_basket = True
                for comp_key, weight in basket_legs:
                    comp_ui = und_idx.get(comp_key)
                    if comp_ui is None:
                        for idx_c, sym_c in enumerate(und_syms):
                            if sym_c == comp_key:
                                comp_ui = idx_c
                                break
                    if comp_ui is None or not math.isfinite(cur_mid_by_und[comp_ui]) or cur_mid_by_und[comp_ui] <= 0.0:
                        ok_basket = False
                        break
                    implied_log += float(weight) * math.log(cur_mid_by_und[comp_ui])
                if ok_basket:
                    implied_px = math.exp(implied_log)
                    direct_px = cur_mid_by_und[target_ui]
                    pred_out[target_ui, ti, 5] = float(((implied_px - direct_px) / max(direct_px, 1e-12)) * 1e4)

    return {
        "underlying_ids": und_ids,
        "underlying_symbols": und_syms,
        "as_of_ms": t_grid,
        "predictive_features": pred_out,
        "constraint_features": cons_out,
        "predictive_feature_names": PREDICTIVE_RELATIONAL_FEATURES,
        "constraint_feature_names": CONSTRAINT_RELATIONAL_FEATURES,
        "pit_audit": {
            "rejected_future_event_count": rejected_future_event,
            "rejected_late_ingested_count": rejected_late_ingested,
            "rejected_missing_ingested_count": missing_ingested_count,
            "invalid_event_timestamp_count": invalid_event_count,
        },
    }
