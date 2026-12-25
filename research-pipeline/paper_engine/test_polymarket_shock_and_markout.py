#!/usr/bin/env python3
"""Unit tests for shock-window adaptive L2 recording and strict-PIT 0-fee Maker markout replay."""
from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

THIS_DIR = Path(__file__).resolve().parent
if str(THIS_DIR) not in sys.path:
    sys.path.insert(0, str(THIS_DIR))

import polymarket_combinatorial_l2_scanner as scanner
import polymarket_maker_markout_replay as replay


def _make_comb_frame(
    ts_ms: int,
    *,
    leg_a_bid: float,
    leg_a_ask: float,
    leg_b_bid: float,
    leg_b_ask: float,
    leg_c_bid: float,
    leg_c_ask: float,
    leg_a_bid_sz: float = 100.0,
    leg_a_ask_sz: float = 100.0,
    leg_a_book_ts_ms: int | None = None,
    btc_ret_5m_bps: float | None = 5.0,
    prev_mids: dict | None = None,
    prev_hold_until_ms: int = 0,
) -> dict:
    def _mk_leg(
        mid_id: str,
        q: str,
        bb: float,
        ba: float,
        b_sz: float = 100.0,
        a_sz: float = 100.0,
        book_ts: int | None = None,
    ) -> dict:
        return {
            "market_id": mid_id,
            "condition_id": f"cond-{mid_id}",
            "yes_token_id": f"tok-{mid_id}",
            "question": q,
            "best_bid": bb,
            "best_ask": ba,
            "mid": round(0.5 * (bb + ba), 6),
            "tick_size": 0.01,
            "min_order_size": 5.0,
            "volume_24h_usd": 50_000.0,
            "fee_type": "economics_fees",
            "fee_rate": 0.044,
            "fee_exponent": 1.0,
            "book_timestamp_ms": (ts_ms - 500) if book_ts is None else book_ts,
            "top3_bid_usd": round(bb * b_sz, 2),
            "top3_ask_usd": round(ba * a_sz, 2),
            "top_bids": [[bb, b_sz], [round(bb - 0.01, 4), 200.0]],
            "top_asks": [[ba, a_sz], [round(ba + 0.01, 4), 200.0]],
            "bids": [(bb, b_sz), (round(bb - 0.01, 4), 200.0)],
            "asks": [(ba, a_sz), (round(ba + 0.01, 4), 200.0)],
        }

    ev_meta = {
        "slug": "fed-decision-test",
        "title": "Fed decision test",
        "end_date": "2027-01-31T00:00:00Z",
        "volume_24h_usd": 200_000.0,
        "neg_risk": True,
        "neg_risk_augmented": False,
    }
    legs = [
        _mk_leg("m-cut", "Cut 25bps", leg_a_bid, leg_a_ask, b_sz=leg_a_bid_sz, a_sz=leg_a_ask_sz, book_ts=leg_a_book_ts_ms),
        _mk_leg("m-hold", "Hold", leg_b_bid, leg_b_ask),
        _mk_leg("m-hike", "Hike 25bps", leg_c_bid, leg_c_ask),
    ]
    basket = scanner.evaluate_negrisk_basket(ev_meta, legs, total_market_count=3)
    body = {
        "schema_version": scanner.SCHEMA_VERSION,
        "mode": scanner.MODE_STAMP,
        "captured_utc_ms": ts_ms,
        "captured_iso": "2026-12-25T10:00:00Z",
        "scanned_gamma_events": 10,
        "walked_candidate_events": 1,
        "fetched_l2_books": 3,
        "negrisk_baskets": [basket],
        "implication_pairs": [],
        "summary": {
            "negrisk_total": 1,
            "negrisk_complete_exhaustive": 1,
            "negrisk_taker_arb": 0,
            "negrisk_maker_coherence": 1 if basket["verdict"] == "maker_zero_fee_coherence" else 0,
            "implication_pairs_total": 0,
            "implication_taker_arb": 0,
            "implication_maker_coherence": 0,
        },
    }
    btc_ctx = (
        {
            "source": "bybit_spot_1m",
            "available": True,
            "btc_spot_usd": 95000.0,
            "btc_ret_5m_bps": btc_ret_5m_bps,
            "btc_ret_60m_bps": btc_ret_5m_bps,
            "btc_range_5m_bps": abs(btc_ret_5m_bps),
        }
        if btc_ret_5m_bps is not None
        else {"source": "disabled", "available": False, "btc_spot_usd": None, "btc_ret_5m_bps": None, "btc_ret_60m_bps": None, "btc_range_5m_bps": None}
    )
    body["shock_state"] = scanner.classify_shock_state(
        body,
        prev_mids=prev_mids,
        btc_context=btc_ctx,
        prev_shock_hold_until_ms=prev_hold_until_ms,
    )
    return body


class ShockRecorderAndMarkoutTests(unittest.TestCase):
    def test_shock_classifier_regimes_and_5m_hold_tail(self) -> None:
        t0 = 1_798_200_000_000
        # 1. Calm frame: sum_mid = 0.30 + 0.50 + 0.20 = 1.00
        f0 = _make_comb_frame(
            t0,
            leg_a_bid=0.29, leg_a_ask=0.31,
            leg_b_bid=0.49, leg_b_ask=0.51,
            leg_c_bid=0.19, leg_c_ask=0.21,
            btc_ret_5m_bps=12.0,
        )
        self.assertEqual(f0["shock_state"]["regime"], "calm")
        self.assertFalse(f0["shock_state"]["shock_active"])

        # 2. BTC volatility shock (+75 bps in 5m) activates shock and arms 300s hold tail
        f1 = _make_comb_frame(
            t0 + 60_000,
            leg_a_bid=0.29, leg_a_ask=0.31,
            leg_b_bid=0.49, leg_b_ask=0.51,
            leg_c_bid=0.19, leg_c_ask=0.21,
            btc_ret_5m_bps=75.0,
            prev_mids=scanner.extract_frame_market_mids(f0),
            prev_hold_until_ms=f0["shock_state"]["shock_hold_until_ms"],
        )
        self.assertEqual(f1["shock_state"]["regime"], "btc_volatility_shock")
        self.assertTrue(f1["shock_state"]["shock_active"])
        self.assertEqual(f1["shock_state"]["shock_hold_until_ms"], t0 + 60_000 + 300_000)

        # 3. 120s later BTC calms down -> stays in post_shock_markout_tail
        f2 = _make_comb_frame(
            t0 + 180_000,
            leg_a_bid=0.29, leg_a_ask=0.31,
            leg_b_bid=0.49, leg_b_ask=0.51,
            leg_c_bid=0.19, leg_c_ask=0.21,
            btc_ret_5m_bps=5.0,
            prev_mids=scanner.extract_frame_market_mids(f1),
            prev_hold_until_ms=f1["shock_state"]["shock_hold_until_ms"],
        )
        self.assertEqual(f2["shock_state"]["regime"], "post_shock_markout_tail")
        self.assertTrue(f2["shock_state"]["shock_active"])
        self.assertTrue(f2["shock_state"]["hold_tail_active"])

        # 4. Combinatorial dislocation shock: sum_mid = 0.25 + 0.50 + 0.20 = 0.95 (500bp dislocation)
        f3 = _make_comb_frame(
            t0 + 400_000,
            leg_a_bid=0.24, leg_a_ask=0.26,
            leg_b_bid=0.49, leg_b_ask=0.51,
            leg_c_bid=0.19, leg_c_ask=0.21,
            btc_ret_5m_bps=2.0,
            prev_mids=scanner.extract_frame_market_mids(f2),
            prev_hold_until_ms=f2["shock_state"]["shock_hold_until_ms"],
        )
        self.assertEqual(f3["shock_state"]["regime"], "combinatorial_dislocation_shock")
        self.assertIn("negrisk_dislocation", f3["shock_state"]["triggers"])

    def test_daemon_bounded_cycles_and_hash_chain_continuity(self) -> None:
        t0 = 1_798_200_000_000
        calls = {"n": 0}

        def fake_scan(*, prev_mids, prev_shock_hold_until_ms, shock_thresholds):
            idx = calls["n"]
            calls["n"] += 1
            return _make_comb_frame(
                t0 + idx * 10_000,
                leg_a_bid=0.26 if idx == 1 else 0.29,
                leg_a_ask=0.28 if idx == 1 else 0.31,
                leg_b_bid=0.49, leg_b_ask=0.51,
                leg_c_bid=0.19, leg_c_ask=0.21,
                btc_ret_5m_bps=5.0,
                prev_mids=prev_mids,
                prev_hold_until_ms=prev_shock_hold_until_ms,
            )

        with tempfile.TemporaryDirectory() as tmp:
            sleep_calls = []
            res = scanner.run_continuous_recorder(
                state_dir=tmp,
                interval_secs=60.0,
                shock_interval_secs=10.0,
                max_cycles=4,
                scan_fn=fake_scan,
                sleep_fn=lambda s: sleep_calls.append(s),
            )
            self.assertTrue(res["ok"])
            self.assertEqual(res["cycle_count"], 4)
            # idx 0=calm, idx 1=combinatorial_dislocation_shock, idx 2=polymarket_book_shock (snapback), idx 3=post_shock_markout_tail
            self.assertEqual(res["shock_frame_count"], 3)
            frames = replay.load_verified_combinatorial_tape(Path(tmp) / "snapshots.jsonl")
            self.assertEqual(len(frames), 4)
            self.assertEqual(frames[0]["shock_state"]["regime"], "calm")
            self.assertEqual(frames[1]["shock_state"]["regime"], "combinatorial_dislocation_shock")
            self.assertEqual(frames[2]["shock_state"]["regime"], "polymarket_book_shock")
            self.assertEqual(frames[3]["shock_state"]["regime"], "post_shock_markout_tail")
            status = json.loads((Path(tmp) / "status.json").read_text(encoding="utf-8"))
            self.assertEqual(status["latest_frame_sha256"], frames[-1]["frame_sha256"])
            self.assertEqual(status["shock_state"]["regime"], "post_shock_markout_tail")
            self.assertEqual(status["next_interval_secs"], 10.0)
            self.assertTrue(len(frames[0]["negrisk_baskets"][0]["legs"][0]["top_bids"]) >= 2)

    def test_strict_pit_maker_replay_no_inside_spread_false_fill_and_exact_5m_markout(self) -> None:
        t0 = 1_798_200_000_000
        with tempfile.TemporaryDirectory() as tmp:
            # Frame 0 (t=0): m-cut is wide 0.23/0.27 (mid=0.25), sum_mid=0.95 -> 500bp underround!
            # Passive BUY quote posted inside spread at best_bid + tick = 0.24 (strictly < 0.27 ask).
            f0 = _make_comb_frame(t0, leg_a_bid=0.23, leg_a_ask=0.27, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21)
            # Frame 1 (t=+10s): book unchanged (still 0.23/0.27) -> MUST NOT trigger false fill in EITHER tier!
            f1 = _make_comb_frame(t0 + 10_000, leg_a_bid=0.23, leg_a_ask=0.27, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21)
            # Frame 2 (t=+30s): seller crosses down to 0.22/0.24 -> ask <= 0.24 -> FILLS at 0.24 in strict_through!
            f2 = _make_comb_frame(t0 + 30_000, leg_a_bid=0.22, leg_a_ask=0.24, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21)
            # Frame 3 (t=+330s = fill + 300s): book reverts to fair 0.29/0.31 (mid=0.30, exit_bid=0.29)
            f3 = _make_comb_frame(t0 + 330_000, leg_a_bid=0.29, leg_a_ask=0.31, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21)

            for f in (f0, f1, f2, f3):
                scanner.append_hash_chained_snapshot(tmp, f)

            raw = replay.load_verified_combinatorial_tape(Path(tmp) / "snapshots.jsonl")
            rep = replay.evaluate_tape_grid(
                tape_kind="combinatorial",
                raw_frames=raw,
                edge_grid_bps=(100.0,),
                min_samples_for_verdict=1,
            )
            row = rep["threshold_grid"][0]
            # Strict fill occurs at Frame 2 (t=+30s), NOT Frame 1 (t=+10s)
            self.assertEqual(row["strict_through"]["fill_count"], 1)
            self.assertEqual(row["touch_or_through_diagnostic"]["fill_count"], 1)
            sample = row["sample_strict_fills"][0]
            self.assertEqual(sample["fill_price"], 0.24)
            self.assertEqual(sample["time_to_fill_secs"], 30.0)
            # 5m mid markout: (0.30 - 0.24) * 10_000 = +600 bps
            self.assertEqual(sample["markout_5m"]["markout_mid_bps"], 600.0)
            # 5m liq markout: (0.29 - 0.24)*10000 - parabolic_v2_fee(0.29, 0.044)*10000
            expected_fee = scanner.parabolic_v2_fee_prob(0.29, 0.044, 1.0) * 10_000.0
            self.assertAlmostEqual(sample["markout_5m"]["markout_liq_bps"], round(500.0 - expected_fee, 2), places=2)
            self.assertEqual(row["verdict"], "SHADOW_CANDIDATE_POSITIVE_MARKOUT")
            self.assertFalse(row["executable"])

    def test_nba_tape_replay_and_fail_closed_insufficient_samples(self) -> None:
        t0 = 1_798_200_000_000
        def _mk_nba(ts: int, prev_h: str, bb: float, ba: float, k_mid: float) -> dict:
            body = {
                "schema_version": replay.NBA_TAPE_SCHEMA,
                "execution_mode": scanner.MODE_STAMP,
                "date_iso": "2026-12-25",
                "captured_utc_ms": ts,
                "prev_frame_sha256": prev_h,
                "games": [{
                    "poly_slug": "nba-okc-min-2026-12-25",
                    "away_team": "OKC",
                    "home_team": "MIN",
                    "phase": "pre_game_observing",
                    "kalshi_away_mid": k_mid,
                    "kalshi_home_mid": round(1.0 - k_mid, 4),
                    "away_l2": {
                        "best_bid": bb,
                        "best_ask": ba,
                        "mid_price": round(0.5 * (bb + ba), 4),
                        "crossed": False,
                        "bids": [{"price": bb, "size_shares": 100.0}],
                        "asks": [{"price": ba, "size_shares": 100.0}],
                    },
                    "home_l2": {
                        "best_bid": round(1.0 - ba, 4),
                        "best_ask": round(1.0 - bb, 4),
                        "mid_price": round(1.0 - 0.5 * (bb + ba), 4),
                        "crossed": False,
                        "bids": [{"price": round(1.0 - ba, 4), "size_shares": 100.0}],
                        "asks": [{"price": round(1.0 - bb, 4), "size_shares": 100.0}],
                    },
                }],
            }
            return {**body, "frame_sha256": scanner.sha256_canonical(body)}

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "l2_tape.jsonl"
            # t=0: Poly away 0.50/0.51 (mid 0.505), Kalshi 0.54 -> +350bp lag -> passive BUY @ 0.50
            r0 = _mk_nba(t0, "0" * 64, 0.50, 0.51, 0.54)
            # t=+60s: Poly away drops to 0.49/0.50 -> fills passive BUY @ 0.50 (strict_through, 100 shares >= 25 clip)
            r1 = _mk_nba(t0 + 60_000, r0["frame_sha256"], 0.49, 0.50, 0.50)
            # t=+360s (fill + 300s): Poly away falls further to 0.46/0.47 (mid 0.465) -> adverse selection!
            r2 = _mk_nba(t0 + 360_000, r1["frame_sha256"], 0.46, 0.47, 0.47)
            rows = [r0, r1, r2]
            p.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

            raw = replay.load_verified_nba_tape(p)
            rep = replay.evaluate_tape_grid(
                tape_kind="nba",
                raw_frames=raw,
                edge_grid_bps=(100.0,),
                min_samples_for_verdict=20,
            )
            row = rep["threshold_grid"][0]
            self.assertEqual(row["verdict"], "INSUFFICIENT_SAMPLES")
            self.assertEqual(row["strict_through"]["fill_count"], 1)
            self.assertEqual(row["strict_through"]["horizons"]["300s"]["mean_markout_mid_bps"], -350.0)
            self.assertEqual(row["strict_through"]["horizons"]["300s"]["adverse_selection_rate"], 1.0)

            # Tampering with kalshi_away_mid while keeping frame_sha256 MUST fail closed
            tampered = json.loads(json.dumps(rows))
            tampered[0]["games"][0]["kalshi_away_mid"] = 0.77
            p_bad = Path(tmp) / "l2_tape_tampered.jsonl"
            p_bad.write_text("\n".join(json.dumps(r) for r in tampered) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "canonical SHA-256 mismatch"):
                replay.load_verified_nba_tape(p_bad)

    def test_daemon_restart_restores_shock_hold_window_and_prev_mids(self) -> None:
        t0 = 1_798_200_000_000
        with tempfile.TemporaryDirectory() as tmp:
            # First run: BTC shock triggers 300s hold deadline at t0 + 300_000
            scanner.run_continuous_recorder(
                state_dir=tmp,
                interval_secs=60.0,
                shock_interval_secs=10.0,
                shock_hold_secs=300.0,
                max_cycles=1,
                scan_fn=lambda **kw: _make_comb_frame(
                    t0,
                    leg_a_bid=0.29, leg_a_ask=0.31,
                    leg_b_bid=0.49, leg_b_ask=0.51,
                    leg_c_bid=0.19, leg_c_ask=0.21,
                    btc_ret_5m_bps=80.0,
                    prev_mids=kw["prev_mids"],
                    prev_hold_until_ms=kw["prev_shock_hold_until_ms"],
                ),
                sleep_fn=lambda _: None,
            )
            # Restart 10s later with calm inputs -> MUST restore hold deadline and stay in post_shock_markout_tail
            res2 = scanner.run_continuous_recorder(
                state_dir=tmp,
                interval_secs=60.0,
                shock_interval_secs=10.0,
                shock_hold_secs=300.0,
                max_cycles=1,
                scan_fn=lambda **kw: _make_comb_frame(
                    t0 + 10_000,
                    leg_a_bid=0.29, leg_a_ask=0.31,
                    leg_b_bid=0.49, leg_b_ask=0.51,
                    leg_c_bid=0.19, leg_c_ask=0.21,
                    btc_ret_5m_bps=2.0,
                    prev_mids=kw["prev_mids"],
                    prev_hold_until_ms=kw["prev_shock_hold_until_ms"],
                ),
                sleep_fn=lambda _: None,
            )
            self.assertEqual(res2["shock_frame_count"], 1)
            status = json.loads((Path(tmp) / "status.json").read_text(encoding="utf-8"))
            self.assertEqual(status["shock_state"]["regime"], "post_shock_markout_tail")
            self.assertEqual(status["next_interval_secs"], 10.0)

    def test_strict_fill_requires_clip_depth_and_excludes_stale_books(self) -> None:
        t0 = 1_798_200_000_000
        with tempfile.TemporaryDirectory() as tmp:
            # Frame 0: fresh dislocation -> passive BUY @ 0.24 for clip_shares=25
            f0 = _make_comb_frame(t0, leg_a_bid=0.23, leg_a_ask=0.27, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21)
            # Frame 1: opposing ask crosses to 0.24 but ONLY 5 shares (< 25 clip) -> MUST NOT fill!
            f1 = _make_comb_frame(t0 + 10_000, leg_a_bid=0.22, leg_a_ask=0.24, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21, leg_a_ask_sz=5.0)
            # Frame 2: stale book timestamp (8000s old) crosses with 500 shares -> MUST be excluded!
            f2 = _make_comb_frame(t0 + 20_000, leg_a_bid=0.22, leg_a_ask=0.24, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21, leg_a_ask_sz=500.0, leg_a_book_ts_ms=t0 - 8_000_000)
            # Frame 3: fresh book crosses with 50 shares (>= 25 clip) -> FILLS!
            f3 = _make_comb_frame(t0 + 30_000, leg_a_bid=0.22, leg_a_ask=0.24, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21, leg_a_ask_sz=50.0)
            # Frame 4 (t=+330s): stale book timestamp predating fill -> MUST NOT resolve 5m markout!
            f4 = _make_comb_frame(t0 + 330_000, leg_a_bid=0.35, leg_a_ask=0.37, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21, leg_a_book_ts_ms=t0 + 5_000)

            for f in (f0, f1, f2, f3, f4):
                scanner.append_hash_chained_snapshot(tmp, f)

            raw = replay.load_verified_combinatorial_tape(Path(tmp) / "snapshots.jsonl")
            rep = replay.evaluate_tape_grid(
                tape_kind="combinatorial",
                raw_frames=raw,
                edge_grid_bps=(100.0,),
                clip_shares=25.0,
                min_samples_for_verdict=1,
            )
            self.assertEqual(rep["stale_books_excluded"], 1)
            row = rep["threshold_grid"][0]
            self.assertEqual(row["strict_through"]["insufficient_depth_cross_count"], 1)
            self.assertEqual(row["strict_through"]["fill_count"], 1)
            self.assertEqual(row["sample_strict_fills"][0]["time_to_fill_secs"], 30.0)
            # Stale Frame 4 (book_timestamp_ms < fill_ms) must NOT resolve 5m markout
            self.assertIsNone(row["sample_strict_fills"][0]["markout_5m"])
            self.assertEqual(row["verdict"], "INSUFFICIENT_SAMPLES")

    def test_markout_horizon_uses_book_timestamp_and_exit_depth_vwap(self) -> None:
        t0 = 1_798_200_000_000
        with tempfile.TemporaryDirectory() as tmp:
            # Frame 0: dislocation -> passive BUY @ 0.24 for clip_shares=25
            f0 = _make_comb_frame(t0, leg_a_bid=0.23, leg_a_ask=0.27, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21)
            # Frame 1 (t=+30s): fills at 0.24 (50 shares >= 25 clip)
            f1 = _make_comb_frame(t0 + 30_000, leg_a_bid=0.22, leg_a_ask=0.24, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21, leg_a_ask_sz=50.0)
            # Frame 2 (t=+330s): captured at +300s, BUT book_timestamp_ms is fill + 1s (outside 300s +/- 90s tolerance!) -> MUST NOT resolve 5m markout!
            f2 = _make_comb_frame(t0 + 330_000, leg_a_bid=0.35, leg_a_ask=0.37, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21, leg_a_book_ts_ms=t0 + 31_000)

            for f in (f0, f1, f2):
                scanner.append_hash_chained_snapshot(tmp, f)

            raw = replay.load_verified_combinatorial_tape(Path(tmp) / "snapshots.jsonl")
            rep_stale_h = replay.evaluate_tape_grid(
                tape_kind="combinatorial",
                raw_frames=raw,
                edge_grid_bps=(100.0,),
                clip_shares=25.0,
                min_samples_for_verdict=1,
            )
            self.assertIsNone(rep_stale_h["threshold_grid"][0]["sample_strict_fills"][0]["markout_5m"])

        with tempfile.TemporaryDirectory() as tmp:
            # Thin top-bid exit depth test: 1 share @ 0.29 + 24 shares @ 0.20 (avg VWAP < 0.24 fill -> negative liq markout!)
            f0 = _make_comb_frame(t0, leg_a_bid=0.23, leg_a_ask=0.27, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21)
            f1 = _make_comb_frame(t0 + 30_000, leg_a_bid=0.22, leg_a_ask=0.24, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21, leg_a_ask_sz=50.0)
            f2 = _make_comb_frame(t0 + 330_000, leg_a_bid=0.29, leg_a_ask=0.31, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21, leg_a_bid_sz=1.0)
            # Replace second bid level with 24 shares @ 0.20 (deep slippage)
            f2["negrisk_baskets"][0]["legs"][0]["top_bids"] = [[0.29, 1.0], [0.20, 24.0]]

            for f in (f0, f1, f2):
                scanner.append_hash_chained_snapshot(tmp, f)

            raw = replay.load_verified_combinatorial_tape(Path(tmp) / "snapshots.jsonl")
            rep_thin = replay.evaluate_tape_grid(
                tape_kind="combinatorial",
                raw_frames=raw,
                edge_grid_bps=(100.0,),
                clip_shares=25.0,
                min_samples_for_verdict=1,
            )
            row = rep_thin["threshold_grid"][0]
            m5 = row["sample_strict_fills"][0]["markout_5m"]
            self.assertIsNotNone(m5)
            # Mid markout looks positive (+600bp), but VWAP exit = (1*0.29 + 24*0.20)/25 = 0.2036 -> deeply negative!
            self.assertEqual(m5["markout_mid_bps"], 600.0)
            self.assertAlmostEqual(m5["future_exit_vwap"], 0.2036, places=4)
            self.assertLess(m5["markout_liq_bps"], -300.0)
            self.assertEqual(row["verdict"], "NO_PROMOTION_LIQUIDATION_COST_EXCEEDS_EDGE")

    def test_zero_fee_rate_preserved_book_latency_and_custom_max_book_age(self) -> None:
        t0 = 1_798_200_000_000
        with tempfile.TemporaryDirectory() as tmp:
            # Frame 0: dislocation -> passive BUY @ 0.24, explicitly zero fee_rate=0.0
            f0 = _make_comb_frame(t0, leg_a_bid=0.23, leg_a_ask=0.27, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21)
            # Frame 1 (captured at t0+10s, BUT book_timestamp_ms=t0+500ms < min_post_latency_ms=1000ms) -> MUST NOT fill!
            f1 = _make_comb_frame(t0 + 10_000, leg_a_bid=0.22, leg_a_ask=0.24, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21, leg_a_book_ts_ms=t0 + 500)
            # Frame 2 (t0+30s): valid fill with book_timestamp_ms=t0+29.5s
            f2 = _make_comb_frame(t0 + 30_000, leg_a_bid=0.22, leg_a_ask=0.24, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21)
            # Frame 3: captured 2h later (t0+30s+7200s), book_timestamp_ms at exact +300s markout (t0+330s) -> resolves only when max_book_age_secs=10000 is forwarded!
            f3 = _make_comb_frame(t0 + 30_000 + 7_200_000, leg_a_bid=0.29, leg_a_ask=0.31, leg_b_bid=0.49, leg_b_ask=0.51, leg_c_bid=0.19, leg_c_ask=0.21, leg_a_book_ts_ms=t0 + 330_000)
            for f in (f0, f1, f2, f3):
                for leg in f["negrisk_baskets"][0]["legs"]:
                    leg["fee_rate"] = 0.0
                scanner.append_hash_chained_snapshot(tmp, f)

            raw = replay.load_verified_combinatorial_tape(Path(tmp) / "snapshots.jsonl")
            rep = replay.evaluate_tape_grid(
                tape_kind="combinatorial",
                raw_frames=raw,
                edge_grid_bps=(100.0,),
                clip_shares=25.0,
                min_post_latency_ms=1000,
                max_book_age_secs=10_000.0,
                min_samples_for_verdict=1,
            )
            row = rep["threshold_grid"][0]
            self.assertEqual(row["strict_through"]["fill_count"], 1)
            sample = row["sample_strict_fills"][0]
            # Filled at Frame 2 (t=+30s), NOT Frame 1 (book_ts < t0+1000ms)
            self.assertEqual(sample["time_to_fill_secs"], 30.0)
            # Markout resolved using forwarded max_book_age_secs=10000 and fee_rate=0.0 -> exit_v2_fee_bps == 0.0
            self.assertIsNotNone(sample["markout_5m"])
            self.assertEqual(sample["markout_5m"]["exit_v2_fee_bps"], 0.0)
            self.assertEqual(sample["markout_5m"]["markout_liq_bps"], 500.0)
            self.assertEqual(row["verdict"], "SHADOW_CANDIDATE_POSITIVE_MARKOUT")


if __name__ == "__main__":
    unittest.main()
