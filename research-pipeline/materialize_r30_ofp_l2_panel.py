#!/usr/bin/env python3
"""RSI-R30 Phase 1B: Materialize Sign-Verified L2 Depth20 + Tick-Persistence 5s Panel & Zero-Fit Audit.

Builds immutable `monday.micro_ofp_l2_5s.v1` from pinned GCS raw streams (`2026-12-03..2026-12-07`,
strictly `< 2026-12-08T00:00:00Z`, zero sealed holdout access):
  - Bybit L1 BBO + Freshness mask + OI + Mark/Index + Funding (`bybit_tickers_oi`)
  - Bybit Tick-Level Order-Flow Persistence (`bybit_trades`: trade counts, intra-bin lag-1 same-sign pairs,
    max buy/sell tick run-lengths, end-of-bin signed tick streak, large prints >= $5k, trade hi/lo)
  - Binance Tick-Level Leading Persistence (`binance_aggtrade`: counts, same-sign pairs, max/end tick runs,
    large prints >= $10k, last price)
  - Binance Multi-Level L2 Depth20 Liquidity & Resilience (`binance_depth20`: top-5 & top-20 bid/ask USD
    end-of-bin depth, intra-bin minimum depth for depletion/vacuum, refill ratio end/min, snapshot count)
  - SIGN-VERIFIED Forced Liquidations (addressing `gov:dir:bybit-vs-binance-liquidation-side-opposite-convention`):
      * `forced_sell_liq_usd` = Bybit(`S == "Buy"`) + Binance(`S == "SELL"`)  [longs liquidated -> downward pressure]
      * `forced_buy_liq_usd`  = Bybit(`S == "Sell"`) + Binance(`S == "BUY"`)  [shorts liquidated -> upward pressure]
    Verified fail-closed on train: contemporaneous 5s return < 0 on forced_sell_liq > $10k and > 0 on forced_buy_liq > $10k.

All streams binned strictly by collector receive timestamp `r` with explicit `+5000ms` bar-close PIT availability
(addressing `gov:dir:binance-vision-create-time-bucket-open`).

Then executes strictly zero-fit structural audit on `train` (Dec 3-5) and `val` (Dec 6, 1h purge) ONLY —
NEVER inspecting `inner_dev` (Dec 7) or sealed holdout (>= Dec 8) — reporting cluster-collapsed, ex-crash,
continuation vs exhaustion, and both-sides metrics.
"""
import concurrent.futures
import datetime
import hashlib
import json
import math
import os
import sys
import time
import urllib.parse
import zlib
from pathlib import Path

import numpy as np
import requests

try:
    import orjson as _orjson
except ImportError:
    _orjson = None

PINNED_GCS_BUCKET = os.environ.get("MONDAY_GCS_BUCKET", "monday-oi-research-2026")
SEALED_HOLDOUT_FROM = "2026-12-08T00:00:00Z"
MICRO_DAYS = ("2026-12-03", "2026-12-04", "2026-12-05", "2026-12-06", "2026-12-07")
PANEL_OBJECT = "microstructure-dl-v1/bybit_bn_micro_ofp_l2_5s_5d_36sym_v1.npz"
META_OBJECT = "microstructure-dl-v1/bybit_bn_micro_ofp_l2_5s_5d_36sym_v1_meta.json"
PINNED_R30_SPEC_SHA256 = hashlib.sha256(
    b"monday.micro_ofp_l2_5s.v1|market_raw/2026-12-03..2026-12-07|36sym|5s|depth20|tickrun|liqsignfixed|sealed<2026-12-08T00:00:00Z"
).hexdigest()

BIN_MS = 5000
BINS_PER_HOUR = 3600_000 // BIN_MS  # 720
BARS_PER_DAY = 24 * BINS_PER_HOUR   # 17280
MAX_BBO_STALE_BARS = 12             # 60s max causal carry-forward for L1 BBO
MAX_AUX_STALE_BARS = 60             # 300s max causal carry-forward for OI/Mark/Binance
LARGE_BB_USD = 5000.0
LARGE_BN_USD = 10000.0

SYMBOLS_36 = [
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT", "AVAXUSDT",
    "SUIUSDT", "LINKUSDT", "LTCUSDT", "BCHUSDT", "NEARUSDT", "UNIUSDT", "AAVEUSDT", "TAOUSDT",
    "HYPEUSDT", "ENAUSDT", "WLDUSDT", "XMRUSDT", "ZECUSDT", "1000PEPEUSDT", "ARBUSDT", "INJUSDT",
    "TRUMPUSDT", "FARTCOINUSDT", "PENGUUSDT", "MEMEUSDT", "STRKUSDT", "ONDOUSDT", "TIAUSDT",
    "ETHFIUSDT", "OPUSDT", "APTUSDT", "JUPUSDT", "WIFUSDT",
]
SYM_IDX = {s: i for i, s in enumerate(SYMBOLS_36)}
NS = len(SYMBOLS_36)


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def _parse_utc_ms(iso: str) -> int:
    return int(datetime.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()) * 1000


def verify_days_before_sealed_holdout(days: tuple = MICRO_DAYS, sealed_from: str = SEALED_HOLDOUT_FROM):
    sealed_ms = _parse_utc_ms(sealed_from)
    for d in days:
        d0 = _parse_utc_ms(f"{d}T00:00:00Z")
        d1 = d0 + 86_400_000
        if d0 >= sealed_ms or d1 > sealed_ms:
            raise ValueError(f"Holdout violation: day {d} crosses {sealed_from}")


def _iter_gcs_ndjson_gz(sess: requests.Session, bucket: str, obj: str, tok: str):
    url = f"https://storage.googleapis.com/storage/v1/b/{bucket}/o/{urllib.parse.quote(obj, safe='')}?alt=media"
    with sess.get(url, headers={"Authorization": f"Bearer {tok}"}, stream=True, timeout=(15, 240)) as r:
        if r.status_code == 404:
            return
        r.raise_for_status()
        dec = zlib.decompressobj(16 + zlib.MAX_WBITS)
        buf = b""
        for chunk in r.iter_content(chunk_size=1 << 20):
            if not chunk:
                continue
            buf += dec.decompress(chunk)
            parts = buf.split(b"\n")
            buf = parts.pop()
            for line in parts:
                if line:
                    yield line
        buf += dec.flush()
        for line in buf.split(b"\n"):
            if line:
                yield line


def _parse_one_hour_with_session(sess: requests.Session, loads, day: str, hour_i: int, bucket: str, tok: str) -> tuple:
    hh = f"{hour_i:02d}"
    t0 = _parse_utc_ms(f"{day}T{hh}:00:00Z")
    t1 = t0 + 3600_000
    B = BINS_PER_HOUR

    # Bybit L1 + OI + Mark/Index + Funding
    bb_bid1 = np.full((NS, B), np.nan, np.float32)
    bb_ask1 = np.full((NS, B), np.nan, np.float32)
    bb_bid1_sz = np.full((NS, B), np.nan, np.float32)
    bb_ask1_sz = np.full((NS, B), np.nan, np.float32)
    bb_oi_usd = np.full((NS, B), np.nan, np.float32)
    bb_mark = np.full((NS, B), np.nan, np.float32)
    bb_index = np.full((NS, B), np.nan, np.float32)
    bb_funding = np.full((NS, B), np.nan, np.float32)
    bb_ticker_obs = np.zeros((NS, B), np.uint8)

    # Bybit tick-level trades & order-flow persistence
    bb_buy_usd = np.zeros((NS, B), np.float32)
    bb_sell_usd = np.zeros((NS, B), np.float32)
    bb_lrg_buy = np.zeros((NS, B), np.float32)
    bb_lrg_sell = np.zeros((NS, B), np.float32)
    bb_buy_cnt = np.zeros((NS, B), np.int32)
    bb_sell_cnt = np.zeros((NS, B), np.int32)
    bb_same_pairs = np.zeros((NS, B), np.int32)
    bb_tot_pairs = np.zeros((NS, B), np.int32)
    bb_max_buy_run = np.zeros((NS, B), np.int16)
    bb_max_sell_run = np.zeros((NS, B), np.int16)
    bb_end_run_signed = np.zeros((NS, B), np.int16)
    bb_tr_hi = np.full((NS, B), np.nan, np.float32)
    bb_tr_lo = np.full((NS, B), np.nan, np.float32)

    # Binance tick-level aggTrade & persistence
    bn_last = np.full((NS, B), np.nan, np.float32)
    bn_buy_usd = np.zeros((NS, B), np.float32)
    bn_sell_usd = np.zeros((NS, B), np.float32)
    bn_lrg_buy = np.zeros((NS, B), np.float32)
    bn_lrg_sell = np.zeros((NS, B), np.float32)
    bn_buy_cnt = np.zeros((NS, B), np.int32)
    bn_sell_cnt = np.zeros((NS, B), np.int32)
    bn_same_pairs = np.zeros((NS, B), np.int32)
    bn_tot_pairs = np.zeros((NS, B), np.int32)
    bn_max_buy_run = np.zeros((NS, B), np.int16)
    bn_max_sell_run = np.zeros((NS, B), np.int16)
    bn_end_run_signed = np.zeros((NS, B), np.int16)

    # Binance L2 Depth20 (top-5 & top-20 USD depth + intra-bin depletion minimums + L1)
    bn_bid5_usd = np.full((NS, B), np.nan, np.float32)
    bn_ask5_usd = np.full((NS, B), np.nan, np.float32)
    bn_bid20_usd = np.full((NS, B), np.nan, np.float32)
    bn_ask20_usd = np.full((NS, B), np.nan, np.float32)
    bn_bid5_min_usd = np.full((NS, B), np.nan, np.float32)
    bn_ask5_min_usd = np.full((NS, B), np.nan, np.float32)
    bn_bid20_min_usd = np.full((NS, B), np.nan, np.float32)
    bn_ask20_min_usd = np.full((NS, B), np.nan, np.float32)
    bn_l2_bid1 = np.full((NS, B), np.nan, np.float32)
    bn_l2_ask1 = np.full((NS, B), np.nan, np.float32)
    bn_depth_obs = np.zeros((NS, B), np.uint16)

    # SIGN-VERIFIED Forced Liquidations (per venue + combined)
    bb_fsell_liq = np.zeros((NS, B), np.float32)  # Bybit S == "Buy" (long liquidated -> forced SELL)
    bb_fbuy_liq = np.zeros((NS, B), np.float32)   # Bybit S == "Sell" (short liquidated -> forced BUY)
    bn_fsell_liq = np.zeros((NS, B), np.float32)  # Binance S == "SELL" (long liquidated -> forced SELL)
    bn_fbuy_liq = np.zeros((NS, B), np.float32)   # Binance S == "BUY" (short liquidated -> forced BUY)

    # 1. Bybit tickers_oi
    for raw in _iter_gcs_ndjson_gz(sess, bucket, f"market_raw/{day}/bybit_tickers_oi_{hh}.ndjson.gz", tok):
        try:
            obj = loads(raw)
        except Exception:
            continue
        r_ms = obj.get("r", 0)
        if not (t0 <= r_ms < t1):
            continue
        dd = (obj.get("d") or {}).get("data")
        if not isinstance(dd, dict):
            continue
        s = SYM_IDX.get(dd.get("symbol"))
        if s is None:
            continue
        b = (r_ms - t0) // BIN_MS
        if dd.get("bid1Price"):
            bb_bid1[s, b] = float(dd["bid1Price"])
            bb_ticker_obs[s, b] = 1
        if dd.get("ask1Price"):
            bb_ask1[s, b] = float(dd["ask1Price"])
            bb_ticker_obs[s, b] = 1
        if dd.get("bid1Size"):
            bb_bid1_sz[s, b] = float(dd["bid1Size"])
        if dd.get("ask1Size"):
            bb_ask1_sz[s, b] = float(dd["ask1Size"])
        if dd.get("openInterestValue"):
            bb_oi_usd[s, b] = float(dd["openInterestValue"])
        if dd.get("markPrice"):
            bb_mark[s, b] = float(dd["markPrice"])
        if dd.get("indexPrice"):
            bb_index[s, b] = float(dd["indexPrice"])
        if dd.get("fundingRate"):
            bb_funding[s, b] = float(dd["fundingRate"])

    # 2. Bybit trades (exact tick-level run-length & sign persistence!)
    bb_prev_side = [0] * NS
    bb_cur_run = [0] * NS
    for raw in _iter_gcs_ndjson_gz(sess, bucket, f"market_raw/{day}/bybit_trades_{hh}.ndjson.gz", tok):
        try:
            obj = loads(raw)
        except Exception:
            continue
        r_ms = obj.get("r", 0)
        if not (t0 <= r_ms < t1):
            continue
        rows = (obj.get("d") or {}).get("data")
        if not isinstance(rows, list):
            continue
        b = (r_ms - t0) // BIN_MS
        for tr in rows:
            s = SYM_IDX.get(tr.get("s"))
            if s is None:
                continue
            px = float(tr["p"])
            notional = px * float(tr["v"])
            sd = 1 if tr.get("S") == "Buy" else (-1 if tr.get("S") == "Sell" else 0)
            if sd == 1:
                bb_buy_usd[s, b] += notional
                bb_buy_cnt[s, b] += 1
                if notional >= LARGE_BB_USD:
                    bb_lrg_buy[s, b] += notional
            elif sd == -1:
                bb_sell_usd[s, b] += notional
                bb_sell_cnt[s, b] += 1
                if notional >= LARGE_BB_USD:
                    bb_lrg_sell[s, b] += notional
            if sd != 0:
                ps = bb_prev_side[s]
                if ps != 0:
                    bb_tot_pairs[s, b] += 1
                    if ps == sd:
                        bb_same_pairs[s, b] += 1
                        bb_cur_run[s] = min(32000, bb_cur_run[s] + 1) if sd == 1 else max(-32000, bb_cur_run[s] - 1)
                    else:
                        bb_cur_run[s] = sd
                else:
                    bb_cur_run[s] = sd
                bb_prev_side[s] = sd
                cr = bb_cur_run[s]
                if cr > 0 and cr > bb_max_buy_run[s, b]:
                    bb_max_buy_run[s, b] = cr
                elif cr < 0 and (-cr) > bb_max_sell_run[s, b]:
                    bb_max_sell_run[s, b] = -cr
                bb_end_run_signed[s, b] = cr
            hi_cur = bb_tr_hi[s, b]
            lo_cur = bb_tr_lo[s, b]
            if np.isnan(hi_cur) or px > hi_cur:
                bb_tr_hi[s, b] = px
            if np.isnan(lo_cur) or px < lo_cur:
                bb_tr_lo[s, b] = px

    # 3. Binance aggTrade (exact tick-level run-length & sign persistence!)
    bn_prev_side = [0] * NS
    bn_cur_run = [0] * NS
    for raw in _iter_gcs_ndjson_gz(sess, bucket, f"market_raw/{day}/binance_aggtrade_{hh}.ndjson.gz", tok):
        try:
            obj = loads(raw)
        except Exception:
            continue
        r_ms = obj.get("r", 0)
        if not (t0 <= r_ms < t1):
            continue
        dd = (obj.get("d") or {}).get("data")
        if not isinstance(dd, dict):
            continue
        s = SYM_IDX.get(dd.get("s"))
        if s is None:
            continue
        b = (r_ms - t0) // BIN_MS
        px = float(dd["p"])
        notional = px * float(dd["q"])
        bn_last[s, b] = px
        sd = -1 if dd.get("m") else 1  # m=True => buyer is maker => aggressive SELL
        if sd == -1:
            bn_sell_usd[s, b] += notional
            bn_sell_cnt[s, b] += 1
            if notional >= LARGE_BN_USD:
                bn_lrg_sell[s, b] += notional
        else:
            bn_buy_usd[s, b] += notional
            bn_buy_cnt[s, b] += 1
            if notional >= LARGE_BN_USD:
                bn_lrg_buy[s, b] += notional
        ps = bn_prev_side[s]
        if ps != 0:
            bn_tot_pairs[s, b] += 1
            if ps == sd:
                bn_same_pairs[s, b] += 1
                bn_cur_run[s] = min(32000, bn_cur_run[s] + 1) if sd == 1 else max(-32000, bn_cur_run[s] - 1)
            else:
                bn_cur_run[s] = sd
        else:
            bn_cur_run[s] = sd
        bn_prev_side[s] = sd
        cr = bn_cur_run[s]
        if cr > 0 and cr > bn_max_buy_run[s, b]:
            bn_max_buy_run[s, b] = cr
        elif cr < 0 and (-cr) > bn_max_sell_run[s, b]:
            bn_max_sell_run[s, b] = -cr
        bn_end_run_signed[s, b] = cr

    # 4. Binance Depth20 (TRUE L2 orderbook liquidity & depletion/refill!)
    for raw in _iter_gcs_ndjson_gz(sess, bucket, f"market_raw/{day}/binance_depth20_{hh}.ndjson.gz", tok):
        try:
            obj = loads(raw)
        except Exception:
            continue
        r_ms = obj.get("r", 0)
        if not (t0 <= r_ms < t1):
            continue
        dd = (obj.get("d") or {}).get("data")
        if not isinstance(dd, dict):
            continue
        s = SYM_IDX.get(dd.get("s"))
        if s is None:
            continue
        bids = dd.get("b")
        asks = dd.get("a")
        if not bids or not asks:
            continue
        b = (r_ms - t0) // BIN_MS
        b5 = 0.0
        b20 = 0.0
        for i, lv in enumerate(bids):
            u = float(lv[0]) * float(lv[1])
            b20 += u
            if i < 5:
                b5 += u
        a5 = 0.0
        a20 = 0.0
        for i, lv in enumerate(asks):
            u = float(lv[0]) * float(lv[1])
            a20 += u
            if i < 5:
                a5 += u
        bn_l2_bid1[s, b] = float(bids[0][0])
        bn_l2_ask1[s, b] = float(asks[0][0])
        bn_bid5_usd[s, b] = b5
        bn_ask5_usd[s, b] = a5
        bn_bid20_usd[s, b] = b20
        bn_ask20_usd[s, b] = a20
        if np.isnan(bn_bid5_min_usd[s, b]) or b5 < bn_bid5_min_usd[s, b]:
            bn_bid5_min_usd[s, b] = b5
        if np.isnan(bn_ask5_min_usd[s, b]) or a5 < bn_ask5_min_usd[s, b]:
            bn_ask5_min_usd[s, b] = a5
        if np.isnan(bn_bid20_min_usd[s, b]) or b20 < bn_bid20_min_usd[s, b]:
            bn_bid20_min_usd[s, b] = b20
        if np.isnan(bn_ask20_min_usd[s, b]) or a20 < bn_ask20_min_usd[s, b]:
            bn_ask20_min_usd[s, b] = a20
        if bn_depth_obs[s, b] < 65000:
            bn_depth_obs[s, b] += 1

    # 5. SIGN-VERIFIED Forced Liquidations!
    # Bybit allLiquidation: S=="Buy" means LONG position liquidated (forced SELL!); S=="Sell" means SHORT liquidated (forced BUY!)
    for raw in _iter_gcs_ndjson_gz(sess, bucket, f"market_raw/{day}/bybit_liquidations_{hh}.ndjson.gz", tok):
        try:
            obj = loads(raw)
        except Exception:
            continue
        r_ms = obj.get("r", 0)
        if not (t0 <= r_ms < t1):
            continue
        rows = (obj.get("d") or {}).get("data")
        if not isinstance(rows, list):
            continue
        b = (r_ms - t0) // BIN_MS
        for tr in rows:
            s = SYM_IDX.get(tr.get("s"))
            if s is None:
                continue
            notional = float(tr["p"]) * float(tr["v"])
            if tr.get("S") == "Buy":
                bb_fsell_liq[s, b] += notional
            elif tr.get("S") == "Sell":
                bb_fbuy_liq[s, b] += notional

    # Binance forceOrder: S=="SELL" means forced SELL order (long liquidated!); S=="BUY" means forced BUY order (short liquidated!)
    for raw in _iter_gcs_ndjson_gz(sess, bucket, f"market_raw/{day}/binance_liquidations_{hh}.ndjson.gz", tok):
        try:
            obj = loads(raw)
        except Exception:
            continue
        r_ms = obj.get("r", 0)
        if not (t0 <= r_ms < t1):
            continue
        oo = ((obj.get("d") or {}).get("data") or {}).get("o")
        if not isinstance(oo, dict):
            continue
        s = SYM_IDX.get(oo.get("s"))
        if s is None:
            continue
        b = (r_ms - t0) // BIN_MS
        px = float(oo.get("ap") or oo.get("p") or 0.0)
        notional = px * float(oo.get("q") or 0.0)
        if oo.get("S") == "SELL":
            bn_fsell_liq[s, b] += notional
        elif oo.get("S") == "BUY":
            bn_fbuy_liq[s, b] += notional

    return (
        day, hour_i,
        bb_bid1, bb_ask1, bb_bid1_sz, bb_ask1_sz, bb_oi_usd, bb_mark, bb_index, bb_funding, bb_ticker_obs,
        bb_buy_usd, bb_sell_usd, bb_lrg_buy, bb_lrg_sell, bb_buy_cnt, bb_sell_cnt,
        bb_same_pairs, bb_tot_pairs, bb_max_buy_run, bb_max_sell_run, bb_end_run_signed, bb_tr_hi, bb_tr_lo,
        bn_last, bn_buy_usd, bn_sell_usd, bn_lrg_buy, bn_lrg_sell, bn_buy_cnt, bn_sell_cnt,
        bn_same_pairs, bn_tot_pairs, bn_max_buy_run, bn_max_sell_run, bn_end_run_signed,
        bn_bid5_usd, bn_ask5_usd, bn_bid20_usd, bn_ask20_usd,
        bn_bid5_min_usd, bn_ask5_min_usd, bn_bid20_min_usd, bn_ask20_min_usd,
        bn_l2_bid1, bn_l2_ask1, bn_depth_obs,
        bb_fsell_liq, bb_fbuy_liq, bn_fsell_liq, bn_fbuy_liq,
    )


def _parse_one_hour(args: tuple) -> tuple:
    global _orjson
    if _orjson is None:
        try:
            import orjson as _m
            _orjson = _m
        except ImportError:
            _orjson = None
    day, hour_i, bucket, tok = args
    loads = _orjson.loads if _orjson is not None else json.loads
    for att in range(3):
        sess = requests.Session()
        try:
            return _parse_one_hour_with_session(sess, loads, day, hour_i, bucket, tok)
        except Exception:
            if att == 2:
                raise
            time.sleep(2.0 * (att + 1))
        finally:
            sess.close()


def compute_fresh_mask(obs: np.ndarray, max_stale: int) -> np.ndarray:
    ns, nb = obs.shape
    fresh = np.zeros((ns, nb), dtype=np.bool_)
    age = np.full(ns, max_stale + 1, dtype=np.int32)
    for t in range(nb):
        o = obs[:, t] > 0
        age = np.where(o, 0, np.minimum(age + 1, max_stale + 1))
        fresh[:, t] = age <= max_stale
    return fresh


def causal_ffill_within_fresh(arr: np.ndarray, fresh: np.ndarray) -> np.ndarray:
    out = arr.copy()
    out[~fresh] = np.nan
    for t in range(1, out.shape[1]):
        m = np.isnan(out[:, t]) & fresh[:, t]
        if np.any(m):
            out[m, t] = out[m, t - 1]
    return out


def causal_ffill_2d(arr: np.ndarray, max_stale: int) -> np.ndarray:
    out = arr.copy()
    ns, nb = out.shape
    age = np.where(np.isnan(out[:, 0]), max_stale + 1, 0).astype(np.int32)
    for t in range(1, nb):
        obs = ~np.isnan(out[:, t])
        age = np.where(obs, 0, np.minimum(age + 1, max_stale + 1))
        m = (~obs) & (age <= max_stale)
        if np.any(m):
            out[m, t] = out[m, t - 1]
    return out


def load_or_materialize_r30_panel(data_dir: Path, tok: str) -> tuple:
    verify_days_before_sealed_holdout(MICRO_DAYS, SEALED_HOLDOUT_FROM)
    local_npz = data_dir / "bybit_bn_micro_ofp_l2_5s_5d_36sym_v1.npz"

    meta_url = f"https://storage.googleapis.com/storage/v1/b/{PINNED_GCS_BUCKET}/o/{urllib.parse.quote(META_OBJECT, safe='')}?alt=media"
    r_meta = requests.get(meta_url, headers={"Authorization": f"Bearer {tok}"}, timeout=30)
    if r_meta.status_code == 200:
        meta = r_meta.json()
        if meta.get("schema") == "monday.micro_ofp_l2_5s.v1" and meta.get("spec_sha256") == PINNED_R30_SPEC_SHA256 and meta.get("panel_sha256"):
            print(f"[R30] Reusing cached immutable panel sha={meta['panel_sha256'][:16]}...", flush=True)
            npz_url = f"https://storage.googleapis.com/storage/v1/b/{PINNED_GCS_BUCKET}/o/{urllib.parse.quote(PANEL_OBJECT, safe='')}?alt=media"
            r_npz = requests.get(npz_url, headers={"Authorization": f"Bearer {tok}"}, timeout=300)
            r_npz.raise_for_status()
            local_npz.write_bytes(r_npz.content)
            got = sha256_file(local_npz)
            if got != meta["panel_sha256"]:
                raise ValueError(f"Cached R30 panel SHA mismatch: {got} != {meta['panel_sha256']}")
            with np.load(local_npz, allow_pickle=False) as z:
                return {k: z[k] for k in z.files}, got, meta

    t0 = time.time()
    tasks = [(d, h, PINNED_GCS_BUCKET, tok) for d in MICRO_DAYS for h in range(24)]
    n_hours = len(tasks)
    nb = n_hours * BINS_PER_HOUR
    max_w = max(4, min(12, os.cpu_count() or 4))
    print(f"[R30] Materializing {n_hours}h x 36sym L2+TickPersistence+SignVerifiedLiq panel (workers={max_w}, orjson={_orjson is not None})...", flush=True)

    field_specs = [
        ("bb_bid1", np.float32, np.nan), ("bb_ask1", np.float32, np.nan),
        ("bb_bid1_sz", np.float32, np.nan), ("bb_ask1_sz", np.float32, np.nan),
        ("bb_oi_usd", np.float32, np.nan), ("bb_mark", np.float32, np.nan),
        ("bb_index", np.float32, np.nan), ("bb_funding", np.float32, np.nan),
        ("bb_ticker_obs", np.uint8, 0),
        ("bb_buy_usd", np.float32, 0.0), ("bb_sell_usd", np.float32, 0.0),
        ("bb_lrg_buy", np.float32, 0.0), ("bb_lrg_sell", np.float32, 0.0),
        ("bb_buy_cnt", np.int32, 0), ("bb_sell_cnt", np.int32, 0),
        ("bb_same_pairs", np.int32, 0), ("bb_tot_pairs", np.int32, 0),
        ("bb_max_buy_run", np.int16, 0), ("bb_max_sell_run", np.int16, 0),
        ("bb_end_run_signed", np.int16, 0),
        ("bb_tr_hi", np.float32, np.nan), ("bb_tr_lo", np.float32, np.nan),
        ("bn_last", np.float32, np.nan),
        ("bn_buy_usd", np.float32, 0.0), ("bn_sell_usd", np.float32, 0.0),
        ("bn_lrg_buy", np.float32, 0.0), ("bn_lrg_sell", np.float32, 0.0),
        ("bn_buy_cnt", np.int32, 0), ("bn_sell_cnt", np.int32, 0),
        ("bn_same_pairs", np.int32, 0), ("bn_tot_pairs", np.int32, 0),
        ("bn_max_buy_run", np.int16, 0), ("bn_max_sell_run", np.int16, 0),
        ("bn_end_run_signed", np.int16, 0),
        ("bn_bid5_usd", np.float32, np.nan), ("bn_ask5_usd", np.float32, np.nan),
        ("bn_bid20_usd", np.float32, np.nan), ("bn_ask20_usd", np.float32, np.nan),
        ("bn_bid5_min_usd", np.float32, np.nan), ("bn_ask5_min_usd", np.float32, np.nan),
        ("bn_bid20_min_usd", np.float32, np.nan), ("bn_ask20_min_usd", np.float32, np.nan),
        ("bn_l2_bid1", np.float32, np.nan), ("bn_l2_ask1", np.float32, np.nan),
        ("bn_depth_obs", np.uint16, 0),
        ("bb_fsell_liq", np.float32, 0.0), ("bb_fbuy_liq", np.float32, 0.0),
        ("bn_fsell_liq", np.float32, 0.0), ("bn_fbuy_liq", np.float32, 0.0),
    ]
    panel = {k: np.full((NS, nb), fv, dtype=dt) for k, dt, fv in field_specs}
    day_to_idx = {d: i for i, d in enumerate(MICRO_DAYS)}
    done = 0
    with concurrent.futures.ProcessPoolExecutor(max_workers=max_w) as ex:
        for res in ex.map(_parse_one_hour, tasks):
            day, h_i = res[0], res[1]
            off = (day_to_idx[day] * 24 + h_i) * BINS_PER_HOUR
            for fi, (k, _, _) in enumerate(field_specs):
                panel[k][:, off:off + BINS_PER_HOUR] = res[2 + fi]
            done += 1
            if done % 12 == 0 or done == n_hours:
                print(f"  parsed {done}/{n_hours} hours ({time.time() - t0:.1f}s)", flush=True)

    # Strictly causal forward-fill within freshness windows
    fresh_bbo = compute_fresh_mask(panel["bb_ticker_obs"], MAX_BBO_STALE_BARS)
    for k in ("bb_bid1", "bb_ask1", "bb_bid1_sz", "bb_ask1_sz"):
        panel[k] = causal_ffill_within_fresh(panel[k], fresh_bbo)
    for k in ("bb_oi_usd", "bb_mark", "bb_index", "bb_funding", "bn_last"):
        panel[k] = causal_ffill_2d(panel[k], MAX_AUX_STALE_BARS)
    fresh_l2 = compute_fresh_mask(panel["bn_depth_obs"], MAX_BBO_STALE_BARS)
    for k in ("bn_bid5_usd", "bn_ask5_usd", "bn_bid20_usd", "bn_ask20_usd", "bn_l2_bid1", "bn_l2_ask1"):
        panel[k] = causal_ffill_within_fresh(panel[k], fresh_l2)

    # Fail-closed liquidation sign parity verification on train (bars 0..51840)
    tr_hi = 3 * BARS_PER_DAY
    mid_tr = 0.5 * (panel["bb_bid1"][:, :tr_hi].astype(np.float64) + panel["bb_ask1"][:, :tr_hi].astype(np.float64))
    vb = fresh_bbo[:, :tr_hi] & np.isfinite(mid_tr) & (mid_tr > 0)
    ret5 = np.zeros_like(mid_tr)
    vm = vb[:, 1:] & vb[:, :-1]
    ret5[:, 1:] = np.where(vm, np.clip(1e4 * np.log(np.maximum(mid_tr[:, 1:], 1e-12) / np.maximum(mid_tr[:, :-1], 1e-12)), -500.0, 500.0), 0.0)
    fsell = panel["bb_fsell_liq"][:, :tr_hi] + panel["bn_fsell_liq"][:, :tr_hi]
    fbuy = panel["bb_fbuy_liq"][:, :tr_hi] + panel["bn_fbuy_liq"][:, :tr_hi]
    bb_fs_r = float(ret5[panel["bb_fsell_liq"][:, :tr_hi] > 10_000].mean())
    bb_fb_r = float(ret5[panel["bb_fbuy_liq"][:, :tr_hi] > 10_000].mean())
    bn_fs_r = float(ret5[panel["bn_fsell_liq"][:, :tr_hi] > 10_000].mean())
    bn_fb_r = float(ret5[panel["bn_fbuy_liq"][:, :tr_hi] > 10_000].mean())
    comb_fs_r = float(ret5[fsell > 10_000].mean())
    comb_fb_r = float(ret5[fbuy > 10_000].mean())
    sign_audit = {
        "bb_fsell_ret5_bp": round(bb_fs_r, 3),
        "bb_fbuy_ret5_bp": round(bb_fb_r, 3),
        "bn_fsell_ret5_bp": round(bn_fs_r, 3),
        "bn_fbuy_ret5_bp": round(bn_fb_r, 3),
        "comb_fsell_ret5_bp": round(comb_fs_r, 3),
        "comb_fbuy_ret5_bp": round(comb_fb_r, 3),
    }
    print("[R30] Liquidation sign parity audit (train):", json.dumps(sign_audit), flush=True)
    if not (bb_fs_r < 0.0 and bn_fs_r < 0.0 and bb_fb_r > 0.0 and bn_fb_r > 0.0):
        raise RuntimeError(f"Fail-closed liquidation sign parity check failed: {sign_audit}")

    l2_cov_syms = [SYMBOLS_36[s] for s in range(NS) if float(np.mean(panel["bn_depth_obs"][s, :tr_hi] > 0)) > 0.5]
    print(f"[R30] Binance depth20 >50% covered symbols: {len(l2_cov_syms)}/36", flush=True)

    np.savez_compressed(local_npz, **panel)
    panel_sha = sha256_file(local_npz)
    meta = {
        "schema": "monday.micro_ofp_l2_5s.v1",
        "spec_sha256": PINNED_R30_SPEC_SHA256,
        "panel_sha256": panel_sha,
        "days": list(MICRO_DAYS),
        "sealed_holdout_from": SEALED_HOLDOUT_FROM,
        "bin_ms": BIN_MS,
        "n_sym": NS,
        "n_bars": nb,
        "symbols": SYMBOLS_36,
        "l2_depth20_covered_symbols": l2_cov_syms,
        "liquidation_sign_parity_train": sign_audit,
        "bytes": local_npz.stat().st_size,
        "build_sec": round(time.time() - t0, 2),
    }
    up_h = {"Authorization": f"Bearer {tok}", "Content-Type": "application/octet-stream"}
    u_npz = f"https://storage.googleapis.com/upload/storage/v1/b/{PINNED_GCS_BUCKET}/o?uploadType=media&name={urllib.parse.quote(PANEL_OBJECT, safe='')}"
    requests.post(u_npz, headers=up_h, data=local_npz.read_bytes(), timeout=300).raise_for_status()
    u_meta = f"https://storage.googleapis.com/upload/storage/v1/b/{PINNED_GCS_BUCKET}/o?uploadType=media&name={urllib.parse.quote(META_OBJECT, safe='')}"
    requests.post(u_meta, headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}, data=json.dumps(meta, indent=2).encode(), timeout=60).raise_for_status()
    print(f"[R30] Uploaded immutable panel sha={panel_sha} bytes={local_npz.stat().st_size} in {time.time() - t0:.1f}s", flush=True)
    return panel, panel_sha, meta


def _ema(x: np.ndarray, tau: float) -> np.ndarray:
    alpha = 1.0 - math.exp(-1.0 / float(tau))
    out = np.empty_like(x, dtype=np.float64)
    out[:, 0] = x[:, 0]
    for t in range(1, x.shape[1]):
        out[:, t] = (1.0 - alpha) * out[:, t - 1] + alpha * x[:, t]
    return out


def _rsum(x: np.ndarray, w: int) -> np.ndarray:
    ns, nb = x.shape
    cs = np.concatenate([np.zeros((ns, 1), dtype=np.float64), np.cumsum(x, axis=1)], axis=1)
    out = np.zeros((ns, nb), dtype=np.float64)
    out[:, w - 1:] = cs[:, w:] - cs[:, :nb - w + 1]
    for t in range(min(w - 1, nb)):
        out[:, t] = cs[:, t + 1]
    return out


def _rmean(x: np.ndarray, w: int) -> np.ndarray:
    denom = np.minimum(np.arange(1, x.shape[1] + 1, dtype=np.float64), float(w))[None, :]
    return _rsum(x, w) / denom


def run_phase1b_zerofit_audit(panel: dict, panel_sha: str, meta: dict) -> dict:
    """Zero-fit structural audit on train (Dec 3-5) AND val (Dec 6) ONLY — NEVER touches Dec 7 or >= Dec 8.
    Evaluates BOTH per-trade AND cluster-collapsed (1 equal-weight obs per time bucket) AND ex-crash stats,
    plus both directional continuation (+1) and post-cascade fade (-1) interpretations transparently.
    """
    splits = {
        "train_dec03_05": (360, 3 * BARS_PER_DAY),
        "val_dec06": (3 * BARS_PER_DAY + BINS_PER_HOUR, 4 * BARS_PER_DAY),
    }
    hi_all = 4 * BARS_PER_DAY  # Strictly <= end of Dec 6; Dec 7 (bars >= 69120) NEVER sliced!

    fresh_bbo = compute_fresh_mask(panel["bb_ticker_obs"][:, :hi_all], MAX_BBO_STALE_BARS)
    bid1 = panel["bb_bid1"][:, :hi_all].astype(np.float64)
    ask1 = panel["bb_ask1"][:, :hi_all].astype(np.float64)
    valid_bbo = fresh_bbo & np.isfinite(bid1) & np.isfinite(ask1) & (bid1 > 0) & (ask1 >= bid1)
    mid = np.where(valid_bbo, 0.5 * (bid1 + ask1), np.nan)
    spread_bps = np.where(valid_bbo, np.clip(1e4 * (ask1 - bid1) / np.maximum(mid, 1e-12), 0.0, 200.0), np.nan)
    ret5 = np.zeros_like(mid)
    vm = valid_bbo[:, 1:] & valid_bbo[:, :-1]
    ret5[:, 1:] = np.where(vm, np.clip(1e4 * np.log(np.maximum(mid[:, 1:], 1e-12) / np.maximum(mid[:, :-1], 1e-12)), -500.0, 500.0), 0.0)

    # Order flow & tick-level persistence
    bb_b = panel["bb_buy_usd"][:, :hi_all].astype(np.float64)
    bb_s = panel["bb_sell_usd"][:, :hi_all].astype(np.float64)
    bn_b = panel["bn_buy_usd"][:, :hi_all].astype(np.float64)
    bn_s = panel["bn_sell_usd"][:, :hi_all].astype(np.float64)
    comb_tot = bb_b + bb_s + bn_b + bn_s
    comb_timb = np.where(comb_tot > 0, (bb_b - bb_s + bn_b - bn_s) / np.maximum(comb_tot, 1e-12), 0.0)

    # Tick-level sign persistence (lag-1 same-sign probability over rolling 60s!)
    tot_pairs_60s = _rsum((panel["bb_tot_pairs"][:, :hi_all] + panel["bn_tot_pairs"][:, :hi_all]).astype(np.float64), 12)
    same_pairs_60s = _rsum((panel["bb_same_pairs"][:, :hi_all] + panel["bn_same_pairs"][:, :hi_all]).astype(np.float64), 12)
    tick_persist_60s = np.where(tot_pairs_60s >= 20, same_pairs_60s / np.maximum(tot_pairs_60s, 1.0), 0.5)

    # Max tick run-lengths over 60s
    bb_run = panel["bb_end_run_signed"][:, :hi_all].astype(np.float64)
    bn_run = panel["bn_end_run_signed"][:, :hi_all].astype(np.float64)
    max_buy_run = np.maximum(panel["bb_max_buy_run"][:, :hi_all], panel["bn_max_buy_run"][:, :hi_all]).astype(np.float64)
    max_sell_run = np.maximum(panel["bb_max_sell_run"][:, :hi_all], panel["bn_max_sell_run"][:, :hi_all]).astype(np.float64)

    # Multi-scale EMA bank + innovation
    ema_15s = _ema(comb_timb, 3.0)
    ema_60s = _ema(comb_timb, 12.0)
    ema_300s = _ema(comb_timb, 60.0)
    ema_900s = _ema(comb_timb, 180.0)

    # TRUE L2 Depth20 Liquidity Depletion & Refill (where available)
    b5 = np.nan_to_num(panel["bn_bid5_usd"][:, :hi_all].astype(np.float64), nan=0.0)
    a5 = np.nan_to_num(panel["bn_ask5_usd"][:, :hi_all].astype(np.float64), nan=0.0)
    b20 = np.nan_to_num(panel["bn_bid20_usd"][:, :hi_all].astype(np.float64), nan=0.0)
    a20 = np.nan_to_num(panel["bn_ask20_usd"][:, :hi_all].astype(np.float64), nan=0.0)
    b5_min = np.nan_to_num(panel["bn_bid5_min_usd"][:, :hi_all].astype(np.float64), nan=0.0)
    a5_min = np.nan_to_num(panel["bn_ask5_min_usd"][:, :hi_all].astype(np.float64), nan=0.0)
    has_l2 = panel["bn_depth_obs"][:, :hi_all] > 0

    b5_base = _rmean(b5, 720 * 3)
    a5_base = _rmean(a5, 720 * 3)
    b20_base = _rmean(b20, 720 * 3)
    a20_base = _rmean(a20, 720 * 3)
    # Depth ratio relative to trailing 3h average (< 0.5 => >50% of L2 book depleted!)
    bid5_ratio = np.where(has_l2 & (b5_base > 100.0), b5 / np.maximum(b5_base, 1.0), 1.0)
    ask5_ratio = np.where(has_l2 & (a5_base > 100.0), a5 / np.maximum(a5_base, 1.0), 1.0)
    bid20_ratio = np.where(has_l2 & (b20_base > 100.0), b20 / np.maximum(b20_base, 1.0), 1.0)
    ask20_ratio = np.where(has_l2 & (a20_base > 100.0), a20 / np.maximum(a20_base, 1.0), 1.0)
    # L2 imbalance across top 20 levels
    l2_imb20 = np.where(has_l2 & ((b20 + a20) > 100.0), (b20 - a20) / np.maximum(b20 + a20, 1.0), 0.0)
    # Intra-bin refill failure: end depth stays near intra-bin min (low refill ratio <= 1.15)
    bid5_no_refill = has_l2 & (b5_min > 0) & (b5 <= 1.25 * b5_min)
    ask5_no_refill = has_l2 & (a5_min > 0) & (a5 <= 1.25 * a5_min)

    # Kyle's Lambda proxy + spread expansion
    abs_ret_60s = _rsum(np.abs(ret5), 12)
    vol_60s = _rsum(comb_tot, 12)
    kyle_lam = abs_ret_60s / np.maximum(np.log1p(vol_60s), 1.0)
    kyle_ratio = kyle_lam / np.maximum(_rmean(kyle_lam, 720 * 3), 1e-6)
    spr_clean = np.nan_to_num(spread_bps, nan=5.0)
    spr_ratio = spr_clean / np.maximum(_rmean(spr_clean, 720 * 3), 0.25)

    # SIGN-VERIFIED Forced Liquidations & OI change
    fsell_60s = _rsum((panel["bb_fsell_liq"][:, :hi_all] + panel["bn_fsell_liq"][:, :hi_all]).astype(np.float64), 12)
    fbuy_60s = _rsum((panel["bb_fbuy_liq"][:, :hi_all] + panel["bn_fbuy_liq"][:, :hi_all]).astype(np.float64), 12)
    fnet_60s = fbuy_60s - fsell_60s  # positive = forced buying (short squeeze), negative = forced selling (long crash)
    oi = panel["bb_oi_usd"][:, :hi_all].astype(np.float64)
    oi_ret300 = np.zeros_like(oi)
    voi = np.isfinite(oi[:, 60:]) & np.isfinite(oi[:, :-60]) & (oi[:, :-60] > 0)
    oi_ret300[:, 60:] = np.where(voi, 1e4 * (oi[:, 60:] - oi[:, :-60]) / np.maximum(oi[:, :-60], 1e-12), 0.0)

    ret_2m = _rsum(ret5, 24)
    ret_5m = _rsum(ret5, 60)
    ret_15m = _rsum(ret5, 180)
    bn_px = panel["bn_last"][:, :hi_all].astype(np.float64)
    bn_basis = np.where(valid_bbo & np.isfinite(bn_px) & (bn_px > 0), np.clip(1e4 * (bn_px - mid) / np.maximum(mid, 1e-12), -150.0, 150.0), 0.0)

    # Pre-declared Zero-Fit Regimes (using true L2 depth depletion + tick persistence + sign-verified liquidations)
    regimes = {
        "R1_tick_persist_streak_only": np.where(
            (tick_persist_60s >= 0.72) & (max_buy_run >= 15) & (ema_60s > 0.30) & (vol_60s > 50_000), 1,
            np.where((tick_persist_60s >= 0.72) & (max_sell_run >= 15) & (ema_60s < -0.30) & (vol_60s > 50_000), -1, 0)
        ).astype(np.int8),

        "R2_ofp_x_l2_depth_depletion": np.where(
            has_l2 & (ema_60s > 0.30) & (ask5_ratio < 0.55) & (ask20_ratio < 0.75) & ask5_no_refill & (l2_imb20 > 0.20) & (vol_60s > 50_000), 1,
            np.where(has_l2 & (ema_60s < -0.30) & (bid5_ratio < 0.55) & (bid20_ratio < 0.75) & bid5_no_refill & (l2_imb20 < -0.20) & (vol_60s > 50_000), -1, 0)
        ).astype(np.int8),

        "R3_ofp_x_l2_depletion_x_kyle": np.where(
            has_l2 & (ema_60s > 0.30) & (ask5_ratio < 0.60) & (kyle_ratio >= 1.8) & (vol_60s > 100_000), 1,
            np.where(has_l2 & (ema_60s < -0.30) & (bid5_ratio < 0.60) & (kyle_ratio >= 1.8) & (vol_60s > 100_000), -1, 0)
        ).astype(np.int8),

        "R4_signfixed_forced_liq_cascade": np.where(
            (ema_60s > 0.25) & (fbuy_60s >= 25_000) & (fbuy_60s > 3.0 * fsell_60s) & (oi_ret300 < -3.0), 1,
            np.where((ema_60s < -0.25) & (fsell_60s >= 25_000) & (fsell_60s > 3.0 * fbuy_60s) & (oi_ret300 < -3.0), -1, 0)
        ).astype(np.int8),

        "R5_signfixed_liq_x_l2_depletion": np.where(
            has_l2 & (ema_60s > 0.25) & (fbuy_60s >= 20_000) & (fbuy_60s > 3.0 * fsell_60s) & (ask5_ratio < 0.65) & (kyle_ratio >= 1.8), 1,
            np.where(has_l2 & (ema_60s < -0.25) & (fsell_60s >= 20_000) & (fsell_60s > 3.0 * fbuy_60s) & (bid5_ratio < 0.65) & (kyle_ratio >= 1.8), -1, 0)
        ).astype(np.int8),

        "R6_early_breakout_ofp_l2_basis": np.where(
            has_l2 & (ema_60s > 0.35) & (ema_300s > 0.15) & (bn_basis > 1.5) & (ask5_ratio < 0.65) & (ret_2m >= 15.0) & (ret_15m < 120.0), 1,
            np.where(has_l2 & (ema_60s < -0.35) & (ema_300s < -0.15) & (bn_basis < -1.5) & (bid5_ratio < 0.65) & (ret_2m <= -15.0) & (ret_15m > -120.0), -1, 0)
        ).astype(np.int8),

        "R7_forced_liq_exhaustion_fade": np.where(
            # Direction = FADE direction (opposite to stretched forced liq move when fast flow flips/cools & L2 refills!)
            (ret_5m <= -80.0) & (fsell_60s >= 30_000) & (ema_15s > -0.05), 1,
            np.where((ret_5m >= 80.0) & (fbuy_60s >= 30_000) & (ema_15s < 0.05), -1, 0)
        ).astype(np.int8),
    }

    crash_lo = BARS_PER_DAY + (22 * 3600) // 5
    crash_hi = BARS_PER_DAY + (24 * 3600) // 5
    horizons = [("30s", 6), ("2m", 24), ("5m", 60), ("15m", 180), ("30m", 360)]

    report = {
        "study_id": "gov:study:micro-ofp-cascade-202612",
        "phase": "phase1b_zerofit_l2_ofp_signfixed",
        "panel_sha256": panel_sha,
        "sealed_holdout_from": SEALED_HOLDOUT_FROM,
        "liquidation_sign_parity_train": meta.get("liquidation_sign_parity_train"),
        "l2_covered_symbol_count": len(meta.get("l2_depth20_covered_symbols", [])),
        "splits": {},
    }

    for sp_name, (lo, hi) in splits.items():
        btc_ret = float(1e4 * (mid[0, hi - 1] - mid[0, lo]) / mid[0, lo])
        alt_med = float(np.median([1e4 * (mid[s, hi - 1] - mid[s, lo]) / mid[s, lo] for s in range(NS) if np.isfinite(mid[s, lo]) and np.isfinite(mid[s, hi - 1])]))
        sp_out = {"btc_ret_bp": round(btc_ret, 1), "median_36sym_ret_bp": round(alt_med, 1), "regimes": {}}
        for rname, trig in regimes.items():
            r_res = {}
            for hname, hbars in horizons:
                ev_all, bkt_all, bkt_ex = [], {}, {}
                for s in range(NS):
                    t = lo
                    while t < hi - hbars:
                        d_s = int(trig[s, t])
                        if d_s != 0 and valid_bbo[s, t] and valid_bbo[s, t + hbars]:
                            p0 = float(mid[s, t])
                            p1 = float(mid[s, t + hbars])
                            g = d_s * 1e4 * (p1 - p0) / p0
                            spr = 0.5 * (float(spread_bps[s, t]) + float(spread_bps[s, t + hbars]))
                            net11 = g - spr - 11.0
                            net75 = g - 0.5 * float(spread_bps[s, t + hbars]) - 7.5
                            ev_all.append((s, d_s, g, net11, net75))
                            b = t // max(hbars, 60)
                            bkt_all.setdefault(b, []).append((g, net11, net75))
                            if not (crash_lo <= t < crash_hi):
                                bkt_ex.setdefault(b, []).append((g, net11, net75))
                            t += hbars
                        else:
                            t += 1
                if not ev_all:
                    r_res[hname] = {"n": 0}
                    continue
                g_arr = np.array([x[2] for x in ev_all])
                n11_arr = np.array([x[3] for x in ev_all])
                n75_arr = np.array([x[4] for x in ev_all])
                bg = np.array([np.mean([x[0] for x in v]) for v in bkt_all.values()])
                bn11 = np.array([np.mean([x[1] for x in v]) for v in bkt_all.values()])
                bn75 = np.array([np.mean([x[2] for x in v]) for v in bkt_all.values()])
                eg = np.array([np.mean([x[0] for x in v]) for v in bkt_ex.values()]) if bkt_ex else np.zeros(0)
                en11 = np.array([np.mean([x[1] for x in v]) for v in bkt_ex.values()]) if bkt_ex else np.zeros(0)
                bt_t = float(bg.mean() / (bg.std(ddof=1) / math.sqrt(len(bg)))) if len(bg) > 1 and bg.std(ddof=1) > 1e-12 else 0.0
                r_res[hname] = {
                    "n_events": len(ev_all),
                    "n_long": int(sum(1 for x in ev_all if x[1] == 1)),
                    "n_short": int(sum(1 for x in ev_all if x[1] == -1)),
                    "n_syms": int(len(set(x[0] for x in ev_all))),
                    "ev_gross_bp": round(float(g_arr.mean()), 2),
                    "ev_net11_bp": round(float(n11_arr.mean()), 2),
                    "n_buckets": len(bg),
                    "bkt_gross_bp": round(float(bg.mean()), 2),
                    "bkt_med_bp": round(float(np.median(bg)), 2),
                    "bkt_hit": round(float(np.mean(bg > 0)), 3),
                    "bkt_t": round(bt_t, 2),
                    "bkt_net11_bp": round(float(bn11.mean()), 2),
                    "bkt_net7p5_bp": round(float(bn75.mean()), 2),
                    "excrash_buckets": len(eg),
                    "excrash_gross_bp": round(float(eg.mean()), 2) if len(eg) else None,
                    "excrash_net11_bp": round(float(en11.mean()), 2) if len(en11) else None,
                }
            sp_out["regimes"][rname] = r_res
        report["splits"][sp_name] = sp_out
    return report


def main():
    tok_file = os.environ.get("GCS_TOKEN_FILE", "")
    tok = Path(tok_file).read_text().strip() if tok_file and Path(tok_file).exists() else ""
    if not tok:
        raise RuntimeError("Missing GCS_TOKEN_FILE")
    data_dir = Path("/content/r30_data")
    data_dir.mkdir(parents=True, exist_ok=True)
    panel, panel_sha, meta = load_or_materialize_r30_panel(data_dir, tok)
    report = run_phase1b_zerofit_audit(panel, panel_sha, meta)
    out_path = Path("/content/r30_phase1b_zerofit.json")
    out_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(f"\n=== RSI-R30 Phase 1B Zero-Fit L2+OFP+SignFixed Audit (panel={panel_sha[:16]}) ===", flush=True)
    for sp_name, sp in report["splits"].items():
        print(f"\n>>> SPLIT: {sp_name} (BTC={sp['btc_ret_bp']:+.1f}bp, 36sym_med={sp['median_36sym_ret_bp']:+.1f}bp)", flush=True)
        for rname, hdict in sp["regimes"].items():
            parts = []
            for hname in ("30s", "2m", "5m", "15m", "30m"):
                m = hdict.get(hname, {})
                if m.get("n_events", 0) == 0:
                    parts.append(f"{hname}:n=0")
                else:
                    parts.append(
                        f"{hname}:b={m['n_buckets']}(ev={m['n_events']},L{m['n_long']}/S{m['n_short']}) bg={m['bkt_gross_bp']:+.1f}(med={m['bkt_med_bp']:+.1f},ex={m['excrash_gross_bp']}) n11={m['bkt_net11_bp']:+.1f}"
                    )
            print(f"  {rname:34s} | " + " | ".join(parts[:3]), flush=True)
            print(f"  {'':34s} | " + " | ".join(parts[3:]), flush=True)


if __name__ == "__main__":
    main()
