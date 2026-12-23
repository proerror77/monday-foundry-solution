"""RSI-R27 Non-Rigid Pure DL/ML High-Frequency Microstructure Alpha Worker (`workerMode="monday_micro_dl_v1"`).

Eliminates the rigid "-200bp wick-catching / 60m TTL" shell entirely by operating directly on 5 FULL DAYS
(120 hours, 2026-12-03T00:00Z..2026-12-07T23:59Z, strictly < 2026-12-08T00:00:00Z sealed holdout) of real
multi-exchange microstructure streams from `gs://monday-oi-research-2026/market_raw/`:
  - Bybit L1 Top-of-Book (`bid1`, `bid1_sz`, `ask1`, `ask1_sz`) + Open Interest + Mark/Index + Funding (`bybit_tickers_oi`)
  - Bybit Taker Flow (`publicTrade`: Buy/Sell USD, large prints >= $5k, exact trade high/low for trade-through fills)
  - Binance Leading Flow (`aggTrade`: leading trade price, cross-exchange lead-lag basis, Binance Buy/Sell CVD)
  - Combined Forced Liquidations (`bybit_liquidations` + `binance_liquidations`)

Architecture (4-Layer Non-Rigid Quant ML/DL Blueprint):
  - Layer 1: 18 strictly causal 5-second microstructure channels per symbol (binned strictly by collector
    receive timestamp `r` so cross-exchange lead-lag includes real wire latency; strictly forward-filled).
  - Layer 2: Multi-horizon continuous fair-price displacement `[y_30s, y_2m, y_5m]` & volatility `log_vol_2m`
    trained across 5 controlled arms (zero handcrafted entry rules, symmetric Long & Short):
      * `arm0_zerofit_linear_ridge`      — Unguided Ridge linear baseline on instantaneous microstructure
      * `arm1_lgbm_micro_3seed`          — 3-Seed LightGBM on 54 multi-scale (5s/15s/60s/300s) causal features
      * `arm2_deeplob_tcn_3seed`         — 3-Seed PyTorch GPU 1D Dilated Temporal ConvNet on raw (18 x 60) seq
      * `arm3_micro_transformer_3seed`   — 3-Seed PyTorch GPU Patch/Temporal Transformer (MHSA) on raw (18 x 60) seq
      * `arm4_hetero_dl_lgbm_ensemble`   — 50% Pure DL (TCN + Transformer) + 50% LightGBM ensemble
  - Layer 3: Non-rigid continuous execution simulator (both Long & Short, dynamic volatility-scaled sizing,
    model-driven dynamic exit when alpha decays/flips — zero fixed 200bp / 60m rules) evaluated transparently
    under: (A) Pure IC/RankIC/Top-Decile Gross Alpha, (B) Strict Taker-Taker (Real L1 spread + VIP0 11bp RT),
    and (C) Strict Trade-Through Passive-Entry / Model-Exit (VIP0 4bp Maker-Maker & 7.5bp Maker-Taker RT).
  - Layer 4: Strict temporal isolation (`train` Dec 3-5 -> 1h purge -> `val` Dec 6 -> 1h purge -> blind
    `inner_dev_oos` Dec 7; ZERO access to sealed holdout >= 2026-12-08T00:00:00Z).
"""
import concurrent.futures
import datetime
import hashlib
import json
import math
import os
import shutil
import subprocess
import sys
import tarfile
import time
import urllib.parse
import zlib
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

try:
    import orjson as _orjson
except ImportError:
    _orjson = None

PINNED_GCS_BUCKET = os.environ.get("MONDAY_GCS_BUCKET", "monday-oi-research-2026")
SEALED_HOLDOUT_FROM = "2026-12-08T00:00:00Z"
MICRO_DAYS = ("2026-12-03", "2026-12-04", "2026-12-05", "2026-12-06", "2026-12-07")
MICRO_PANEL_OBJECT = "microstructure-dl-v1/bybit_bn_micro_5s_5d_36sym_v2.npz"
MICRO_META_OBJECT = "microstructure-dl-v1/bybit_bn_micro_5s_5d_36sym_v2_meta.json"
PINNED_MICRO_5D_SPEC_SHA256 = hashlib.sha256(
    b"monday_micro_dl_v1|market_raw/2026-12-03..2026-12-07|36sym|5s|sealed<2026-12-08T00:00:00Z"
).hexdigest()

BIN_MS = 5000
BINS_PER_HOUR = 3600_000 // BIN_MS  # 720
MAX_BBO_STALE_BARS = 12  # 60s max causal carry-forward for L1 BBO quotes; longer gaps invalidate BBO
SEQ_LEN = 60  # 60 * 5s = 5 minutes of raw 5s microstructure history
N_CHANNELS = 18
HORIZONS = (6, 24, 60)  # 30s, 2m, 5m in 5s bars
LARGE_TRADE_USD = 5000.0

SYMBOLS_36 = [
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT", "AVAXUSDT",
    "SUIUSDT", "LINKUSDT", "LTCUSDT", "BCHUSDT", "NEARUSDT", "UNIUSDT", "AAVEUSDT", "TAOUSDT",
    "HYPEUSDT", "ENAUSDT", "WLDUSDT", "XMRUSDT", "ZECUSDT", "1000PEPEUSDT", "ARBUSDT", "INJUSDT",
    "TRUMPUSDT", "FARTCOINUSDT", "PENGUUSDT", "MEMEUSDT", "STRKUSDT", "ONDOUSDT", "TIAUSDT",
    "ETHFIUSDT", "OPUSDT", "APTUSDT", "JUPUSDT", "WIFUSDT",
]
SYM_IDX = {s: i for i, s in enumerate(SYMBOLS_36)}
BTC_IDX = SYM_IDX["BTCUSDT"]


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def _parse_utc_ms(iso: str) -> int:
    return int(datetime.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()) * 1000


def verify_days_before_sealed_holdout(days: tuple, sealed_holdout_from: str = SEALED_HOLDOUT_FROM):
    sealed_ms = _parse_utc_ms(sealed_holdout_from)
    for d in days:
        day_start = _parse_utc_ms(f"{d}T00:00:00Z")
        day_end = day_start + 86_400_000
        if day_start >= sealed_ms or day_end > sealed_ms:
            raise ValueError(f"Holdout boundary violation: day {d} crosses sealed_holdout_from={sealed_holdout_from}")


def verify_requested_micro_digest(req_digest: str) -> str:
    if not req_digest or str(req_digest).strip() != PINNED_MICRO_5D_SPEC_SHA256:
        raise ValueError(
            f"Requested datasetSnapshotDigest {req_digest!r} does not match pinned micro spec '{PINNED_MICRO_5D_SPEC_SHA256}'"
        )
    return PINNED_MICRO_5D_SPEC_SHA256


def _iter_gcs_ndjson_gz(sess: requests.Session, bucket: str, obj: str, tok: str):
    """Single-attempt O(N) gzip NDJSON streamer; retries happen atomically at the hour boundary to prevent duplicate replay."""
    url = f"https://storage.googleapis.com/storage/v1/b/{bucket}/o/{urllib.parse.quote(obj, safe='')}?alt=media"
    with sess.get(url, headers={"Authorization": f"Bearer {tok}"}, stream=True, timeout=(15, 180)) as r:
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


def _parse_one_hour(args: tuple) -> tuple:
    """Stream-parse 1 hour of Bybit+Binance raw microstructure streams into (36, 720) arrays (receive-time `r`)."""
    global _orjson
    if _orjson is None:
        try:
            import orjson as _orjson_mod
            _orjson = _orjson_mod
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


def _parse_one_hour_with_session(sess: requests.Session, loads, day: str, hour_i: int, bucket: str, tok: str) -> tuple:
    hh = f"{hour_i:02d}"
    hour_t0_ms = _parse_utc_ms(f"{day}T{hh}:00:00Z")
    hour_t1_ms = hour_t0_ms + 3600_000
    ns, nb = len(SYMBOLS_36), BINS_PER_HOUR

    # State fields (NaN when no update in bin; causally forward-filled after stitching all 120 hours)
    bb_ticker_obs = np.zeros((ns, nb), np.uint8)
    bb_bid1 = np.full((ns, nb), np.nan, np.float32)
    bb_ask1 = np.full((ns, nb), np.nan, np.float32)
    bb_bid1_sz = np.full((ns, nb), np.nan, np.float32)
    bb_ask1_sz = np.full((ns, nb), np.nan, np.float32)
    bb_oi_usd = np.full((ns, nb), np.nan, np.float32)
    bb_mark = np.full((ns, nb), np.nan, np.float32)
    bb_index = np.full((ns, nb), np.nan, np.float32)
    bb_funding = np.full((ns, nb), np.nan, np.float32)
    bn_last = np.full((ns, nb), np.nan, np.float32)

    # Flow & intra-bin trade extremes
    bb_buy_usd = np.zeros((ns, nb), np.float32)
    bb_sell_usd = np.zeros((ns, nb), np.float32)
    bb_lrg_buy = np.zeros((ns, nb), np.float32)
    bb_lrg_sell = np.zeros((ns, nb), np.float32)
    bb_tr_cnt = np.zeros((ns, nb), np.int32)
    bb_tr_hi = np.full((ns, nb), np.nan, np.float32)
    bb_tr_lo = np.full((ns, nb), np.nan, np.float32)
    bn_buy_usd = np.zeros((ns, nb), np.float32)
    bn_sell_usd = np.zeros((ns, nb), np.float32)
    liq_buy_usd = np.zeros((ns, nb), np.float32)
    liq_sell_usd = np.zeros((ns, nb), np.float32)

    # 1. Bybit tickers (L1 BBO + sizes + OI + mark/index + funding)
    for raw in _iter_gcs_ndjson_gz(sess, bucket, f"market_raw/{day}/bybit_tickers_oi_{hh}.ndjson.gz", tok):
        try:
            obj = loads(raw)
        except Exception:
            continue
        r_ms = obj.get("r", 0)
        if not (hour_t0_ms <= r_ms < hour_t1_ms):
            continue
        dd = (obj.get("d") or {}).get("data")
        if not isinstance(dd, dict):
            continue
        s = SYM_IDX.get(dd.get("symbol"))
        if s is None:
            continue
        b = (r_ms - hour_t0_ms) // BIN_MS
        if any(dd.get(k) for k in ("bid1Price", "ask1Price", "bid1Size", "ask1Size", "lastPrice", "markPrice")):
            bb_ticker_obs[s, b] = 1
        v = dd.get("bid1Price")
        if v:
            bb_bid1[s, b] = float(v)
        v = dd.get("ask1Price")
        if v:
            bb_ask1[s, b] = float(v)
        v = dd.get("bid1Size")
        if v:
            bb_bid1_sz[s, b] = float(v)
        v = dd.get("ask1Size")
        if v:
            bb_ask1_sz[s, b] = float(v)
        v = dd.get("openInterestValue")
        if v:
            bb_oi_usd[s, b] = float(v)
        v = dd.get("markPrice")
        if v:
            bb_mark[s, b] = float(v)
        v = dd.get("indexPrice")
        if v:
            bb_index[s, b] = float(v)
        v = dd.get("fundingRate")
        if v:
            bb_funding[s, b] = float(v)

    # 2. Bybit trades (Taker flow + exact trade high/low for strict trade-through verification)
    for raw in _iter_gcs_ndjson_gz(sess, bucket, f"market_raw/{day}/bybit_trades_{hh}.ndjson.gz", tok):
        try:
            obj = loads(raw)
        except Exception:
            continue
        r_ms = obj.get("r", 0)
        if not (hour_t0_ms <= r_ms < hour_t1_ms):
            continue
        rows = (obj.get("d") or {}).get("data")
        if not isinstance(rows, list):
            continue
        b = (r_ms - hour_t0_ms) // BIN_MS
        for tr in rows:
            s = SYM_IDX.get(tr.get("s"))
            if s is None:
                continue
            px = float(tr["p"])
            qty = float(tr["v"])
            notional = px * qty
            side = tr.get("S")
            if side == "Buy":
                bb_buy_usd[s, b] += notional
                if notional >= LARGE_TRADE_USD:
                    bb_lrg_buy[s, b] += notional
            elif side == "Sell":
                bb_sell_usd[s, b] += notional
                if notional >= LARGE_TRADE_USD:
                    bb_lrg_sell[s, b] += notional
            bb_tr_cnt[s, b] += 1
            cur_hi = bb_tr_hi[s, b]
            if np.isnan(cur_hi) or px > cur_hi:
                bb_tr_hi[s, b] = px
            cur_lo = bb_tr_lo[s, b]
            if np.isnan(cur_lo) or px < cur_lo:
                bb_tr_lo[s, b] = px

    # 3. Binance aggTrades (Cross-exchange lead price + Binance Taker Flow CVD)
    for raw in _iter_gcs_ndjson_gz(sess, bucket, f"market_raw/{day}/binance_aggtrade_{hh}.ndjson.gz", tok):
        try:
            obj = loads(raw)
        except Exception:
            continue
        r_ms = obj.get("r", 0)
        if not (hour_t0_ms <= r_ms < hour_t1_ms):
            continue
        dd = (obj.get("d") or {}).get("data")
        if not isinstance(dd, dict):
            continue
        s = SYM_IDX.get(dd.get("s"))
        if s is None:
            continue
        b = (r_ms - hour_t0_ms) // BIN_MS
        px = float(dd["p"])
        notional = px * float(dd["q"])
        bn_last[s, b] = px
        if dd.get("m"):  # buyer is maker -> taker sold
            bn_sell_usd[s, b] += notional
        else:
            bn_buy_usd[s, b] += notional

    # 4. Bybit + Binance forced liquidations
    for raw in _iter_gcs_ndjson_gz(sess, bucket, f"market_raw/{day}/bybit_liquidations_{hh}.ndjson.gz", tok):
        try:
            obj = loads(raw)
        except Exception:
            continue
        r_ms = obj.get("r", 0)
        if not (hour_t0_ms <= r_ms < hour_t1_ms):
            continue
        rows = (obj.get("d") or {}).get("data")
        if not isinstance(rows, list):
            continue
        b = (r_ms - hour_t0_ms) // BIN_MS
        for tr in rows:
            s = SYM_IDX.get(tr.get("s"))
            if s is None:
                continue
            notional = float(tr["p"]) * float(tr["v"])
            if tr.get("S") == "Buy":
                liq_buy_usd[s, b] += notional
            elif tr.get("S") == "Sell":
                liq_sell_usd[s, b] += notional

    for raw in _iter_gcs_ndjson_gz(sess, bucket, f"market_raw/{day}/binance_liquidations_{hh}.ndjson.gz", tok):
        try:
            obj = loads(raw)
        except Exception:
            continue
        r_ms = obj.get("r", 0)
        if not (hour_t0_ms <= r_ms < hour_t1_ms):
            continue
        oo = ((obj.get("d") or {}).get("data") or {}).get("o")
        if not isinstance(oo, dict):
            continue
        s = SYM_IDX.get(oo.get("s"))
        if s is None:
            continue
        b = (r_ms - hour_t0_ms) // BIN_MS
        px = float(oo.get("ap") or oo.get("p") or 0.0)
        notional = px * float(oo.get("q") or 0.0)
        if oo.get("S") == "BUY":
            liq_buy_usd[s, b] += notional
        elif oo.get("S") == "SELL":
            liq_sell_usd[s, b] += notional

    return (
        day, hour_i,
        bb_bid1, bb_ask1, bb_bid1_sz, bb_ask1_sz, bb_oi_usd, bb_mark, bb_index, bb_funding, bn_last,
        bb_buy_usd, bb_sell_usd, bb_lrg_buy, bb_lrg_sell, bb_tr_cnt, bb_tr_hi, bb_tr_lo,
        bn_buy_usd, bn_sell_usd, liq_buy_usd, liq_sell_usd, bb_ticker_obs,
    )


def causal_ffill_2d(arr: np.ndarray, max_stale_bars: int = None) -> np.ndarray:
    """Strictly causal forward fill along axis=1 (never backward-fills future values; optional staleness cap)."""
    out = arr.copy()
    ns, nbar = out.shape
    if max_stale_bars is None:
        for t in range(1, nbar):
            m = np.isnan(out[:, t])
            if np.any(m):
                out[m, t] = out[m, t - 1]
        return out
    age = np.where(np.isnan(out[:, 0]), max_stale_bars + 1, 0).astype(np.int32)
    for t in range(1, nbar):
        obs = ~np.isnan(out[:, t])
        age = np.where(obs, 0, np.minimum(age + 1, max_stale_bars + 1))
        fill_m = (~obs) & (age <= max_stale_bars)
        if np.any(fill_m):
            out[fill_m, t] = out[fill_m, t - 1]
    return out


def compute_bbo_fresh_mask(bbo_obs: np.ndarray, max_stale_bars: int = MAX_BBO_STALE_BARS) -> np.ndarray:
    """Strictly causal freshness mask: True only within `max_stale_bars` of an observed BBO update."""
    ns, nbar = bbo_obs.shape
    fresh = np.zeros((ns, nbar), dtype=np.bool_)
    age = np.full(ns, max_stale_bars + 1, dtype=np.int32)
    for t in range(nbar):
        obs = bbo_obs[:, t] > 0
        age = np.where(obs, 0, np.minimum(age + 1, max_stale_bars + 1))
        fresh[:, t] = age <= max_stale_bars
    return fresh


def causal_ffill_within_fresh(arr: np.ndarray, fresh_mask: np.ndarray) -> np.ndarray:
    """Strictly causal forward fill that resets across stale/outage gaps so pre-outage quotes never leak past an outage."""
    out = arr.copy()
    out[~fresh_mask] = np.nan
    nbar = out.shape[1]
    for t in range(1, nbar):
        m = np.isnan(out[:, t]) & fresh_mask[:, t]
        if np.any(m):
            out[m, t] = out[m, t - 1]
    return out


def load_or_materialize_micro_panel(data_dir: Path, tok: str) -> tuple:
    verify_days_before_sealed_holdout(MICRO_DAYS, SEALED_HOLDOUT_FROM)
    local_npz = data_dir / "bybit_bn_micro_5s_5d_36sym_v2.npz"
    # Check if immutable materialized panel already exists in GCS
    meta_url = f"https://storage.googleapis.com/storage/v1/b/{PINNED_GCS_BUCKET}/o/{urllib.parse.quote(MICRO_META_OBJECT, safe='')}?alt=media"
    r_meta = requests.get(meta_url, headers={"Authorization": f"Bearer {tok}"}, timeout=30)
    if r_meta.status_code == 200:
        meta = r_meta.json()
        if (
            meta.get("schema") == "monday.micro_5s_panel.v2"
            and meta.get("spec_sha256") == PINNED_MICRO_5D_SPEC_SHA256
            and meta.get("panel_sha256")
        ):
            print(f"[R27] Downloading cached immutable 5d 5s micro panel (sha={meta['panel_sha256'][:16]})...", flush=True)
            npz_url = f"https://storage.googleapis.com/storage/v1/b/{PINNED_GCS_BUCKET}/o/{urllib.parse.quote(MICRO_PANEL_OBJECT, safe='')}?alt=media"
            r_npz = requests.get(npz_url, headers={"Authorization": f"Bearer {tok}"}, timeout=300)
            r_npz.raise_for_status()
            local_npz.write_bytes(r_npz.content)
            got = sha256_file(local_npz)
            if got != meta["panel_sha256"]:
                raise ValueError(f"Cached panel SHA mismatch: {got} != {meta['panel_sha256']}")
            z = np.load(local_npz)
            if "bb_ticker_obs" in z.files:
                return {k: z[k] for k in z.files}, got

    # Build fresh from pinned raw GCS streams (2026-12-03..2026-12-07) in parallel
    t_b0 = time.time()
    tasks = [(d, h, PINNED_GCS_BUCKET, tok) for d in MICRO_DAYS for h in range(24)]
    n_hours = len(tasks)
    nbar = n_hours * BINS_PER_HOUR
    ns = len(SYMBOLS_36)
    max_w = max(4, min(8, os.cpu_count() or 4))
    print(f"[R27] Materializing {n_hours}h ({len(MICRO_DAYS)}d) x 36sym 5s microstructure panel from GCS (workers={max_w}, orjson={_orjson is not None})...", flush=True)

    keys = [
        "bb_bid1", "bb_ask1", "bb_bid1_sz", "bb_ask1_sz", "bb_oi_usd", "bb_mark", "bb_index", "bb_funding", "bn_last",
        "bb_buy_usd", "bb_sell_usd", "bb_lrg_buy", "bb_lrg_sell", "bb_tr_cnt", "bb_tr_hi", "bb_tr_lo",
        "bn_buy_usd", "bn_sell_usd", "liq_buy_usd", "liq_sell_usd", "bb_ticker_obs",
    ]
    panel = {}
    for k in keys:
        if k == "bb_tr_cnt":
            dt, fill_val = np.int32, 0
        elif k == "bb_ticker_obs":
            dt, fill_val = np.uint8, 0
        else:
            dt = np.float32
            fill_val = np.nan if k in ("bb_bid1", "bb_ask1", "bb_bid1_sz", "bb_ask1_sz", "bb_oi_usd", "bb_mark", "bb_index", "bb_funding", "bn_last", "bb_tr_hi", "bb_tr_lo") else 0.0
        panel[k] = np.full((ns, nbar), fill_val, dtype=dt)

    day_to_idx = {d: i for i, d in enumerate(MICRO_DAYS)}
    done_cnt = 0
    with concurrent.futures.ProcessPoolExecutor(max_workers=max_w) as ex:
        for res in ex.map(_parse_one_hour, tasks):
            day, h_i = res[0], res[1]
            off = (day_to_idx[day] * 24 + h_i) * BINS_PER_HOUR
            for ki, k in enumerate(keys):
                panel[k][:, off:off + BINS_PER_HOUR] = res[2 + ki]
            done_cnt += 1
            if done_cnt % 6 == 0 or done_cnt == n_hours:
                print(f"  parsed {done_cnt}/{n_hours} hours ({time.time() - t_b0:.1f}s)", flush=True)

    # Causal forward-fill state fields within live freshness windows so missing/404 outage hours never leak stale quotes
    fresh_bbo = compute_bbo_fresh_mask(panel["bb_ticker_obs"], MAX_BBO_STALE_BARS)
    for k in ("bb_bid1", "bb_ask1", "bb_bid1_sz", "bb_ask1_sz"):
        panel[k] = causal_ffill_within_fresh(panel[k], fresh_bbo)
    for k in ("bb_oi_usd", "bb_mark", "bb_index", "bb_funding", "bn_last"):
        panel[k] = causal_ffill_2d(panel[k], max_stale_bars=MAX_BBO_STALE_BARS * 5)

    np.savez_compressed(local_npz, **panel)
    panel_sha = sha256_file(local_npz)
    meta = {
        "schema": "monday.micro_5s_panel.v2",
        "spec_sha256": PINNED_MICRO_5D_SPEC_SHA256,
        "panel_sha256": panel_sha,
        "max_bbo_stale_bars": MAX_BBO_STALE_BARS,
        "days": list(MICRO_DAYS),
        "sealed_holdout_from": SEALED_HOLDOUT_FROM,
        "bin_ms": BIN_MS,
        "n_sym": ns,
        "n_bars": nbar,
        "symbols": SYMBOLS_36,
        "bytes": local_npz.stat().st_size,
        "build_sec": round(time.time() - t_b0, 2),
    }
    # Upload immutable panel & meta to GCS so subsequent runs reuse in 2s
    up_headers = {"Authorization": f"Bearer {tok}", "Content-Type": "application/octet-stream"}
    u_npz = f"https://storage.googleapis.com/upload/storage/v1/b/{PINNED_GCS_BUCKET}/o?uploadType=media&name={urllib.parse.quote(MICRO_PANEL_OBJECT, safe='')}"
    requests.post(u_npz, headers=up_headers, data=local_npz.read_bytes(), timeout=300).raise_for_status()
    u_meta = f"https://storage.googleapis.com/upload/storage/v1/b/{PINNED_GCS_BUCKET}/o?uploadType=media&name={urllib.parse.quote(MICRO_META_OBJECT, safe='')}"
    requests.post(u_meta, headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}, data=json.dumps(meta, indent=2).encode("utf-8"), timeout=60).raise_for_status()
    print(f"[R27] Materialized & uploaded micro panel sha={panel_sha[:16]} bytes={local_npz.stat().st_size} in {time.time() - t_b0:.1f}s", flush=True)
    return panel, panel_sha


def _signed_log1p(x: np.ndarray) -> np.ndarray:
    return (np.sign(x) * np.log1p(np.abs(x))).astype(np.float32)


def _rolling_mean_2d(x: np.ndarray, w: int) -> np.ndarray:
    ns, nb = x.shape
    cs = np.concatenate([np.zeros((ns, 1), np.float64), np.cumsum(x.astype(np.float64), axis=1)], axis=1)
    out = np.zeros((ns, nb), np.float32)
    out[:, w - 1:] = ((cs[:, w:] - cs[:, :nb - w + 1]) / float(w)).astype(np.float32)
    return out


def build_causal_channels_and_targets(panel: dict, train_end: int) -> dict:
    """Build strictly causal 18-channel 5s sequence tensor + 54-feature multi-scale GBDT table + continuous targets."""
    bid1 = panel["bb_bid1"].astype(np.float64)
    ask1 = panel["bb_ask1"].astype(np.float64)
    bid1_sz = np.nan_to_num(panel["bb_bid1_sz"].astype(np.float64), nan=0.0)
    ask1_sz = np.nan_to_num(panel["bb_ask1_sz"].astype(np.float64), nan=0.0)
    ns, nb = bid1.shape

    valid_bbo = np.isfinite(bid1) & np.isfinite(ask1) & (bid1 > 0.0) & (ask1 >= bid1)
    if "bb_ticker_obs" in panel:
        valid_bbo = valid_bbo & compute_bbo_fresh_mask(panel["bb_ticker_obs"], MAX_BBO_STALE_BARS)
    mid = np.where(valid_bbo, 0.5 * (bid1 + ask1), np.nan)
    spread_bps = np.where(valid_bbo, np.clip(1e4 * (ask1 - bid1) / np.maximum(mid, 1e-12), 0.0, 200.0), np.nan)

    # 1. Bybit 5s mid return (bps)
    bb_ret = np.zeros((ns, nb), np.float32)
    vm = np.isfinite(mid[:, 1:]) & np.isfinite(mid[:, :-1]) & (mid[:, :-1] > 0.0)
    bb_ret[:, 1:] = np.where(vm, np.clip(1e4 * np.log(np.maximum(mid[:, 1:], 1e-12) / np.maximum(mid[:, :-1], 1e-12)), -500.0, 500.0), 0.0).astype(np.float32)

    # 2. L1 Orderbook Imbalance & Microprice deviation (bps)
    b_usd = np.where(valid_bbo, bid1 * bid1_sz, 0.0)
    a_usd = np.where(valid_bbo, ask1 * ask1_sz, 0.0)
    l1_imb = np.where((b_usd + a_usd) > 0.0, (b_usd - a_usd) / np.maximum(b_usd + a_usd, 1e-12), 0.0).astype(np.float32)
    micro_px = np.where((bid1_sz + ask1_sz) > 0.0, (ask1 * bid1_sz + bid1 * ask1_sz) / np.maximum(bid1_sz + ask1_sz, 1e-12), mid)
    micro_dev = np.where(valid_bbo, np.clip(1e4 * (micro_px - mid) / np.maximum(mid, 1e-12), -50.0, 50.0), 0.0).astype(np.float32)

    # 3. Bybit Taker Flow
    bu = panel["bb_buy_usd"].astype(np.float64)
    su = panel["bb_sell_usd"].astype(np.float64)
    tot_bb = bu + su
    bb_timb = np.where(tot_bb > 0.0, (bu - su) / np.maximum(tot_bb, 1e-12), 0.0).astype(np.float32)
    bb_cvd_l = _signed_log1p(bu - su)
    bb_vol_l = np.log1p(np.maximum(tot_bb, 0.0)).astype(np.float32)
    lrg_net = panel["bb_lrg_buy"].astype(np.float64) - panel["bb_lrg_sell"].astype(np.float64)
    bb_lrg_imb = np.where(tot_bb > 0.0, np.clip(lrg_net / np.maximum(tot_bb, 1e-12), -1.0, 1.0), 0.0).astype(np.float32)

    tr_hi = panel["bb_tr_hi"].astype(np.float64)
    tr_lo = panel["bb_tr_lo"].astype(np.float64)
    bb_rng = np.where(valid_bbo & np.isfinite(tr_hi) & np.isfinite(tr_lo) & (tr_hi >= tr_lo), np.clip(1e4 * (tr_hi - tr_lo) / np.maximum(mid, 1e-12), 0.0, 500.0), 0.0).astype(np.float32)

    # 4. Binance Lead-Lag Basis & Binance Taker Flow
    bn_px = panel["bn_last"].astype(np.float64)
    valid_bn = valid_bbo & np.isfinite(bn_px) & (bn_px > 0.0)
    bn_basis = np.where(valid_bn, np.clip(1e4 * (bn_px - mid) / np.maximum(mid, 1e-12), -150.0, 150.0), 0.0).astype(np.float32)
    bn_ret = np.zeros((ns, nb), np.float32)
    vbn = np.isfinite(bn_px[:, 1:]) & np.isfinite(bn_px[:, :-1]) & (bn_px[:, :-1] > 0.0)
    bn_ret[:, 1:] = np.where(vbn, np.clip(1e4 * np.log(np.maximum(bn_px[:, 1:], 1e-12) / np.maximum(bn_px[:, :-1], 1e-12)), -500.0, 500.0), 0.0).astype(np.float32)
    bnb = panel["bn_buy_usd"].astype(np.float64)
    bns = panel["bn_sell_usd"].astype(np.float64)
    tot_bn = bnb + bns
    bn_timb = np.where(tot_bn > 0.0, (bnb - bns) / np.maximum(tot_bn, 1e-12), 0.0).astype(np.float32)
    bn_cvd_l = _signed_log1p(bnb - bns)

    # 5. Liquidations, OI 60s delta, Mark-Index Basis, BTC market/flow factor
    liq_net_l = _signed_log1p(panel["liq_buy_usd"].astype(np.float64) - panel["liq_sell_usd"].astype(np.float64))
    oi = panel["bb_oi_usd"].astype(np.float64)
    oi_ret60 = np.zeros((ns, nb), np.float32)
    voi = np.isfinite(oi[:, 12:]) & np.isfinite(oi[:, :-12]) & (oi[:, :-12] > 0.0)
    oi_ret60[:, 12:] = np.where(voi, np.clip(1e4 * (oi[:, 12:] - oi[:, :-12]) / np.maximum(oi[:, :-12], 1e-12), -300.0, 300.0), 0.0).astype(np.float32)
    mk = panel["bb_mark"].astype(np.float64)
    ix = panel["bb_index"].astype(np.float64)
    mk_basis = np.where(np.isfinite(mk) & np.isfinite(ix) & (ix > 0.0), np.clip(1e4 * (mk - ix) / np.maximum(ix, 1e-12), -200.0, 200.0), 0.0).astype(np.float32)
    btc_ret = np.broadcast_to(bb_ret[BTC_IDX:BTC_IDX + 1, :], (ns, nb)).copy()
    btc_bn_timb = np.broadcast_to(bn_timb[BTC_IDX:BTC_IDX + 1, :], (ns, nb)).copy()

    # Raw 18-channel causal sequence tensor (ns, nb, 18)
    raw_18 = np.stack([
        bb_ret, np.nan_to_num(spread_bps, nan=5.0).astype(np.float32), l1_imb, micro_dev,
        bb_timb, bb_cvd_l, bb_vol_l, bb_lrg_imb, bb_rng,
        bn_basis, bn_ret, bn_timb, bn_cvd_l,
        liq_net_l, oi_ret60, mk_basis, btc_ret, btc_bn_timb,
    ], axis=-1).astype(np.float32)
    raw_18 = np.nan_to_num(raw_18, nan=0.0, posinf=0.0, neginf=0.0)

    # Strictly train-only standardization
    tr_sl = raw_18[:, 300:train_end, :]
    mu = tr_sl.mean(axis=(0, 1), keepdims=True).astype(np.float32)
    sd = (tr_sl.std(axis=(0, 1), keepdims=True) + 1e-5).astype(np.float32)
    norm_18 = np.clip((raw_18 - mu) / sd, -6.0, 6.0).astype(np.float32)

    # Multi-scale 54-feature tabular tensor (18 instant + 18 15s-mean + 18 60s-mean) — ZERO handcrafted trading rules!
    ms15 = np.stack([_rolling_mean_2d(raw_18[:, :, c], 3) for c in range(N_CHANNELS)], axis=-1)
    ms60 = np.stack([_rolling_mean_2d(raw_18[:, :, c], 12) for c in range(N_CHANNELS)], axis=-1)
    tab_54 = np.concatenate([raw_18, ms15, ms60], axis=-1).astype(np.float32)

    # Multi-horizon continuous targets: [y_30s, y_2m, y_5m, log_vol_2m]
    y_targets = np.full((ns, nb, 4), np.nan, np.float32)
    for hi_i, h in enumerate(HORIZONS):
        v_h = valid_bbo[:, :-h] & valid_bbo[:, h:]
        y_targets[:, :-h, hi_i] = np.where(v_h, np.clip(1e4 * (mid[:, h:] - mid[:, :-h]) / np.maximum(mid[:, :-h], 1e-12), -600.0, 600.0), np.nan).astype(np.float32)
    # Realized 2m volatility target (sum of abs 5s returns over t+1..t+24)
    abs_r = np.abs(bb_ret).astype(np.float64)
    cs_abs = np.concatenate([np.zeros((ns, 1), np.float64), np.cumsum(abs_r, axis=1)], axis=1)
    fut_vol2m = cs_abs[:, 25:] - cs_abs[:, 1:nb - 24 + 1]
    y_targets[:, :-24, 3] = np.log1p(np.maximum(fut_vol2m, 0.0)).astype(np.float32)

    return {
        "norm_18": norm_18,
        "raw_18": raw_18,
        "tab_54": tab_54,
        "y": y_targets,
        "mid": mid.astype(np.float32),
        "bid1": bid1.astype(np.float32),
        "ask1": ask1.astype(np.float32),
        "spread_bps": np.nan_to_num(spread_bps, nan=50.0).astype(np.float32),
        "tr_hi": panel["bb_tr_hi"].astype(np.float32),
        "tr_lo": panel["bb_tr_lo"].astype(np.float32),
        "valid_bbo": valid_bbo,
        "norm_mu": mu,
        "norm_sd": sd,
    }


class MicroTCNNet(nn.Module):
    """Pure 1D Dilated Temporal Convolutional Network (DeepLOB-TCN) over raw (18 x 60) 5s microstructure."""

    def __init__(self, in_ch: int = N_CHANNELS, d: int = 48, dropout: float = 0.25):
        super().__init__()
        self.stem = nn.Sequential(nn.Conv1d(in_ch, d, kernel_size=3, padding=1), nn.BatchNorm1d(d), nn.SiLU())
        self.blocks = nn.ModuleList([
            nn.Sequential(
                nn.Conv1d(d, d, kernel_size=3, padding=dil, dilation=dil), nn.BatchNorm1d(d), nn.SiLU(), nn.Dropout(dropout),
                nn.Conv1d(d, d, kernel_size=3, padding=dil, dilation=dil), nn.BatchNorm1d(d),
            )
            for dil in (1, 2, 4, 8)
        ])
        self.attn = nn.Linear(d, 1)
        self.head = nn.Sequential(
            nn.Linear(d * 2, 64), nn.LayerNorm(64), nn.SiLU(), nn.Dropout(dropout),
            nn.Linear(64, 4),
        )

    def forward(self, x):
        h = self.stem(x)
        for blk in self.blocks:
            h = F.silu(h + blk(h))
        ht = h.transpose(1, 2)
        w = torch.softmax(self.attn(ht), dim=1)
        pooled = torch.cat([(ht * w).sum(dim=1), h[:, :, -1]], dim=-1)
        return self.head(pooled)


class MicroTransformerNet(nn.Module):
    """Pure Patch/Temporal Transformer Encoder (Pre-LN MHSA) over raw (18 x 60) 5s microstructure."""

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
            nn.Linear(64, 4),
        )

    def forward(self, x):
        # x: (B, C, 60) -> (B, 12, C * 5)
        B, C, L = x.shape
        xp = x.transpose(1, 2).reshape(B, self.n_patches, self.patch_len * C)
        h = self.patch_proj(xp) + self.pos_emb
        h = self.encoder(h)
        w = torch.softmax(self.attn_pool(h), dim=1)
        pooled = torch.cat([(h * w).sum(dim=1), h[:, -1, :]], dim=-1)
        return self.head(pooled)


def _sample_window_indices(valid_mask: np.ndarray, lo: int, hi: int, stride: int) -> tuple:
    ns = valid_mask.shape[0]
    ts = np.arange(max(lo, SEQ_LEN), hi, stride, dtype=np.int32)
    s_grid, t_grid = np.meshgrid(np.arange(ns, dtype=np.int16), ts, indexing="ij")
    s_f, t_f = s_grid.ravel(), t_grid.ravel()
    ok = valid_mask[s_f, t_f]
    return s_f[ok], t_f[ok]


def _gather_seq_batch(norm_18: np.ndarray, syms: np.ndarray, ts: np.ndarray) -> np.ndarray:
    """Gather (B, 18, 60) sequence batch strictly causal [t - 59 .. t]."""
    B = len(ts)
    offsets = np.arange(-SEQ_LEN + 1, 1, dtype=np.int32)[None, :]  # (1, 60)
    idx_t = ts[:, None] + offsets  # (B, 60)
    idx_s = syms[:, None]  # (B, 1)
    # norm_18[idx_s, idx_t] -> (B, 60, 18) -> transpose to (B, 18, 60)
    return np.transpose(norm_18[idx_s, idx_t], (0, 2, 1)).astype(np.float32, copy=False)


def train_torch_micro_seed(
    model_cls,
    norm_18: np.ndarray,
    y_all: np.ndarray,
    tr_s: np.ndarray,
    tr_t: np.ndarray,
    va_s: np.ndarray,
    va_t: np.ndarray,
    seed: int,
    device,
    epochs: int = 8,
    batch_size: int = 1024,
):
    torch.manual_seed(seed)
    np.random.seed(seed)
    model = model_cls().to(device)
    opt = torch.optim.AdamW(model.parameters(), lr=1.2e-3, weight_decay=2e-2)
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=epochs)
    scaler = torch.amp.GradScaler("cuda")

    y_tr = y_all[tr_s, tr_t].copy()
    y_tr[:, :3] /= 10.0  # scale bps by 10bp for well-conditioned Huber loss
    y_va = y_all[va_s, va_t].copy()
    y_va[:, :3] /= 10.0

    N = len(tr_t)
    rng = np.random.default_rng(seed)
    best_vl, best_st = 1e9, None

    for _ep in range(epochs):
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
                    0.35 * F.huber_loss(pr[:, 0], yb[:, 0], delta=1.5)
                    + 0.40 * F.huber_loss(pr[:, 1], yb[:, 1], delta=2.0)
                    + 0.25 * F.huber_loss(pr[:, 2], yb[:, 2], delta=2.5)
                    + 0.10 * F.huber_loss(pr[:, 3], yb[:, 3], delta=1.0)
                )
            scaler.scale(loss).backward()
            scaler.unscale_(opt)
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            scaler.step(opt)
            scaler.update()
        sched.step()

        model.eval()
        v_losses = []
        with torch.no_grad():
            for i in range(0, len(va_t), 2048):
                xb = torch.from_numpy(_gather_seq_batch(norm_18, va_s[i:i + 2048], va_t[i:i + 2048])).to(device, non_blocking=True)
                yb = torch.from_numpy(y_va[i:i + 2048]).to(device, non_blocking=True)
                with torch.amp.autocast("cuda", dtype=torch.float16):
                    pr = model(xb)
                    vl = (
                        0.35 * F.huber_loss(pr[:, 0], yb[:, 0], delta=1.5)
                        + 0.40 * F.huber_loss(pr[:, 1], yb[:, 1], delta=2.0)
                        + 0.25 * F.huber_loss(pr[:, 2], yb[:, 2], delta=2.5)
                    )
                v_losses.append(float(vl.item()))
        mean_vl = float(np.mean(v_losses))
        if mean_vl < best_vl:
            best_vl = mean_vl
            best_st = {k: v.cpu().clone() for k, v in model.state_dict().items()}

    model.load_state_dict({k: v.to(device) for k, v in best_st.items()})
    model.eval()
    return model, best_vl


def predict_torch_slice(model, norm_18: np.ndarray, lo: int, hi: int, device) -> np.ndarray:
    """Predict dense (36, hi - lo, 4) outputs [alpha_30s, alpha_2m, alpha_5m, log_vol_2m] on GPU."""
    ns = norm_18.shape[0]
    L = hi - lo
    out = np.zeros((ns, L, 4), np.float32)
    s_grid, t_grid = np.meshgrid(np.arange(ns, dtype=np.int16), np.arange(lo, hi, dtype=np.int32), indexing="ij")
    sf, tf = s_grid.ravel(), t_grid.ravel()
    preds = np.empty((len(tf), 4), np.float32)
    model.eval()
    with torch.no_grad():
        for i in range(0, len(tf), 2048):
            xb = torch.from_numpy(_gather_seq_batch(norm_18, sf[i:i + 2048], tf[i:i + 2048])).to(device, non_blocking=True)
            with torch.amp.autocast("cuda", dtype=torch.float16):
                pr = model(xb).float().cpu().numpy()
            pr[:, :3] *= 10.0  # back to bps
            preds[i:i + 2048] = pr
    out[sf, tf - lo] = preds
    return out


def _average_ranks(x: np.ndarray) -> np.ndarray:
    """Compute tie-aware average ranks (midranks) in pure NumPy."""
    n = len(x)
    if n == 0:
        return np.zeros(0, dtype=np.float64)
    order = np.argsort(x, kind="mergesort")
    xs = x[order]
    ranks_sorted = np.empty(n, dtype=np.float64)
    edges = np.concatenate(([0], np.flatnonzero(xs[1:] != xs[:-1]) + 1, [n]))
    for i in range(len(edges) - 1):
        lo, hi = int(edges[i]), int(edges[i + 1])
        ranks_sorted[lo:hi] = 0.5 * (lo + hi - 1)
    ranks = np.empty(n, dtype=np.float64)
    ranks[order] = ranks_sorted
    return ranks


def compute_ic_metrics(pred: np.ndarray, actual: np.ndarray, valid: np.ndarray) -> dict:
    m = valid & np.isfinite(pred) & np.isfinite(actual)
    p = pred[m].astype(np.float64)
    a = actual[m].astype(np.float64)
    if len(p) < 100:
        return {"ic": 0.0, "rank_ic": 0.0, "top05_ls_bps": 0.0, "top1_ls_bps": 0.0, "top05_hit": 0.0}
    p_c = p - p.mean()
    a_c = a - a.mean()
    ic_den = math.sqrt(float((p_c @ p_c) * (a_c @ a_c)))
    ic = float((p_c @ a_c) / ic_den) if ic_den > 1e-12 else 0.0
    # Tie-aware Spearman RankIC on subsample (100k cap for speed)
    step = max(1, len(p) // 100_000)
    ps, as_ = p[::step], a[::step]
    rp = _average_ranks(ps)
    ra = _average_ranks(as_)
    rp -= rp.mean()
    ra -= ra.mean()
    ric_den = math.sqrt(float((rp @ rp) * (ra @ ra)))
    ric = float((rp @ ra) / ric_den) if ric_den > 1e-12 else 0.0
    q995, q005 = np.quantile(p, [0.995, 0.005])
    q99, q01 = np.quantile(p, [0.99, 0.01])
    top05_long = float(a[p >= q995].mean()) if np.any(p >= q995) else 0.0
    top05_short = float((-a[p <= q005]).mean()) if np.any(p <= q005) else 0.0
    top1_long = float(a[p >= q99].mean()) if np.any(p >= q99) else 0.0
    top1_short = float((-a[p <= q01]).mean()) if np.any(p <= q01) else 0.0
    hit05 = float(0.5 * (np.mean(a[p >= q995] > 0) + np.mean(a[p <= q005] < 0)))
    return {
        "ic": round(ic, 5),
        "rank_ic": round(ric, 5),
        "top05_ls_bps": round(0.5 * (top05_long + top05_short), 2),
        "top1_ls_bps": round(0.5 * (top1_long + top1_short), 2),
        "top05_hit": round(hit05, 4),
    }


def simulate_nonrigid_execution(
    alpha_bps: np.ndarray,
    vol_hat: np.ndarray,
    bid1: np.ndarray,
    ask1: np.ndarray,
    spread_bps: np.ndarray,
    tr_hi: np.ndarray,
    tr_lo: np.ndarray,
    valid_bbo: np.ndarray,
    hurdle_bps: float,
    max_hold_bars: int,
    mode: str,
    fee_rt_bps: float,
    max_concurrent: int = 4,
    exit_decay_frac: float = 0.20,
) -> dict:
    """Strictly causal non-rigid continuous Long/Short execution simulator (ZERO hardcoded 200bp/60m rules).

    Modes:
      - `taker`: Enter immediately at live `ask1[s, t]` (Long) or `bid1[s, t]` (Short); exit dynamically when
        predicted alpha decays below `exit_decay_frac * hurdle` or flips sign, or `max_hold_bars` expires.
      - `passive_entry`: Rest passive limit at `bid1[s, t]` (Long) or `ask1[s, t]` (Short) for bar `t+1`;
        filled ONLY on strict trade-through (`tr_lo[s, t+1] < lim` or `tr_hi[s, t+1] > lim`). Exit dynamically
        via model signal decay/flip (paying `fee_rt_bps` + real spread when crossing on taker exit).
    """
    ns, L = alpha_bps.shape
    open_pos = {}  # s -> dict(side, entry_px, entry_t, size_w)
    reentry_blocked_until = {}  # s -> earliest bar index allowed to re-enter
    equity = 1000.0
    peak = 1000.0
    max_dd = 0.0
    trades_net = []
    trades_gross = []
    n_long = 0
    n_short = 0
    sym_counts = {}
    hourly_pnl = np.zeros(max(1, (L + BINS_PER_HOUR - 1) // BINS_PER_HOUR), np.float64)

    pending_settlements = {}  # close_t -> list[(s, sd, gross, net, pnl_usd)]

    def _queue_close(s: int, pos: dict, ex_px: float, eff_fee_bps: float, close_t: int):
        sd = pos["side"]
        gross = 1e4 * sd * (ex_px - pos["entry_px"]) / pos["entry_px"]
        net = gross - eff_fee_bps
        pnl_usd = pos["slot_usd"] * net * 1e-4
        pending_settlements.setdefault(close_t, []).append((s, sd, gross, net, pnl_usd))

    def _flush_settlements(ts: int):
        nonlocal equity, peak, max_dd, n_long, n_short
        items = pending_settlements.pop(ts, None)
        if not items:
            return
        bar_pnl = 0.0
        for s, sd, gross, net, pnl_usd in items:
            bar_pnl += pnl_usd
            trades_gross.append(gross)
            trades_net.append(net)
            if sd == 1:
                n_long += 1
            else:
                n_short += 1
            sym_counts[s] = sym_counts.get(s, 0) + 1
        equity = max(1.0, equity + bar_pnl)
        peak = max(peak, equity)
        max_dd = max(max_dd, 100.0 * (peak - equity) / max(peak, 1.0))
        hourly_pnl[min(ts // BINS_PER_HOUR, len(hourly_pnl) - 1)] += bar_pnl

    for t in range(L - 2):
        # 0. Apply any passive exits scheduled to settle at bar t BEFORE sizing or checking exits at t
        _flush_settlements(t)

        # 1. Model-driven dynamic exit check on open positions
        for s in list(open_pos.keys()):
            pos = open_pos[s]
            age = t - pos["entry_t"]
            if age < 1:
                continue
            al = float(alpha_bps[s, t])
            sd = pos["side"]
            decay_exit = (sd * al) <= (exit_decay_frac * hurdle_bps)
            horizon_exit = age >= max_hold_bars
            if decay_exit or horizon_exit:
                if not valid_bbo[s, t]:
                    continue
                eff_fee_bps = fee_rt_bps
                close_t = t
                if mode == "taker" or fee_rt_bps >= 7.0:
                    # Conservative cross-spread exit at live L1 bid1 (Long) or ask1 (Short)
                    ex_px = float(bid1[s, t]) if sd == 1 else float(ask1[s, t])
                else:
                    # Strict trade-through passive exit at mid during bar t+1; if unfilled, cross live L1 at t+1 paying full maker+taker 7.5bp!
                    mid_t = 0.5 * (float(bid1[s, t]) + float(ask1[s, t]))
                    close_t = t + 1
                    if sd == 1 and np.isfinite(tr_hi[s, t + 1]) and float(tr_hi[s, t + 1]) > mid_t:
                        ex_px = mid_t
                    elif sd == -1 and np.isfinite(tr_lo[s, t + 1]) and float(tr_lo[s, t + 1]) < mid_t:
                        ex_px = mid_t
                    else:
                        if not valid_bbo[s, t + 1]:
                            continue
                        ex_px = float(bid1[s, t + 1]) if sd == 1 else float(ask1[s, t + 1])
                        eff_fee_bps = max(fee_rt_bps, 7.5)
                _queue_close(s, pos, ex_px, eff_fee_bps, close_t)
                reentry_blocked_until[s] = t + 2 if (mode != "taker" and fee_rt_bps < 7.0) else t + 1
                del open_pos[s]

        # Aggregate & apply all immediate bar-t settlements once before sizing new bar-t entries (passive t+1 exits stay deferred!)
        _flush_settlements(t)

        # 2. Non-rigid continuous entry ranking across all 36 symbols (reserve slots strictly using time-t info!)
        settling_slots = sum(1 for u in reentry_blocked_until.values() if u > t + 1)
        free_slots = max_concurrent - len(open_pos) - settling_slots
        if free_slots <= 0:
            continue
        req_edge = hurdle_bps + (spread_bps[:, t] if mode == "taker" else np.zeros(ns, np.float32))
        abs_al = np.abs(alpha_bps[:, t])
        cands = np.nonzero((abs_al > req_edge) & valid_bbo[:, t] & (spread_bps[:, t] <= 25.0))[0]
        if len(cands) == 0:
            continue
        # Rank by risk-adjusted edge (|alpha| - req_edge) / vol_hat and reserve at most `free_slots` orders BEFORE checking t+1 fills
        scores = (abs_al[cands] - req_edge[cands]) / np.maximum(vol_hat[cands, t], 5.0)
        submitted = []
        for s in cands[np.argsort(-scores)]:
            if len(submitted) >= free_slots:
                break
            si = int(s)
            if si in open_pos or t < reentry_blocked_until.get(si, 0):
                continue
            submitted.append(si)

        for si in submitted:
            al = float(alpha_bps[si, t])
            sd = 1 if al > 0.0 else -1
            sz_w = float(np.clip(abs(al) / max(float(vol_hat[si, t]), 10.0), 0.25, 1.0))
            slot_usd = (equity / float(max_concurrent)) * sz_w
            if mode == "taker":
                epx = float(ask1[si, t]) if sd == 1 else float(bid1[si, t])
                open_pos[si] = {"side": sd, "entry_px": epx, "entry_t": t, "size_w": sz_w, "slot_usd": slot_usd}
            else:
                # Passive L1 limit at bar t, filled strictly on trade-through during bar t+1 (unfilled order still consumed its reserved slot at t)
                lim = float(bid1[si, t]) if sd == 1 else float(ask1[si, t])
                filled = (
                    (sd == 1 and np.isfinite(tr_lo[si, t + 1]) and float(tr_lo[si, t + 1]) < lim)
                    or (sd == -1 and np.isfinite(tr_hi[si, t + 1]) and float(tr_hi[si, t + 1]) > lim)
                )
                if filled:
                    open_pos[si] = {"side": sd, "entry_px": lim, "entry_t": t + 1, "size_w": sz_w, "slot_usd": slot_usd}

    # 3. Explicitly settle any remaining open positions at the final valid L1 quote, then flush all settlements in timestamp order
    for s in list(open_pos.keys()):
        pos = open_pos[s]
        sd = pos["side"]
        t_liq = None
        for t_cand in range(L - 1, pos["entry_t"] - 1, -1):
            if valid_bbo[s, t_cand]:
                t_liq = t_cand
                break
        if t_liq is not None:
            ex_px = float(bid1[s, t_liq]) if sd == 1 else float(ask1[s, t_liq])
            eff_fee_bps = fee_rt_bps if mode == "taker" else max(fee_rt_bps, 7.5)
            _queue_close(s, pos, ex_px, eff_fee_bps, t_liq)
        del open_pos[s]
    for ts in sorted(list(pending_settlements.keys())):
        _flush_settlements(ts)

    n_tr = len(trades_net)
    arr_n = np.array(trades_net, np.float64) if n_tr else np.zeros(0)
    arr_g = np.array(trades_gross, np.float64) if n_tr else np.zeros(0)
    gw = float(arr_n[arr_n > 0].sum()) if n_tr else 0.0
    gl = float(-arr_n[arr_n < 0].sum()) if n_tr else 0.0
    pf = round(gw / gl, 3) if gl > 1e-9 else (99.9 if gw > 0 else 0.0)
    h_sd = float(np.std(hourly_pnl))
    ann_sh = round(float(np.mean(hourly_pnl)) / h_sd * math.sqrt(8760.0), 3) if h_sd > 1e-9 else 0.0
    top_s = max(sym_counts.items(), key=lambda kv: kv[1]) if sym_counts else (None, 0)
    return {
        "n": n_tr,
        "n_long": n_long,
        "n_short": n_short,
        "wr": round(float(np.mean(arr_n > 0)), 4) if n_tr else 0.0,
        "mean_gross_bps": round(float(arr_g.mean()), 2) if n_tr else 0.0,
        "mean_net_bps": round(float(arr_n.mean()), 2) if n_tr else 0.0,
        "pf": pf,
        "ret_pct": round(100.0 * (equity / 1000.0 - 1.0), 3),
        "ann_sharpe": ann_sh,
        "max_dd_pct": round(max_dd, 3),
        "n_unique_symbols": len(sym_counts),
        "top_symbol": f"{SYMBOLS_36[top_s[0]]}({top_s[1]}/{n_tr})" if top_s[0] is not None else None,
    }


def main():
    t0 = time.time()
    job = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    inp = job.get("input") or {}
    verified_spec = verify_requested_micro_digest(inp.get("datasetSnapshotDigest", ""))
    verify_days_before_sealed_holdout(MICRO_DAYS, SEALED_HOLDOUT_FROM)

    hp = inp.get("hyperparameters") or {}
    seeds = [int(x) for x in hp.get("seeds", [42, 137, 2026])]
    dl_epochs = int(hp.get("dl_epochs", 8))
    train_stride = int(hp.get("train_stride", 4))
    study_id = str(inp.get("targetVersion") or "foundry-r27-micro-dl-v1")

    assert torch.cuda.is_available(), "CUDA Tesla T4 GPU required on Colab!"
    device = torch.device("cuda")
    gpu_name = torch.cuda.get_device_name(0)
    print(f"[R27] GPU={gpu_name} seeds={seeds} epochs={dl_epochs} stride={train_stride}", flush=True)

    # Ensure fast Rust JSON parser `orjson` is available on Colab for 10x faster GCS stream parsing
    global _orjson
    if _orjson is None:
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "orjson"], check=False, timeout=90)
        try:
            import orjson as _orjson_mod
            _orjson = _orjson_mod
        except ImportError:
            _orjson = None

    tok = Path(os.environ["GCS_TOKEN_FILE"]).read_text(encoding="utf-8").strip()
    data_dir = Path("/content/rsi_pipeline/data_micro")
    data_dir.mkdir(parents=True, exist_ok=True)
    panel, panel_sha = load_or_materialize_micro_panel(data_dir, tok)

    # Strict temporal splits over 120 hours (2026-12-03..2026-12-07 < 2026-12-08T00:00:00Z):
    # train: 0..71h (Dec 3..5 23:00Z) | 1h purge | val: 72..95h (Dec 6 00:00..23:00Z) | 1h purge | blind inner_dev_oos: 96..119h (Dec 7)
    tr_lo, tr_hi = 300, 71 * BINS_PER_HOUR
    va_lo, va_hi = 72 * BINS_PER_HOUR, 95 * BINS_PER_HOUR
    te_lo, te_hi = 96 * BINS_PER_HOUR, 120 * BINS_PER_HOUR - 65

    feats = build_causal_channels_and_targets(panel, train_end=tr_hi)
    valid_y = feats["valid_bbo"] & np.all(np.isfinite(feats["y"]), axis=-1)
    va_len = va_hi - va_lo
    va_gate_rel = max(144, va_len // 2)
    va_tune_end_rel = max(72, va_gate_rel - 72)
    va_tune_hi = va_lo + va_tune_end_rel
    tr_s, tr_t = _sample_window_indices(valid_y, tr_lo, tr_hi, stride=train_stride)
    # Restrict DL checkpoint selection strictly to `[va_lo, va_tune_hi)` so `[va_lo + va_gate_rel, va_hi)` remains blind for promotion gating!
    va_s, va_t = _sample_window_indices(valid_y, va_lo, va_tune_hi, stride=train_stride)
    print(f"[R27] Samples: train={len(tr_t):,} val_tune={len(va_t):,} (eval full 5s dense on val={va_hi - va_lo:,} & blind_dec7={te_hi - te_lo:,} bars/sym)", flush=True)

    # --- Arm 0: Zero-Fit Linear Ridge Control (fixed lambda=100.0 unguided reference) ---
    X_tr_lin = feats["norm_18"][tr_s, tr_t]
    Y_tr = feats["y"][tr_s, tr_t]  # [y_30s, y_2m, y_5m, log_vol_2m]
    XtX = X_tr_lin.T @ X_tr_lin + 100.0 * np.eye(N_CHANNELS, dtype=np.float64)
    W_ridge = np.linalg.solve(XtX.astype(np.float64), (X_tr_lin.T @ Y_tr).astype(np.float64)).astype(np.float32)
    pr_lin_va = feats["norm_18"][:, va_lo:va_hi, :] @ W_ridge
    pr_lin_te = feats["norm_18"][:, te_lo:te_hi, :] @ W_ridge

    # --- Arm 0b: Dynamic Purged Time-Series Inner-CV Ridge (purge >= 5m = 72 bars strictly inside [tr_lo, tr_hi)) ---
    cv_ridge_27 = fit_purged_ts_cv_ridge(X_tr_lin, Y_tr, tr_t, purge_bars=72, fit_intercept=False)
    W_ridge_cv = np.asarray(cv_ridge_27["weights"], dtype=np.float32)
    pr_lincv_va = feats["norm_18"][:, va_lo:va_hi, :] @ W_ridge_cv
    pr_lincv_te = feats["norm_18"][:, te_lo:te_hi, :] @ W_ridge_cv

    # --- Arm 1: 3-Seed LightGBM on 54 multi-scale (5s/15s/60s) causal microstructure features ---
    X_tr_tab = feats["tab_54"][tr_s, tr_t]
    X_va_tab_flat = feats["tab_54"][:, va_lo:va_hi, :].reshape(-1, 54)
    X_te_tab_flat = feats["tab_54"][:, te_lo:te_hi, :].reshape(-1, 54)
    pr_lgb_va = np.zeros((len(SYMBOLS_36), va_hi - va_lo, 4), np.float32)
    pr_lgb_te = np.zeros((len(SYMBOLS_36), te_hi - te_lo, 4), np.float32)
    lgbm_model_strs = {}
    for sd in seeds:
        for h_i in range(4):
            mdl = lgb.LGBMRegressor(
                objective="huber", alpha=20.0 if h_i < 3 else 1.0,
                n_estimators=220, learning_rate=0.04, max_depth=5, num_leaves=31,
                min_child_samples=200, subsample=0.8, subsample_freq=1, colsample_bytree=0.75,
                reg_alpha=2.0, reg_lambda=10.0, random_state=sd + h_i * 7, verbose=-1, n_jobs=max(4, os.cpu_count() or 4),
            ).fit(X_tr_tab, Y_tr[:, h_i])
            pr_lgb_va[:, :, h_i] += mdl.predict(X_va_tab_flat).reshape(len(SYMBOLS_36), va_hi - va_lo) / len(seeds)
            pr_lgb_te[:, :, h_i] += mdl.predict(X_te_tab_flat).reshape(len(SYMBOLS_36), te_hi - te_lo) / len(seeds)
            lgbm_model_strs[f"s{sd}_h{h_i}"] = mdl.booster_.model_to_string()
    print(f"[R27] Trained Arm0/Arm0b Ridge (selected_lambdas={cv_ridge_27['selected_lambdas']}) + Arm1 3-Seed LightGBM ({time.time() - t0:.1f}s)", flush=True)

    # --- Arm 2: 3-Seed Pure PyTorch GPU DeepLOB-TCN on raw (18 x 60) 5s microstructure ---
    pr_tcn_va = np.zeros_like(pr_lgb_va)
    pr_tcn_te = np.zeros_like(pr_lgb_te)
    tcn_state_dicts = {}
    for sd in seeds:
        mdl_tcn, vl = train_torch_micro_seed(MicroTCNNet, feats["norm_18"], feats["y"], tr_s, tr_t, va_s, va_t, sd, device, epochs=dl_epochs)
        pr_tcn_va += predict_torch_slice(mdl_tcn, feats["norm_18"], va_lo, va_hi, device) / len(seeds)
        pr_tcn_te += predict_torch_slice(mdl_tcn, feats["norm_18"], te_lo, te_hi, device) / len(seeds)
        tcn_state_dicts[f"tcn_s{sd}"] = {k: v.detach().cpu().numpy() for k, v in mdl_tcn.state_dict().items()}
        print(f"  DeepLOB-TCN seed={sd} best_val_loss={vl:.4f} ({time.time() - t0:.1f}s)", flush=True)

    # --- Arm 3: 3-Seed Pure PyTorch GPU Patch/Temporal Transformer on raw (18 x 60) 5s microstructure ---
    pr_tfm_va = np.zeros_like(pr_lgb_va)
    pr_tfm_te = np.zeros_like(pr_lgb_te)
    tfm_state_dicts = {}
    for sd in seeds:
        mdl_tfm, vl = train_torch_micro_seed(MicroTransformerNet, feats["norm_18"], feats["y"], tr_s, tr_t, va_s, va_t, sd, device, epochs=dl_epochs)
        pr_tfm_va += predict_torch_slice(mdl_tfm, feats["norm_18"], va_lo, va_hi, device) / len(seeds)
        pr_tfm_te += predict_torch_slice(mdl_tfm, feats["norm_18"], te_lo, te_hi, device) / len(seeds)
        tfm_state_dicts[f"tfm_s{sd}"] = {k: v.detach().cpu().numpy() for k, v in mdl_tfm.state_dict().items()}
        print(f"  MicroTransformer seed={sd} best_val_loss={vl:.4f} ({time.time() - t0:.1f}s)", flush=True)

    # --- Arm 4: Heterogeneous 50% Pure DL (TCN + Transformer) + 50% LightGBM ---
    pr_het_va = 0.25 * pr_tcn_va + 0.25 * pr_tfm_va + 0.50 * pr_lgb_va
    pr_het_te = 0.25 * pr_tcn_te + 0.25 * pr_tfm_te + 0.50 * pr_lgb_te

    arm_preds = [
        ("arm0_zerofit_linear_ridge", pr_lin_va, pr_lin_te),
        ("arm0b_purged_cv_linear_ridge", pr_lincv_va, pr_lincv_te),
        ("arm1_lgbm_micro_3seed", pr_lgb_va, pr_lgb_te),
        ("arm2_deeplob_tcn_3seed", pr_tcn_va, pr_tcn_te),
        ("arm3_micro_transformer_3seed", pr_tfm_va, pr_tfm_te),
        ("arm4_hetero_dl_lgbm_ensemble", pr_het_va, pr_het_te),
    ]
    arm_families = {
        "arm0_zerofit_linear_ridge": "ridge_fixed_l2",
        "arm0b_purged_cv_linear_ridge": "ridge_purged_inner_cv",
        "arm1_lgbm_micro_3seed": "lightgbm_3seed",
        "arm2_deeplob_tcn_3seed": "deeplob_tcn_3seed",
        "arm3_micro_transformer_3seed": "micro_transformer_3seed",
        "arm4_hetero_dl_lgbm_ensemble": "hetero_dl_lgbm_ensemble",
    }

    # Evaluate Predictive Power + Non-Rigid Execution with disjoint purged VAL tune vs gate split (72-bar = 6m >= 5m purge)
    horizon_names = ("30s", "2m", "5m")
    results = {}
    candidate_evaluations = {}
    va_valid = valid_y[:, va_lo:va_hi]
    te_valid = valid_y[:, te_lo:te_hi]

    for nm, p_va, p_te in arm_preds:
        ic_va = {hnm: compute_ic_metrics(p_va[:, :, i], feats["y"][:, va_lo:va_hi, i], va_valid) for i, hnm in enumerate(horizon_names)}
        ic_te = {hnm: compute_ic_metrics(p_te[:, :, i], feats["y"][:, te_lo:te_hi, i], te_valid) for i, hnm in enumerate(horizon_names)}

        # Tune hurdle strictly on [0, va_tune_end_rel) of VAL; evaluate promotion gate strictly on disjoint [va_gate_rel, va_len)!
        vol_va = np.expm1(np.clip(p_va[:, :, 3], 0.0, 6.0))
        vol_te = np.expm1(np.clip(p_te[:, :, 3], 0.0, 6.0))
        al_va = 0.5 * p_va[:, :, 1] + 0.5 * p_va[:, :, 2]
        al_te = 0.5 * p_te[:, :, 1] + 0.5 * p_te[:, :, 2]

        best_h_taker, best_obj_t = 15.0, -1e9
        for hb in (8.0, 12.0, 18.0, 25.0, 35.0):
            sim = simulate_nonrigid_execution(
                al_va[:, :va_tune_end_rel], vol_va[:, :va_tune_end_rel],
                feats["bid1"][:, va_lo : va_lo + va_tune_end_rel], feats["ask1"][:, va_lo : va_lo + va_tune_end_rel],
                feats["spread_bps"][:, va_lo : va_lo + va_tune_end_rel], feats["tr_hi"][:, va_lo : va_lo + va_tune_end_rel],
                feats["tr_lo"][:, va_lo : va_lo + va_tune_end_rel], feats["valid_bbo"][:, va_lo : va_lo + va_tune_end_rel],
                hb, max_hold_bars=36, mode="taker", fee_rt_bps=11.0,
            )
            obj = sim["ret_pct"] - 0.3 * sim["max_dd_pct"] if sim["n"] >= 5 else -100.0
            if obj > best_obj_t:
                best_obj_t, best_h_taker = obj, hb

        best_h_maker, best_obj_m = 10.0, -1e9
        for hb in (6.0, 10.0, 15.0, 22.0, 30.0):
            sim = simulate_nonrigid_execution(
                al_va[:, :va_tune_end_rel], vol_va[:, :va_tune_end_rel],
                feats["bid1"][:, va_lo : va_lo + va_tune_end_rel], feats["ask1"][:, va_lo : va_lo + va_tune_end_rel],
                feats["spread_bps"][:, va_lo : va_lo + va_tune_end_rel], feats["tr_hi"][:, va_lo : va_lo + va_tune_end_rel],
                feats["tr_lo"][:, va_lo : va_lo + va_tune_end_rel], feats["valid_bbo"][:, va_lo : va_lo + va_tune_end_rel],
                hb, max_hold_bars=36, mode="passive_entry", fee_rt_bps=7.5,
            )
            obj = sim["ret_pct"] - 0.3 * sim["max_dd_pct"] if sim["n"] >= 5 else -100.0
            if obj > best_obj_m:
                best_obj_m, best_h_maker = obj, hb

        val_gate_maker_75 = simulate_nonrigid_execution(
            al_va[:, va_gate_rel:], vol_va[:, va_gate_rel:],
            feats["bid1"][:, va_lo + va_gate_rel : va_hi], feats["ask1"][:, va_lo + va_gate_rel : va_hi],
            feats["spread_bps"][:, va_lo + va_gate_rel : va_hi], feats["tr_hi"][:, va_lo + va_gate_rel : va_hi],
            feats["tr_lo"][:, va_lo + va_gate_rel : va_hi], feats["valid_bbo"][:, va_lo + va_gate_rel : va_hi],
            best_h_maker, max_hold_bars=36, mode="passive_entry", fee_rt_bps=7.5,
        )

        exec_te_taker_vip0 = simulate_nonrigid_execution(
            al_te, vol_te, feats["bid1"][:, te_lo:te_hi], feats["ask1"][:, te_lo:te_hi],
            feats["spread_bps"][:, te_lo:te_hi], feats["tr_hi"][:, te_lo:te_hi], feats["tr_lo"][:, te_lo:te_hi],
            feats["valid_bbo"][:, te_lo:te_hi], best_h_taker, max_hold_bars=36, mode="taker", fee_rt_bps=11.0,
        )
        exec_te_taker_0fee = simulate_nonrigid_execution(
            al_te, vol_te, feats["bid1"][:, te_lo:te_hi], feats["ask1"][:, te_lo:te_hi],
            feats["spread_bps"][:, te_lo:te_hi], feats["tr_hi"][:, te_lo:te_hi], feats["tr_lo"][:, te_lo:te_hi],
            feats["valid_bbo"][:, te_lo:te_hi], best_h_taker, max_hold_bars=36, mode="taker", fee_rt_bps=0.0,
        )
        exec_te_maker_75 = simulate_nonrigid_execution(
            al_te, vol_te, feats["bid1"][:, te_lo:te_hi], feats["ask1"][:, te_lo:te_hi],
            feats["spread_bps"][:, te_lo:te_hi], feats["tr_hi"][:, te_lo:te_hi], feats["tr_lo"][:, te_lo:te_hi],
            feats["valid_bbo"][:, te_lo:te_hi], best_h_maker, max_hold_bars=36, mode="passive_entry", fee_rt_bps=7.5,
        )
        exec_te_maker_40 = simulate_nonrigid_execution(
            al_te, vol_te, feats["bid1"][:, te_lo:te_hi], feats["ask1"][:, te_lo:te_hi],
            feats["spread_bps"][:, te_lo:te_hi], feats["tr_hi"][:, te_lo:te_hi], feats["tr_lo"][:, te_lo:te_hi],
            feats["valid_bbo"][:, te_lo:te_hi], best_h_maker, max_hold_bars=36, mode="passive_entry", fee_rt_bps=4.0,
        )

        results[nm] = {
            "val_ic": ic_va,
            "blind_dec7_ic": ic_te,
            "val_selected_hurdle_taker_bps": best_h_taker,
            "val_selected_hurdle_maker_bps": best_h_maker,
            "val_gate_passive_entry_7p5bp": val_gate_maker_75,
            "blind_dec7_taker_vip0_11bp": exec_te_taker_vip0,
            "blind_dec7_taker_0fee_spread_only": exec_te_taker_0fee,
            "blind_dec7_passive_entry_7p5bp": exec_te_maker_75,
            "blind_dec7_passive_entry_4bp": exec_te_maker_40,
        }
        candidate_evaluations[nm] = {
            "model_family": arm_families[nm],
            "val_gate_metrics": {
                "ret_pct": float(val_gate_maker_75["ret_pct"]),
                "max_dd_pct": float(val_gate_maker_75["max_dd_pct"]),
                "n_trades": int(val_gate_maker_75["n"]),
                "pf": float(val_gate_maker_75["pf"]),
            },
            "blind_oos_metrics": {
                "ret_pct": float(exec_te_maker_75["ret_pct"]),
                "max_dd_pct": float(exec_te_maker_75["max_dd_pct"]),
                "n_trades": int(exec_te_maker_75["n"]),
                "pf": float(exec_te_maker_75["pf"]),
            },
            "execution_policy": {
                "mode": "passive_entry",
                "fee_rt_bps": 7.5,
                "hurdle_maker_bps": float(best_h_maker),
                "hurdle_taker_bps": float(best_h_taker),
                "max_hold_bars": 36,
            },
        }
        print(
            f"  [{nm:30s}] Dec7 IC(30s/2m/5m)=({ic_te['30s']['ic']:+.4f}/{ic_te['2m']['ic']:+.4f}/{ic_te['5m']['ic']:+.4f}) "
            f"Top0.5% L-S=({ic_te['30s']['top05_ls_bps']:+.1f}/{ic_te['2m']['top05_ls_bps']:+.1f}/{ic_te['5m']['top05_ls_bps']:+.1f}bp) | "
            f"Taker11bp={exec_te_taker_vip0['ret_pct']:+.2f}%(n={exec_te_taker_vip0['n']}) "
            f"Maker7.5bp={exec_te_maker_75['ret_pct']:+.2f}%(n={exec_te_maker_75['n']},PF={exec_te_maker_75['pf']}) "
            f"Maker4bp={exec_te_maker_40['ret_pct']:+.2f}%(n={exec_te_maker_40['n']},PF={exec_te_maker_40['pf']})",
            flush=True,
        )

    # Export consistent winning-model PolicyBundleV1 (or fail-closed NO_PROMOTION when no arm clears net-of-cost val gate)
    bdir = Path("/content/shadow_bundle_r27")
    if bdir.exists():
        shutil.rmtree(bdir)
    bdir.mkdir(parents=True, exist_ok=True)
    seed_arr = np.array(seeds, np.int32)

    def _materialize_r27_arm(arm_name: str) -> dict:
        written = {}
        norm_path = bdir / "r27_norm_stats.npz"
        if not norm_path.exists():
            np.savez_compressed(norm_path, norm_mu=feats["norm_mu"], norm_sd=feats["norm_sd"])
        written[norm_path.name] = {"sha256": sha256_file(norm_path), "bytes": norm_path.stat().st_size}
        if arm_name in ("arm0_zerofit_linear_ridge", "arm0b_purged_cv_linear_ridge"):
            w_mat = W_ridge if arm_name == "arm0_zerofit_linear_ridge" else W_ridge_cv
            lams = [100.0] * 4 if arm_name == "arm0_zerofit_linear_ridge" else cv_ridge_27["selected_lambdas"]
            fp = bdir / f"r27_{arm_name}.npz"
            np.savez_compressed(fp, weights=w_mat, selected_lambdas=np.asarray(lams, np.float64))
            written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name == "arm1_lgbm_micro_3seed":
            fp = bdir / "r27_arm1_lgbm_micro_3seed.json"
            fp.write_text(json.dumps({"seeds": list(seeds), "models": lgbm_model_strs}, sort_keys=True) + "\n")
            written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name == "arm2_deeplob_tcn_3seed":
            fp = bdir / "r27_micro_tcn_3seed.npz"
            flat_tcn = {f"{k}_{pk.replace('.', '_')}": v for k, sd_d in tcn_state_dicts.items() for pk, v in sd_d.items()}
            np.savez_compressed(fp, seeds=seed_arr, **flat_tcn)
            written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name == "arm3_micro_transformer_3seed":
            fp = bdir / "r27_micro_transformer_3seed.npz"
            flat_tfm = {f"{k}_{pk.replace('.', '_')}": v for k, sd_d in tfm_state_dicts.items() for pk, v in sd_d.items()}
            np.savez_compressed(fp, seeds=seed_arr, **flat_tfm)
            written[fp.name] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
        elif arm_name == "arm4_hetero_dl_lgbm_ensemble":
            for sub in ("arm1_lgbm_micro_3seed", "arm2_deeplob_tcn_3seed", "arm3_micro_transformer_3seed"):
                written.update(_materialize_r27_arm(sub))
        return written

    r27_feature_spec = {"feature_version": "r27_micro_18ch_54tab_v2", "n_channels": N_CHANNELS, "seq_len": SEQ_LEN, "bin_ms": BIN_MS}
    r27_cost_model = {"venue": "bybit", "market": "linear", "primary_gate_tier": "passive_entry_maker_taker_7p5bp", "fee_rt_bps": 7.5}
    r27_risk_spec = {"max_val_dd_pct_gate": 15.0, "min_val_trades": 5}
    probe_27 = {nm: {"available": {"present": True}} for nm in candidate_evaluations}
    pre_27 = build_general_policy_bundle_v1(
        study_id=study_id,
        dataset_snapshot_digest=panel_sha,
        sealed_holdout_from=SEALED_HOLDOUT_FROM,
        data_window=[MICRO_DAYS[0], MICRO_DAYS[-1]],
        symbols=SYMBOLS_36,
        selection_basis="purged_validation_passive_entry_7p5bp",
        cost_model=r27_cost_model,
        risk_constraints=r27_risk_spec,
        feature_spec=r27_feature_spec,
        candidate_evaluations=candidate_evaluations,
        artifact_files_by_arm=probe_27,
    )
    mat_27 = {}
    if pre_27["promotable"] and pre_27["winning_arm"]:
        mat_27[pre_27["winning_arm"]] = _materialize_r27_arm(pre_27["winning_arm"])
    policy_bundle = build_general_policy_bundle_v1(
        study_id=study_id,
        dataset_snapshot_digest=panel_sha,
        sealed_holdout_from=SEALED_HOLDOUT_FROM,
        data_window=[MICRO_DAYS[0], MICRO_DAYS[-1]],
        symbols=SYMBOLS_36,
        selection_basis="purged_validation_passive_entry_7p5bp",
        cost_model=r27_cost_model,
        risk_constraints=r27_risk_spec,
        feature_spec=r27_feature_spec,
        candidate_evaluations=candidate_evaluations,
        artifact_files_by_arm=mat_27,
    )
    pb_path = bdir / "policy_bundle_v1.json"
    pb_path.write_text(json.dumps(policy_bundle, indent=2, sort_keys=True) + "\n")
    all_files = {
        pb_path.name: {"sha256": sha256_file(pb_path), "bytes": pb_path.stat().st_size},
        **policy_bundle["winning_artifact_files"],
    }
    manifest = {
        "schema_version": "monday.shadow_bundle_r27_micro_manifest.v2",
        "study_id": study_id,
        "model_id": f"r27_{policy_bundle['winning_arm']}" if policy_bundle["promotable"] else "NO_PROMOTION",
        "promotion_status": policy_bundle["promotion_status"],
        "promotable": policy_bundle["promotable"],
        "winning_arm": policy_bundle["winning_arm"],
        "model_family": policy_bundle["model_family"],
        "policy_bundle_sha256": policy_bundle["policy_bundle_sha256"],
        "dataset_spec_sha256": verified_spec,
        "materialized_panel_sha256": panel_sha,
        "sealed_holdout_from": SEALED_HOLDOUT_FROM,
        "days": list(MICRO_DAYS),
        "bin_ms": BIN_MS,
        "seq_len": SEQ_LEN,
        "n_channels": N_CHANNELS,
        "symbols": SYMBOLS_36,
        "seeds": seeds,
        "ridge_cv_selected_lambdas": cv_ridge_27["selected_lambdas"],
        "verified": True,
        "files": all_files,
    }
    man_path = bdir / "shadow_manifest_r27.json"
    man_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    tar_path = Path("/content/shadow_bundle_r27.tar.gz")
    with tarfile.open(tar_path, "w:gz") as tf:
        tf.add(bdir, arcname="shadow_bundle_r27")
    tar_sha = sha256_file(tar_path)

    out = {
        "workerMode": "monday_micro_dl_v1",
        "datasetSnapshotDigest": verified_spec,
        "materializedPanelSha256": panel_sha,
        "sealedHoldoutFrom": SEALED_HOLDOUT_FROM,
        "gpuDevice": gpu_name,
        "torchVersion": torch.__version__,
        "cudaVersion": torch.version.cuda,
        "days": list(MICRO_DAYS),
        "binMs": BIN_MS,
        "trainSamples": int(len(tr_t)),
        "valSamples": int(len(va_t)),
        "ridgeCvSelectedLambdas": cv_ridge_27["selected_lambdas"],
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
    print(f"FOUNDRY_R27_MICRO_DL_OK {gpu_name} panel={panel_sha[:12]} sha={tar_sha[:16]} elapsed={out['elapsedSec']}s", flush=True)


if __name__ == "__main__":
    main()
