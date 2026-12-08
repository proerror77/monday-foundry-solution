"""Direction A (1h-24h Trend / Open Interest / Funding / Premium) pinned dataset loader & causal feature factory.

Zero-leakage invariants:
  1. All features at decision hour `h` use ONLY bars `<= h` (closed hourly candle `h`, settled funding `<= h`,
     hourly OI `<= h`, hourly premium `<= h`).
  2. Trade entry executes strictly at `open[h + 1]` (next bar open) and exits at `close[h + H]`.
  3. Exact realized 8h funding cashflows over `[h + 1 .. h + H]` are included in net PnL!
  4. Sealed holdout (`>= 2026-12-01T00:00:00Z`) is strictly enforced and untouched.
"""
import datetime
import hashlib
import json
import os
import urllib.parse
from pathlib import Path

import numpy as np
import requests


DIRA_FEATURE_NAMES = [
    "ret_1h", "ret_2h", "ret_4h", "ret_8h", "ret_12h", "ret_24h", "ret_48h", "ret_72h", "ret_168h",
    "rv_12h", "rv_24h", "rv_72h", "rv_168h",
    "vnorm_ret_24h", "vnorm_ret_72h",
    "trend_eff_24h", "chan_pos_24h", "chan_pos_168h",
    "ema8_24_spread", "ema24_72_spread", "ema72_168_spread",
    "oi_chg_1h", "oi_chg_4h", "oi_chg_12h", "oi_chg_24h", "oi_chg_72h",
    "oi_z_168h", "px_x_oi_4h", "px_x_oi_24h", "log_oi_to_tv24",
    "fund_last_bps", "fund_ma24_bps", "fund_ma72_bps", "fund_z_168h",
    "prem_last_bps", "prem_ma12_bps", "prem_ma24_bps", "prem_chg12_bps",
    "fund_x_oi24", "prem_x_oi12",
    "btc_ret_4h", "btc_ret_24h", "btc_ret_72h", "eth_ret_24h", "btc_rv_24h",
    "rel_btc_4h", "rel_btc_24h", "rel_btc_72h",
    "cs_rank_ret_4h", "cs_rank_ret_24h", "cs_rank_ret_72h",
    "cs_rank_oi_24h", "cs_rank_fund", "cs_rank_prem",
    "cs_breadth_24h", "cs_disp_24h",
    "log_tv_24h", "tv_surge_4_72",
]


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 22), b""):
            h.update(ch)
    return h.hexdigest()


def _gcs_download(bucket: str, obj: str, dst: Path, token: str, generation: str = None) -> None:
    enc = urllib.parse.quote(obj, safe="")
    url = f"https://storage.googleapis.com/storage/v1/b/{bucket}/o/{enc}?alt=media"
    if generation:
        url += f"&generation={generation}"
    r = requests.get(url, headers={"Authorization": f"Bearer {token}"}, stream=True, timeout=600)
    r.raise_for_status()
    tmp = dst.with_suffix(dst.suffix + ".tmp")
    with open(tmp, "wb") as fp:
        for ch in r.iter_content(chunk_size=1 << 20):
            if ch:
                fp.write(ch)
    tmp.replace(dst)


def hour_of_iso(iso_utc: str, t0_ms: int) -> int:
    ms = int(datetime.datetime.fromisoformat(iso_utc.replace("Z", "+00:00")).timestamp()) * 1000
    return (ms - t0_ms) // 3_600_000


def load_dirA_dataset(cfg: dict, data_dir: Path, log_fn=print) -> dict:
    ds_cfg = cfg["dirA_dataset"]
    data_dir.mkdir(parents=True, exist_ok=True)
    npz_path = data_dir / Path(ds_cfg["object"]).name
    meta_path = data_dir / Path(ds_cfg["meta_object"]).name
    tok_file = os.environ.get("GCS_TOKEN_FILE", "")
    token = Path(tok_file).read_text().strip() if tok_file and Path(tok_file).exists() else ""

    if not meta_path.exists():
        lm = ds_cfg.get("local_cache_meta", "")
        if lm and Path(lm).exists():
            meta_path.write_bytes(Path(lm).read_bytes())
        else:
            _gcs_download(ds_cfg["bucket"], ds_cfg["meta_object"], meta_path, token)

    if not npz_path.exists():
        ln = ds_cfg.get("local_cache_npz", "")
        if ln and Path(ln).exists():
            npz_path = Path(ln)
        else:
            log_fn(f"Downloading DirA gs://{ds_cfg['bucket']}/{ds_cfg['object']} (gen={ds_cfg['generation']})")
            _gcs_download(ds_cfg["bucket"], ds_cfg["object"], npz_path, token, ds_cfg.get("generation"))

    got_sha = _sha256_file(npz_path)
    if got_sha != ds_cfg["sha256"]:
        raise RuntimeError(f"DirA dataset SHA-256 mismatch: got {got_sha} expected {ds_cfg['sha256']}")

    meta = json.loads(meta_path.read_text())
    sealed_from = cfg["dataset"]["sealed_holdout_from"]
    if meta["T1_UTC"] > sealed_from:
        raise RuntimeError(f"HOLDOUT VIOLATION in DirA: T1_UTC={meta['T1_UTC']} > sealed={sealed_from}")

    z = np.load(npz_path)
    syms = list(meta["SYMBOLS"])
    t0_ms = int(meta["T0_MS"])
    nhour = int(meta["NHOUR"])
    sp_cfg = cfg["splits"]
    splits_h = {}
    for k in ("train", "val", "test"):
        s_iso, e_iso = sp_cfg[k]
        lo = hour_of_iso(s_iso, t0_ms)
        hi = min(hour_of_iso(e_iso, t0_ms), nhour) - 25  # 24h forward label safety
        splits_h[k] = (lo, hi)

    assert splits_h["val"][0] - splits_h["train"][1] >= 24, "DirA train->val purge < 24h"
    assert splits_h["test"][0] - splits_h["val"][1] >= 24, "DirA val->test purge < 24h"

    log_fn(f"Loaded verified DirA 1h dataset sha={got_sha[:12]} | syms={len(syms)} x {nhour}h | splits_h={splits_h}")
    return {
        "O": np.ascontiguousarray(z["open"], np.float64),
        "H": np.ascontiguousarray(z["high"], np.float64),
        "L": np.ascontiguousarray(z["low"], np.float64),
        "C": np.ascontiguousarray(z["close"], np.float64),
        "TV": np.ascontiguousarray(z["turnover"], np.float64),
        "OI": np.ascontiguousarray(z["open_interest"], np.float64),
        "FBAR": np.ascontiguousarray(z["funding_bar"], np.float64),
        "FLAST": np.ascontiguousarray(z["funding_last"], np.float64),
        "PREM": np.ascontiguousarray(z["premium"], np.float64),
        "symbols": syms,
        "btc_idx": syms.index("BTCUSDT"),
        "eth_idx": syms.index("ETHUSDT"),
        "t0_ms": t0_ms,
        "nhour": nhour,
        "splits_h": splits_h,
        "sha256": got_sha,
        "meta": meta,
    }


def _roll_mean_inc(arr: np.ndarray, win: int) -> np.ndarray:
    """Inclusive causal rolling mean over [h - win + 1 .. h] (known at close[h])."""
    ns, nh = arr.shape
    out = np.full((ns, nh), np.nan, np.float64)
    v = np.isfinite(arr)
    cs = np.concatenate([np.zeros((ns, 1)), np.cumsum(np.where(v, arr, 0.0), axis=1)], axis=1)
    cc = np.concatenate([np.zeros((ns, 1)), np.cumsum(v.astype(np.float64), axis=1)], axis=1)
    s = cs[:, win:] - cs[:, :-win]
    c = cc[:, win:] - cc[:, :-win]
    out[:, win - 1:] = np.where(c >= max(1.0, 0.5 * win), s / np.maximum(c, 1.0), np.nan)
    return out


def _roll_std_inc(arr: np.ndarray, win: int) -> np.ndarray:
    m1 = _roll_mean_inc(arr, win)
    m2 = _roll_mean_inc(arr * arr, win)
    return np.sqrt(np.maximum(m2 - m1 * m1, 1e-12))


def _ema_causal(arr: np.ndarray, span: int) -> np.ndarray:
    ns, nh = arr.shape
    out = np.full((ns, nh), np.nan, np.float64)
    alpha = 2.0 / (span + 1.0)
    for s in range(ns):
        cur = np.nan
        for h in range(nh):
            v = arr[s, h]
            if np.isfinite(v):
                cur = v if not np.isfinite(cur) else (alpha * v + (1.0 - alpha) * cur)
            out[s, h] = cur
    return out


def _cs_rank(arr: np.ndarray) -> np.ndarray:
    """Cross-sectional percentile rank in [0, 1] per hour h."""
    ns, nh = arr.shape
    out = np.full((ns, nh), 0.5, np.float64)
    for h in range(nh):
        col = arr[:, h]
        ok = np.isfinite(col)
        k = int(ok.sum())
        if k >= 4:
            vals = col[ok]
            order = np.argsort(vals, kind="mergesort")
            ranks = np.empty(k, np.float64)
            ranks[order] = np.linspace(0.0, 1.0, k)
            out[ok, h] = ranks
    return out


def _roll_max_min_inc(arr: np.ndarray, win: int):
    ns, nh = arr.shape
    rmax = np.full((ns, nh), np.nan, np.float64)
    rmin = np.full((ns, nh), np.nan, np.float64)
    for h in range(win - 1, nh):
        sl = arr[:, h - win + 1:h + 1]
        rmax[:, h] = np.nanmax(sl, axis=1)
        rmin[:, h] = np.nanmin(sl, axis=1)
    return rmax, rmin


def build_dirA_feature_tensor(dA: dict, log_fn=print) -> dict:
    """Compute [ns, nhour, n_feat] strictly causal feature tensor (known at close[h])."""
    O, H, L, C, TV = dA["O"], dA["H"], dA["L"], dA["C"], dA["TV"]
    OI, FBAR, FLAST, PREM = dA["OI"], dA["FBAR"], dA["FLAST"], dA["PREM"]
    ns, nh = C.shape
    btc, eth = dA["btc_idx"], dA["eth_idx"]

    valid = np.isfinite(O) & (O > 0) & np.isfinite(C) & (C > 0)
    lc = np.log(np.where(valid, C, np.nan))

    def ret_h(k: int) -> np.ndarray:
        out = np.full((ns, nh), np.nan, np.float64)
        out[:, k:] = 1e4 * (lc[:, k:] - lc[:, :-k])
        return out

    r1 = ret_h(1)
    r2 = ret_h(2)
    r4 = ret_h(4)
    r8 = ret_h(8)
    r12 = ret_h(12)
    r24 = ret_h(24)
    r48 = ret_h(48)
    r72 = ret_h(72)
    r168 = ret_h(168)

    rv12 = _roll_std_inc(r1, 12)
    rv24 = _roll_std_inc(r1, 24)
    rv72 = _roll_std_inc(r1, 72)
    rv168 = _roll_std_inc(r1, 168)

    vnorm24 = r24 / np.maximum(rv24 * np.sqrt(24.0), 10.0)
    vnorm72 = r72 / np.maximum(rv72 * np.sqrt(72.0), 15.0)

    abs_r1_24 = _roll_mean_inc(np.abs(r1), 24) * 24.0
    trend_eff24 = np.abs(r24) / np.maximum(abs_r1_24, 1.0)

    hi24, lo24 = _roll_max_min_inc(H, 24)[0], _roll_max_min_inc(L, 24)[1]
    hi168, lo168 = _roll_max_min_inc(H, 168)[0], _roll_max_min_inc(L, 168)[1]
    chan24 = (C - lo24) / np.maximum(hi24 - lo24, 1e-12)
    chan168 = (C - lo168) / np.maximum(hi168 - lo168, 1e-12)

    ema8 = _ema_causal(C, 8)
    ema24 = _ema_causal(C, 24)
    ema72 = _ema_causal(C, 72)
    ema168 = _ema_causal(C, 168)
    e8_24 = 1e4 * (ema8 / np.maximum(ema24, 1e-12) - 1.0)
    e24_72 = 1e4 * (ema24 / np.maximum(ema72, 1e-12) - 1.0)
    e72_168 = 1e4 * (ema72 / np.maximum(ema168, 1e-12) - 1.0)

    # Open Interest features (OI in contracts -> OI USD = OI * close; fractional changes are unit-invariant!)
    oi_safe = np.where(np.isfinite(OI) & (OI > 0), OI, np.nan)
    loi = np.log(oi_safe)

    def oi_chg(k: int) -> np.ndarray:
        out = np.full((ns, nh), np.nan, np.float64)
        out[:, k:] = 1e4 * (loi[:, k:] - loi[:, :-k])
        return out

    oi1 = oi_chg(1)
    oi4 = oi_chg(4)
    oi12 = oi_chg(12)
    oi24 = oi_chg(24)
    oi72 = oi_chg(72)
    oi_usd = oi_safe * C
    oi_z168 = np.clip((oi_usd - _roll_mean_inc(oi_usd, 168)) / np.maximum(_roll_std_inc(oi_usd, 168), 1.0), -6.0, 6.0)
    px_oi4 = np.sign(np.nan_to_num(r4)) * np.nan_to_num(oi4)
    px_oi24 = np.sign(np.nan_to_num(r24)) * np.nan_to_num(oi24)
    tv24 = _roll_mean_inc(TV, 24) * 24.0
    tv4 = _roll_mean_inc(TV, 4)
    tv72 = _roll_mean_inc(TV, 72)
    log_oi_tv24 = np.log1p(np.maximum(np.nan_to_num(oi_usd), 0.0)) - np.log1p(np.maximum(np.nan_to_num(tv24), 0.0))

    # Funding & Premium (in bps)
    fl_bps = FLAST * 1e4
    f_ma24 = _roll_mean_inc(fl_bps, 24)
    f_ma72 = _roll_mean_inc(fl_bps, 72)
    f_z168 = np.clip((fl_bps - _roll_mean_inc(fl_bps, 168)) / np.maximum(_roll_std_inc(fl_bps, 168), 0.05), -6.0, 6.0)

    pr_bps = PREM * 1e4
    pr_ma12 = _roll_mean_inc(pr_bps, 12)
    pr_ma24 = _roll_mean_inc(pr_bps, 24)
    pr_chg12 = np.full((ns, nh), np.nan, np.float64)
    pr_chg12[:, 12:] = pr_bps[:, 12:] - pr_bps[:, :-12]
    fund_x_oi24 = np.nan_to_num(fl_bps) * np.nan_to_num(oi24) / 100.0
    prem_x_oi12 = np.nan_to_num(pr_ma12) * np.nan_to_num(oi12) / 100.0

    # BTC/ETH lead & cross-sectional features
    btc_r4 = np.broadcast_to(r4[btc:btc + 1, :], (ns, nh))
    btc_r24 = np.broadcast_to(r24[btc:btc + 1, :], (ns, nh))
    btc_r72 = np.broadcast_to(r72[btc:btc + 1, :], (ns, nh))
    eth_r24 = np.broadcast_to(r24[eth:eth + 1, :], (ns, nh))
    btc_rv24 = np.broadcast_to(rv24[btc:btc + 1, :], (ns, nh))
    rel_btc4 = r4 - btc_r4
    rel_btc24 = r24 - btc_r24
    rel_btc72 = r72 - btc_r72

    cs_r4 = _cs_rank(r4)
    cs_r24 = _cs_rank(r24)
    cs_r72 = _cs_rank(r72)
    cs_oi24 = _cs_rank(oi24)
    cs_fund = _cs_rank(f_ma24)
    cs_prem = _cs_rank(pr_ma12)
    cs_br24 = np.broadcast_to(np.nanmean((r24 > 0).astype(np.float64), axis=0, keepdims=True), (ns, nh))
    cs_dp24 = np.broadcast_to(np.nanstd(r24, axis=0, keepdims=True), (ns, nh))

    log_tv24 = np.log1p(np.maximum(np.nan_to_num(tv24), 0.0))
    tv_surge = np.log1p(np.maximum(np.nan_to_num(tv4), 0.0)) - np.log1p(np.maximum(np.nan_to_num(tv72), 0.0))

    feats = np.stack([
        r1, r2, r4, r8, r12, r24, r48, r72, r168,
        rv12, rv24, rv72, rv168,
        vnorm24, vnorm72,
        trend_eff24, chan24, chan168,
        e8_24, e24_72, e72_168,
        oi1, oi4, oi12, oi24, oi72,
        oi_z168, px_oi4, px_oi24, log_oi_tv24,
        fl_bps, f_ma24, f_ma72, f_z168,
        pr_bps, pr_ma12, pr_ma24, pr_chg12,
        fund_x_oi24, prem_x_oi12,
        btc_r4, btc_r24, btc_r72, eth_r24, btc_rv24,
        rel_btc4, rel_btc24, rel_btc72,
        cs_r4, cs_r24, cs_r72,
        cs_oi24, cs_fund, cs_prem,
        cs_br24, cs_dp24,
        log_tv24, tv_surge,
    ], axis=-1).astype(np.float32)
    assert feats.shape[-1] == len(DIRA_FEATURE_NAMES)
    feats = np.nan_to_num(feats, nan=0.0, posinf=0.0, neginf=0.0)

    # Precompute forward H-hour gross price return & realized funding cashflow (entry=open[h+1], exit=close[h+H])
    fwd = {}
    for H_h in (8, 12, 24):
        ret_long = np.full((ns, nh), np.nan, np.float64)
        fund_long = np.zeros((ns, nh), np.float64)
        # Entry at open[h+1], exit at close[h+H_h] -> valid for h <= nh - H_h - 1
        en = O[:, 1:nh - H_h + 1]
        ex = C[:, H_h:nh]
        ok = (en > 0) & (ex > 0) & np.isfinite(en) & np.isfinite(ex)
        ret_long[:, :nh - H_h] = np.where(ok, 1e4 * (ex / en - 1.0), np.nan)
        # Funding paid by a long over bars [h+1 .. h+H_h] inclusive
        cs_f = np.concatenate([np.zeros((ns, 1)), np.cumsum(np.nan_to_num(FBAR, nan=0.0), axis=1)], axis=1)
        # sum_{j=h+1}^{h+H_h} FBAR[:, j] = cs_f[:, h+H_h+1] - cs_f[:, h+1]
        fund_long[:, :nh - H_h] = 1e4 * (cs_f[:, H_h + 1:nh + 1] - cs_f[:, 1:nh - H_h + 1])
        fwd[H_h] = {
            "gross_long_bps": ret_long,
            "fund_long_bps": fund_long,
            "net_prefee_long_bps": ret_long - fund_long,  # exact pre-fee long return incl. funding!
        }

    # Zero-fit raw signals (shape [ns, nh], strictly <= h)
    zf_signals = {
        "zf_mom_24h": np.nan_to_num(r24, nan=0.0),
        "zf_mom_72h": np.nan_to_num(r72, nan=0.0),
        "zf_oi_mom_24h": np.nan_to_num(vnorm24, nan=0.0) * (1.0 + 0.5 * np.tanh(np.nan_to_num(oi24, nan=0.0) / 300.0)),
        "zf_funding_contrarian": -np.nan_to_num(f_ma24, nan=0.0) - 0.5 * np.nan_to_num(pr_ma12, nan=0.0),
    }

    log_fn(f"Built DirA feature tensor {feats.shape} (58 strictly causal features + exact 8h funding PnL)")
    return {"X": feats, "fwd": fwd, "zf_signals": zf_signals, "valid": valid, "feature_names": DIRA_FEATURE_NAMES}
