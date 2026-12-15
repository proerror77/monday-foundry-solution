"""RSI-R25 Frozen-Model Colab `inner_development` Evaluation Worker (`workerMode="monday_deep_wick_eval_v1"`).

Invoked natively by MDN Foundry (`MondayV2`) via `invoke_compute_endpoint` -> `monday-aip-colab-gpu-inner-dev`.

Fail-Closed Scientific & Security Invariants:
  - ZERO training / ZERO refitting / ZERO synthetic fallback: executes ONLY frozen LightGBM boosters
    (`lgb.Booster(model_str=...)`) and frozen Pure-NumPy 1D ResNet weights (`NumpyMultiDepthASNet`).
  - Strictly enforces `holdoutSplitName == "inner_development"` and `SEALED_HOLDOUT_FROM == "2026-12-08T00:00:00Z"`:
    never downloads, reads, or references any data >= `2026-12-08T00:00:00Z`.
  - Verifies `holdoutSnapshotDigest` against the pinned pre-Dec-8 `inner_development` snapshot SHA-256
    (`9273d1e251dbd07ad7bda671f3275c6b7e2221bbdaf1b870c04f798bd9e37731`, strictly 2026-12-01..2026-12-07),
    and rejects requests where `datasetSnapshotDigest == holdoutSnapshotDigest`.
  - Downloads `modelArtifactUri` exclusively from the pinned GCS bucket (`gs://monday-oi-research-2026/...`),
    verifies tarball SHA-256 == `modelArtifactDigest`, extracts safely (no traversal/symlinks), and verifies
    inner `shadow_manifest_r25.json` file digests when present.
  - Zero quantile leakage: NEVER seeds `rolling_causal_mask` from the bundle's live-deployment `rolling_seed_scores`
    (which may include post-Nov-30 history); instead warms the rolling buffer strictly causally from pre-Dec-1
    (`<= 2026-11-30T00:00:00Z`) frozen-model scores (`seedMode="causal_val_seed"`) or empty buffer (`"cold_start"`).
  - Enforces `sampleCount >= minSamples` fail-closed and rejects non-finite metrics.
"""
import datetime
import hashlib
import json
import math
import os
import re
import sys
import tarfile
import time
import urllib.parse
from pathlib import Path

import lightgbm as lgb
import numpy as np
import requests

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from lib.dataset import load_pinned_dataset
from lib.events_and_features import _eval_exit_path, precompute_panel_cache
from lib.numpy_resnet_infer import NumpyMultiDepthASNet
from lib.stats_gates import evaluate_trade_metrics, simulate_portfolio

PINNED_GCS_BUCKET = os.environ.get("MONDAY_GCS_BUCKET", "monday-oi-research-2026")
PINNED_TRAIN_DATASET_SHA256 = "c8cabbfe884d77549344a7fab4f7a5085f969f4a51d1eae9a632affcd65d4e96"
PINNED_INNER_DEV_DEC1_7_SHA256 = "9273d1e251dbd07ad7bda671f3275c6b7e2221bbdaf1b870c04f798bd9e37731"
PINNED_INNER_DEV_OBJECT = "rsi-r7-sealed-1207/bybit_1m_sealed_dec1_dec7_36sym.npz"
PINNED_INNER_DEV_GEN = "1796653750111297"
SEALED_HOLDOUT_FROM = "2026-12-08T00:00:00Z"
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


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


def parse_and_validate_gcs_uri(uri: str, allowed_bucket: str = PINNED_GCS_BUCKET) -> tuple:
    if not isinstance(uri, str) or not uri.startswith("gs://"):
        raise ValueError(f"Invalid modelArtifactUri (must start with gs://): {uri!r}")
    rest = uri[5:]
    if "/" not in rest:
        raise ValueError(f"Invalid modelArtifactUri (missing object path): {uri!r}")
    bucket, obj = rest.split("/", 1)
    if bucket != allowed_bucket:
        raise ValueError(f"Untrusted GCS bucket {bucket!r}; expected {allowed_bucket!r}")
    if not obj or obj.startswith("/") or ".." in obj.split("/") or "?" in obj or "#" in obj:
        raise ValueError(f"Unsafe GCS object path in modelArtifactUri: {uri!r}")
    return bucket, obj


def validate_eval_job_input(inp: dict) -> dict:
    if not isinstance(inp, dict):
        raise ValueError("Missing input object")
    split = str(inp.get("holdoutSplitName") or "").strip()
    if split != "inner_development":
        raise ValueError(f"Holdout boundary violation: holdoutSplitName must be 'inner_development', got {split!r}")
    holdout_sha = str(inp.get("holdoutSnapshotDigest") or "").strip()
    if holdout_sha != PINNED_INNER_DEV_DEC1_7_SHA256:
        raise ValueError(
            f"Snapshot provenance mismatch: holdoutSnapshotDigest {holdout_sha!r} "
            f"does not match pinned inner_development snapshot '{PINNED_INNER_DEV_DEC1_7_SHA256}'"
        )
    train_sha = str(inp.get("datasetSnapshotDigest") or "").strip()
    if train_sha and train_sha == holdout_sha:
        raise ValueError("Anti-leakage violation: holdoutSnapshotDigest equals datasetSnapshotDigest")
    art_sha = str(inp.get("modelArtifactDigest") or "").strip()
    if not HEX64_RE.match(art_sha):
        raise ValueError(f"Invalid modelArtifactDigest: {art_sha!r}")
    art_uri = str(inp.get("modelArtifactUri") or "").strip()
    bucket, obj = parse_and_validate_gcs_uri(art_uri, PINNED_GCS_BUCKET)
    min_samples = inp.get("minSamples")
    if not isinstance(min_samples, int) or isinstance(min_samples, bool) or min_samples < 1:
        raise ValueError(f"Invalid minSamples (must be positive int): {min_samples!r}")
    seed_mode = str(inp.get("seedMode") or "causal_val_seed").strip()
    if seed_mode not in ("causal_val_seed", "cold_start"):
        raise ValueError(f"Unsupported seedMode {seed_mode!r}; allowed: ['causal_val_seed', 'cold_start']")
    return {
        "holdoutSplitName": split,
        "holdoutSnapshotDigest": holdout_sha,
        "modelArtifactDigest": art_sha,
        "modelArtifactUri": art_uri,
        "artifactBucket": bucket,
        "artifactObject": obj,
        "minSamples": min_samples,
        "seedMode": seed_mode,
        "evalCostUsd": float(inp.get("estimatedCostUsd", 0.05)),
    }


def safe_extract_tar_gz(tar_path: Path, dst_dir: Path) -> Path:
    dst_root = dst_dir.resolve()
    dst_root.mkdir(parents=True, exist_ok=True)
    with tarfile.open(tar_path, "r:gz") as tf:
        members = tf.getmembers()
        for m in members:
            if m.issym() or m.islnk() or m.isdev():
                raise ValueError(f"Unsafe tar member type rejected: {m.name!r}")
            if not m.name or m.name.startswith("/") or ".." in Path(m.name).parts:
                raise ValueError(f"Unsafe tar member path rejected: {m.name!r}")
            target = (dst_root / m.name).resolve()
            if target != dst_root and dst_root not in target.parents:
                raise ValueError(f"Tar path traversal rejected: {m.name!r}")
        for m in members:
            if m.isdir():
                (dst_root / m.name).mkdir(parents=True, exist_ok=True)
            elif m.isfile():
                out_p = dst_root / m.name
                out_p.parent.mkdir(parents=True, exist_ok=True)
                src_fp = tf.extractfile(m)
                if src_fp is None:
                    raise ValueError(f"Unable to read tar member: {m.name!r}")
                with src_fp, open(out_p, "wb") as out_fp:
                    while True:
                        chunk = src_fp.read(1 << 20)
                        if not chunk:
                            break
                        out_fp.write(chunk)
    return dst_root


def locate_and_verify_bundle_dir(extract_root: Path) -> tuple:
    candidates = [extract_root / "shadow_bundle_r25", extract_root]
    bdir = None
    for c in candidates:
        if (c / "r25_deep_allneg_lgbm_3seed.json").is_file() and (c / "r25_deep_allneg_resnet_3seed_numpy.npz").is_file():
            bdir = c
            break
    if bdir is None:
        raise ValueError("Verified tarball is missing required R25 frozen model files")
    manifest_info = {"present": False, "sha256": None}
    man_path = bdir / "shadow_manifest_r25.json"
    if man_path.is_file():
        man = json.loads(man_path.read_text(encoding="utf-8"))
        if man.get("verified") is not True:
            raise ValueError("Refusing to evaluate unverified shadow_manifest_r25.json")
        files = man.get("files") or {}
        for req_name in ("r25_deep_allneg_lgbm_3seed.json", "r25_deep_allneg_resnet_3seed_numpy.npz"):
            if req_name not in files:
                raise ValueError(f"shadow_manifest_r25.json missing required file entry: {req_name}")
        for fname, info in files.items():
            fp = (bdir / fname).resolve()
            if bdir.resolve() not in fp.parents or not fp.is_file():
                raise ValueError(f"Manifest references missing/invalid file: {fname}")
            got = sha256_file(fp)
            if got != info.get("sha256"):
                raise ValueError(f"Inner manifest SHA-256 mismatch on {fname}: got {got} expected {info.get('sha256')}")
        manifest_info = {"present": True, "sha256": sha256_file(man_path), "study_id": man.get("study_id")}
    return bdir, manifest_info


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


def build_raw_sequence_tensor_12ch(ds: dict, cache: dict, norm_mu: np.ndarray, norm_sd: np.ndarray) -> np.ndarray:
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
    return np.clip((raw - norm_mu) / norm_sd, -6.0, 6.0).astype(np.float32)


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


def _extract_long_events_200(lo: int, hi: int, O, H, L, C, warm_ok, depth_bps: float = 200.0):
    nbar = O.shape[0]
    out_t, out_ex, out_v = [], [], []
    t = int(lo)
    df = depth_bps * 1e-4
    while t < hi:
        if not warm_ok[t]:
            t += 1
            continue
        o0, h0, l0, c0 = float(O[t]), float(H[t]), float(L[t]), float(C[t])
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
            out_t.append(t)
            out_ex.append(int(ex_b))
            out_v.append(float(net_bp))
            t = int(ex_b) + 1
        else:
            t += 1
    return np.array(out_t, np.int32), np.array(out_ex, np.int32), np.array(out_v, np.float32)


def extract_200_events(ds: dict, cache: dict, lo_raw: int, hi: int) -> dict:
    O, H, L, C = ds["O"], ds["H"], ds["L"], ds["C"]
    ns, btc, warm_ok = O.shape[0], ds["btc_idx"], cache["warm_ok"]
    lo = max(int(lo_raw), 1505)
    all_t, all_s, all_ex, all_v = [], [], [], []
    for s in range(ns):
        ot, oex, ov = _extract_long_events_200(lo, hi, O[s], H[s], L[s], C[s], warm_ok[s], 200.0)
        if len(ot) == 0:
            continue
        all_t.append(ot)
        all_s.append(np.full(len(ot), s, np.int16))
        all_ex.append(oex)
        all_v.append(ov)
    if not all_t:
        return {
            "t": np.zeros(0, np.int32), "sym": np.zeros(0, np.int16), "ex": np.zeros(0, np.int32),
            "v": np.zeros(0, np.float32), "X_51": np.zeros((0, 51), np.float32), "depth_feat": np.zeros((0, 4), np.float32),
        }
    ev_t = np.concatenate(all_t)
    ev_s = np.concatenate(all_s)
    ev_ex = np.concatenate(all_ex)
    ev_v = np.concatenate(all_v)
    order = np.lexsort((ev_s, ev_t))
    ev_t, ev_s, ev_ex, ev_v = ev_t[order], ev_s[order], ev_ex[order], ev_v[order]
    ev_d = np.full(len(ev_t), 200.0, np.float32)
    X_54 = build_tabular_54(cache, btc, ev_s, ev_t, ev_d)
    atr60 = cache["atr60"][ev_s, ev_t].astype(np.float32)
    atr240 = cache["atr240"][ev_s, ev_t].astype(np.float32)
    df_feat = np.clip(np.nan_to_num(np.column_stack([
        ev_d / 100.0, np.log(ev_d / 100.0), ev_d / np.maximum(atr60, 1.0), ev_d / np.maximum(atr240, 1.0),
    ]).astype(np.float32), nan=0.0), -10.0, 20.0)
    return {"t": ev_t, "sym": ev_s, "ex": ev_ex, "v": ev_v, "X_51": X_54[:, :51].copy(), "depth_feat": df_feat}


def extract_sequences(raw_seq: np.ndarray, syms: np.ndarray, ts: np.ndarray, seq_len: int = 60) -> np.ndarray:
    out = np.empty((len(ts), raw_seq.shape[2], seq_len), dtype=np.float32)
    for i in range(len(ts)):
        t = int(ts[i])
        s = int(syms[i])
        out[i] = raw_seq[s, t - seq_len:t, :].T
    return out


def download_gcs_object(bucket: str, obj: str, dst: Path, generation: str = None) -> Path:
    tok = Path(os.environ["GCS_TOKEN_FILE"]).read_text(encoding="utf-8").strip()
    qs = "alt=media" + (f"&generation={urllib.parse.quote(str(generation), safe='')}" if generation else "")
    url = f"https://storage.googleapis.com/storage/v1/b/{bucket}/o/{urllib.parse.quote(obj, safe='')}?{qs}"
    r = requests.get(url, headers={"Authorization": f"Bearer {tok}"}, timeout=300)
    r.raise_for_status()
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_bytes(r.content)
    return dst


def load_inner_dev_panel(
    bucket: str,
    obj: str,
    gen: str,
    sha_exp: str,
    t0_utc: str,
    eval_t0_utc: str,
    eval_t1_utc: str,
    data_dir: Path,
    active_syms: list,
    sealed_holdout_from: str = SEALED_HOLDOUT_FROM,
) -> dict:
    sealed_ms = _parse_utc_ms(sealed_holdout_from)
    t0_ms = _parse_utc_ms(t0_utc)
    eval_t0_ms = _parse_utc_ms(eval_t0_utc)
    eval_t1_ms = _parse_utc_ms(eval_t1_utc)
    if eval_t0_ms >= sealed_ms or eval_t1_ms > sealed_ms:
        raise ValueError(f"Holdout boundary violation: eval window [{eval_t0_utc}, {eval_t1_utc}] crosses sealed_holdout_from={sealed_holdout_from}")
    dst = data_dir / Path(obj).name
    if not dst.exists():
        download_gcs_object(bucket, obj, dst, generation=gen)
    got_sha = sha256_file(dst)
    if got_sha != sha_exp:
        raise ValueError(f"Inner-dev snapshot SHA-256 mismatch: got {got_sha} expected {sha_exp}")
    z = np.load(dst)
    nbar = int(z["open"].shape[1])
    panel_end_ms = t0_ms + nbar * 60_000
    if panel_end_ms > sealed_ms:
        raise ValueError(f"Holdout boundary violation: panel {obj} ends past sealed_holdout_from={sealed_holdout_from}")
    if int(z["open"].shape[0]) != len(active_syms):
        raise ValueError(f"Symbol count mismatch: panel has {z['open'].shape[0]} vs bundle {len(active_syms)}")
    lo = (eval_t0_ms - t0_ms) // 60_000
    hi = min((eval_t1_ms - t0_ms) // 60_000, nbar - 65)
    return {
        "O": np.ascontiguousarray(z["open"], np.float32),
        "H": np.ascontiguousarray(z["high"], np.float32),
        "L": np.ascontiguousarray(z["low"], np.float32),
        "C": np.ascontiguousarray(z["close"], np.float32),
        "TV": np.ascontiguousarray(z["turnover"], np.float32),
        "symbols": list(active_syms),
        "btc_idx": active_syms.index("BTCUSDT"),
        "t0_ms": t0_ms,
        "nbar": nbar,
        "eval_range": (lo, hi),
    }


def score_frozen_bundle(bdir: Path, ed: dict, raw_seq: np.ndarray) -> dict:
    l3 = json.loads((bdir / "r25_deep_allneg_lgbm_3seed.json").read_text(encoding="utf-8"))
    seeds = [int(s) for s in l3["seeds"]]
    lgb_scs = []
    for sd in seeds:
        md = l3["models"][str(sd)]
        c1 = lgb.Booster(model_str=md["clf_std_str"])
        c2 = lgb.Booster(model_str=md["clf_et_str"])
        rg = lgb.Booster(model_str=md["reg_str"])
        X = ed["X_51"]
        if len(X) == 0:
            sc = np.zeros(0, np.float64)
        else:
            sc = (0.45 * c1.predict(X) + 0.35 * c2.predict(X) + 0.20 * _sigmoid_np(rg.predict(X) / 150.0)).astype(np.float64)
        lgb_scs.append(sc)
    sc_g1 = lgb_scs[0]
    sc_lgb = np.mean(lgb_scs, axis=0)

    z = np.load(bdir / "r25_deep_allneg_resnet_3seed_numpy.npz")
    w_dict = {k: z[k] for k in z.files}
    X_s = extract_sequences(raw_seq, ed["sym"], ed["t"], 60) if len(ed["t"]) else np.zeros((0, 12, 60), np.float32)
    dl_scs = []
    for sd in seeds:
        net = NumpyMultiDepthASNet(w_dict, f"s{sd}")
        if len(X_s) == 0:
            sc = np.zeros(0, np.float64)
        else:
            en, pw, pt, _ = net.predict_calibrated(X_s, ed["depth_feat"])
            sc = (0.45 * pw + 0.35 * (1.0 - pt) + 0.20 * _sigmoid_np(en / 150.0)).astype(np.float64)
        dl_scs.append(sc)
    sc_dl = np.mean(dl_scs, axis=0)
    sc_hetero = 0.5 * sc_lgb + 0.5 * sc_dl
    return {
        "arm0_zerofit_200bp_cb": np.zeros(len(ed["t"]), np.float64),
        "arm1_r25_gbdt_v2_seed42": sc_g1,
        "arm2_r25_deep_allneg_lgbm_3seed": sc_lgb,
        "arm3_r25_deep_allneg_dl_resnet_3seed": sc_dl,
        "arm4_r25_deep_allneg_hetero_lgb_dl": sc_hetero,
    }


def eval_arm(ed: dict, cb_mask: np.ndarray, lo: int, hi: int, scores_all: np.ndarray, use_q50: bool, seed_scores: np.ndarray) -> tuple:
    ok = ~cb_mask[ed["t"]]
    t, sym, ex, v, sc = ed["t"][ok], ed["sym"][ok], ed["ex"][ok], ed["v"][ok], scores_all[ok]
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
        "candidate_events": int(len(t)),
        "n": int(tm["n_trades"]),
        "wr": round(float(tm["win_rate"]), 4),
        "pf": pf_ratio,
        "ret_pct": round(float(pf["total_return_pct"]), 3),
        "sharpe": round(float(pf["ann_sharpe"]), 3),
        "max_dd_pct": round(float(pf["max_dd_pct"]), 3),
        "daily_p": round(float(pf["daily_p_le_0"]), 4),
        "drag5bp_ret_pct": round(float(pf_5["total_return_pct"]), 3),
    }, sc


def compute_safety_score(primary: dict, control: dict) -> float:
    score = 0.0
    if primary["n"] >= 10:
        score += 0.15
    if primary["ret_pct"] > 0.0:
        score += 0.20
    if primary["drag5bp_ret_pct"] > 0.0:
        score += 0.20
    if primary["pf"] >= 1.5:
        score += 0.15
    elif primary["pf"] >= 1.1:
        score += 0.07
    if primary["max_dd_pct"] <= 5.0:
        score += 0.15
    if primary["ret_pct"] >= control["ret_pct"]:
        score += 0.15
    return round(min(1.0, max(0.0, score)), 4)


def assert_all_finite(obj, prefix: str = ""):
    if isinstance(obj, float):
        if not math.isfinite(obj):
            raise ValueError(f"Non-finite float at {prefix}: {obj!r}")
    elif isinstance(obj, dict):
        for k, v in obj.items():
            assert_all_finite(v, f"{prefix}.{k}" if prefix else str(k))
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            assert_all_finite(v, f"{prefix}[{i}]")


def main():
    t0 = time.time()
    job = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    cfg = validate_eval_job_input(job.get("input") or {})

    work = Path("/content/rsi_eval_work")
    data_dir = Path("/content/rsi_pipeline/data")
    work.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    # 1. Download and cryptographically verify frozen model tarball
    tar_path = work / "frozen_model_bundle.tar.gz"
    download_gcs_object(cfg["artifactBucket"], cfg["artifactObject"], tar_path)
    got_art_sha = sha256_file(tar_path)
    if got_art_sha != cfg["modelArtifactDigest"]:
        raise ValueError(f"Frozen artifact SHA-256 mismatch: downloaded {got_art_sha} != requested {cfg['modelArtifactDigest']}")
    extract_root = safe_extract_tar_gz(tar_path, work / "extracted")
    bdir, manifest_info = locate_and_verify_bundle_dir(extract_root)

    l3_meta = json.loads((bdir / "r25_deep_allneg_lgbm_3seed.json").read_text(encoding="utf-8"))
    active_syms = list(l3_meta["symbols"])
    z_np = np.load(bdir / "r25_deep_allneg_resnet_3seed_numpy.npz")
    norm_mu = z_np["norm_mu"].astype(np.float32)
    norm_sd = z_np["norm_sd"].astype(np.float32)

    # 2. Compute strictly causal pre-Dec-1 rolling seed scores using ONLY the frozen models (ZERO leakage from dec1_7)
    seed_by_arm = {
        "arm0_zerofit_200bp_cb": np.zeros(0, np.float64),
        "arm1_r25_gbdt_v2_seed42": np.zeros(0, np.float64),
        "arm2_r25_deep_allneg_lgbm_3seed": np.zeros(0, np.float64),
        "arm3_r25_deep_allneg_dl_resnet_3seed": np.zeros(0, np.float64),
        "arm4_r25_deep_allneg_hetero_lgb_dl": np.zeros(0, np.float64),
    }
    if cfg["seedMode"] == "causal_val_seed":
        cfg_seed = {
            "dataset": {
                "bucket": PINNED_GCS_BUCKET,
                "object": "rsi-r3-wick-180d/bybit_1m_183d_48sym.npz",
                "meta_object": "rsi-r3-wick-180d/dataset_meta_180d.json",
                "generation": "1796626707231021",
                "sha256": PINNED_TRAIN_DATASET_SHA256,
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
        ds_seed = load_pinned_dataset(cfg_seed, data_dir, log_fn=lambda m: print(m, flush=True))
        if list(ds_seed["symbols"]) != active_syms:
            raise ValueError("Bundle symbol order does not match pinned dataset symbol order")
        cache_seed = precompute_panel_cache(ds_seed, cfg_seed, log_fn=lambda m: None)
        cb_seed = compute_waterfall_breaker_mask(cache_seed)
        raw_seed = build_raw_sequence_tensor_12ch(ds_seed, cache_seed, norm_mu, norm_sd)
        lo_seed = max((_parse_utc_ms("2026-06-01T00:00:00Z") - ds_seed["t0_ms"]) // 60_000, 1505)
        hi_seed = min((_parse_utc_ms("2026-11-30T00:00:00Z") - ds_seed["t0_ms"]) // 60_000, ds_seed["nbar"] - 245)
        # Strictly pre-Dec-1 boundary check
        assert ds_seed["t0_ms"] + hi_seed * 60_000 <= _parse_utc_ms("2026-12-01T00:00:00Z"), "Seed window crossed Dec 1"
        ed_seed = extract_200_events(ds_seed, cache_seed, lo_seed, hi_seed)
        sc_seed_all = score_frozen_bundle(bdir, ed_seed, raw_seed)
        ok_seed = ~cb_seed[ed_seed["t"]]
        for arm_name, arr in sc_seed_all.items():
            seed_by_arm[arm_name] = arr[ok_seed][-200:]

    # 3. Load and verify pinned pre-Dec-8 inner_development panel (2026-12-01..2026-12-07 < 2026-12-08T00:00:00Z)
    ds_eval = load_inner_dev_panel(
        PINNED_GCS_BUCKET,
        PINNED_INNER_DEV_OBJECT,
        PINNED_INNER_DEV_GEN,
        PINNED_INNER_DEV_DEC1_7_SHA256,
        "2026-12-01T00:00:00Z",
        "2026-12-02T01:05:00Z",
        "2026-12-07T12:55:00Z",
        data_dir,
        active_syms,
        sealed_holdout_from=SEALED_HOLDOUT_FROM,
    )
    cache_eval = precompute_panel_cache(ds_eval, {"universe": {"warmup_days": 0}}, log_fn=lambda m: None)
    cb_eval = compute_waterfall_breaker_mask(cache_eval)
    raw_eval = build_raw_sequence_tensor_12ch(ds_eval, cache_eval, norm_mu, norm_sd)
    lo_ev, hi_ev = ds_eval["eval_range"]
    ed_eval = extract_200_events(ds_eval, cache_eval, lo_ev, hi_ev)
    scores_eval = score_frozen_bundle(bdir, ed_eval, raw_eval)

    arms = {}
    for arm_name, use_q in [
        ("arm0_zerofit_200bp_cb", False),
        ("arm1_r25_gbdt_v2_seed42", True),
        ("arm2_r25_deep_allneg_lgbm_3seed", True),
        ("arm3_r25_deep_allneg_dl_resnet_3seed", True),
        ("arm4_r25_deep_allneg_hetero_lgb_dl", True),
    ]:
        res, _ = eval_arm(ed_eval, cb_eval, lo_ev, hi_ev, scores_eval[arm_name], use_q, seed_by_arm[arm_name])
        arms[arm_name] = res
        print(
            f"  [EVAL {arm_name:38s}] cand={res['candidate_events']:3d} n={res['n']:2d} "
            f"ret={res['ret_pct']:+5.2f}% drag5={res['drag5bp_ret_pct']:+5.2f}% "
            f"Sh={res['sharpe']:+5.2f} PF={res['pf']:5.2f} WR={100*res['wr']:4.1f}% DD={res['max_dd_pct']:.2f}%",
            flush=True,
        )

    primary_arm = "arm4_r25_deep_allneg_hetero_lgb_dl"
    primary = arms[primary_arm]
    control = arms["arm0_zerofit_200bp_cb"]
    sample_count = int(primary["candidate_events"])
    if sample_count < cfg["minSamples"]:
        raise ValueError(f"Insufficient inner_development candidate events: got {sample_count} < minSamples={cfg['minSamples']}")

    safety_score = compute_safety_score(primary, control)
    out = {
        "workerMode": "monday_deep_wick_eval_v1",
        "modelArtifactDigest": got_art_sha,
        "modelArtifactUri": cfg["modelArtifactUri"],
        "holdoutSnapshotDigest": PINNED_INNER_DEV_DEC1_7_SHA256,
        "holdoutSplitName": "inner_development",
        "sealedHoldoutFrom": SEALED_HOLDOUT_FROM,
        "seedMode": cfg["seedMode"],
        "manifestVerification": manifest_info,
        "sampleCount": sample_count,
        "admittedTrades": int(primary["n"]),
        "primaryArm": primary_arm,
        "evalCostUsd": cfg["evalCostUsd"],
        "metrics": {
            "primary": primary,
            "control": control,
            "liftVsControlRetPct": round(primary["ret_pct"] - control["ret_pct"], 3),
            "liftVsControlDrag5bpRetPct": round(primary["drag5bp_ret_pct"] - control["drag5bp_ret_pct"], 3),
            "safetyScore": safety_score,
            "arms": arms,
        },
        "elapsedSec": round(time.time() - t0, 2),
    }
    assert_all_finite(out)
    Path("/content/aip_job_output.json").write_text(json.dumps(out, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")
    print(
        f"FOUNDRY_R25_INNER_DEV_EVAL_OK sha={got_art_sha[:16]} cand={sample_count} "
        f"n={primary['n']} ret={primary['ret_pct']:+.2f}% safety={safety_score:.3f}",
        flush=True,
    )


if __name__ == "__main__":
    main()
