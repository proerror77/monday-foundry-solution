"""Pinned GCS dataset loader with SHA-256 verification and strict sealed-holdout guard."""
import datetime
import hashlib
import json
import os
import urllib.parse
from pathlib import Path

import numpy as np
import requests


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fp:
        for chunk in iter(lambda: fp.read(1 << 22), b""):
            h.update(chunk)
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
        for chunk in r.iter_content(chunk_size=1 << 20):
            if chunk:
                fp.write(chunk)
    tmp.replace(dst)


def bar_of_iso(iso_utc: str, t0_ms: int) -> int:
    ms = int(datetime.datetime.fromisoformat(iso_utc.replace("Z", "+00:00")).timestamp()) * 1000
    return (ms - t0_ms) // 60_000


def load_pinned_dataset(cfg: dict, data_dir: Path, log_fn=print) -> dict:
    """Load, verify SHA-256, and enforce sealed-holdout boundary on the pinned 1m OHLCV panel."""
    ds_cfg = cfg["dataset"]
    data_dir.mkdir(parents=True, exist_ok=True)
    npz_path = data_dir / Path(ds_cfg["object"]).name
    meta_path = data_dir / Path(ds_cfg["meta_object"]).name

    tok_file = os.environ.get("GCS_TOKEN_FILE", "")
    token = Path(tok_file).read_text().strip() if tok_file and Path(tok_file).exists() else ""

    if not meta_path.exists():
        local_meta = ds_cfg.get("local_cache_meta", "")
        if local_meta and Path(local_meta).exists():
            meta_path.write_bytes(Path(local_meta).read_bytes())
        else:
            if not token:
                raise RuntimeError("Missing GCS_TOKEN_FILE and local meta cache")
            log_fn(f"Downloading gs://{ds_cfg['bucket']}/{ds_cfg['meta_object']}")
            _gcs_download(ds_cfg["bucket"], ds_cfg["meta_object"], meta_path, token)

    if not npz_path.exists():
        local_npz = ds_cfg.get("local_cache_npz", "")
        if local_npz and Path(local_npz).exists():
            npz_path = Path(local_npz)
        else:
            if not token:
                raise RuntimeError("Missing GCS_TOKEN_FILE and local npz cache")
            log_fn(f"Downloading gs://{ds_cfg['bucket']}/{ds_cfg['object']} (gen={ds_cfg['generation']})")
            _gcs_download(ds_cfg["bucket"], ds_cfg["object"], npz_path, token, ds_cfg.get("generation"))

    got_sha = sha256_file(npz_path)
    if got_sha != ds_cfg["sha256"]:
        raise RuntimeError(f"Dataset SHA-256 mismatch: got {got_sha} expected {ds_cfg['sha256']}")

    meta = json.loads(meta_path.read_text())
    # Hard sealed-holdout guard: refuse any dataset overlapping sealed_holdout_from
    sealed_from = ds_cfg["sealed_holdout_from"]
    if meta["T1_UTC"] > sealed_from:
        raise RuntimeError(f"HOLDOUT VIOLATION: dataset T1_UTC={meta['T1_UTC']} > sealed={sealed_from}")

    t0_ms = int(meta["T0_MS"])
    nbar = int(meta["NBAR"])
    symbols = list(meta["SYMBOLS"])
    cohorts = meta["COHORTS"]
    sym_to_cohort = {}
    for cname, slist in cohorts.items():
        for s in slist:
            sym_to_cohort[s] = cname

    excluded = set(cfg["universe"].get("excluded_cohorts", []))
    active_idx = [i for i, s in enumerate(symbols) if sym_to_cohort.get(s) not in excluded]
    active_syms = [symbols[i] for i in active_idx]

    z = np.load(npz_path)
    O = np.ascontiguousarray(z["open"][active_idx], np.float32)
    H = np.ascontiguousarray(z["high"][active_idx], np.float32)
    L = np.ascontiguousarray(z["low"][active_idx], np.float32)
    C = np.ascontiguousarray(z["close"][active_idx], np.float32)
    TV = np.ascontiguousarray(z["turnover"][active_idx], np.float32)

    # Confirm BTCUSDT is index 0 for market anchor
    btc_idx = active_syms.index("BTCUSDT")

    sp_cfg = cfg["splits"]
    safety = int(sp_cfg.get("end_safety_bars", 245))
    splits = {}
    for k in ("train", "val", "test"):
        s_iso, e_iso = sp_cfg[k]
        lo = bar_of_iso(s_iso, t0_ms)
        hi = min(bar_of_iso(e_iso, t0_ms), nbar) - safety
        splits[k] = (lo, hi)

    # Verify strict chronological ordering & purge gap
    purge_min = int(sp_cfg.get("purge_hours", 24)) * 60
    assert splits["val"][0] - splits["train"][1] >= purge_min, "Insufficient train->val purge gap"
    assert splits["test"][0] - splits["val"][1] >= purge_min, "Insufficient val->test purge gap"

    # 3 half-month sub-windows inside test
    test_half_months = [
        ("2026-10H2", bar_of_iso("2026-10-17T00:00:00Z", t0_ms), bar_of_iso("2026-11-01T00:00:00Z", t0_ms)),
        ("2026-11H1", bar_of_iso("2026-11-01T00:00:00Z", t0_ms), bar_of_iso("2026-11-16T00:00:00Z", t0_ms)),
        ("2026-11H2", bar_of_iso("2026-11-16T00:00:00Z", t0_ms), nbar),
    ]

    log_fn(
        f"Loaded verified dataset sha={got_sha[:12]} | active_syms={len(active_syms)}/{len(symbols)} "
        f"| nbar={nbar:,} | splits={splits} | sealed>={sealed_from} UNTOUCHED"
    )
    return {
        "O": O, "H": H, "L": L, "C": C, "TV": TV,
        "symbols": active_syms,
        "all_symbols": symbols,
        "sym_to_cohort": sym_to_cohort,
        "btc_idx": btc_idx,
        "t0_ms": t0_ms,
        "nbar": nbar,
        "splits": splits,
        "test_half_months": test_half_months,
        "meta": meta,
        "sha256": got_sha,
    }
