#!/usr/bin/env python3
"""Local-CPU Real R28 Factor Computation, Evaluation, and 2-Model-Family Proof Runner (Item #212).

Consumes ONLY the verified GCS-readback non-sealed R28 Bybit 1h shard with strict close-time
`availableAt = open_ts + 1h` isolation (`NHOUR = 2184`, indices `0..2183`:
  - `open_ts`: `2026-06-01T00:00:00Z .. 2026-08-30T23:00:00Z`,
  - `availableAt`: `2026-06-01T01:00:00Z .. 2026-08-31T00:00:00Z`,
  - `max_decision_bar_open`: `2026-08-29T23:00:00Z` (`decision_availableAt = 2026-08-30T00:00:00Z`),
  - `max_label_bar_open`: `2026-08-30T23:00:00Z` (`label_availableAt = 2026-08-31T00:00:00Z`),
  - exact `24.0h` post-label-close purge before live `MondayV3` earliest protected window `2026-09-01T00:00:00Z`).

Every outer and inner split (`train -> inner_dev`, `tcn_inner_tr -> tcn_inner_es`, AND every
internal CV fold of `arm0b_purged_cv_xs_ridge`) enforces a REAL 24.0h purge AFTER `label_availableAt`:
  `next_split_first_open_ms - prev_split_max_label_available_at_ms >= 24 * 3_600_000`.
"""
from __future__ import annotations

import argparse
import datetime
import json
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

HERE = Path(__file__).resolve().parent
RESEARCH_PIPELINE_DIR = HERE.parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
if str(RESEARCH_PIPELINE_DIR) not in sys.path:
    sys.path.insert(0, str(RESEARCH_PIPELINE_DIR))

from export_r28_nonsealed_shard import (
    BAR_DURATION_MS,
    DEFAULT_EARLIEST_PROTECTED_UTC,
    DEFAULT_END_UTC,
    DEFAULT_START_UTC,
    HOUR_MS,
    MAX_BAR_AVAILABLE_AT_UTC,
    REQUIRED_PANEL_ARRAYS,
    SYMBOLS_36,
    build_available_at_grid,
    ms_to_utc_iso,
    parse_utc_iso_to_ms,
    validate_readback_npz,
)
from lib.weak_signal_optimizer import build_purged_inner_splits
from r28_factor_lineage import (
    DEFAULT_WORKER_PATH,
    emit_r28_factor_lineage_manifest_from_materialized,
    load_r28_factor_inventory,
    verify_r28_execution_manifest,
)

# Canonical close-time `availableAt` split boundaries (`NHOUR = 2184`, indices `0..2183`):
#   - Warmup: idx 0..167 (open 2026-06-01T00:00Z..2026-06-07T23:00Z, availableAt 2026-06-01T01:00Z..2026-06-08T00:00Z)
#   - train outer decision bars (1,248): idx 168..1415 (open 2026-06-08T00:00Z..2026-07-29T23:00Z,
#     decision_availableAt 2026-06-08T01:00Z..2026-07-30T00:00Z); max +24h label bar = 1439
#     (open 2026-07-30T23:00Z, label_availableAt = 2026-07-31T00:00:00Z)
#   - TCN internal early-stop split inside train:
#       * tcn_inner_tr decisions (984): idx 168..1151 (open 2026-06-08T00:00Z..2026-07-18T23:00Z,
#         decision_availableAt 2026-06-08T01:00Z..2026-07-19T00:00Z); max +24h label bar = 1175
#         (open 2026-07-19T23:00Z, label_availableAt = 2026-07-20T00:00:00Z)
#       * REAL 24h internal purge gap: idx 1176..1199 (2026-07-20T00:00Z..2026-07-21T00:00Z, exact 24.0h)
#       * tcn_inner_es decisions (216): idx 1200..1415 (open 2026-07-21T00:00Z..2026-07-29T23:00Z,
#         decision_availableAt 2026-07-21T01:00Z..2026-07-30T00:00Z); max +24h label bar = 1439
#         (label_availableAt = 2026-07-31T00:00:00Z)
#   - train -> inner_dev REAL 24h purge gap: idx 1440..1463 (2026-07-31T00:00Z..2026-08-01T00:00Z, exact 24.0h)
#   - inner_dev outer decision bars (696): idx 1464..2159 (open 2026-08-01T00:00Z..2026-08-29T23:00Z,
#     decision_availableAt 2026-08-01T01:00Z..2026-08-30T00:00Z); max +24h label bar = 2183
#     (open 2026-08-30T23:00Z, label_availableAt = 2026-08-31T00:00:00Z)
#   - inner_dev -> protected window REAL 24h purge gap: 2026-08-31T00:00Z..2026-09-01T00:00Z (exact 24.0h)
DEFAULT_SPLIT_SPEC: Dict[str, int] = {
    "warmup_lo": 0,
    "warmup_hi": 168,
    "train_decision_lo": 168,
    "train_decision_hi": 1416,  # exclusive -> last decision bar is 1415 (open 2026-07-29T23:00Z, avail 2026-07-30T00:00Z)
    "train_label_end_idx": 1439,  # 1415 + 24 = 1439 (open 2026-07-30T23:00Z, label_avail 2026-07-31T00:00Z)
    "tcn_inner_tr_lo": 168,
    "tcn_inner_tr_hi": 1152,  # exclusive -> last decision bar is 1151 (open 2026-07-18T23:00Z, avail 2026-07-19T00:00Z)
    "tcn_inner_tr_label_end_idx": 1175,  # 1151 + 24 = 1175 (open 2026-07-19T23:00Z, label_avail 2026-07-20T00:00Z)
    "tcn_inner_es_lo": 1200,  # open 2026-07-21T00:00Z (exact 24.0h purge after 2026-07-20T00:00Z!)
    "tcn_inner_es_hi": 1416,  # exclusive -> last decision bar is 1415; +24h label bar 1439 (label_avail 2026-07-31T00:00Z)
    "inner_dev_decision_lo": 1464,  # open 2026-08-01T00:00Z (exact 24.0h purge after train label_avail 2026-07-31T00:00Z!)
    "inner_dev_decision_hi": 2160,  # exclusive -> last decision bar is 2159 (open 2026-08-29T23:00Z, avail 2026-08-30T00:00Z)
    "inner_dev_label_end_idx": 2183,  # 2159 + 24 = 2183 (open 2026-08-30T23:00Z, label_avail 2026-08-31T00:00Z)
    "purge_gap_hours": 24,
    "max_forward_horizon_hours": 24,
    "arm0b_inner_cv_index_gap_hours": 48,  # 24h forward label horizon + 24h post-label_availableAt purge!
    "arm0b_inner_cv_splits": 3,
}

EVALUATED_FACTOR_SLUGS: Tuple[str, ...] = (
    "r28_ret_4h",        # index 1, rust_factor_ast
    "r28_prem_diff_24h", # index 19, rust_factor_ast
    "r28_oi_x_ret_24h",  # index 23, python_panel_transform
)


def validate_available_at_split_isolation(
    timestamps_ms: np.ndarray,
    split_spec: Mapping[str, int] = DEFAULT_SPLIT_SPEC,
    *,
    available_at_ms: Optional[np.ndarray] = None,
    earliest_protected_ms: int = parse_utc_iso_to_ms(DEFAULT_EARLIEST_PROTECTED_UTC),
    bar_duration_ms: int = BAR_DURATION_MS,
) -> Dict[str, Any]:
    """Fail closed if any shard bar, outer split, TCN internal split, or Ridge CV fold violates `availableAt` 24h purge."""
    ts = np.asarray(timestamps_ms, dtype=np.int64)
    if ts.ndim != 1 or len(ts) < 200 or not bool(np.all(np.diff(ts) == HOUR_MS)):
        raise ValueError("timestamps_ms must be a strictly contiguous 1h UTC grid")
    avail = (
        np.asarray(available_at_ms, dtype=np.int64)
        if available_at_ms is not None
        else build_available_at_grid(ts, bar_duration_ms)
    )
    if avail.shape != ts.shape or not bool(np.array_equal(avail, ts + np.int64(bar_duration_ms))):
        raise ValueError("available_at_ms must equal timestamps_ms + BAR_DURATION_MS (3_600_000) identically")

    nhour = int(len(ts))
    max_h = int(split_spec["max_forward_horizon_hours"])
    purge_h = int(split_spec["purge_gap_hours"])
    purge_ms = purge_h * HOUR_MS
    max_allowed_avail_ms = earliest_protected_ms - purge_ms

    # 1. Global shard bar close-time `availableAt` check (rejects bar open=2026-08-31T00:00Z -> avail=2026-08-31T01:00Z!)
    shard_max_open_ms = int(ts[-1])
    shard_max_avail_ms = int(avail[-1])
    if shard_max_avail_ms > max_allowed_avail_ms:
        raise ValueError(
            f"Shard bar availableAt violation: last bar open={ms_to_utc_iso(shard_max_open_ms)}, "
            f"availableAt={ms_to_utc_iso(shard_max_avail_ms)} exceeds max_allowed_availableAt="
            f"{ms_to_utc_iso(max_allowed_avail_ms)} (< {purge_h}h before {ms_to_utc_iso(earliest_protected_ms)})"
        )

    w_lo = int(split_spec.get("warmup_lo", 0))
    w_hi = int(split_spec.get("warmup_hi", 168))
    tr_lo = int(split_spec["train_decision_lo"])
    tr_hi = int(split_spec["train_decision_hi"])
    tr_lbl_end = int(split_spec["train_label_end_idx"])
    dev_lo = int(split_spec["inner_dev_decision_lo"])
    dev_hi = int(split_spec["inner_dev_decision_hi"])
    dev_lbl_end = int(split_spec["inner_dev_label_end_idx"])

    if w_lo != 0 or w_hi < 168 or tr_lo < w_hi:
        raise ValueError(f"Warmup/train boundary violation: warmup=[{w_lo},{w_hi}), train_decision_lo={tr_lo}")
    if tr_hi <= tr_lo or dev_hi <= dev_lo:
        raise ValueError("Empty train or inner_dev decision slice")

    # 2. Outer `train` label `availableAt` & `train -> inner_dev` REAL 24h post-label-close purge
    tr_last = tr_hi - 1
    tr_actual_lbl_idx = tr_last + max_h
    if tr_actual_lbl_idx > tr_lbl_end or tr_lbl_end >= nhour:
        raise ValueError(
            f"train label end index violation: tr_last({tr_last}) + {max_h} = {tr_actual_lbl_idx} vs "
            f"train_label_end_idx={tr_lbl_end}, nhour={nhour}"
        )
    tr_max_label_avail_ms = int(avail[max(tr_actual_lbl_idx, tr_lbl_end)])
    dev_first_open_ms = int(ts[dev_lo])
    train_to_dev_purge_ms = dev_first_open_ms - tr_max_label_avail_ms
    if train_to_dev_purge_ms < purge_ms:
        raise ValueError(
            f"train->inner_dev close-time purge violation: inner_dev_first_open={ms_to_utc_iso(dev_first_open_ms)} - "
            f"train_max_label_availableAt={ms_to_utc_iso(tr_max_label_avail_ms)} = "
            f"{train_to_dev_purge_ms / HOUR_MS:.2f}h < {purge_h}h"
        )

    # 3. Internal TCN `tcn_inner_tr -> tcn_inner_es` REAL 24h post-label-close purge
    tcn_tr_lo = int(split_spec["tcn_inner_tr_lo"])
    tcn_tr_hi = int(split_spec["tcn_inner_tr_hi"])
    tcn_es_lo = int(split_spec["tcn_inner_es_lo"])
    tcn_es_hi = int(split_spec["tcn_inner_es_hi"])
    if tcn_tr_lo < tr_lo or tcn_tr_hi <= tcn_tr_lo or tcn_es_hi <= tcn_es_lo or tcn_es_hi > tr_hi:
        raise ValueError("Invalid TCN internal early-stop bounds relative to outer train")
    tcn_tr_last = tcn_tr_hi - 1
    tcn_tr_lbl_idx = tcn_tr_last + max_h
    if "tcn_inner_tr_label_end_idx" in split_spec and int(split_spec["tcn_inner_tr_label_end_idx"]) != tcn_tr_lbl_idx:
        raise ValueError(
            f"tcn_inner_tr_label_end_idx={split_spec['tcn_inner_tr_label_end_idx']} != tcn_tr_last+max_h={tcn_tr_lbl_idx}"
        )
    if tcn_tr_lbl_idx >= nhour:
        raise ValueError("TCN inner train label index exceeds shard bounds")
    tcn_tr_max_label_avail_ms = int(avail[tcn_tr_lbl_idx])
    tcn_es_first_open_ms = int(ts[tcn_es_lo])
    tcn_internal_purge_ms = tcn_es_first_open_ms - tcn_tr_max_label_avail_ms
    if tcn_internal_purge_ms < purge_ms:
        raise ValueError(
            f"TCN internal early-stop close-time purge violation: es_first_open={ms_to_utc_iso(tcn_es_first_open_ms)} - "
            f"tr_max_label_availableAt={ms_to_utc_iso(tcn_tr_max_label_avail_ms)} = "
            f"{tcn_internal_purge_ms / HOUR_MS:.2f}h < {purge_h}h"
        )
    tcn_es_last = tcn_es_hi - 1
    tcn_es_lbl_idx = tcn_es_last + max_h
    if int(avail[tcn_es_lbl_idx]) > tr_max_label_avail_ms:
        raise ValueError("TCN inner early-stop label availableAt exceeds outer train label availableAt")

    # 4. Internal `arm0b_purged_cv_xs_ridge` CV folds REAL 24h post-label-close purge
    arm0b_gap_h = int(split_spec.get("arm0b_inner_cv_index_gap_hours", max_h + purge_h))
    arm0b_n_splits = int(split_spec.get("arm0b_inner_cv_splits", 3))
    cv_splits = build_purged_inner_splits(
        tr_lo=tr_lo,
        tr_hi=tr_hi,
        purge_hours=arm0b_gap_h,
        n_splits=arm0b_n_splits,
    )
    arm0b_fold_audit: List[Dict[str, Any]] = []
    for fold_idx, (itr_lo, itr_hi, iv_lo, iv_hi) in enumerate(cv_splits):
        itr_last = itr_hi - 1
        itr_lbl_idx = itr_last + max_h
        itr_lbl_avail_ms = int(avail[itr_lbl_idx])
        iv_first_open_ms = int(ts[iv_lo])
        fold_purge_ms = iv_first_open_ms - itr_lbl_avail_ms
        if fold_purge_ms < purge_ms:
            raise ValueError(
                f"arm0b CV fold {fold_idx} close-time purge violation: val_first_open={ms_to_utc_iso(iv_first_open_ms)} - "
                f"itr_max_label_availableAt={ms_to_utc_iso(itr_lbl_avail_ms)} = "
                f"{fold_purge_ms / HOUR_MS:.2f}h < {purge_h}h"
            )
        iv_last = iv_hi - 1
        iv_lbl_idx = iv_last + max_h
        if int(avail[iv_lbl_idx]) > tr_max_label_avail_ms:
            raise ValueError(f"arm0b CV fold {fold_idx} val label availableAt exceeds outer train label availableAt")
        arm0b_fold_audit.append({
            "foldIndex": fold_idx,
            "innerTrainDecisionIdxRange": [itr_lo, itr_last],
            "innerTrainOpenUtc": [ms_to_utc_iso(int(ts[itr_lo])), ms_to_utc_iso(int(ts[itr_last]))],
            "innerTrainDecisionAvailableAtUtc": [ms_to_utc_iso(int(avail[itr_lo])), ms_to_utc_iso(int(avail[itr_last]))],
            "innerTrainMaxLabelIdx": itr_lbl_idx,
            "innerTrainMaxLabelAvailableAtUtc": ms_to_utc_iso(itr_lbl_avail_ms),
            "internalPurgeHoursFromLabelAvailableAtToValOpen": round(fold_purge_ms / float(HOUR_MS), 6),
            "innerValDecisionIdxRange": [iv_lo, iv_last],
            "innerValOpenUtc": [ms_to_utc_iso(int(ts[iv_lo])), ms_to_utc_iso(int(ts[iv_last]))],
            "innerValDecisionAvailableAtUtc": [ms_to_utc_iso(int(avail[iv_lo])), ms_to_utc_iso(int(avail[iv_last]))],
            "innerValMaxLabelAvailableAtUtc": ms_to_utc_iso(int(avail[iv_lbl_idx])),
        })

    # 5. Outer `inner_dev` label `availableAt` & `inner_dev -> protected window` REAL 24h post-label-close purge
    dev_last = dev_hi - 1
    dev_actual_lbl_idx = dev_last + max_h
    if dev_actual_lbl_idx > dev_lbl_end or dev_lbl_end >= nhour:
        raise ValueError(
            f"inner_dev label end index violation: dev_last({dev_last}) + {max_h} = {dev_actual_lbl_idx} vs "
            f"inner_dev_label_end_idx={dev_lbl_end}, nhour={nhour}"
        )
    dev_max_decision_open_ms = int(ts[dev_last])
    dev_max_decision_avail_ms = int(avail[dev_last])
    dev_max_label_idx = max(dev_actual_lbl_idx, dev_lbl_end)
    dev_max_label_open_ms = int(ts[dev_max_label_idx])
    dev_max_label_avail_ms = int(avail[dev_max_label_idx])

    dev_to_protected_purge_ms = earliest_protected_ms - dev_max_label_avail_ms
    if dev_to_protected_purge_ms < purge_ms:
        raise ValueError(
            f"inner_dev->protected close-time purge violation: earliest_protected={ms_to_utc_iso(earliest_protected_ms)} - "
            f"inner_dev_max_label_availableAt={ms_to_utc_iso(dev_max_label_avail_ms)} = "
            f"{dev_to_protected_purge_ms / HOUR_MS:.2f}h < {purge_h}h"
        )

    return {
        "nhour": nhour,
        "barDurationMs": bar_duration_ms,
        "shardGrid": {
            "idxRange": [0, nhour - 1],
            "barCount": nhour,
            "openUtc": [ms_to_utc_iso(int(ts[0])), ms_to_utc_iso(shard_max_open_ms)],
            "availableAtUtc": [ms_to_utc_iso(int(avail[0])), ms_to_utc_iso(shard_max_avail_ms)],
        },
        "warmup": {
            "idxRange": [w_lo, w_hi - 1],
            "barCount": w_hi - w_lo,
            "openUtc": [ms_to_utc_iso(int(ts[w_lo])), ms_to_utc_iso(int(ts[w_hi - 1]))],
            "availableAtUtc": [ms_to_utc_iso(int(avail[w_lo])), ms_to_utc_iso(int(avail[w_hi - 1]))],
        },
        "trainOuter": {
            "decisionIdxRange": [tr_lo, tr_last],
            "decisionBarCount": tr_hi - tr_lo,
            "decisionOpenUtc": [ms_to_utc_iso(int(ts[tr_lo])), ms_to_utc_iso(int(ts[tr_last]))],
            "decisionAvailableAtUtc": [ms_to_utc_iso(int(avail[tr_lo])), ms_to_utc_iso(int(avail[tr_last]))],
            "maxLabelIdx": tr_lbl_end,
            "maxLabelOpenUtc": ms_to_utc_iso(int(ts[tr_lbl_end])),
            "maxLabelAvailableAtUtc": ms_to_utc_iso(tr_max_label_avail_ms),
            "validationSplitRangeUtc": [ms_to_utc_iso(int(ts[tr_lo])), ms_to_utc_iso(tr_max_label_avail_ms)],
        },
        "tcnInternalEarlyStop": {
            "innerTrainDecisionIdxRange": [tcn_tr_lo, tcn_tr_last],
            "innerTrainDecisionBarCount": tcn_tr_hi - tcn_tr_lo,
            "innerTrainOpenUtc": [ms_to_utc_iso(int(ts[tcn_tr_lo])), ms_to_utc_iso(int(ts[tcn_tr_last]))],
            "innerTrainDecisionAvailableAtUtc": [
                ms_to_utc_iso(int(avail[tcn_tr_lo])),
                ms_to_utc_iso(int(avail[tcn_tr_last])),
            ],
            "innerTrainMaxLabelIdx": tcn_tr_lbl_idx,
            "innerTrainMaxLabelOpenUtc": ms_to_utc_iso(int(ts[tcn_tr_lbl_idx])),
            "innerTrainMaxLabelAvailableAtUtc": ms_to_utc_iso(tcn_tr_max_label_avail_ms),
            "internalPurgeIdxRange": [tcn_tr_lbl_idx + 1, tcn_es_lo - 1],
            "internalPurgeBarCount": tcn_es_lo - (tcn_tr_lbl_idx + 1),
            "internalPurgeWindowUtc": [
                ms_to_utc_iso(tcn_tr_max_label_avail_ms),
                ms_to_utc_iso(tcn_es_first_open_ms),
            ],
            "internalPurgeHoursFromLabelAvailableAtToEsOpen": round(tcn_internal_purge_ms / float(HOUR_MS), 6),
            "internalPurgeHoursFromLabelAvailableAtToEsAvailableAt": round(
                (int(avail[tcn_es_lo]) - tcn_tr_max_label_avail_ms) / float(HOUR_MS), 6
            ),
            "innerEsDecisionIdxRange": [tcn_es_lo, tcn_es_last],
            "innerEsDecisionBarCount": tcn_es_hi - tcn_es_lo,
            "innerEsOpenUtc": [ms_to_utc_iso(int(ts[tcn_es_lo])), ms_to_utc_iso(int(ts[tcn_es_last]))],
            "innerEsDecisionAvailableAtUtc": [
                ms_to_utc_iso(int(avail[tcn_es_lo])),
                ms_to_utc_iso(int(avail[tcn_es_last])),
            ],
            "innerEsMaxLabelIdx": tcn_es_lbl_idx,
            "innerEsMaxLabelOpenUtc": ms_to_utc_iso(int(ts[tcn_es_lbl_idx])),
            "innerEsMaxLabelAvailableAtUtc": ms_to_utc_iso(int(avail[tcn_es_lbl_idx])),
        },
        "arm0bInternalPurgedCv": {
            "indexGapHours": arm0b_gap_h,
            "foldCount": len(arm0b_fold_audit),
            "folds": arm0b_fold_audit,
        },
        "trainToInnerDevPurge": {
            "idxRange": [tr_lbl_end + 1, dev_lo - 1],
            "barCount": dev_lo - (tr_lbl_end + 1),
            "windowUtc": [ms_to_utc_iso(tr_max_label_avail_ms), ms_to_utc_iso(dev_first_open_ms)],
            "purgeHoursFromLabelAvailableAtToInnerDevOpen": round(train_to_dev_purge_ms / float(HOUR_MS), 6),
        },
        "innerDevOuter": {
            "decisionIdxRange": [dev_lo, dev_last],
            "decisionBarCount": dev_hi - dev_lo,
            "decisionOpenUtc": [ms_to_utc_iso(int(ts[dev_lo])), ms_to_utc_iso(dev_max_decision_open_ms)],
            "decisionAvailableAtUtc": [ms_to_utc_iso(int(avail[dev_lo])), ms_to_utc_iso(dev_max_decision_avail_ms)],
            "maxLabelIdx": dev_max_label_idx,
            "maxLabelOpenUtc": ms_to_utc_iso(dev_max_label_open_ms),
            "maxLabelAvailableAtUtc": ms_to_utc_iso(dev_max_label_avail_ms),
            "validationSplitRangeUtc": [ms_to_utc_iso(int(ts[dev_lo])), ms_to_utc_iso(dev_max_label_avail_ms)],
        },
        "innerDevToProtectedPurge": {
            "windowUtc": [ms_to_utc_iso(dev_max_label_avail_ms), ms_to_utc_iso(earliest_protected_ms)],
            "purgeHoursFromLabelAvailableAtToProtectedStart": round(dev_to_protected_purge_ms / float(HOUR_MS), 6),
            "marginHoursFromMaxDecisionAvailableAtToProtectedStart": round(
                (earliest_protected_ms - dev_max_decision_avail_ms) / float(HOUR_MS), 6
            ),
            "earliestProtectedWindowStartUtc": ms_to_utc_iso(earliest_protected_ms),
        },
        # Flat summary fields retained for direct key compatibility
        "warmupUtc": [ms_to_utc_iso(int(ts[w_lo])), ms_to_utc_iso(int(avail[w_hi - 1]))],
        "trainDecisionOpenWindowUtc": [ms_to_utc_iso(int(ts[tr_lo])), ms_to_utc_iso(int(ts[tr_last]))],
        "trainDecisionAvailableAtWindowUtc": [ms_to_utc_iso(int(avail[tr_lo])), ms_to_utc_iso(int(avail[tr_last]))],
        "trainSplitRangeUtc": [ms_to_utc_iso(int(ts[tr_lo])), ms_to_utc_iso(tr_max_label_avail_ms)],
        "trainDecisionBarCount": tr_hi - tr_lo,
        "purgeGapWindowUtc": [ms_to_utc_iso(tr_max_label_avail_ms), ms_to_utc_iso(dev_first_open_ms)],
        "innerDevDecisionOpenWindowUtc": [ms_to_utc_iso(int(ts[dev_lo])), ms_to_utc_iso(dev_max_decision_open_ms)],
        "innerDevDecisionAvailableAtWindowUtc": [ms_to_utc_iso(int(avail[dev_lo])), ms_to_utc_iso(dev_max_decision_avail_ms)],
        "innerDevSplitRangeUtc": [ms_to_utc_iso(int(ts[dev_lo])), ms_to_utc_iso(dev_max_label_avail_ms)],
        "innerDevDecisionBarCount": dev_hi - dev_lo,
        "maxDecisionBarOpenUtc": ms_to_utc_iso(dev_max_decision_open_ms),
        "maxDecisionBarAvailableAtUtc": ms_to_utc_iso(dev_max_decision_avail_ms),
        "maxLabelBarOpenUtc": ms_to_utc_iso(dev_max_label_open_ms),
        "maxLabelAvailableAtUtc": ms_to_utc_iso(dev_max_label_avail_ms),
        "purgeGapHours": purge_h,
        "maxForwardHorizonHours": max_h,
    }


def verify_split_isolation(
    timestamps_ms: np.ndarray,
    split_spec: Mapping[str, int] = DEFAULT_SPLIT_SPEC,
    *,
    available_at_ms: Optional[np.ndarray] = None,
    earliest_protected_ms: int = parse_utc_iso_to_ms(DEFAULT_EARLIEST_PROTECTED_UTC),
) -> Dict[str, Any]:
    return validate_available_at_split_isolation(
        timestamps_ms,
        split_spec,
        available_at_ms=available_at_ms,
        earliest_protected_ms=earliest_protected_ms,
    )


def compute_pre_all_costs_backtest_accounting(
    alpha_slice: np.ndarray,
    rv72_slice: np.ndarray,
    close_slice: np.ndarray,
    funding_bar_slice: np.ndarray,
    *,
    rebal_hours: int = 8,
    smooth: float = 0.35,
    vip0_maker_rt_bps: float = 4.0,
    vip0_maker_slip_rt_bps: float = 6.0,
    simulate_fn=None,
) -> Dict[str, Any]:
    """Compute exact `pre_all_costs` accounting (`gross - venueFee - slippage == net`)."""
    if simulate_fn is None:
        from pipeline_worker_r28_xs_dl_foundry import simulate_xs_portfolio
        simulate_fn = simulate_xs_portfolio

    sim_0 = simulate_fn(alpha_slice, rv72_slice, close_slice, funding_bar_slice, rebal_hours, smooth, fee_rt_bps=0.0)
    sim_4 = simulate_fn(alpha_slice, rv72_slice, close_slice, funding_bar_slice, rebal_hours, smooth, fee_rt_bps=vip0_maker_rt_bps)
    sim_6 = simulate_fn(alpha_slice, rv72_slice, close_slice, funding_bar_slice, rebal_hours, smooth, fee_rt_bps=vip0_maker_slip_rt_bps)

    gross_bps = round(float(sim_0["ret_pct"]) * 100.0, 4)
    after_fee_bps = round(float(sim_4["ret_pct"]) * 100.0, 4)
    net_bps = round(float(sim_6["ret_pct"]) * 100.0, 4)

    raw_fee_bps = max(0.0, gross_bps - after_fee_bps)
    venue_fee_bps = round(raw_fee_bps, 4)
    slippage_bps = round(max(0.0, gross_bps - net_bps - venue_fee_bps), 4)
    total_cost_bps = round(venue_fee_bps + slippage_bps, 4)
    reconciled_net_bps = round(gross_bps - total_cost_bps, 4)

    if abs(reconciled_net_bps - net_bps) > 0.05:
        raise ValueError(
            f"pre_all_costs accounting mismatch: gross={gross_bps}, fee={venue_fee_bps}, "
            f"slip={slippage_bps}, net={net_bps}, reconciled={reconciled_net_bps}"
        )

    return {
        "grossAccountingBasis": "pre_all_costs",
        "rebalHours": rebal_hours,
        "smooth": smooth,
        "grossReturnBps": gross_bps,
        "venueFeeBps": venue_fee_bps,
        "slippageBps": slippage_bps,
        "totalCostBps": total_cost_bps,
        "netReturnBps": reconciled_net_bps,
        "identityResidualBps": round((gross_bps - venue_fee_bps - slippage_bps) - reconciled_net_bps, 6),
        "sharpeGross0bp": float(sim_0["sharpe"]),
        "sharpeMaker4bp": float(sim_4["sharpe"]),
        "sharpeNet6bp": float(sim_6["sharpe"]),
        "maxDrawdownPctNet6bp": float(sim_6["max_dd_pct"]),
        "avgDailyTurnover": float(sim_6["avg_daily_turnover"]),
        "rebalanceCount": int(sim_6["n_rebalances"]),
        "sim0bp": sim_0,
        "sim4bp": sim_4,
        "sim6bp": sim_6,
    }


def evaluate_single_factor(
    *,
    factor_meta: Mapping[str, Any],
    feats: Mapping[str, np.ndarray],
    split_spec: Mapping[str, int] = DEFAULT_SPLIT_SPEC,
) -> Dict[str, Any]:
    """Evaluate a single R28 raw factor (`cs_z_26[:, :, idx]`) on train & inner_dev with strict causality."""
    from pipeline_worker_r28_xs_dl_foundry import HORIZONS, compute_xs_ic_metrics

    fidx = int(factor_meta["index"])
    tr_lo, tr_hi = int(split_spec["train_decision_lo"]), int(split_spec["train_decision_hi"])
    dev_lo, dev_hi = int(split_spec["inner_dev_decision_lo"]), int(split_spec["inner_dev_decision_hi"])

    raw_signal = feats["cs_z_26"][:, :, fidx]  # (36, NHOUR)
    train_ic_raw = {}
    for hi_i, h_val in enumerate(HORIZONS):
        train_ic_raw[f"{h_val}h"] = compute_xs_ic_metrics(
            raw_signal[:, tr_lo:tr_hi],
            feats["y_cs"][:, tr_lo:tr_hi, hi_i],
            step=4,
        )

    # Strictly causal sign selection from train 24h mean Pearson IC (zero inner_dev peeking!)
    train_24h_ic = float(train_ic_raw["24h"]["mean_ic"])
    train_selected_sign = 1.0 if train_24h_ic >= 0.0 else -1.0
    oriented_signal = raw_signal * train_selected_sign

    train_ic_oriented = {}
    dev_ic_oriented = {}
    for hi_i, h_val in enumerate(HORIZONS):
        train_ic_oriented[f"{h_val}h"] = compute_xs_ic_metrics(
            oriented_signal[:, tr_lo:tr_hi],
            feats["y_cs"][:, tr_lo:tr_hi, hi_i],
            step=4,
        )
        dev_ic_oriented[f"{h_val}h"] = compute_xs_ic_metrics(
            oriented_signal[:, dev_lo:dev_hi],
            feats["y_cs"][:, dev_lo:dev_hi, hi_i],
            step=4,
        )

    train_bt = compute_pre_all_costs_backtest_accounting(
        oriented_signal[:, tr_lo:tr_hi],
        feats["rv72_bps"][:, tr_lo:tr_hi],
        feats["close"][:, tr_lo:tr_hi],
        feats["funding_bar"][:, tr_lo:tr_hi],
    )
    dev_bt = compute_pre_all_costs_backtest_accounting(
        oriented_signal[:, dev_lo:dev_hi],
        feats["rv72_bps"][:, dev_lo:dev_hi],
        feats["close"][:, dev_lo:dev_hi],
        feats["funding_bar"][:, dev_lo:dev_hi],
    )

    supported = (
        dev_bt["netReturnBps"] > 0.0
        and dev_bt["sharpeNet6bp"] > 0.0
        and float(dev_ic_oriented["24h"]["mean_rank_ic"]) > 0.0
    )
    lifecycle_state = "evaluated_supported" if supported else "falsified_retained"
    conclusion = "meets_objectives" if supported else "does_not_meet"
    rationale = (
        f"Real non-sealed inner_dev (open 2026-08-01T00:00Z..2026-08-29T23:00Z, label_availableAt<=2026-08-31T00:00Z) "
        f"passed positive 6bp net edge (net={dev_bt['netReturnBps']:.2f}bps, sharpe6bp={dev_bt['sharpeNet6bp']:.3f}, "
        f"rankIC24h={dev_ic_oriented['24h']['mean_rank_ic']:.5f})."
        if supported
        else (
            f"Real non-sealed inner_dev (open 2026-08-01T00:00Z..2026-08-29T23:00Z, label_availableAt<=2026-08-31T00:00Z) "
            f"failed standalone positive 6bp net gate (gross={dev_bt['grossReturnBps']:.2f}bps, fee={dev_bt['venueFeeBps']:.2f}bps, "
            f"slip={dev_bt['slippageBps']:.2f}bps, net={dev_bt['netReturnBps']:.2f}bps, sharpe6bp={dev_bt['sharpeNet6bp']:.3f}, "
            f"rankIC24h={dev_ic_oriented['24h']['mean_rank_ic']:.5f}); honestly retained as falsified_retained."
        )
    )

    return {
        "canonicalSlug": factor_meta["canonicalSlug"],
        "factorIndex": fidx,
        "category": factor_meta["category"],
        "expressionKindCapable": factor_meta["expressionKindCapable"],
        "derivedFeatures": list(factor_meta["derivedFeatures"]),
        "trainSelectedSign": int(train_selected_sign),
        "trainRawIcByHorizon": train_ic_raw,
        "trainOrientedIcByHorizon": train_ic_oriented,
        "innerDevOrientedIcByHorizon": dev_ic_oriented,
        "trainBacktestPreAllCosts": train_bt,
        "innerDevBacktestPreAllCosts": dev_bt,
        "honestLifecycleState": lifecycle_state,
        "honestConclusion": conclusion,
        "honestRationale": rationale,
    }


def run_local_cpu_real_proof(
    *,
    readback_npz_path: Path,
    readback_manifest_path: Path,
    output_dir: Path,
    gcs_npz_uri: Optional[str] = None,
    gcs_manifest_uri: Optional[str] = None,
    study_id: str = "gov:study:p2-r28-item212-real-cpu",
    tcn_epochs: int = 3,
    seeds: Sequence[int] = (42, 137, 2026),
    require_verified_code_commit: bool = False,
) -> Dict[str, Any]:
    import torch
    from lib.weak_signal_optimizer import fit_purged_cv_xs_ridge
    from pipeline_worker_r28_xs_dl_foundry import (
        HORIZONS,
        build_causal_xs_features_and_targets,
        compute_xs_ic_metrics,
        predict_tcn_slice,
        train_tcn_fold_seed,
    )

    t0 = time.time()

    export_manifest = json.loads(readback_manifest_path.read_text(encoding="utf-8"))
    expected_npz_sha = str(export_manifest["artifact"]["sha256"])
    start_ms = int(export_manifest["window"]["startMs"])
    end_ms = int(export_manifest["window"]["endMs"])
    end_avail_ms = int(export_manifest["window"]["endAvailableAtMs"])
    if end_avail_ms > parse_utc_iso_to_ms(MAX_BAR_AVAILABLE_AT_UTC):
        raise ValueError(
            f"Refusing export manifest whose endAvailableAtMs={ms_to_utc_iso(end_avail_ms)} exceeds {MAX_BAR_AVAILABLE_AT_UTC}"
        )

    readback_check = validate_readback_npz(
        readback_npz_path,
        expected_sha256=expected_npz_sha,
        expected_start_ms=start_ms,
        expected_max_end_ms=end_ms,
        expected_max_available_at_ms=end_avail_ms,
        expected_symbols=SYMBOLS_36,
    )

    with np.load(readback_npz_path, allow_pickle=False) as z:
        timestamps_ms = z["timestamps_ms"].astype(np.int64)
        available_at_ms = z["available_at_ms"].astype(np.int64)
        panel = {k: z[k].astype(np.float64) for k in REQUIRED_PANEL_ARRAYS}

    split_meta = validate_available_at_split_isolation(
        timestamps_ms,
        DEFAULT_SPLIT_SPEC,
        available_at_ms=available_at_ms,
    )
    tr_lo = DEFAULT_SPLIT_SPEC["train_decision_lo"]
    tr_hi = DEFAULT_SPLIT_SPEC["train_decision_hi"]
    dev_lo = DEFAULT_SPLIT_SPEC["inner_dev_decision_lo"]
    dev_hi = DEFAULT_SPLIT_SPEC["inner_dev_decision_hi"]
    tcn_tr_lo = DEFAULT_SPLIT_SPEC["tcn_inner_tr_lo"]
    tcn_tr_hi = DEFAULT_SPLIT_SPEC["tcn_inner_tr_hi"]
    tcn_es_lo = DEFAULT_SPLIT_SPEC["tcn_inner_es_lo"]
    tcn_es_hi = DEFAULT_SPLIT_SPEC["tcn_inner_es_hi"]
    arm0b_gap_h = DEFAULT_SPLIT_SPEC["arm0b_inner_cv_index_gap_hours"]

    # 1. Real R28 factor & target computation using ACTUAL pipeline_worker_r28_xs_dl_foundry.py
    feats = build_causal_xs_features_and_targets(panel)
    ts_z_26 = np.ascontiguousarray(feats["tab_52"][:, :, 26:], dtype=np.float32)
    feats_for_manifest = {
        "cs_z_26": feats["cs_z_26"],
        "ts_z_26": ts_z_26,
        "tab_52": feats["tab_52"],
    }

    if not bool(np.all(np.isfinite(feats["y_cs"][:, tr_lo:tr_hi, :]))):
        raise ValueError("Non-finite target values in train slice")
    if not bool(np.all(np.isfinite(feats["y_cs"][:, dev_lo:dev_hi, :]))):
        raise ValueError("Non-finite target values in inner_dev slice")

    # 2. Evaluate 3 real audited R28 factors (`rust_factor_ast` + `python_panel_transform`)
    inv = load_r28_factor_inventory()
    raw_by_slug = {rf["canonicalSlug"]: rf for rf in inv["rawFactors"]}
    factor_evaluations: Dict[str, Dict[str, Any]] = {}
    for slug in EVALUATED_FACTOR_SLUGS:
        factor_evaluations[slug] = evaluate_single_factor(
            factor_meta=raw_by_slug[slug],
            feats=feats,
            split_spec=DEFAULT_SPLIT_SPEC,
        )

    output_dir = output_dir.resolve()
    artifacts_dir = output_dir / "artifacts"
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    ns = len(SYMBOLS_36)
    blend_w = (0.0, 0.4, 0.6)

    def _eval_model_preds(pred_dev: np.ndarray) -> Dict[str, Any]:
        ic_by_h = {
            f"{h_val}h": compute_xs_ic_metrics(pred_dev[:, :, hi_i], feats["y_cs"][:, dev_lo:dev_hi, hi_i], step=4)
            for hi_i, h_val in enumerate(HORIZONS)
        }
        al_dev = blend_w[0] * pred_dev[:, :, 0] + blend_w[1] * pred_dev[:, :, 1] + blend_w[2] * pred_dev[:, :, 2]
        bt = compute_pre_all_costs_backtest_accounting(
            al_dev,
            feats["rv72_bps"][:, dev_lo:dev_hi],
            feats["close"][:, dev_lo:dev_hi],
            feats["funding_bar"][:, dev_lo:dev_hi],
        )
        return {
            "horizonBlendWeights": list(blend_w),
            "innerDevIcByHorizon": ic_by_h,
            "innerDevBacktestPreAllCosts": bt,
        }

    # 3. Model Family 1 (Exported): `arm0_zerofit_xs_ridge` (`ridge_fixed_l2`, consuming `tab_52`)
    t_arm0 = time.time()
    X_tr = feats["tab_52"][:, tr_lo:tr_hi, :].reshape(-1, 52)
    Y_tr = feats["y_cs"][:, tr_lo:tr_hi, :].reshape(-1, 3)
    XtX = (X_tr.T @ X_tr).astype(np.float64) + 500.0 * np.eye(52, dtype=np.float64)
    W_ridge = np.linalg.solve(XtX, (X_tr.T @ Y_tr).astype(np.float64)).astype(np.float32)
    pred_dev_arm0 = feats["tab_52"][:, dev_lo:dev_hi, :] @ W_ridge
    pred_dev_arm0 -= pred_dev_arm0.mean(axis=0, keepdims=True)
    arm0_metrics = _eval_model_preds(pred_dev_arm0)
    arm0_metrics["trainElapsedSeconds"] = round(time.time() - t_arm0, 3)
    arm0_metrics["lambda"] = 500.0
    arm0_metrics["device"] = "cpu"
    arm0_metrics["consumedMatrixKeys"] = ["tab_52"]

    arm0_dir = artifacts_dir / "arm0_zerofit_xs_ridge"
    arm0_dir.mkdir(parents=True, exist_ok=True)
    arm0_weights_path = arm0_dir / "r28_arm0_zerofit_xs_ridge_weights.npz"
    arm0_preds_path = arm0_dir / "r28_arm0_zerofit_xs_ridge_inner_dev_preds.npz"
    arm0_metrics_path = arm0_dir / "r28_arm0_zerofit_xs_ridge_metrics.json"
    np.savez_compressed(arm0_weights_path, weights=W_ridge, lambdas=np.array([500.0, 500.0, 500.0], dtype=np.float64))
    np.savez_compressed(
        arm0_preds_path,
        inner_dev_preds=pred_dev_arm0.astype(np.float32),
        timestamps_ms=timestamps_ms[dev_lo:dev_hi],
        available_at_ms=available_at_ms[dev_lo:dev_hi],
    )
    arm0_metrics_path.write_text(json.dumps(arm0_metrics, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    # 4. In-Memory-Only Control: `arm0b_purged_cv_xs_ridge` (`ridge_purged_inner_cv`, NOT exported)
    # Uses `purge_hours = 48` (24h max label horizon + 24h post-label_availableAt purge) so EVERY CV fold enforces exact 24.0h post-label purge!
    t_arm0b = time.time()
    cv_ridge = fit_purged_cv_xs_ridge(
        feats["tab_52"],
        feats["y_cs"],
        tr_lo,
        tr_hi,
        purge_hours=arm0b_gap_h,
        n_inner_splits=DEFAULT_SPLIT_SPEC["arm0b_inner_cv_splits"],
    )
    pred_dev_arm0b = feats["tab_52"][:, dev_lo:dev_hi, :] @ cv_ridge["weights"]
    pred_dev_arm0b -= pred_dev_arm0b.mean(axis=0, keepdims=True)
    arm0b_metrics = _eval_model_preds(pred_dev_arm0b)
    arm0b_metrics["trainElapsedSeconds"] = round(time.time() - t_arm0b, 3)
    arm0b_metrics["selectedLambdas"] = [float(x) for x in cv_ridge["selected_lambdas"]]
    arm0b_metrics["innerCvIndexGapHours"] = arm0b_gap_h
    arm0b_metrics["innerCvPostLabelAvailableAtPurgeHours"] = 24.0
    arm0b_metrics["device"] = "cpu"
    arm0b_metrics["consumedMatrixKeys"] = ["tab_52"]
    arm0b_metrics["exportScope"] = "executed_in_memory_only"

    # 5. Model Family 2 (Exported): `arm2_temporal_tcn_3seed` (`temporal_tcn_3seed`, PyTorch CPU, consuming ONLY `cs_z_26` 26x48h!)
    t_arm2 = time.time()
    device = torch.device("cpu")
    pred_dev_arm2 = np.zeros((ns, dev_hi - dev_lo, 3), dtype=np.float32)
    arm2_dir = artifacts_dir / "arm2_temporal_tcn_3seed"
    arm2_dir.mkdir(parents=True, exist_ok=True)
    arm2_weight_files: List[Tuple[Path, str]] = []
    seed_val_losses: Dict[str, float] = {}
    for sd in seeds:
        ts_sd = time.time()
        mdl_tcn, best_vl = train_tcn_fold_seed(
            feats["cs_z_26"],
            feats["y_cs"],
            tcn_tr_lo,
            tcn_tr_hi,
            tcn_es_lo,
            tcn_es_hi,
            int(sd),
            device,
            epochs=int(tcn_epochs),
        )
        seed_val_losses[f"s{sd}"] = round(float(best_vl), 6)
        pred_dev_arm2 += predict_tcn_slice(mdl_tcn, feats["cs_z_26"], dev_lo, dev_hi, device) / float(len(seeds))
        ckpt_path = arm2_dir / f"r28_arm2_temporal_tcn_3seed_s{sd}.pt"
        torch.save(
            {
                "seed": int(sd),
                "epochs": int(tcn_epochs),
                "best_inner_es_loss": float(best_vl),
                "state_dict": {k: v.detach().cpu() for k, v in mdl_tcn.state_dict().items()},
            },
            ckpt_path,
        )
        arm2_weight_files.append((ckpt_path, "model_weights"))
        print(
            f"[r28-cpu] arm2_temporal_tcn_3seed seed={sd} epochs={tcn_epochs} best_inner_es_loss={best_vl:.6f} elapsed={time.time() - ts_sd:.1f}s",
            flush=True,
        )

    pred_dev_arm2 -= pred_dev_arm2.mean(axis=0, keepdims=True)
    arm2_metrics = _eval_model_preds(pred_dev_arm2)
    arm2_metrics["trainElapsedSeconds"] = round(time.time() - t_arm2, 3)
    arm2_metrics["seeds"] = [int(s) for s in seeds]
    arm2_metrics["epochs"] = int(tcn_epochs)
    arm2_metrics["torchVersion"] = torch.__version__
    arm2_metrics["device"] = "cpu"
    arm2_metrics["innerTrainEarlyStopSplit"] = {
        "tr": [tcn_tr_lo, tcn_tr_hi],
        "trMaxLabelAvailableAtUtc": split_meta["tcnInternalEarlyStop"]["innerTrainMaxLabelAvailableAtUtc"],
        "postLabelAvailableAtPurgeHours": split_meta["tcnInternalEarlyStop"]["internalPurgeHoursFromLabelAvailableAtToEsOpen"],
        "es": [tcn_es_lo, tcn_es_hi],
    }
    arm2_metrics["seedBestInnerEsLoss"] = seed_val_losses
    arm2_metrics["consumedMatrixKeys"] = ["cs_z_26"]

    arm2_preds_path = arm2_dir / "r28_arm2_temporal_tcn_3seed_inner_dev_preds.npz"
    arm2_metrics_path = arm2_dir / "r28_arm2_temporal_tcn_3seed_metrics.json"
    np.savez_compressed(
        arm2_preds_path,
        inner_dev_preds=pred_dev_arm2.astype(np.float32),
        timestamps_ms=timestamps_ms[dev_lo:dev_hi],
        available_at_ms=available_at_ms[dev_lo:dev_hi],
    )
    arm2_metrics_path.write_text(json.dumps(arm2_metrics, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    # 6. Emit canonical R28 execution manifest (materializing cs_z_26, ts_z_26, tab_52 + verifying ALL exported arm files!)
    executed_arm_files: Dict[str, List[Tuple[Path, str]]] = {
        "arm0_zerofit_xs_ridge": [
            (arm0_weights_path, "model_weights"),
            (arm0_preds_path, "predictions"),
            (arm0_metrics_path, "metadata"),
        ],
        "arm2_temporal_tcn_3seed": [
            *arm2_weight_files,
            (arm2_preds_path, "predictions"),
            (arm2_metrics_path, "metadata"),
        ],
    }
    executed_arm_names = [
        "arm0_zerofit_xs_ridge",
        "arm0b_purged_cv_xs_ridge",
        "arm2_temporal_tcn_3seed",
    ]

    arm0_sh = arm0_metrics["innerDevBacktestPreAllCosts"]["sharpeNet6bp"]
    arm2_sh = arm2_metrics["innerDevBacktestPreAllCosts"]["sharpeNet6bp"]
    best_exported_arm = "arm0_zerofit_xs_ridge" if arm0_sh >= arm2_sh else "arm2_temporal_tcn_3seed"

    manifest_path, lineage_manifest = emit_r28_factor_lineage_manifest_from_materialized(
        artifacts_dir,
        study_id=study_id,
        dataset_snapshot_digest=expected_npz_sha,
        feats=feats_for_manifest,
        executed_arm_files=executed_arm_files,
        executed_arm_names=executed_arm_names,
        winning_arm=None,
        winner_only_export=False,
        worker_path=DEFAULT_WORKER_PATH,
        expected_tracked_rel_path="research-pipeline/pipeline_worker_r28_xs_dl_foundry.py",
    )

    py_verification = verify_r28_execution_manifest(
        lineage_manifest,
        base_dir=artifacts_dir,
        require_verified_code_commit=require_verified_code_commit,
        expected_tracked_rel_path="research-pipeline/pipeline_worker_r28_xs_dl_foundry.py",
    )
    if not py_verification["ok"]:
        raise RuntimeError(f"Python manifest verification failed: {py_verification['errors']}")

    generated_at_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    run_summary: Dict[str, Any] = {
        "schema": "monday.v3.p2_r28_local_cpu_real_run_summary.v2",
        "generatedAtUtc": generated_at_utc,
        "executedAtUtc": generated_at_utc,
        "totalElapsedSeconds": round(time.time() - t0, 2),
        "computeEnvironment": {
            "device": "cpu",
            "gpuUsed": False,
            "paidCloudResourcesUsed": False,
            "pythonVersion": sys.version.split()[0],
            "numpyVersion": np.__version__,
            "torchVersion": torch.__version__,
        },
        "studyId": study_id,
        "inputShard": {
            "gcsNpzUri": gcs_npz_uri,
            "gcsManifestUri": gcs_manifest_uri,
            "readbackLocalNpzPath": str(readback_npz_path.resolve()),
            "readbackLocalManifestPath": str(readback_manifest_path.resolve()),
            "npzSha256": expected_npz_sha,
            "npzByteSize": readback_check["byteSize"],
            "sourceKind": export_manifest["sourceProvenance"]["sourceKind"],
            "isByteCutOfHistorical183dArchive": export_manifest["sourceProvenance"]["isByteCutOfHistorical183dArchive"],
            "supersededPriorExport": export_manifest.get("supersededPriorExport"),
            "window": export_manifest["window"],
            "qualitySummary": export_manifest["qualitySummary"],
            "readbackVerified": readback_check["verified"],
        },
        "timeSplit": split_meta,
        "factorLineageManifestPath": str(manifest_path.resolve()),
        "factorLineageManifestDigest": lineage_manifest["manifestDigest"],
        "codeProvenance": lineage_manifest["codeProvenance"],
        "pythonVerifierResult": py_verification,
        "materializedMatrices": lineage_manifest["executionEvidence"]["materializedMatrices"],
        "factorEvaluations": factor_evaluations,
        "modelFamilies": {
            "bestExportedArmByInnerDevSharpe6bp": best_exported_arm,
            "arm0_zerofit_xs_ridge": {
                "modelFamily": "ridge_fixed_l2",
                "exportScope": "exported_arm",
                "consumedMatrixKeys": ["tab_52"],
                "metrics": arm0_metrics,
            },
            "arm0b_purged_cv_xs_ridge": {
                "modelFamily": "ridge_purged_inner_cv",
                "exportScope": "executed_in_memory_only",
                "consumedMatrixKeys": ["tab_52"],
                "metrics": arm0b_metrics,
            },
            "arm2_temporal_tcn_3seed": {
                "modelFamily": "temporal_tcn_3seed",
                "exportScope": "exported_arm",
                "consumedMatrixKeys": ["cs_z_26"],
                "metrics": arm2_metrics,
            },
        },
        "exportedArtifactArms": lineage_manifest["executionEvidence"]["exportedArtifactArms"],
        "inMemoryOnlyArmNames": lineage_manifest["executionEvidence"]["inMemoryOnlyArmNames"],
    }
    summary_path = (output_dir / "real_cpu_run_summary.json").resolve()
    summary_path.write_text(json.dumps(run_summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return run_summary


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Run real local-CPU R28 factor computation & 2-family consumption proof.")
    parser.add_argument("--readback-npz", type=Path, required=True)
    parser.add_argument("--readback-manifest", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--gcs-npz-uri", default=None)
    parser.add_argument("--gcs-manifest-uri", default=None)
    parser.add_argument("--study-id", default="gov:study:p2-r28-item212-real-cpu")
    parser.add_argument("--tcn-epochs", type=int, default=3)
    parser.add_argument("--require-verified-code-commit", action="store_true")
    args = parser.parse_args(argv)

    summary = run_local_cpu_real_proof(
        readback_npz_path=args.readback_npz,
        readback_manifest_path=args.readback_manifest,
        output_dir=args.output_dir,
        gcs_npz_uri=args.gcs_npz_uri,
        gcs_manifest_uri=args.gcs_manifest_uri,
        study_id=args.study_id,
        tcn_epochs=args.tcn_epochs,
        require_verified_code_commit=args.require_verified_code_commit,
    )
    compact = {
        "generatedAtUtc": summary["generatedAtUtc"],
        "totalElapsedSeconds": summary["totalElapsedSeconds"],
        "codeProvenanceStatus": summary["codeProvenance"]["codeProvenanceStatus"],
        "codeCommitSha": summary["codeProvenance"]["codeCommitSha"],
        "pythonVerifierResult": summary["pythonVerifierResult"],
        "factors": {
            slug: {
                "trainSign": ev["trainSelectedSign"],
                "innerDevRankIc24h": ev["innerDevOrientedIcByHorizon"]["24h"]["mean_rank_ic"],
                "innerDevGrossBps": ev["innerDevBacktestPreAllCosts"]["grossReturnBps"],
                "innerDevFeeBps": ev["innerDevBacktestPreAllCosts"]["venueFeeBps"],
                "innerDevSlipBps": ev["innerDevBacktestPreAllCosts"]["slippageBps"],
                "innerDevNetBps": ev["innerDevBacktestPreAllCosts"]["netReturnBps"],
                "innerDevSharpe6bp": ev["innerDevBacktestPreAllCosts"]["sharpeNet6bp"],
                "lifecycleState": ev["honestLifecycleState"],
            }
            for slug, ev in summary["factorEvaluations"].items()
        },
        "models": {
            arm: {
                "innerDevRankIc24h": m["metrics"]["innerDevIcByHorizon"]["24h"]["mean_rank_ic"],
                "innerDevNetBps": m["metrics"]["innerDevBacktestPreAllCosts"]["netReturnBps"],
                "innerDevSharpe6bp": m["metrics"]["innerDevBacktestPreAllCosts"]["sharpeNet6bp"],
                "trainElapsedSeconds": m["metrics"]["trainElapsedSeconds"],
            }
            for arm, m in summary["modelFamilies"].items()
            if isinstance(m, dict) and "metrics" in m
        },
        "factorLineageManifestPath": summary["factorLineageManifestPath"],
    }
    print(json.dumps(compact, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
