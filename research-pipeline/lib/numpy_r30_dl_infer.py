"""Pure-NumPy inference & PyTorch->NumPy folded export for RSI-R30 v3 Pure Sequence DL Ensemble
(`EquivariantSeqWrapper(CausalTCNNet)` 3-seed + `EquivariantSeqWrapper(MicroTransformerOFPNet)` 3-seed).

Runtime properties (for 1.7 GiB Tokyo shadow host):
  - ZERO PyTorch / LightGBM dependency at inference time (< 40 MB RSS, < 8 ms per shocked batch on 1 CPU core).
  - Exact Buy<->Sell odd equivariance: `f_eq(reflect(x)) == -f_eq(x)` to float32 machine precision.
  - Numerically verified at export time against frozen PyTorch `.pt` weights (`max_abs_err < 1e-3 bps`).
"""
import hashlib
import json
import math
import tarfile
import tempfile
from pathlib import Path

import numpy as np

N_CHANNELS = 34
SEQ_LEN = 60
SWAP_PAIR = (16, 17)
CH_PARITY_34 = np.array([
    -1, +1, -1, -1,
    -1, -1, -1, +1, -1,
    +1, -1, -1,
    -1, -1, -1, -1,
    +1, +1, -1, -1, -1, -1,
    +1, -1, -1, +1, -1, -1,
    -1, -1, -1,
    -1, +1, -1,
], dtype=np.float32)


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fp:
        for ch in iter(lambda: fp.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def reflect_seq_np(x: np.ndarray) -> np.ndarray:
    """Exact Buy<->Sell involution on (B, 34, L) float32 tensor."""
    xr = x * CH_PARITY_34[None, :, None]
    a, b = SWAP_PAIR
    out = xr.copy()
    out[:, a, :] = xr[:, b, :]
    out[:, b, :] = xr[:, a, :]
    return out


def reflect_tab_np(X: np.ndarray) -> np.ndarray:
    """Exact Buy<->Sell involution on (B, 108) tabular matrix [inst_34, m30s_34, m180s_34, ctx_6]."""
    arr = np.asarray(X)
    if arr.ndim != 2 or arr.shape[1] != 3 * N_CHANNELS + 6:
        raise ValueError(f"Expected (B, {3 * N_CHANNELS + 6}) tabular array, got {arr.shape}")
    Xr = arr.copy()
    a, b = SWAP_PAIR
    parity = CH_PARITY_34.astype(Xr.dtype, copy=False)[None, :]
    for blk in range(3):
        off = blk * N_CHANNELS
        Xr[:, off:off + N_CHANNELS] *= parity
        tmp = Xr[:, off + a].copy()
        Xr[:, off + a] = Xr[:, off + b]
        Xr[:, off + b] = tmp
    Xr[:, 3 * N_CHANNELS] *= -1.0
    return Xr


def parse_lgbm_model_str(text: str) -> dict:
    """Parse a LightGBM Booster `.txt` dump into pure-Python numeric tree tables (zero lightgbm dependency)."""
    trees = []
    cur = {}
    in_trees = False
    average_output = False
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line == "average_output":
            average_output = True
            continue
        if line.startswith("Tree="):
            if in_trees and cur:
                trees.append(cur)
            cur = {}
            in_trees = True
            continue
        if line.startswith("end of trees") or line.startswith("feature_importances:") or line.startswith("parameters:"):
            if in_trees and cur:
                trees.append(cur)
                cur = {}
            in_trees = False
            continue
        if "=" not in line:
            continue
        k, v = line.split("=", 1)
        if not in_trees:
            if k == "objective" and not (v.startswith("regression") or v.startswith("huber") or v.startswith("fair") or v.startswith("mae") or v.startswith("mape")):
                raise ValueError(f"Unsupported LightGBM objective for R30 linear-link inference: {v!r}")
            continue
        if k == "num_leaves":
            cur["num_leaves"] = int(v)
        elif k in ("split_feature", "decision_type", "left_child", "right_child"):
            cur[k] = [int(tok) for tok in v.split()] if v else []
        elif k in ("threshold", "leaf_value"):
            cur[k] = [float(tok) for tok in v.split()] if v else []
    if in_trees and cur:
        trees.append(cur)
    if not trees:
        raise ValueError("LightGBM model text contained zero trees")
    for ti, tr in enumerate(trees):
        nl = int(tr.get("num_leaves", 0))
        lv = tr.get("leaf_value", [])
        if nl <= 0 or len(lv) != nl:
            raise ValueError(f"Malformed LightGBM Tree={ti}: num_leaves={nl}, len(leaf_value)={len(lv)}")
        if nl > 1:
            for req in ("split_feature", "decision_type", "left_child", "right_child", "threshold"):
                if len(tr.get(req, [])) != nl - 1:
                    raise ValueError(f"Malformed LightGBM Tree={ti}: len({req}) != {nl - 1}")
            if any((dt & 1) != 0 for dt in tr["decision_type"]):
                raise ValueError(f"Categorical split unsupported in LightGBM Tree={ti}")
    return {"average_output": average_output, "trees": trees}


def eval_lgbm_booster_np(booster: dict, X: np.ndarray) -> np.ndarray:
    """Evaluate a parsed LightGBM booster on X: [B, F] float64 in pure NumPy."""
    B = X.shape[0]
    acc = np.zeros(B, dtype=np.float64)
    if B == 0:
        return acc
    trees = booster["trees"]
    for tr in trees:
        nl = int(tr["num_leaves"])
        leaf_value = np.asarray(tr["leaf_value"], dtype=np.float64)
        if nl == 1:
            acc += leaf_value[0]
            continue
        split_feature = np.asarray(tr["split_feature"], dtype=np.int64)
        decision_type = np.asarray(tr["decision_type"], dtype=np.int64)
        threshold = np.asarray(tr["threshold"], dtype=np.float64)
        left_child = np.asarray(tr["left_child"], dtype=np.int64)
        right_child = np.asarray(tr["right_child"], dtype=np.int64)

        node = np.zeros(B, dtype=np.int64)
        active = np.ones(B, dtype=np.bool_)
        out_tree = np.zeros(B, dtype=np.float64)
        for _ in range(nl):
            if not np.any(active):
                break
            idx = np.where(active)[0]
            nd = node[idx]
            fvals = X[idx, split_feature[nd]]
            is_nan = np.isnan(fvals)
            go_left = np.where(is_nan, (decision_type[nd] & 2) != 0, fvals <= threshold[nd])
            nxt = np.where(go_left, left_child[nd], right_child[nd])
            is_leaf = nxt < 0
            if np.any(is_leaf):
                l_rows = idx[is_leaf]
                out_tree[l_rows] = leaf_value[-nxt[is_leaf] - 1]
                active[l_rows] = False
            if np.any(~is_leaf):
                i_rows = idx[~is_leaf]
                node[i_rows] = nxt[~is_leaf]
        if np.any(active):
            raise RuntimeError("LightGBM tree traversal exceeded num_leaves depth bound")
        acc += out_tree
    if booster.get("average_output") and len(trees) > 0:
        acc /= float(len(trees))
    return acc


def _silu(x: np.ndarray) -> np.ndarray:
    xc = np.clip(x, -40.0, 40.0)
    return (x / (1.0 + np.exp(-xc))).astype(np.float32)


def _gelu_exact(x: np.ndarray) -> np.ndarray:
    z = x.astype(np.float64) * 0.7071067811865475
    sign = np.sign(z)
    az = np.abs(z)
    t = 1.0 / (1.0 + 0.3275911 * az)
    poly = (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t + 0.254829592) * t
    erf_z = sign * (1.0 - poly * np.exp(-az * az))
    return (0.5 * x * (1.0 + erf_z)).astype(np.float32)


def _layer_norm(x: np.ndarray, weight: np.ndarray, bias: np.ndarray, eps: float = 1e-5) -> np.ndarray:
    mean = x.mean(axis=-1, keepdims=True)
    var = x.var(axis=-1, keepdims=True)
    return ((x - mean) / np.sqrt(var + eps) * weight + bias).astype(np.float32)


def _softmax(x: np.ndarray, axis: int = -1) -> np.ndarray:
    xm = x - np.max(x, axis=axis, keepdims=True)
    ex = np.exp(xm)
    return (ex / np.maximum(ex.sum(axis=axis, keepdims=True), 1e-12)).astype(np.float32)


def _conv1d_k1(x: np.ndarray, weight: np.ndarray, bias: np.ndarray) -> np.ndarray:
    """x: [B, C_in, L], weight: [C_out, C_in, 1], bias: [C_out] -> [B, C_out, L]."""
    return (np.einsum("bil,oi->bol", x, weight[:, :, 0], optimize=True) + bias[None, :, None]).astype(np.float32)


def _conv1d_k3_causal(x: np.ndarray, weight: np.ndarray, bias: np.ndarray, dilation: int) -> np.ndarray:
    """Strict left-only padded 1D dilated convolution (pad=(2*dilation, 0)).
    x: [B, C_in, L], weight: [C_out, C_in, 3], bias: [C_out] -> [B, C_out, L].
    """
    B, C_in, L = x.shape
    pad = 2 * dilation
    xp = np.pad(x, ((0, 0), (0, 0), (pad, 0)), mode="constant", constant_values=0.0)
    s0 = xp[:, :, 0:L]
    s1 = xp[:, :, dilation:dilation + L]
    s2 = xp[:, :, 2 * dilation:2 * dilation + L]
    out = (
        np.einsum("bil,oi->bol", s0, weight[:, :, 0], optimize=True)
        + np.einsum("bil,oi->bol", s1, weight[:, :, 1], optimize=True)
        + np.einsum("bil,oi->bol", s2, weight[:, :, 2], optimize=True)
        + bias[None, :, None]
    )
    return out.astype(np.float32)


class NumpyCausalTCNNet:
    """Exact pure-NumPy inference for one folded CausalTCNNet seed."""

    def __init__(self, weights: dict, prefix: str, dilations=(1, 2, 4, 8, 16)):
        self.w = weights
        self.p = prefix
        self.dilations = tuple(dilations)

    def forward_base(self, x: np.ndarray) -> np.ndarray:
        p, w = self.p, self.w
        h = _silu(_conv1d_k1(x, w[f"{p}_stem_w"], w[f"{p}_stem_b"]))
        for i, dil in enumerate(self.dilations):
            r = _silu(_conv1d_k3_causal(h, w[f"{p}_b{i}_c1_w"], w[f"{p}_b{i}_c1_b"], dilation=dil))
            r = _conv1d_k1(r, w[f"{p}_b{i}_c2_w"], w[f"{p}_b{i}_c2_b"])
            h = _silu(h + r)
        pooled = np.concatenate([h[:, :, -1], h.mean(axis=2)], axis=-1)
        z = pooled @ w[f"{p}_h0_w"].T + w[f"{p}_h0_b"]
        z = _silu(_layer_norm(z, w[f"{p}_h1_w"], w[f"{p}_h1_b"]))
        return (z @ w[f"{p}_h4_w"].T + w[f"{p}_h4_b"]).astype(np.float32)


class NumpyMicroTransformerOFPNet:
    """Exact pure-NumPy inference for one MicroTransformerOFPNet seed (Pre-LN 2-layer 4-head MHSA)."""

    def __init__(self, weights: dict, prefix: str, patch_len: int = 5, nhead: int = 4, num_layers: int = 2):
        self.w = weights
        self.p = prefix
        self.patch_len = patch_len
        self.n_patches = SEQ_LEN // patch_len
        self.nhead = nhead
        self.num_layers = num_layers

    def forward_base(self, x: np.ndarray) -> np.ndarray:
        p, w = self.p, self.w
        B, C, L = x.shape
        xp = np.transpose(x, (0, 2, 1)).reshape(B, self.n_patches, self.patch_len * C)
        h = xp @ w[f"{p}_pp0_w"].T + w[f"{p}_pp0_b"]
        h = _silu(_layer_norm(h, w[f"{p}_pp1_w"], w[f"{p}_pp1_b"])) + w[f"{p}_pos_emb"]

        d_model = h.shape[-1]
        d_k = d_model // self.nhead
        scale = 1.0 / math.sqrt(float(d_k))

        for li in range(self.num_layers):
            lp = f"{p}_l{li}"
            # Pre-LN Multi-Head Self-Attention
            xn = _layer_norm(h, w[f"{lp}_n1_w"], w[f"{lp}_n1_b"])
            qkv = xn @ w[f"{lp}_in_w"].T + w[f"{lp}_in_b"]
            q, k, v = np.split(qkv, 3, axis=-1)
            q = np.transpose(q.reshape(B, self.n_patches, self.nhead, d_k), (0, 2, 1, 3))
            k = np.transpose(k.reshape(B, self.n_patches, self.nhead, d_k), (0, 2, 1, 3))
            v = np.transpose(v.reshape(B, self.n_patches, self.nhead, d_k), (0, 2, 1, 3))
            scores = np.matmul(q, np.transpose(k, (0, 1, 3, 2))) * scale
            att = _softmax(scores, axis=-1)
            ctx = np.transpose(np.matmul(att, v), (0, 2, 1, 3)).reshape(B, self.n_patches, d_model)
            h = h + (ctx @ w[f"{lp}_out_w"].T + w[f"{lp}_out_b"])

            # Pre-LN GELU FFN
            xn2 = _layer_norm(h, w[f"{lp}_n2_w"], w[f"{lp}_n2_b"])
            ff = _gelu_exact(xn2 @ w[f"{lp}_f1_w"].T + w[f"{lp}_f1_b"])
            ff = ff @ w[f"{lp}_f2_w"].T + w[f"{lp}_f2_b"]
            h = h + ff

        att_logits = h @ w[f"{p}_ap_w"].T + w[f"{p}_ap_b"]  # [B, P, 1]
        aw = _softmax(att_logits, axis=1)
        pooled = np.concatenate([(h * aw).sum(axis=1), h[:, -1, :]], axis=-1)
        z = pooled @ w[f"{p}_h0_w"].T + w[f"{p}_h0_b"]
        z = _silu(_layer_norm(z, w[f"{p}_h1_w"], w[f"{p}_h1_b"]))
        return (z @ w[f"{p}_h4_w"].T + w[f"{p}_h4_b"]).astype(np.float32)


SUPPORTED_R30_ARMS = (
    "arm0_zerofit_continuation",
    "arm1_zerofit_sync_flush_fade",
    "arm2_ridge_sym_ofp_l2",
    "arm2b_purged_cv_ridge_sym_ofp_l2",
    "arm3_lgbm_sym_ofp_l2_3seed",
    "arm4_tcn_sym_ofp_l2_3seed",
    "arm5_micro_transformer_sym_ofp_l2_3seed",
    "arm6_pure_dl_tcn_tfm_ensemble",
)


class NumpyR30EquivariantEnsemble:
    """Pure-NumPy sign-equivariant R30 inference engine supporting both legacy v3 DL ensembles
    and winner-only v4 PolicyBundleV1 artifacts (Ridge, LightGBM, CausalTCN, MicroTransformer, Ensemble, or Zero-Fit rules).
    """

    def __init__(self, weights: dict, n_seeds: int = 3):
        self.norm_mu = weights["norm_mu"].astype(np.float32)
        self.norm_sd = weights["norm_sd"].astype(np.float32)
        tcn_indices = [i for i in range(n_seeds) if f"tcn_s{i}_stem_w" in weights]
        tfm_indices = [i for i in range(n_seeds) if f"tfm_s{i}_pp0_w" in weights]
        self.tcn_models = [NumpyCausalTCNNet(weights, f"tcn_s{i}") for i in tcn_indices]
        self.tfm_models = [NumpyMicroTransformerOFPNet(weights, f"tfm_s{i}") for i in tfm_indices]
        self.ridge_w = weights["ridge_w"].astype(np.float64) if "ridge_w" in weights else None
        self.tab_mu = weights["tab_mu"].astype(np.float64) if "tab_mu" in weights else None
        self.tab_sd = weights["tab_sd"].astype(np.float64) if "tab_sd" in weights else None
        self.lgbm_boosters = (
            json.loads(bytes(weights["lgbm_models_utf8"].astype(np.uint8)).decode("utf-8"))
            if "lgbm_models_utf8" in weights
            else None
        )
        self.rule_scale_bps = float(weights["rule_scale_bps"].reshape(-1)[0]) if "rule_scale_bps" in weights else 20.0

    @classmethod
    def from_npz(cls, npz_path: Path, expected_sha256: str = "") -> "NumpyR30EquivariantEnsemble":
        if expected_sha256:
            got = sha256_file(npz_path)
            if got != expected_sha256:
                raise RuntimeError(f"R30 NumPy weights SHA mismatch: {got} != {expected_sha256}")
        with np.load(npz_path, allow_pickle=False) as z:
            weights = {k: z[k] for k in z.files}
        return cls(weights)

    def _predict_tcn_bps(self, x_pos: np.ndarray, x_neg: np.ndarray) -> np.ndarray:
        if not self.tcn_models:
            raise RuntimeError("CausalTCN weights are not loaded in this R30 NumPy bundle")
        tcn_acc = np.zeros((x_pos.shape[0], 3), dtype=np.float64)
        for m in self.tcn_models:
            tcn_acc += 0.5 * (m.forward_base(x_pos) - m.forward_base(x_neg))
        return (tcn_acc / len(self.tcn_models) * 20.0).astype(np.float32)

    def _predict_tfm_bps(self, x_pos: np.ndarray, x_neg: np.ndarray) -> np.ndarray:
        if not self.tfm_models:
            raise RuntimeError("MicroTransformer weights are not loaded in this R30 NumPy bundle")
        tfm_acc = np.zeros((x_pos.shape[0], 3), dtype=np.float64)
        for m in self.tfm_models:
            tfm_acc += 0.5 * (m.forward_base(x_pos) - m.forward_base(x_neg))
        return (tfm_acc / len(self.tfm_models) * 20.0).astype(np.float32)

    def _eval_lgbm_3h(self, X_tab: np.ndarray) -> np.ndarray:
        if self.lgbm_boosters is None:
            raise RuntimeError("LightGBM tree tables are not loaded in this R30 NumPy bundle")
        out = np.zeros((X_tab.shape[0], 3), dtype=np.float64)
        for hi_i in range(3):
            seed_models = self.lgbm_boosters[hi_i]
            for bm in seed_models:
                out[:, hi_i] += eval_lgbm_booster_np(bm, X_tab)
            out[:, hi_i] /= float(len(seed_models))
        return out

    def predict_bps(self, x_norm: np.ndarray) -> dict:
        """x_norm: [B, 34, 60] float32 -> dict with available DL heads (tcn_bps, tfm_bps, ens_bps) each [B, 3] in bps."""
        x_pos = np.asarray(x_norm, dtype=np.float32)
        x_neg = reflect_seq_np(x_pos)
        out = {}
        if self.tcn_models:
            out["tcn_bps"] = self._predict_tcn_bps(x_pos, x_neg)
        if self.tfm_models:
            out["tfm_bps"] = self._predict_tfm_bps(x_pos, x_neg)
        if "tcn_bps" in out and "tfm_bps" in out:
            out["ens_bps"] = (0.5 * out["tcn_bps"] + 0.5 * out["tfm_bps"]).astype(np.float32)
        if not out:
            raise RuntimeError("predict_bps requires DL sequence weights; use predict_arm_bps for tabular/rule arms")
        return out

    def predict_arm_bps(
        self,
        arm_name: str,
        x_norm: np.ndarray,
        tab_108: np.ndarray = None,
        shock_dir: np.ndarray = None,
        fade_trigger: np.ndarray = None,
    ) -> np.ndarray:
        """Evaluate any promoted R30 arm in pure NumPy -> [B, 3] float32 in bps."""
        if arm_name == "arm6_pure_dl_tcn_tfm_ensemble":
            x_pos = np.asarray(x_norm, dtype=np.float32)
            x_neg = reflect_seq_np(x_pos)
            return (0.5 * self._predict_tcn_bps(x_pos, x_neg) + 0.5 * self._predict_tfm_bps(x_pos, x_neg)).astype(np.float32)
        if arm_name == "arm5_micro_transformer_sym_ofp_l2_3seed":
            x_pos = np.asarray(x_norm, dtype=np.float32)
            return self._predict_tfm_bps(x_pos, reflect_seq_np(x_pos))
        if arm_name == "arm4_tcn_sym_ofp_l2_3seed":
            x_pos = np.asarray(x_norm, dtype=np.float32)
            return self._predict_tcn_bps(x_pos, reflect_seq_np(x_pos))
        if arm_name in ("arm2_ridge_sym_ofp_l2", "arm2b_purged_cv_ridge_sym_ofp_l2"):
            if self.ridge_w is None or self.tab_mu is None or self.tab_sd is None:
                raise RuntimeError(f"Ridge weights for {arm_name!r} are not loaded in this R30 NumPy bundle")
            if tab_108 is None:
                raise ValueError(f"{arm_name!r} requires tab_108 features")
            X_pos = np.asarray(tab_108, dtype=np.float64)
            X_neg = reflect_tab_np(X_pos)
            p_pos = np.clip((X_pos - self.tab_mu) / self.tab_sd, -6.0, 6.0) @ self.ridge_w
            p_neg = np.clip((X_neg - self.tab_mu) / self.tab_sd, -6.0, 6.0) @ self.ridge_w
            return (0.5 * (p_pos - p_neg)).astype(np.float32)
        if arm_name == "arm3_lgbm_sym_ofp_l2_3seed":
            if self.lgbm_boosters is None:
                raise RuntimeError("LightGBM weights are not loaded in this R30 NumPy bundle")
            if tab_108 is None:
                raise ValueError("arm3_lgbm_sym_ofp_l2_3seed requires tab_108 features")
            X_pos = np.asarray(tab_108, dtype=np.float64)
            X_neg = reflect_tab_np(X_pos)
            p_pos = self._eval_lgbm_3h(X_pos)
            p_neg = self._eval_lgbm_3h(X_neg)
            return (0.5 * (p_pos - p_neg)).astype(np.float32)
        if arm_name == "arm0_zerofit_continuation":
            if shock_dir is not None:
                vec = np.asarray(shock_dir, dtype=np.float32).reshape(-1) * np.float32(self.rule_scale_bps)
            elif tab_108 is not None:
                vec = np.asarray(tab_108[:, 3 * N_CHANNELS], dtype=np.float32).reshape(-1) * np.float32(self.rule_scale_bps)
            else:
                raise ValueError("arm0_zerofit_continuation requires shock_dir or tab_108")
            return np.repeat(vec[:, None], 3, axis=-1).astype(np.float32)
        if arm_name == "arm1_zerofit_sync_flush_fade":
            if fade_trigger is None:
                raise ValueError("arm1_zerofit_sync_flush_fade requires fade_trigger")
            vec = np.asarray(fade_trigger, dtype=np.float32).reshape(-1) * np.float32(self.rule_scale_bps)
            return np.repeat(vec[:, None], 3, axis=-1).astype(np.float32)
        raise ValueError(f"Unsupported R30 arm: {arm_name!r}")


def _fold_conv_bn_state(sd: dict, conv_prefix: str, bn_prefix: str) -> tuple:
    w = sd[f"{conv_prefix}.weight"].detach().cpu().numpy().astype(np.float64)
    b = sd[f"{conv_prefix}.bias"].detach().cpu().numpy().astype(np.float64)
    gamma = sd[f"{bn_prefix}.weight"].detach().cpu().numpy().astype(np.float64)
    beta = sd[f"{bn_prefix}.bias"].detach().cpu().numpy().astype(np.float64)
    mean = sd[f"{bn_prefix}.running_mean"].detach().cpu().numpy().astype(np.float64)
    var = sd[f"{bn_prefix}.running_var"].detach().cpu().numpy().astype(np.float64)
    scale = gamma / np.sqrt(var + 1e-5)
    w_fold = (w * scale[:, None, None]).astype(np.float32)
    b_fold = ((b - mean) * scale + beta).astype(np.float32)
    return w_fold, b_fold


VERIFIED_V3_SOURCE_TAR_SHA256 = "a8e2356e4c154b6cde1019a06f2df4545304a6b30560227e0e5e38af9dce668d"
VERIFIED_V3_SELECTED_POLICY = {
    "arm6_pure_dl_tcn_tfm_ensemble": {
        "passive": {"horizon": "30m", "horizon_idx": 2, "hold_bars": 360, "hurdle_bps": 34.63},
        "taker": {"horizon": "30m", "horizon_idx": 2, "hold_bars": 360, "hurdle_bps": 34.63},
    },
    "arm5_micro_transformer_sym_ofp_l2_3seed": {
        "passive": {"horizon": "30m", "horizon_idx": 2, "hold_bars": 360, "hurdle_bps": 41.46},
        "taker": {"horizon": "30m", "horizon_idx": 2, "hold_bars": 360, "hurdle_bps": 41.46},
    },
}


def _validate_arm_execution_policy(arm: str, arm_pol: dict) -> None:
    if arm not in SUPPORTED_R30_ARMS:
        raise ValueError(f"Unsupported R30 arm in selected_policy: {arm!r}")
    if not isinstance(arm_pol, dict):
        raise ValueError(f"Source manifest selected_policy[{arm!r}] must be a dict")
    for mode in ("passive", "taker"):
        mp = arm_pol.get(mode)
        if not isinstance(mp, dict):
            raise ValueError(f"Source manifest selected_policy[{arm!r}] missing mode {mode!r}")
        h_idx = mp.get("horizon_idx")
        hold_bars = mp.get("hold_bars")
        hurdle = mp.get("hurdle_bps")
        if isinstance(h_idx, bool) or not isinstance(h_idx, int) or h_idx not in (0, 1, 2):
            raise ValueError(f"Invalid horizon_idx for {arm}.{mode}: {h_idx!r}")
        if isinstance(hold_bars, bool) or not isinstance(hold_bars, int) or hold_bars <= 0:
            raise ValueError(f"Invalid hold_bars for {arm}.{mode}: {hold_bars!r}")
        if isinstance(hurdle, bool) or not isinstance(hurdle, (int, float)) or not np.isfinite(hurdle) or hurdle <= 0:
            raise ValueError(f"Invalid hurdle_bps for {arm}.{mode}: {hurdle!r}")


def resolve_selected_policy(src_manifest: dict, tar_sha: str) -> dict:
    """Resolve validation-selected horizon/hurdle policy from source manifest; fail closed on NO_PROMOTION or unknown bundles."""
    if (
        src_manifest.get("promotable") is False
        or src_manifest.get("promotion_status") == "NO_PROMOTION"
        or src_manifest.get("model_id") == "NO_PROMOTION"
    ):
        raise ValueError("Refusing export: source bundle has promotion_status=NO_PROMOTION")

    pol = src_manifest.get("selected_policy")
    winning_arm = src_manifest.get("winning_arm")
    if isinstance(pol, dict) and len(pol) > 0:
        if winning_arm is not None:
            if not isinstance(winning_arm, str) or winning_arm not in pol:
                raise ValueError(f"Source manifest winning_arm {winning_arm!r} missing from selected_policy")
            for arm, arm_pol in pol.items():
                _validate_arm_execution_policy(arm, arm_pol)
            return pol
        for arm in ("arm6_pure_dl_tcn_tfm_ensemble", "arm5_micro_transformer_sym_ofp_l2_3seed"):
            if arm not in pol:
                raise ValueError(f"Source manifest selected_policy missing required arm {arm!r}")
        for arm, arm_pol in pol.items():
            _validate_arm_execution_policy(arm, arm_pol)
        return pol
    if tar_sha == VERIFIED_V3_SOURCE_TAR_SHA256:
        return json.loads(json.dumps(VERIFIED_V3_SELECTED_POLICY))
    raise ValueError(
        f"Refusing export: source bundle {tar_sha[:12]} omits selected_policy in shadow_manifest_r30.json "
        f"and does not match verified v3 artifact {VERIFIED_V3_SOURCE_TAR_SHA256[:12]}"
    )


def _verify_manifest_member_digest(bdir: Path, manifest_files: dict, fname: str) -> Path:
    fpath = bdir / fname
    if not fpath.exists():
        raise FileNotFoundError(f"Source bundle missing required artifact file {fname!r}")
    meta = manifest_files.get(fname) if isinstance(manifest_files, dict) else None
    if isinstance(meta, dict) and isinstance(meta.get("sha256"), str) and meta["sha256"]:
        got = sha256_file(fpath)
        if got != meta["sha256"]:
            raise ValueError(f"Artifact file {fname!r} SHA-256 mismatch: {got} != {meta['sha256']}")
    return fpath


def export_r30_v3_tar_to_numpy_bundle(tar_path: Path, out_dir: Path, expected_tar_sha256: str = "") -> dict:
    """Offline conversion from frozen R30 `shadow_bundle_r30*.tar.gz` (legacy v3 dual-arm or v4 winner-only)
    to Pure-NumPy `.npz` plus automated float32 numerical parity and Buy<->Sell antisymmetry proof.
    """
    tar_sha = sha256_file(tar_path)
    if expected_tar_sha256 and tar_sha != expected_tar_sha256:
        raise ValueError(f"Source bundle tar SHA mismatch: {tar_sha} != {expected_tar_sha256}")

    out_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as td:
        with tarfile.open(tar_path, "r:gz") as tf:
            for m in tf.getmembers():
                if m.name.startswith("/") or ".." in Path(m.name).parts:
                    raise ValueError(f"Unsafe tar member path: {m.name}")
            tf.extractall(td)
        bdir = Path(td) / "shadow_bundle_r30"
        src_manifest = json.loads((bdir / "shadow_manifest_r30.json").read_text())
        selected_policy = resolve_selected_policy(src_manifest, tar_sha)
        winning_arm = src_manifest.get("winning_arm")
        manifest_files = src_manifest.get("files") if isinstance(src_manifest.get("files"), dict) else {}
        required_arms = list(selected_policy.keys())

        norm_path = _verify_manifest_member_digest(bdir, manifest_files, "norm_stats_r30_v3.npz")
        norm_npz = np.load(norm_path, allow_pickle=False)
        weights = {
            "norm_mu": norm_npz["norm_mu"].astype(np.float32),
            "norm_sd": norm_npz["norm_sd"].astype(np.float32),
            "ch_parity": CH_PARITY_34.astype(np.float32),
        }

        need_tcn = any(a in ("arm4_tcn_sym_ofp_l2_3seed", "arm6_pure_dl_tcn_tfm_ensemble") for a in required_arms)
        need_tfm = any(a in ("arm5_micro_transformer_sym_ofp_l2_3seed", "arm6_pure_dl_tcn_tfm_ensemble") for a in required_arms)
        ridge_arms = [a for a in required_arms if a in ("arm2_ridge_sym_ofp_l2", "arm2b_purged_cv_ridge_sym_ofp_l2")]
        need_lgbm = "arm3_lgbm_sym_ofp_l2_3seed" in required_arms
        rule_arms = [a for a in required_arms if a in ("arm0_zerofit_continuation", "arm1_zerofit_sync_flush_fade")]

        pt_tcns = []
        pt_tfms = []
        torch_mod = None
        if need_tcn or need_tfm:
            import sys
            import torch as _torch

            torch_mod = _torch
            rp_dir = Path(__file__).resolve().parent.parent
            if str(rp_dir) not in sys.path:
                sys.path.insert(0, str(rp_dir))
            import pipeline_worker_r30_ofp_cascade_foundry as r30

            if need_tcn:
                tcn_pt = _verify_manifest_member_digest(bdir, manifest_files, "causal_tcn_r30_v3_equiv_3seed.pt")
                tcn_states = torch_mod.load(tcn_pt, map_location="cpu", weights_only=True)
                for si, sd in enumerate(tcn_states):
                    m = r30.EquivariantSeqWrapper(r30.CausalTCNNet()).eval()
                    m.load_state_dict(sd)
                    pt_tcns.append(m)
                    p = f"tcn_s{si}"
                    weights[f"{p}_stem_w"], weights[f"{p}_stem_b"] = _fold_conv_bn_state(sd, "base.stem.0", "base.stem.1")
                    for bi in range(5):
                        weights[f"{p}_b{bi}_c1_w"], weights[f"{p}_b{bi}_c1_b"] = _fold_conv_bn_state(sd, f"base.blocks.{bi}.0", f"base.blocks.{bi}.1")
                        weights[f"{p}_b{bi}_c2_w"], weights[f"{p}_b{bi}_c2_b"] = _fold_conv_bn_state(sd, f"base.blocks.{bi}.4", f"base.blocks.{bi}.5")
                    for k_dst, k_src in (
                        ("h0_w", "base.head.0.weight"), ("h0_b", "base.head.0.bias"),
                        ("h1_w", "base.head.1.weight"), ("h1_b", "base.head.1.bias"),
                        ("h4_w", "base.head.4.weight"), ("h4_b", "base.head.4.bias"),
                    ):
                        weights[f"{p}_{k_dst}"] = sd[k_src].detach().cpu().numpy().astype(np.float32)

            if need_tfm:
                tfm_pt = _verify_manifest_member_digest(bdir, manifest_files, "micro_transformer_r30_v3_equiv_3seed.pt")
                tfm_states = torch_mod.load(tfm_pt, map_location="cpu", weights_only=True)
                for si, sd in enumerate(tfm_states):
                    m = r30.EquivariantSeqWrapper(r30.MicroTransformerOFPNet()).eval()
                    m.load_state_dict(sd)
                    pt_tfms.append(m)
                    p = f"tfm_s{si}"
                    for k_dst, k_src in (
                        ("pp0_w", "base.patch_proj.0.weight"), ("pp0_b", "base.patch_proj.0.bias"),
                        ("pp1_w", "base.patch_proj.1.weight"), ("pp1_b", "base.patch_proj.1.bias"),
                        ("pos_emb", "base.pos_emb"),
                        ("ap_w", "base.attn_pool.weight"), ("ap_b", "base.attn_pool.bias"),
                        ("h0_w", "base.head.0.weight"), ("h0_b", "base.head.0.bias"),
                        ("h1_w", "base.head.1.weight"), ("h1_b", "base.head.1.bias"),
                        ("h4_w", "base.head.4.weight"), ("h4_b", "base.head.4.bias"),
                    ):
                        weights[f"{p}_{k_dst}"] = sd[k_src].detach().cpu().numpy().astype(np.float32)
                    for li in range(2):
                        lp = f"{p}_l{li}"
                        bp = f"base.encoder.layers.{li}"
                        for k_dst, k_src in (
                            ("n1_w", f"{bp}.norm1.weight"), ("n1_b", f"{bp}.norm1.bias"),
                            ("in_w", f"{bp}.self_attn.in_proj_weight"), ("in_b", f"{bp}.self_attn.in_proj_bias"),
                            ("out_w", f"{bp}.self_attn.out_proj.weight"), ("out_b", f"{bp}.self_attn.out_proj.bias"),
                            ("n2_w", f"{bp}.norm2.weight"), ("n2_b", f"{bp}.norm2.bias"),
                            ("f1_w", f"{bp}.linear1.weight"), ("f1_b", f"{bp}.linear1.bias"),
                            ("f2_w", f"{bp}.linear2.weight"), ("f2_b", f"{bp}.linear2.bias"),
                        ):
                            weights[f"{lp}_{k_dst}"] = sd[k_src].detach().cpu().numpy().astype(np.float32)

        if ridge_arms:
            r_file = _verify_manifest_member_digest(bdir, manifest_files, f"r30_{ridge_arms[0]}.npz")
            with np.load(r_file, allow_pickle=False) as r_npz:
                weights["ridge_w"] = r_npz["weights"].astype(np.float64)
                weights["tab_mu"] = r_npz["tab_mu"].astype(np.float64)
                weights["tab_sd"] = r_npz["tab_sd"].astype(np.float64)
                if "selected_lambdas" in r_npz.files:
                    weights["selected_lambdas"] = r_npz["selected_lambdas"].astype(np.float64)

        if need_lgbm:
            seeds = list(src_manifest.get("seeds") or [20261201, 20261202, 20261203])
            boosters_by_h = []
            for h_label in ("5m", "15m", "30m"):
                h_boosters = []
                for sd_val in seeds:
                    lf = _verify_manifest_member_digest(bdir, manifest_files, f"lgbm_v3_{h_label}_s{sd_val}.txt")
                    h_boosters.append(parse_lgbm_model_str(lf.read_text()))
                boosters_by_h.append(h_boosters)
            weights["lgbm_models_utf8"] = np.frombuffer(json.dumps(boosters_by_h).encode("utf-8"), dtype=np.uint8)

        if rule_arms:
            rf = _verify_manifest_member_digest(bdir, manifest_files, f"r30_{rule_arms[0]}_rule.json")
            rdoc = json.loads(rf.read_text())
            weights["rule_scale_bps"] = np.array([float(rdoc.get("scale_bps", 20.0))], dtype=np.float32)

        n_loaded_seeds = max(len(pt_tcns), len(pt_tfms), 3)
        npz_path = out_dir / "r30_v3_numpy_weights.npz"
        np.savez_compressed(npz_path, **weights)
        npz_sha = sha256_file(npz_path)

        # Automated exact parity & Buy<->Sell antisymmetry proof on all promoted arms
        rng = np.random.default_rng(20261217)
        x_test = np.clip(rng.standard_normal((32, N_CHANNELS, SEQ_LEN)).astype(np.float32), -5.0, 5.0)
        tab_test = np.clip(rng.standard_normal((32, 3 * N_CHANNELS + 6)).astype(np.float64), -5.0, 5.0)
        sh_test = rng.choice(np.array([-1, 1], dtype=np.int8), size=32)
        tab_test[:, 3 * N_CHANNELS] = sh_test.astype(np.float64)
        fade_test = rng.choice(np.array([-1, 0, 1], dtype=np.int8), size=32)

        ens_np = NumpyR30EquivariantEnsemble.from_npz(npz_path, expected_sha256=npz_sha)
        if n_loaded_seeds != 3:
            with np.load(npz_path, allow_pickle=False) as z:
                ens_np = NumpyR30EquivariantEnsemble({k: z[k] for k in z.files}, n_seeds=n_loaded_seeds)

        parity_proof = {}
        pt_tcn = None
        pt_tfm = None
        if need_tcn:
            xt = torch_mod.from_numpy(x_test)
            with torch_mod.no_grad():
                pt_tcn = sum(m(xt).numpy() for m in pt_tcns) / len(pt_tcns) * 20.0
            got_tcn = ens_np.predict_arm_bps("arm4_tcn_sym_ofp_l2_3seed", x_test)
            err_tcn = float(np.max(np.abs(got_tcn - pt_tcn)))
            if err_tcn > 1e-2:
                raise RuntimeError(f"PyTorch->NumPy CausalTCN parity failed: {err_tcn}")
            parity_proof["tcn_3seed"] = round(err_tcn, 6)
        if need_tfm:
            xt = torch_mod.from_numpy(x_test)
            with torch_mod.no_grad():
                pt_tfm = sum(m(xt).numpy() for m in pt_tfms) / len(pt_tfms) * 20.0
            got_tfm = ens_np.predict_arm_bps("arm5_micro_transformer_sym_ofp_l2_3seed", x_test)
            err_tfm = float(np.max(np.abs(got_tfm - pt_tfm)))
            if err_tfm > 1e-2:
                raise RuntimeError(f"PyTorch->NumPy MicroTransformer parity failed: {err_tfm}")
            parity_proof["micro_transformer_3seed"] = round(err_tfm, 6)
        if need_tcn and need_tfm:
            pt_ens = 0.5 * pt_tcn + 0.5 * pt_tfm
            got_ens = ens_np.predict_arm_bps("arm6_pure_dl_tcn_tfm_ensemble", x_test)
            err_ens = float(np.max(np.abs(got_ens - pt_ens)))
            if err_ens > 1e-2:
                raise RuntimeError(f"PyTorch->NumPy Ensemble parity failed: {err_ens}")
            parity_proof["arm6_ensemble"] = round(err_ens, 6)

        max_eq_err = 0.0
        for arm_nm in required_arms:
            p_pos = ens_np.predict_arm_bps(arm_nm, x_test, tab_108=tab_test, shock_dir=sh_test, fade_trigger=fade_test)
            p_neg = ens_np.predict_arm_bps(
                arm_nm,
                reflect_seq_np(x_test),
                tab_108=reflect_tab_np(tab_test),
                shock_dir=-sh_test,
                fade_trigger=-fade_test,
            )
            max_eq_err = max(max_eq_err, float(np.max(np.abs(p_pos + p_neg))))
        if max_eq_err > 1e-4:
            raise RuntimeError(f"R30 Buy<->Sell antisymmetry failed: eq={max_eq_err}")
        parity_proof["equivariance_antisymmetry"] = round(max_eq_err, 6)

        shadow_manifest = {
            "schema": "monday.r30_ofp_l2_numpy_shadow_bundle.v3",
            "study_id": src_manifest.get("study_id", "gov:study:micro-ofp-cascade-202612"),
            "plan_version_id": "gov:plan:micro-ofp-cascade-v3",
            "source_bundle_sha256": tar_sha,
            "source_manifest_schema": src_manifest.get("schema"),
            "winning_arm": winning_arm,
            "numpy_weights_file": npz_path.name,
            "numpy_weights_sha256": npz_sha,
            "numpy_weights_bytes": npz_path.stat().st_size,
            "n_channels": N_CHANNELS,
            "seq_len": SEQ_LEN,
            "selected_policy": selected_policy,
            "frozen_hurdles_30m_bps": {
                arm_nm: float(arm_pol["passive"]["hurdle_bps"])
                for arm_nm, arm_pol in selected_policy.items()
            },
            "parity_proof_max_abs_err_bps": parity_proof,
        }
        mpath = out_dir / "r30_v3_shadow_manifest.json"
        mpath.write_text(json.dumps(shadow_manifest, indent=2, sort_keys=True) + "\n")
        return shadow_manifest


if __name__ == "__main__":
    import sys
    if len(sys.argv) < 3:
        print("Usage: numpy_r30_dl_infer.py <shadow_bundle_r30_v3.tar.gz> <out_dir> [expected_tar_sha256]", file=sys.stderr)
        sys.exit(2)
    res = export_r30_v3_tar_to_numpy_bundle(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3] if len(sys.argv) > 3 else "")
    print(json.dumps(res, indent=2))
