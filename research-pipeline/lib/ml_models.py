"""GPU/CPU Multi-Model ML & Deep Learning suite for the Unified RSI Assembly Line.

Strict anti-leakage contract:
  - All scalers, feature imputers, early-stopping splits, and model weights fit ONLY on `train`.
  - `val` is used ONLY for out-of-sample model/threshold selection.
  - `test` is evaluated strictly ONE-SHOT with frozen models and frozen thresholds.
"""
import math
import numpy as np
from scipy.stats import spearmanr
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.preprocessing import RobustScaler

try:
    import lightgbm as lgb
    HAS_LGBM = True
except ImportError:
    HAS_LGBM = False

try:
    import torch
    import torch.nn as nn
    from torch.utils.data import DataLoader, TensorDataset
    HAS_TORCH = True
except ImportError:
    HAS_TORCH = False


def _rank_norm(x: np.ndarray) -> np.ndarray:
    """Deterministic rank-to-[0,1] normalization for variance-reducing ensembling."""
    n = len(x)
    if n <= 1:
        return np.full(n, 0.5, dtype=np.float64)
    order = np.argsort(x, kind="mergesort")
    ranks = np.empty(n, dtype=np.float64)
    ranks[order] = np.linspace(0.0, 1.0, n)
    return ranks


def _safe_auc(y_true: np.ndarray, scores: np.ndarray) -> float:
    if len(np.unique(y_true)) < 2:
        return 0.5
    return round(float(roc_auc_score(y_true, scores)), 4)


def _safe_ic(y_cont: np.ndarray, scores: np.ndarray) -> float:
    if len(y_cont) < 5 or np.std(scores) < 1e-12 or np.std(y_cont) < 1e-12:
        return 0.0
    r, _ = spearmanr(scores, y_cont)
    return round(float(0.0 if not np.isfinite(r) else r), 4)


def _quintile_spread(y_cont: np.ndarray, scores: np.ndarray) -> dict:
    """Compute mean realized net bps across score quintiles Q1 (worst) .. Q5 (best)."""
    if len(y_cont) < 25:
        return {"q1_bps": 0.0, "q5_bps": 0.0, "q5_minus_q1_bps": 0.0}
    qs = np.quantile(scores, [0.2, 0.4, 0.6, 0.8])
    q1 = y_cont[scores <= qs[0]]
    q5 = y_cont[scores >= qs[3]]
    m1 = float(q1.mean()) if len(q1) else 0.0
    m5 = float(q5.mean()) if len(q5) else 0.0
    return {
        "q1_bps": round(m1, 2),
        "q5_bps": round(m5, 2),
        "q5_minus_q1_bps": round(m5 - m1, 2),
    }


if HAS_TORCH:
    class DualBranchTCN(nn.Module):
        """Dilated 1D-TCN over 60-bar raw normalized OHLCV+BTC sequence fused with tabular MLP."""
        def __init__(self, seq_channels: int, tab_dim: int):
            super().__init__()
            self.conv1 = nn.Sequential(
                nn.Conv1d(seq_channels, 32, kernel_size=3, padding=1, dilation=1),
                nn.BatchNorm1d(32),
                nn.GELU(),
                nn.Dropout(0.20),
            )
            self.conv2 = nn.Sequential(
                nn.Conv1d(32, 48, kernel_size=3, padding=2, dilation=2),
                nn.BatchNorm1d(48),
                nn.GELU(),
                nn.Dropout(0.25),
            )
            self.conv3 = nn.Sequential(
                nn.Conv1d(48, 64, kernel_size=3, padding=4, dilation=4),
                nn.BatchNorm1d(64),
                nn.GELU(),
                nn.Dropout(0.25),
            )
            self.tab_net = nn.Sequential(
                nn.Linear(tab_dim, 64),
                nn.LayerNorm(64),
                nn.GELU(),
                nn.Dropout(0.25),
                nn.Linear(64, 32),
                nn.GELU(),
            )
            # Global avg + max + last-step pooling -> 64*3 = 192 + 32 = 224
            self.head = nn.Sequential(
                nn.Linear(64 * 3 + 32, 64),
                nn.GELU(),
                nn.Dropout(0.25),
                nn.Linear(64, 2),  # [logit_profit, expected_bps_scaled]
            )

        def forward(self, x_seq, x_tab):
            h = self.conv1(x_seq)
            h = self.conv2(h)
            h = self.conv3(h)
            p_avg = h.mean(dim=-1)
            p_max = h.max(dim=-1).values
            p_last = h[:, :, -1]
            t = self.tab_net(x_tab)
            z = torch.cat([p_avg, p_max, p_last, t], dim=-1)
            return self.head(z)


def _train_tcn_gpu(
    X_seq_tr, X_tab_tr, y_bin_tr, y_reg_tr,
    X_seq_va, X_tab_va,
    X_seq_te, X_tab_te,
    epochs: int = 22, batch_size: int = 128, lr: float = 1e-3, seed: int = 42,
):
    """Train DualBranchTCN strictly inside `train` (last 18% of `train` used for early stopping ONLY)."""
    if not HAS_TORCH or epochs <= 0 or len(X_tab_tr) < 120:
        return (
            np.zeros(len(X_tab_tr), np.float64),
            np.zeros(len(X_tab_va), np.float64),
            np.zeros(len(X_tab_te), np.float64),
            "unavailable",
        )

    torch.manual_seed(seed)
    np.random.seed(seed)
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")

    n_tr = len(X_tab_tr)
    es_cut = int(n_tr * 0.82)
    # Chronological early-stopping split strictly inside `train`
    ds_fit = TensorDataset(
        torch.tensor(X_seq_tr[:es_cut], dtype=torch.float32),
        torch.tensor(X_tab_tr[:es_cut], dtype=torch.float32),
        torch.tensor(y_bin_tr[:es_cut], dtype=torch.float32),
        torch.tensor(y_reg_tr[:es_cut] / 100.0, dtype=torch.float32),
    )
    loader = DataLoader(ds_fit, batch_size=min(batch_size, max(16, es_cut // 4)), shuffle=True, drop_last=False)

    es_seq = torch.tensor(X_seq_tr[es_cut:], dtype=torch.float32, device=device)
    es_tab = torch.tensor(X_tab_tr[es_cut:], dtype=torch.float32, device=device)
    es_yb = torch.tensor(y_bin_tr[es_cut:], dtype=torch.float32, device=device)
    es_yr = torch.tensor(y_reg_tr[es_cut:] / 100.0, dtype=torch.float32, device=device)

    model = DualBranchTCN(X_seq_tr.shape[1], X_tab_tr.shape[1]).to(device)
    opt = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=2e-3)
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=epochs)
    bce = nn.BCEWithLogitsLoss()
    huber = nn.HuberLoss(delta=1.5)

    best_loss = float("inf")
    best_state = None
    for _ep in range(epochs):
        model.train()
        for b_seq, b_tab, b_yb, b_yr in loader:
            b_seq = b_seq.to(device)
            b_tab = b_tab.to(device)
            b_yb = b_yb.to(device)
            b_yr = b_yr.to(device)
            opt.zero_grad()
            out = model(b_seq, b_tab)
            loss = bce(out[:, 0], b_yb) + 0.5 * huber(out[:, 1], b_yr)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 2.0)
            opt.step()
        sched.step()

        model.eval()
        with torch.no_grad():
            eo = model(es_seq, es_tab)
            eloss = float((bce(eo[:, 0], es_yb) + 0.5 * huber(eo[:, 1], es_yr)).item())
            if eloss < best_loss:
                best_loss = eloss
                best_state = {k: v.detach().cpu().clone() for k, v in model.state_dict().items()}

    if best_state is not None:
        model.load_state_dict(best_state)
    model.eval()

    def predict(xs, xt):
        if len(xt) == 0:
            return np.zeros(0, np.float64)
        preds = []
        with torch.no_grad():
            for i in range(0, len(xt), 512):
                bs = torch.tensor(xs[i:i + 512], dtype=torch.float32, device=device)
                bt = torch.tensor(xt[i:i + 512], dtype=torch.float32, device=device)
                o = model(bs, bt)
                p = torch.sigmoid(o[:, 0]) + 0.35 * torch.tanh(o[:, 1])
                preds.append(p.cpu().numpy())
        return np.concatenate(preds).astype(np.float64)

    return (
        predict(X_seq_tr, X_tab_tr),
        predict(X_seq_va, X_tab_va),
        predict(X_seq_te, X_tab_te),
        str(device),
    )


def fit_pretrade_suite(
    X_pre: np.ndarray,
    X_seq: np.ndarray,
    y_net_bps: np.ndarray,
    split_id: np.ndarray,
    feature_names: list,
    ml_cfg: dict,
    log_fn=print,
) -> dict:
    """Fit Logistic, LightGBM (clf+reg), HistGBDT, PyTorch DualBranchTCN (GPU), and Ensemble on `train`."""
    seed = int(ml_cfg.get("seed", 42))
    m_tr = split_id == 0
    m_va = split_id == 1
    m_te = split_id == 2

    X_tr, X_va, X_te = X_pre[m_tr], X_pre[m_va], X_pre[m_te]
    S_tr, S_va, S_te = X_seq[m_tr], X_seq[m_va], X_seq[m_te]
    y_tr_c, y_va_c, y_te_c = y_net_bps[m_tr], y_net_bps[m_va], y_net_bps[m_te]
    y_tr_b = (y_tr_c > 0.0).astype(np.int32)
    y_va_b = (y_va_c > 0.0).astype(np.int32)
    y_te_b = (y_te_c > 0.0).astype(np.int32)
    # Clip extreme single-trade outliers strictly on train target for regression stability
    y_tr_reg = np.clip(y_tr_c, -600.0, 400.0)

    scaler = RobustScaler()
    X_tr_s = np.clip(scaler.fit_transform(X_tr), -8.0, 8.0).astype(np.float32)
    X_va_s = np.clip(scaler.transform(X_va), -8.0, 8.0).astype(np.float32)
    X_te_s = np.clip(scaler.transform(X_te), -8.0, 8.0).astype(np.float32)

    scores = {}
    diagnostics = {}
    top_features = []

    # 1. Logistic Regression (L2 regularized linear baseline)
    lr = LogisticRegression(C=0.15, max_iter=500, random_state=seed)
    lr.fit(X_tr_s, y_tr_b)
    scores["logistic"] = {
        "train": lr.predict_proba(X_tr_s)[:, 1],
        "val": lr.predict_proba(X_va_s)[:, 1],
        "test": lr.predict_proba(X_te_s)[:, 1],
    }

    # 2. LightGBM (Hybrid Classifier + Huber Expected-PnL Regressor)
    if HAS_LGBM:
        min_leaf = max(20, min(60, len(X_tr) // 35))
        clf = lgb.LGBMClassifier(
            n_estimators=220, learning_rate=0.03, max_depth=4, num_leaves=15,
            min_child_samples=min_leaf, subsample=0.8, subsample_freq=1,
            colsample_bytree=0.7, reg_alpha=1.0, reg_lambda=5.0,
            random_state=seed, verbose=-1, n_jobs=4,
        )
        clf.fit(X_tr, y_tr_b)
        reg = lgb.LGBMRegressor(
            objective="huber", alpha=150.0,
            n_estimators=220, learning_rate=0.03, max_depth=4, num_leaves=15,
            min_child_samples=min_leaf, subsample=0.8, subsample_freq=1,
            colsample_bytree=0.7, reg_alpha=1.0, reg_lambda=5.0,
            random_state=seed + 1, verbose=-1, n_jobs=4,
        )
        reg.fit(X_tr, y_tr_reg)

        def _comb(x):
            p = clf.predict_proba(x)[:, 1]
            r = np.tanh(reg.predict(x) / 100.0)
            return 0.5 * p + 0.5 * (0.5 + 0.5 * r)

        scores["lgbm"] = {"train": _comb(X_tr), "val": _comb(X_va), "test": _comb(X_te)}
        imp = clf.feature_importances_.astype(np.float64) + reg.feature_importances_.astype(np.float64)
        idx_imp = np.argsort(-imp)[:12]
        top_features = [{"feature": feature_names[i], "importance": int(imp[i])} for i in idx_imp]
    else:
        scores["lgbm"] = scores["logistic"]

    # 3. HistGradientBoostingClassifier (independent tree family)
    hgb = HistGradientBoostingClassifier(
        max_iter=180, learning_rate=0.03, max_depth=4,
        min_samples_leaf=max(20, min(50, len(X_tr) // 40)),
        l2_regularization=5.0, random_state=seed,
    )
    hgb.fit(X_tr, y_tr_b)
    scores["histgbdt"] = {
        "train": hgb.predict_proba(X_tr)[:, 1],
        "val": hgb.predict_proba(X_va)[:, 1],
        "test": hgb.predict_proba(X_te)[:, 1],
    }

    # 4. PyTorch DualBranchTCN on Colab T4 GPU
    t_tr, t_va, t_te, dev = _train_tcn_gpu(
        S_tr, X_tr_s, y_tr_b, y_tr_reg,
        S_va, X_va_s, S_te, X_te_s,
        epochs=int(ml_cfg.get("tcn_epochs", 22)),
        batch_size=int(ml_cfg.get("tcn_batch_size", 128)),
        lr=float(ml_cfg.get("tcn_lr", 1e-3)),
        seed=seed,
    )
    scores["tcn_1d_gpu"] = {"train": t_tr, "val": t_va, "test": t_te}

    # 5. Rank-Averaged Ensemble across all 4 diverse model families
    ens_parts = ["logistic", "lgbm", "histgbdt"]
    if dev != "unavailable":
        ens_parts.append("tcn_1d_gpu")
    scores["ensemble"] = {}
    for sp in ("train", "val", "test"):
        arrs = [_rank_norm(scores[m][sp]) for m in ens_parts]
        scores["ensemble"][sp] = np.mean(arrs, axis=0)

    # Diagnostics per model
    for mname, sc in scores.items():
        diagnostics[mname] = {
            "val_auc": _safe_auc(y_va_b, sc["val"]),
            "test_auc": _safe_auc(y_te_b, sc["test"]),
            "val_ic": _safe_ic(y_va_c, sc["val"]),
            "test_ic": _safe_ic(y_te_c, sc["test"]),
            "val_quintiles": _quintile_spread(y_va_c, sc["val"]),
            "test_quintiles": _quintile_spread(y_te_c, sc["test"]),
        }

    log_fn(
        f"  Pre-trade ML suite ({dev}): "
        + " | ".join(
            f"{m}: valAUC={diagnostics[m]['val_auc']:.3f}/teAUC={diagnostics[m]['test_auc']:.3f} "
            f"teIC={diagnostics[m]['test_ic']:+.3f} Q5-Q1={diagnostics[m]['test_quintiles']['q5_minus_q1_bps']:+.1f}bp"
            for m in ("logistic", "lgbm", "histgbdt", "tcn_1d_gpu", "ensemble")
        )
    )
    return {
        "scores": scores,
        "diagnostics": diagnostics,
        "top_features": top_features,
        "tcn_device": dev,
    }


def fit_postfill_knifecut_model(
    X_post: np.ndarray,
    v_hold: np.ndarray,
    v_cut1: np.ndarray,
    split_id: np.ndarray,
    feature_names: list,
    seed: int = 42,
) -> dict:
    """Fit post-fill classifier (features <= close[t]) predicting whether cutting at close[t+1] beats holding."""
    m_tr = split_id == 0
    m_va = split_id == 1
    m_te = split_id == 2
    y_cut = (v_cut1 > v_hold + 10.0).astype(np.int32)

    if y_cut[m_tr].sum() < 20 or (1 - y_cut[m_tr]).sum() < 20:
        z = lambda m: np.zeros(int(m.sum()), np.float64)
        return {"probs": {"train": z(m_tr), "val": z(m_va), "test": z(m_te)},
                "val_auc": 0.5, "test_auc": 0.5, "top_features": []}

    if HAS_LGBM:
        clf = lgb.LGBMClassifier(
            n_estimators=180, learning_rate=0.03, max_depth=4, num_leaves=15,
            min_child_samples=max(20, min(50, int(m_tr.sum()) // 35)),
            subsample=0.8, subsample_freq=1, colsample_bytree=0.7,
            reg_alpha=1.0, reg_lambda=5.0, random_state=seed + 7, verbose=-1, n_jobs=4,
        )
    else:
        clf = HistGradientBoostingClassifier(max_iter=150, max_depth=4, l2_regularization=5.0, random_state=seed + 7)
    clf.fit(X_post[m_tr], y_cut[m_tr])
    p_tr = clf.predict_proba(X_post[m_tr])[:, 1]
    p_va = clf.predict_proba(X_post[m_va])[:, 1]
    p_te = clf.predict_proba(X_post[m_te])[:, 1]
    top_f = []
    if hasattr(clf, "feature_importances_"):
        imp = clf.feature_importances_
        for i in np.argsort(-imp)[:8]:
            top_f.append({"feature": feature_names[i], "importance": int(imp[i])})
    return {
        "probs": {"train": p_tr, "val": p_va, "test": p_te},
        "val_auc": _safe_auc(y_cut[m_va], p_va),
        "test_auc": _safe_auc(y_cut[m_te], p_te),
        "top_features": top_f,
    }
