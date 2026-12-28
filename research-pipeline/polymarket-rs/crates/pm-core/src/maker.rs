//! Clean-room Polymarket Maker fill probability, latency, and adverse-selection calibrator.
//! Zero Java, ClickHouse, Redpanda, or LGPL dependencies; pure zero-panic Rust.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::canonical::{format_signed_decimal, round_to, sha256_canonical_value, utc_now_iso};
use crate::metrics::ObservationDomain;
use crate::types::{CoreError, ExecutionAirgap, PerformanceMetrics, TradeDirection};

pub const MAKER_SCHEMA_VERSION: &str = "monday.polymarket_maker_fill_calibration.v1";
const FEATURE_NAMES: [&str; 5] = [
    "intercept", "price_extremeness_abs_p_minus_0.5", "log1p_queue_depth_usd",
    "log1p_time_to_expiry_sec", "ticks_from_touch",
];
const PRICE_BUCKETS: [(&str, f64, f64); 5] = [
    ("extreme_low_0.00_0.10", 0.0, 0.10), ("low_0.10_0.30", 0.10, 0.30),
    ("mid_0.30_0.70", 0.30, 0.70), ("high_0.70_0.90", 0.70, 0.90), ("extreme_high_0.90_1.00", 0.90, 1.00),
];
const QUEUE_BUCKETS: [(&str, f64, Option<f64>); 4] = [
    ("shallow_<=500usd", 0.0, Some(500.0)), ("medium_500_2500usd", 500.0, Some(2500.0)),
    ("deep_2500_10000usd", 2500.0, Some(10000.0)), ("very_deep_>10000usd", 10000.0, None),
];
const TTE_BUCKETS: [(&str, f64, Option<f64>); 5] = [
    ("<=60s", 0.0, Some(60.0)), ("60s-300s", 60.0, Some(300.0)),
    ("300s-1800s", 300.0, Some(1800.0)), ("1800s-86400s", 1800.0, Some(86400.0)), (">86400s", 86400.0, None),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TelemetryEnvironment { Shadow, Paper, LiveSmall, Live }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MakerQuoteRecord {
    pub price: f64,
    pub side: TradeDirection,
    #[serde(default)] pub queue_depth_usd: f64,
    #[serde(default = "default_tte_sec")] pub time_to_expiry_sec: f64,
    pub filled: bool,
    #[serde(default)] pub fill_latency_ms: Option<f64>,
    #[serde(default)] pub active_duration_ms: Option<f64>,
    #[serde(default)] pub ticks_from_touch: f64,
    #[serde(default)] pub half_spread_bps: Option<f64>,
    #[serde(default)] pub mid_at_quote: Option<f64>,
    #[serde(default = "default_size_usd")] pub size_usd: f64,
    #[serde(default)] pub post_mids: BTreeMap<String, f64>,
    #[serde(default)] pub settlement_price: Option<f64>,
    #[serde(default)] pub cancel_race_fill: bool,
    #[serde(default)] pub timestamp: Option<String>,
}

fn default_tte_sec() -> f64 { 3600.0 }
fn default_size_usd() -> f64 { 100.0 }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MakerCalibrationConfig {
    pub prior_strength: f64,
    pub l2_reg: f64,
    pub min_filled_samples: usize,
    pub min_fill_probability: f64,
    pub min_net_maker_edge_bps: f64,
    pub max_toxic_fill_rate: f64,
    pub primary_horizon: String,
    pub calibrated_at: Option<String>,
}

impl Default for MakerCalibrationConfig {
    fn default() -> Self {
        Self {
            prior_strength: 5.0, l2_reg: 1.0, min_filled_samples: 20, min_fill_probability: 0.05,
            min_net_maker_edge_bps: 0.0, max_toxic_fill_rate: 0.65,
            primary_horizon: "60s".to_string(), calibrated_at: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BucketFillStats {
    pub quote_count: usize,
    pub filled_count: usize,
    pub raw_fill_prob: f64,
    pub shrunk_fill_prob: f64,
    pub fill_hazard_per_sec: f64,
    pub implied_censored_latency_ms: Option<f64>,
    pub mean_fill_latency_ms: Option<f64>,
    pub median_fill_latency_ms: Option<f64>,
    pub p90_fill_latency_ms: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OverallFillStats {
    #[serde(flatten)] pub bucket: BucketFillStats,
    pub mean_half_spread_bps: f64,
    pub cancel_race_fill_count: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LogisticFillModel {
    pub feature_names: Vec<String>,
    pub coefficients: BTreeMap<String, f64>,
    pub l2_regularization: f64,
    pub converged: bool,
    pub in_sample_brier: f64,
    pub in_sample_log_loss: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HorizonMarkoutStats {
    pub sample_count: usize,
    pub mean_markout_bps: f64,
    pub volume_weighted_markout_bps: f64,
    pub mean_markout_on_capital_bps: f64,
    pub median_markout_bps: Option<f64>,
    pub p10_markout_bps: Option<f64>,
    pub p90_markout_bps: Option<f64>,
    pub toxic_fill_rate: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdverseSelectionMarkouts {
    pub filled_sample_count: usize,
    pub by_horizon: BTreeMap<String, HorizonMarkoutStats>,
    pub settlement: Option<HorizonMarkoutStats>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdverseSelectionGate {
    pub passed: bool,
    pub verdict: String,
    pub primary_horizon: String,
    pub primary_markout_sample_count: usize,
    pub net_expected_maker_edge_bps: f64,
    pub adverse_selection_cost_bps: f64,
    pub primary_toxic_fill_rate: f64,
    pub recommended_toxicity_guard_mode: String,
    pub failed_checks: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MakerCalibrationResult {
    pub schema_version: String,
    pub calibrated_at: String,
    pub window_from: String,
    pub window_to: String,
    pub executable: bool,
    pub overall: OverallFillStats,
    pub logistic_model: LogisticFillModel,
    pub by_price_bucket: BTreeMap<String, BucketFillStats>,
    pub by_queue_depth_bucket: BTreeMap<String, BucketFillStats>,
    pub by_time_to_expiry_bucket: BTreeMap<String, BucketFillStats>,
    pub stratified_cells: BTreeMap<String, BucketFillStats>,
    pub adverse_selection_markouts: AdverseSelectionMarkouts,
    pub adverse_selection_gate: AdverseSelectionGate,
    pub evidence_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColdBackflowMeta {
    pub mandate_id: String,
    pub decision_id: Option<String>,
    pub market_id: Option<String>,
    pub portfolio_id: Option<String>,
    pub environment: TelemetryEnvironment,
    pub source_system: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MakerColdBackflowArtifact {
    pub schema_version: String,
    pub evidence_digest: String,
    pub executable: bool,
    pub calibration: MakerCalibrationResult,
    pub execution_telemetry: Value,
    pub decision_observation: Option<Value>,
}

struct NormQuote<'a> {
    price: f64, side: TradeDirection, sign: f64, queue: f64, tte: f64, filled: bool,
    lat_ms: Option<f64>, active_ms: f64, ticks: f64, half_sp_bps: f64, size_usd: f64,
    post_mids: &'a BTreeMap<String, f64>, settle: Option<f64>, cancel_race: bool, ts: Option<&'a str>,
}

fn inv(code: &'static str, msg: impl Into<String>) -> CoreError { CoreError::InvalidInput { code, message: msg.into() } }
fn sigmoid(z: f64) -> f64 { if z >= 0.0 { 1.0 / (1.0 + (-z.min(60.0)).exp()) } else { let e = z.max(-60.0).exp(); e / (1.0 + e) } }
fn feat(p: f64, q: f64, tte: f64, ticks: f64) -> [f64; 5] { [1.0, (p - 0.5).abs(), q.max(0.0).ln_1p(), tte.max(0.0).ln_1p(), ticks.max(0.0)] }

fn bucket_price(p: f64) -> &'static str {
    for &(lbl, lo, hi) in &PRICE_BUCKETS { if (hi >= 1.0 && p >= lo && p <= hi) || (p >= lo && p < hi) { return lbl; } }
    "extreme_high_0.90_1.00"
}
fn bucket_range(v: f64, bs: &[(&'static str, f64, Option<f64>)]) -> &'static str {
    for &(lbl, lo, hi) in bs {
        match hi { None if v > lo => return lbl, Some(u) if lo == 0.0 && v <= u => return lbl, Some(u) if v > lo && v <= u => return lbl, _ => {} }
    }
    bs.last().map_or("unknown", |b| b.0)
}
fn quantile(sorted: &[f64], q: f64) -> Option<f64> {
    if sorted.is_empty() { return None; }
    if sorted.len() == 1 { return Some(sorted[0]); }
    let pos = q * ((sorted.len() - 1) as f64);
    let (lo, hi) = (pos.floor() as usize, (pos.floor() as usize + 1).min(sorted.len() - 1));
    Some(sorted[lo] + (pos - (lo as f64)) * (sorted[hi] - sorted[lo]))
}

fn solve_5x5(mut mat: [[f64; 6]; 5]) -> Option<[f64; 5]> {
    for col in 0..5 {
        let mut piv = col;
        for r in (col + 1)..5 { if mat[r][col].abs() > mat[piv][col].abs() { piv = r; } }
        if mat[piv][col].abs() < 1e-12 { return None; }
        mat.swap(col, piv);
        let pv = mat[col][col];
        for v in &mut mat[col][col..6] { *v /= pv; }
        for r in 0..5 {
            if r == col { continue; }
            let f = mat[r][col];
            if f != 0.0 { for j in col..6 { mat[r][j] -= f * mat[col][j]; } }
        }
    }
    Some([mat[0][5], mat[1][5], mat[2][5], mat[3][5], mat[4][5]])
}

fn normalize_quotes(quotes: &[MakerQuoteRecord]) -> Result<Vec<NormQuote<'_>>, CoreError> {
    if quotes.is_empty() { return Err(inv("empty_quotes", "quotes must be non-empty")); }
    let mut out = Vec::with_capacity(quotes.len());
    for q in quotes {
        if !q.price.is_finite() || q.price <= 0.0 || q.price >= 1.0 { return Err(inv("invalid_quote_price", "price must be in (0, 1)")); }
        if !q.queue_depth_usd.is_finite() || q.queue_depth_usd < 0.0 || !q.time_to_expiry_sec.is_finite() || q.time_to_expiry_sec < 0.0 { return Err(inv("invalid_quote_bounds", "queue_depth_usd and time_to_expiry_sec must be >= 0")); }
        if !q.size_usd.is_finite() || q.size_usd <= 0.0 { return Err(inv("invalid_quote_size", "size_usd must be > 0")); }
        if let Some(l) = q.fill_latency_ms { if !l.is_finite() || l < 0.0 { return Err(inv("invalid_latency", "fill_latency_ms must be >= 0")); } }
        if let Some(sp) = q.settlement_price { if !sp.is_finite() || !(0.0..=1.0).contains(&sp) { return Err(inv("invalid_settlement_price", "settlement_price must be in [0, 1]")); } }
        let sign = match q.side { TradeDirection::Buy => 1.0, TradeDirection::Sell => -1.0 };
        let half_sp = match (q.half_spread_bps, q.mid_at_quote) {
            (Some(hs), _) if hs.is_finite() => hs,
            (None, Some(mid)) if mid.is_finite() => sign * (mid - q.price) * 10_000.0,
            _ => 0.0,
        };
        let active_ms = q.active_duration_ms.or(q.fill_latency_ms).unwrap_or(60_000.0);
        if !active_ms.is_finite() || active_ms < 0.0 { return Err(inv("invalid_active_duration", "active_duration_ms must be >= 0")); }
        out.push(NormQuote {
            price: q.price, side: q.side, sign, queue: q.queue_depth_usd, tte: q.time_to_expiry_sec,
            filled: q.filled, lat_ms: q.fill_latency_ms, active_ms, ticks: q.ticks_from_touch,
            half_sp_bps: half_sp, size_usd: q.size_usd, post_mids: &q.post_mids,
            settle: q.settlement_price, cancel_race: q.cancel_race_fill, ts: q.timestamp.as_deref(),
        });
    }
    Ok(out)
}

fn fit_logistic(quotes: &[NormQuote<'_>], l2_reg: f64) -> LogisticFillModel {
    let n = quotes.len() as f64;
    let p_bar = (quotes.iter().filter(|q| q.filled).count() as f64 / n).clamp(1e-4, 1.0 - 1e-4);
    let mut w = [(p_bar / (1.0 - p_bar)).ln(), 0.0, 0.0, 0.0, 0.0];
    let mut converged = false;
    for _ in 0..40 {
        let mut mat = [[0.0; 6]; 5];
        for q in quotes {
            let x = feat(q.price, q.queue, q.tte, q.ticks);
            let y = if q.filled { 1.0 } else { 0.0 };
            let p = sigmoid(w.iter().zip(&x).map(|(a, b)| a * b).sum());
            let (diff, wt) = (p - y, (p * (1.0 - p)).max(1e-6));
            for j in 0..5 { mat[j][5] += diff * x[j]; let xw = wt * x[j]; for k in 0..5 { mat[j][k] += xw * x[k]; } }
        }
        mat[0][0] += 1e-6;
        for j in 1..5 { mat[j][5] += l2_reg * w[j]; mat[j][j] += l2_reg; }
        let Some(step) = solve_5x5(mat) else { break };
        let ms = step.iter().map(|s| s.abs()).fold(0.0_f64, f64::max);
        let sc = if ms > 5.0 { 5.0 / ms } else { 1.0 };
        for j in 0..5 { w[j] -= sc * step[j]; }
        if ms < 1e-6 { converged = true; break; }
    }
    let (mut bs, mut ll) = (0.0, 0.0);
    for q in quotes {
        let x = feat(q.price, q.queue, q.tte, q.ticks);
        let y = if q.filled { 1.0 } else { 0.0 };
        let p = sigmoid(w.iter().zip(&x).map(|(a, b)| a * b).sum());
        let pc = p.clamp(1e-12, 1.0 - 1e-12);
        bs += (p - y).powi(2); ll += -(y * pc.ln() + (1.0 - y) * (1.0 - pc).ln());
    }
    LogisticFillModel {
        feature_names: FEATURE_NAMES.iter().map(|s| (*s).to_string()).collect(),
        coefficients: FEATURE_NAMES.iter().zip(&w).map(|(&nm, &v)| (nm.to_string(), v)).collect(),
        l2_regularization: l2_reg, converged, in_sample_brier: bs / n, in_sample_log_loss: ll / n,
    }
}

fn summarize_bucket(rows: &[&NormQuote<'_>], global_rate: f64, prior: f64) -> BucketFillStats {
    let (n, k) = (rows.len(), rows.iter().filter(|r| r.filled).count());
    let (nf, kf) = (n as f64, k as f64);
    let mut lats: Vec<f64> = rows.iter().filter(|r| r.filled).filter_map(|r| r.lat_ms).collect();
    lats.sort_by(f64::total_cmp);
    let act_s: f64 = rows.iter().map(|r| r.active_ms.max(1.0) / 1000.0).sum();
    let haz = if act_s > 0.0 { kf / act_s } else { 0.0 };
    BucketFillStats {
        quote_count: n, filled_count: k,
        raw_fill_prob: if n > 0 { kf / nf } else { 0.0 },
        shrunk_fill_prob: if nf + prior > 0.0 { (kf + prior * global_rate) / (nf + prior) } else { 0.0 },
        fill_hazard_per_sec: haz,
        implied_censored_latency_ms: (haz > 0.0).then_some(1000.0 / haz),
        mean_fill_latency_ms: (!lats.is_empty()).then_some(lats.iter().sum::<f64>() / (lats.len().max(1) as f64)),
        median_fill_latency_ms: quantile(&lats, 0.50), p90_fill_latency_ms: quantile(&lats, 0.90),
    }
}

fn summarize_markouts(samples: &[(f64, f64, f64)]) -> Option<HorizonMarkoutStats> {
    if samples.is_empty() { return None; }
    let n = samples.len() as f64;
    let mut vs: Vec<f64> = samples.iter().map(|s| s.0).collect();
    vs.sort_by(f64::total_cmp);
    let tw: f64 = samples.iter().map(|s| s.2).sum();
    Some(HorizonMarkoutStats {
        sample_count: samples.len(), mean_markout_bps: vs.iter().sum::<f64>() / n,
        volume_weighted_markout_bps: samples.iter().map(|s| s.0 * s.2).sum::<f64>() / tw,
        mean_markout_on_capital_bps: samples.iter().map(|s| s.1).sum::<f64>() / n,
        median_markout_bps: quantile(&vs, 0.50), p10_markout_bps: quantile(&vs, 0.10), p90_markout_bps: quantile(&vs, 0.90),
        toxic_fill_rate: (samples.iter().filter(|s| s.0 < 0.0).count() as f64) / n,
    })
}

fn markout_sample(q: &NormQuote<'_>, ref_p: f64) -> (f64, f64, f64) {
    let delta = q.sign * (ref_p - q.price);
    let cap = match q.side { TradeDirection::Buy => q.price, TradeDirection::Sell => 1.0 - q.price };
    (delta * 10_000.0, (delta / cap.max(1e-6)) * 10_000.0, q.size_usd)
}

/// Computes post-fill adverse-selection markouts (`+5s/+15s/+60s/+300s`, `0s..16s`, and `settlement`).
pub fn compute_adverse_selection_markouts(quotes: &[MakerQuoteRecord]) -> Result<AdverseSelectionMarkouts, CoreError> {
    let norm = normalize_quotes(quotes)?;
    let filled: Vec<&NormQuote<'_>> = norm.iter().filter(|q| q.filled).collect();
    Ok(compute_markouts_inner(&filled))
}

fn compute_markouts_inner(filled: &[&NormQuote<'_>]) -> AdverseSelectionMarkouts {
    let mut by_h = BTreeMap::new();
    for key in ["0s", "1s", "2s", "4s", "5s", "8s", "15s", "16s", "60s", "300s"] {
        let samples: Vec<_> = filled.iter().filter_map(|q| {
            let &rp = q.post_mids.get(key)?;
            (0.0..=1.0).contains(&rp).then_some(markout_sample(q, rp))
        }).collect();
        if let Some(st) = summarize_markouts(&samples) { by_h.insert(key.to_string(), st); }
    }
    let set_s: Vec<_> = filled.iter().filter_map(|q| q.settle.map(|sp| markout_sample(q, sp))).collect();
    AdverseSelectionMarkouts { filled_sample_count: filled.len(), by_horizon: by_h, settlement: summarize_markouts(&set_s) }
}

/// Enforces MondayV3's zero-fee Maker adverse-selection gate (including per-horizon sample count floor).
pub fn evaluate_maker_adverse_selection_gate(
    overall_fill_prob: f64,
    filled_count: usize,
    mean_half_spread_bps: f64,
    markouts: &AdverseSelectionMarkouts,
    config: &MakerCalibrationConfig,
) -> AdverseSelectionGate {
    let mut failed = Vec::new();
    if filled_count < config.min_filled_samples { failed.push(format!("insufficient_filled_samples:{filled_count}<{}", config.min_filled_samples)); }
    if overall_fill_prob < config.min_fill_probability { failed.push(format!("low_fill_probability:{overall_fill_prob:.4}<{:.4}", config.min_fill_probability)); }

    let mut cands: Vec<(&str, &HorizonMarkoutStats)> = Vec::new();
    for hk in [config.primary_horizon.as_str(), "60s", "300s", "15s", "5s", "16s"] {
        if !cands.iter().any(|(k, _)| *k == hk) { if let Some(st) = markouts.by_horizon.get(hk) { cands.push((hk, st)); } }
    }
    if let Some(ref st) = markouts.settlement { cands.push(("settlement", st)); }
    let chosen = cands.iter().copied().find(|(_, st)| st.sample_count >= config.min_filled_samples).or_else(|| cands.first().copied());

    let (used_h, p_cnt, net_edge, adv_cost, toxic_rate) = match chosen {
        None => { failed.push("missing_post_fill_markout_evidence".to_string()); (config.primary_horizon.as_str(), 0, 0.0, 0.0, 1.0) }
        Some((hk, st)) => {
            if st.sample_count < config.min_filled_samples { failed.push(format!("insufficient_markout_samples_{hk}:{}<{}", st.sample_count, config.min_filled_samples)); }
            let edge = st.volume_weighted_markout_bps;
            let cost = (mean_half_spread_bps - edge).max(0.0);
            if edge < config.min_net_maker_edge_bps { failed.push(format!("negative_maker_markout_{hk}:{edge:.2}bps<{:.2}bps", config.min_net_maker_edge_bps)); }
            if st.toxic_fill_rate > config.max_toxic_fill_rate { failed.push(format!("high_toxic_fill_rate_{hk}:{:.4}>{:.4}", st.toxic_fill_rate, config.max_toxic_fill_rate)); }
            if let Some(ref s) = markouts.settlement {
                if s.sample_count >= config.min_filled_samples && s.volume_weighted_markout_bps < config.min_net_maker_edge_bps {
                    failed.push(format!("negative_settlement_markout:{:.2}bps", s.volume_weighted_markout_bps));
                }
            }
            (hk, st.sample_count, edge, cost, st.toxic_fill_rate)
        }
    };
    let passed = failed.is_empty();
    let (verdict, guard_mode) = if passed { ("pass", if adv_cost > 25.0 { "widen_spread" } else { "off" }) }
        else if failed.iter().any(|c| c.starts_with("insufficient_") || c.starts_with("missing_")) { ("reject_insufficient_samples", "halt_mandate") }
        else if failed.iter().any(|c| c.starts_with("negative_") || c.starts_with("high_toxic_")) { ("reject_adverse_selection", if net_edge > -50.0 { "pull_quotes" } else { "halt_mandate" }) }
        else { ("reject_low_fill_rate", "widen_spread") };
    AdverseSelectionGate {
        passed, verdict: verdict.to_string(), primary_horizon: used_h.to_string(),
        primary_markout_sample_count: p_cnt, net_expected_maker_edge_bps: net_edge,
        adverse_selection_cost_bps: adv_cost, primary_toxic_fill_rate: toxic_rate,
        recommended_toxicity_guard_mode: guard_mode.to_string(), failed_checks: failed,
    }
}

/// Calibrates Maker fill probability, latency, and adverse-selection gate.
pub fn calibrate_maker_fill_model(quotes: &[MakerQuoteRecord], config: &MakerCalibrationConfig) -> Result<MakerCalibrationResult, CoreError> {
    let norm = normalize_quotes(quotes)?;
    let (refs, filled): (Vec<_>, Vec<_>) = (norm.iter().collect(), norm.iter().filter(|q| q.filled).collect());
    let g_rate = (filled.len() as f64) / (norm.len() as f64);
    let overall_b = summarize_bucket(&refs, g_rate, 0.0);
    let mut bp: BTreeMap<&str, Vec<&NormQuote<'_>>> = BTreeMap::new();
    let mut bq: BTreeMap<&str, Vec<&NormQuote<'_>>> = BTreeMap::new();
    let mut bt: BTreeMap<&str, Vec<&NormQuote<'_>>> = BTreeMap::new();
    let mut cells: BTreeMap<String, Vec<&NormQuote<'_>>> = BTreeMap::new();
    for q in &norm {
        let (p, qb, t) = (bucket_price(q.price), bucket_range(q.queue, &QUEUE_BUCKETS), bucket_range(q.tte, &TTE_BUCKETS));
        bp.entry(p).or_default().push(q); bq.entry(qb).or_default().push(q); bt.entry(t).or_default().push(q);
        cells.entry(format!("{p}|{qb}|{t}")).or_default().push(q);
    }
    let to_map = |m: BTreeMap<&str, Vec<&NormQuote<'_>>>| m.into_iter().map(|(k, v)| (k.to_string(), summarize_bucket(&v, g_rate, config.prior_strength))).collect();
    let (by_p, by_q, by_t) = (to_map(bp), to_map(bq), to_map(bt));
    let strat: BTreeMap<String, BucketFillStats> = cells.into_iter().map(|(k, v)| (k, summarize_bucket(&v, g_rate, config.prior_strength))).collect();
    let logistic = fit_logistic(&norm, config.l2_reg);
    let mean_hs = if filled.is_empty() { 0.0 } else { filled.iter().map(|q| q.half_sp_bps).sum::<f64>() / (filled.len() as f64) };
    let markouts = compute_markouts_inner(&filled);
    let gate = evaluate_maker_adverse_selection_gate(g_rate, filled.len(), mean_hs, &markouts, config);
    let mut ts_list: Vec<&str> = norm.iter().filter_map(|q| q.ts).collect();
    ts_list.sort_unstable();
    let cal_at = config.calibrated_at.as_deref().map_or_else(utc_now_iso, str::to_string);
    let (w_from, w_to) = (ts_list.first().map_or_else(|| cal_at.to_string(), |s| (*s).to_string()), ts_list.last().map_or_else(|| cal_at.to_string(), |s| (*s).to_string()));
    let overall = OverallFillStats { bucket: overall_b, mean_half_spread_bps: mean_hs, cancel_race_fill_count: filled.iter().filter(|q| q.cancel_race).count() };
    let digest = sha256_canonical_value(&json!({
        "schemaVersion": MAKER_SCHEMA_VERSION, "calibratedAt": &cal_at, "windowFrom": &w_from, "windowTo": &w_to,
        "executable": false, "overall": &overall, "logisticModel": &logistic, "byPriceBucket": &by_p,
        "byQueueDepthBucket": &by_q, "byTimeToExpiryBucket": &by_t, "stratifiedCells": &strat,
        "adverseSelectionMarkouts": &markouts, "adverseSelectionGate": &gate,
    }));
    Ok(MakerCalibrationResult {
        schema_version: MAKER_SCHEMA_VERSION.to_string(), calibrated_at: cal_at, window_from: w_from, window_to: w_to,
        executable: false, overall, logistic_model: logistic, by_price_bucket: by_p, by_queue_depth_bucket: by_q,
        by_time_to_expiry_bucket: by_t, stratified_cells: strat, adverse_selection_markouts: markouts,
        adverse_selection_gate: gate, evidence_digest: digest,
    })
}

/// Predicts Maker fill probability from the calibrated logistic model.
pub fn predict_fill_probability(cal: &MakerCalibrationResult, price: f64, queue_depth_usd: f64, time_to_expiry_sec: f64, ticks_from_touch: f64) -> Result<f64, CoreError> {
    if !price.is_finite() || price <= 0.0 || price >= 1.0 { return Err(inv("invalid_price", "price must be in (0, 1)")); }
    let z: f64 = FEATURE_NAMES.iter().zip(feat(price, queue_depth_usd, time_to_expiry_sec, ticks_from_touch))
        .map(|(nm, v)| cal.logistic_model.coefficients.get(*nm).copied().unwrap_or(0.0) * v).sum();
    Ok(sigmoid(z))
}

/// Predicts expected Maker fill latency (ms) using stratified cell -> queue bucket -> global fallback.
pub fn predict_expected_latency_ms(cal: &MakerCalibrationResult, price: f64, queue_depth_usd: f64, time_to_expiry_sec: f64) -> Option<f64> {
    let (pb, qb, tb) = (bucket_price(price), bucket_range(queue_depth_usd, &QUEUE_BUCKETS), bucket_range(time_to_expiry_sec, &TTE_BUCKETS));
    if let Some(c) = cal.stratified_cells.get(&format!("{pb}|{qb}|{tb}")) { if c.filled_count >= 3 && c.mean_fill_latency_ms.is_some() { return c.mean_fill_latency_ms; } }
    if let Some(q) = cal.by_queue_depth_bucket.get(qb) { if q.mean_fill_latency_ms.is_some() { return q.mean_fill_latency_ms; } }
    cal.overall.bucket.mean_fill_latency_ms
}

/// Emits MondayV3 cold-backflow JSON compatible with `ExecutionTelemetry` and `DecisionObservation`.
pub fn build_cold_backflow_artifact(cal: &MakerCalibrationResult, meta: &ColdBackflowMeta, airgap: ExecutionAirgap) -> Result<MakerColdBackflowArtifact, CoreError> {
    airgap.assert_non_executable()?;
    if meta.mandate_id.trim().is_empty() { return Err(inv("missing_mandate_id", "mandate_id is required")); }
    let (by_h, gate, ov, d) = (&cal.adverse_selection_markouts.by_horizon, &cal.adverse_selection_gate, &cal.overall, &cal.evidence_digest);
    let mut mp = serde_json::Map::new();
    mp.insert("sampleCount".into(), json!(cal.adverse_selection_markouts.filled_sample_count));
    if let Some(st) = by_h.get("0s") { mp.insert("markout0sBps".into(), json!(format_signed_decimal(st.volume_weighted_markout_bps, 4)?)); }
    else if ov.bucket.filled_count > 0 { mp.insert("markout0sBps".into(), json!(format_signed_decimal(ov.mean_half_spread_bps, 4)?)); }
    for (ek, fnm, fb) in [("1s", "markout1sBps", None), ("2s", "markout2sBps", None), ("4s", "markout4sBps", Some("5s")), ("8s", "markout8sBps", None), ("16s", "markout16sBps", Some("15s"))] {
        if let Some(st) = by_h.get(ek).or_else(|| fb.and_then(|k| by_h.get(k))) {
            mp.insert(fnm.into(), json!(format_signed_decimal(st.volume_weighted_markout_bps, 4)?));
        }
    }
    let perf = PerformanceMetrics {
        net_return_bps: Some(round_to(gate.net_expected_maker_edge_bps, 4)), gross_return_bps: Some(round_to(ov.mean_half_spread_bps, 4)),
        gross_accounting_basis: "pre_all_costs".to_string(), realized_slippage_bps: Some(round_to(gate.adverse_selection_cost_bps, 4)),
        sharpe: None, win_rate: Some(round_to((1.0 - gate.primary_toxic_fill_rate).clamp(0.0, 1.0), 6)),
        trade_count: ov.bucket.filled_count as u64, mean_net_bps: Some(round_to(gate.net_expected_maker_edge_bps, 4)),
        net_pnl: None, quote_asset: None,
    };
    let tid = format!("gov:telem:pm-maker-{}", &d[..12]);
    let telemetry = json!({
        "telemetryId": &tid, "mandateRef": &meta.mandate_id, "portfolioRef": &meta.portfolio_id, "marketRef": &meta.market_id,
        "environment": meta.environment, "windowFrom": &cal.window_from, "windowTo": &cal.window_to,
        "performance": &perf, "markouts": Value::Object(mp),
        "selectivity": {
            "evaluatedArmedSignals": ov.bucket.quote_count, "submittedOrders": ov.bucket.quote_count,
            "filledOrders": ov.bucket.filled_count, "missedDeepWicksCount": 0,
            "cancelRaceFillCount": ov.cancel_race_fill_count, "legRecoveryTriggers": 0, "bundleRevertCount": 0,
            "fillSelectivityGapBps": round_to(-gate.adverse_selection_cost_bps, 4),
        },
        "knownAt": &cal.calibrated_at, "sourceSystem": &meta.source_system, "evidenceDigest": d,
        "polymarketMakerMarkouts": &cal.adverse_selection_markouts, "adverseSelectionGate": gate, "executable": false,
    });
    let obs = meta.decision_id.as_ref().map(|did| {
        let domain = match meta.environment { TelemetryEnvironment::LiveSmall | TelemetryEnvironment::Live => ObservationDomain::TradingPnl, _ => ObservationDomain::ResearchEvaluation };
        let mut om = serde_json::Map::new();
        om.insert("quoteCount".into(), json!(ov.bucket.quote_count));
        om.insert("filledCount".into(), json!(ov.bucket.filled_count));
        om.insert("fillProbability".into(), json!(round_to(ov.bucket.raw_fill_prob, 6)));
        om.insert("meanFillLatencyMs".into(), json!(ov.bucket.mean_fill_latency_ms));
        om.insert("netExpectedMakerEdgeBps".into(), json!(round_to(gate.net_expected_maker_edge_bps, 4)));
        om.insert("adverseSelectionCostBps".into(), json!(round_to(gate.adverse_selection_cost_bps, 4)));
        om.insert("adverseSelectionGatePassed".into(), json!(gate.passed));
        om.insert("adverseSelectionVerdict".into(), json!(&gate.verdict));
        om.insert("recommendedToxicityGuardMode".into(), json!(&gate.recommended_toxicity_guard_mode));
        for hk in ["5s", "15s", "60s", "300s"] { if let Some(st) = by_h.get(hk) { om.insert(format!("markout_{hk}_bps"), json!(round_to(st.volume_weighted_markout_bps, 4))); } }
        if let Some(ref s) = cal.adverse_selection_markouts.settlement { om.insert("markout_settlement_bps".into(), json!(round_to(s.volume_weighted_markout_bps, 4))); }
        json!({
            "id": format!("gov:obs:pm-maker-{}", &d[..12]), "decisionId": did, "mandateRef": &meta.mandate_id,
            "telemetryRef": &tid, "observationDomain": domain, "observedAt": &cal.calibrated_at,
            "evidence": format!("Polymarket maker calibration ({}/{} fills): gate={}, net_edge={:+.2}bps, adverse_cost={:.2}bps.", ov.bucket.filled_count, ov.bucket.quote_count, gate.verdict, gate.net_expected_maker_edge_bps, gate.adverse_selection_cost_bps),
            "metrics": Value::Object(om), "sourceSystem": &meta.source_system, "evidenceDigest": d, "executable": false,
        })
    });
    Ok(MakerColdBackflowArtifact {
        schema_version: MAKER_SCHEMA_VERSION.to_string(), evidence_digest: d.to_string(), executable: false,
        calibration: cal.clone(), execution_telemetry: telemetry, decision_observation: obs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    enum QuoteRegime { Healthy, Toxic, SparseMarkout, AllFilled }

    fn build_quotes(regime: QuoteRegime) -> Vec<MakerQuoteRecord> {
        (0..60_usize).map(|i| {
            let shallow = i % 2 == 0;
            let (qd, tte, px) = (if shallow { 200.0_f64 } else { 8000.0 }, if i % 3 == 0 { 120.0 } else { 2400.0 }, if i % 4 != 0 { 0.50 } else { 0.20 });
            let side = if shallow { TradeDirection::Buy } else { TradeDirection::Sell };
            let filled = matches!(regime, QuoteRegime::AllFilled) || shallow || i % 5 == 0;
            let lat = if shallow { 1500.0 + (i as f64) * 25.0 } else { 14000.0 + (i as f64) * 50.0 };
            let sign: f64 = match side { TradeDirection::Buy => 1.0, TradeDirection::Sell => -1.0 };
            let toxic = matches!(regime, QuoteRegime::Toxic);
            let mut post_mids = BTreeMap::new();
            let inc = !matches!(regime, QuoteRegime::SparseMarkout) || i < 4;
            if inc {
                for (k, td, hd) in [("5s", -0.008_f64, 0.004_f64), ("15s", -0.014, 0.006), ("60s", -0.025, 0.010), ("300s", -0.035, 0.012)] {
                    post_mids.insert(k.into(), (px + sign * if toxic { td } else { hd }).clamp(0.01, 0.99));
                }
            }
            let settle = inc.then_some(if toxic && i % 5 != 0 { match side { TradeDirection::Buy => 0.0, TradeDirection::Sell => 1.0 } } else { match side { TradeDirection::Buy => 1.0, TradeDirection::Sell => 0.0 } });
            MakerQuoteRecord {
                price: px, side, queue_depth_usd: qd, time_to_expiry_sec: tte, filled,
                fill_latency_ms: filled.then_some(lat), active_duration_ms: Some(if filled { lat } else { 30_000.0 }),
                ticks_from_touch: 0.0, half_spread_bps: Some(40.0), mid_at_quote: None, size_usd: 100.0,
                post_mids, settlement_price: settle, cancel_race_fill: false, timestamp: Some(format!("2026-12-20T00:{i:02}:00Z")),
            }
        }).collect()
    }

    #[test]
    fn healthy_calibration_passes_and_monotonic_queue_latency() {
        let cfg = MakerCalibrationConfig { calibrated_at: Some("2026-12-28T02:00:00Z".into()), ..MakerCalibrationConfig::default() };
        let h = calibrate_maker_fill_model(&build_quotes(QuoteRegime::Healthy), &cfg).expect("h");
        let h2 = calibrate_maker_fill_model(&build_quotes(QuoteRegime::Healthy), &cfg).expect("h2");
        assert_eq!(h.evidence_digest, h2.evidence_digest);
        assert!(!h.executable && h.adverse_selection_gate.passed && h.adverse_selection_gate.verdict == "pass");
        assert!(predict_fill_probability(&h, 0.50, 150.0, 300.0, 0.0).expect("sh") > predict_fill_probability(&h, 0.50, 10000.0, 300.0, 0.0).expect("dp"));
        assert!(predict_expected_latency_ms(&h, 0.50, 200.0, 120.0).expect("l1") < predict_expected_latency_ms(&h, 0.50, 8000.0, 2400.0).expect("l2"));
    }

    #[test]
    fn toxic_flow_and_sparse_markout_codex_p2_and_insufficient_fills_fail_closed() {
        let cfg = MakerCalibrationConfig { calibrated_at: Some("2026-12-28T02:00:00Z".into()), ..MakerCalibrationConfig::default() };
        let t = calibrate_maker_fill_model(&build_quotes(QuoteRegime::Toxic), &cfg).expect("t");
        assert!(!t.adverse_selection_gate.passed && t.adverse_selection_gate.verdict == "reject_adverse_selection");
        assert!(t.adverse_selection_gate.failed_checks.iter().any(|c| c.starts_with("negative_settlement_markout:")));

        // Codex P2 regression: >=20 fills overall, <20 markout samples -> fail closed
        let sp = calibrate_maker_fill_model(&build_quotes(QuoteRegime::SparseMarkout), &cfg).expect("sp");
        assert!(sp.overall.bucket.filled_count >= 20 && !sp.adverse_selection_gate.passed && sp.adverse_selection_gate.verdict == "reject_insufficient_samples");
        assert!(sp.adverse_selection_gate.failed_checks.iter().any(|c| c.starts_with("insufficient_markout_samples_")));

        let tiny = calibrate_maker_fill_model(&build_quotes(QuoteRegime::Healthy)[..5], &cfg).expect("tiny");
        assert!(!tiny.adverse_selection_gate.passed && tiny.adverse_selection_gate.verdict == "reject_insufficient_samples");
    }

    #[test]
    fn degenerate_all_filled_logistic_and_cold_backflow_telemetry_and_airgap() {
        let cfg = MakerCalibrationConfig { calibrated_at: Some("2026-12-28T02:00:00Z".into()), ..MakerCalibrationConfig::default() };
        let af = calibrate_maker_fill_model(&build_quotes(QuoteRegime::AllFilled), &cfg).expect("af");
        let p_af = predict_fill_probability(&af, 0.50, 500.0, 300.0, 0.0).expect("paf");
        assert!(p_af.is_finite() && p_af > 0.90);

        let meta_live = ColdBackflowMeta { mandate_id: "gov:mandate:pm-1".into(), decision_id: Some("gov:dec:1".into()), market_id: Some("mkt:1".into()), portfolio_id: None, environment: TelemetryEnvironment::LiveSmall, source_system: "monday-pm-maker".into() };
        let art = build_cold_backflow_artifact(&af, &meta_live, ExecutionAirgap::NonExecutable).expect("art");
        assert!(!art.executable && art.execution_telemetry["markouts"]["markout16sBps"].is_string());
        assert_eq!(art.decision_observation.as_ref().expect("obs")["observationDomain"], json!("trading_pnl"));
        assert!(build_cold_backflow_artifact(&af, &meta_live, ExecutionAirgap::ExecutableForbidden).is_err());
        assert!(calibrate_maker_fill_model(&[], &cfg).is_err());
    }
}
