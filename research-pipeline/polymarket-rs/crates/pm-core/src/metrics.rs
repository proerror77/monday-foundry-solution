//! Clean-room MIT-compatible prediction-market quantitative evaluation metrics for MondayV3.
//! Zero external LGPL/GPL dependencies, zero panics, zero `unsafe`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::canonical::{
    format_signed_decimal, round_to, sha256_canonical, sha256_canonical_value, to_canonical_json,
    utc_now_iso,
};
use crate::types::{
    CoreError, CostCoverage, DataClassification, EvaluationConclusion, ExecutionAirgap,
    ExecutionCostBreakdown, PerformanceMetrics, PredictionMetricsSpec, DEFAULT_RISK_FREE_RATE,
};

pub const PREDICTION_METRICS_SCHEMA_VERSION: &str = "monday.prediction_eval_metrics.v1";
pub const DAYS_PER_YEAR: f64 = 365.0;
pub const DEFAULT_LOG_LOSS_EPS: f64 = 1e-12;
pub const DEFAULT_ECE_BINS: usize = 10;
pub const DEFAULT_SIMPLEX_TOLERANCE: f64 = 0.02;
pub const DEFAULT_QUEUE_HAIRCUTS: [f64; 5] = [1.0, 0.75, 0.50, 0.25, 0.10];
const ACCOUNTING_TOL_USD: f64 = 1e-8;
const HORIZON_BUCKETS: [(&str, f64, Option<f64>); 6] = [
    ("<=1d", 0.0, Some(1.0)),
    ("1d-7d", 1.0, Some(7.0)),
    ("7d-30d", 7.0, Some(30.0)),
    ("30d-90d", 30.0, Some(90.0)),
    ("90d-365d", 90.0, Some(365.0)),
    (">365d", 365.0, None),
];

type BucketRow = (f64, f64, f64, f64, Option<f64>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompoundingMode { Compound, Simple }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriceBasis { YesToken, TradedToken }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TradeSide {
    #[serde(rename = "BUY_YES", alias = "BUY", alias = "LONG", alias = "LONG_YES", alias = "YES")]
    BuyYes,
    #[serde(rename = "SELL_YES", alias = "SELL", alias = "SHORT", alias = "SHORT_YES", alias = "NO", alias = "BUY_NO")]
    SellYes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationDomain { ResearchEvaluation, TradingPnl }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PredictionRecord {
    pub model_prob: f64, pub market_prob: f64, pub outcome: f64,
    #[serde(default)] pub weight: Option<f64>, #[serde(default)] pub horizon_days: Option<f64>,
    #[serde(default)] pub time_to_expiry_sec: Option<f64>, #[serde(default)] pub market_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PredictionTrade {
    pub side: TradeSide, #[serde(default = "default_price_basis")] pub price_basis: PriceBasis,
    pub entry_price: f64, #[serde(default)] pub exit_price: Option<f64>, #[serde(default)] pub outcome: Option<f64>,
    #[serde(default = "default_one")] pub shares: f64, pub horizon_days: f64,
    #[serde(default)] pub is_maker: bool, #[serde(default)] pub fee_coeff: Option<f64>,
    #[serde(default)] pub exit_is_maker: Option<bool>, #[serde(default)] pub exit_fee_coeff: Option<f64>,
    #[serde(default)] pub slippage_per_share: f64, #[serde(default)] pub slippage_bps: Option<f64>,
    #[serde(default = "default_one")] pub base_fill_prob: f64, #[serde(default)] pub markout_bps: Option<f64>,
}

fn default_price_basis() -> PriceBasis { PriceBasis::YesToken }
fn default_one() -> f64 { 1.0 }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NegRiskEventInput { pub event_id: String, pub model_probs: Vec<f64>, #[serde(default)] pub market_probs: Option<Vec<f64>> }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvalConfig {
    pub risk_free_rate: f64, pub default_fee_coeff: f64, pub ece_bins: usize, pub simplex_tolerance: f64,
    pub queue_haircuts: Vec<f64>, pub adverse_retention_factor: f64, pub compounding: CompoundingMode,
    pub evaluated_at: Option<String>,
}

impl Default for EvalConfig {
    fn default() -> Self {
        Self {
            risk_free_rate: DEFAULT_RISK_FREE_RATE, default_fee_coeff: 0.0,
            ece_bins: DEFAULT_ECE_BINS, simplex_tolerance: DEFAULT_SIMPLEX_TOLERANCE,
            queue_haircuts: DEFAULT_QUEUE_HAIRCUTS.to_vec(), adverse_retention_factor: 0.5,
            compounding: CompoundingMode::Compound, evaluated_at: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BrierCurvePoint { pub step: usize, pub cumulative_brier_advantage: f64, pub cumulative_brier_advantage_sum: f64 }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BrierMetrics {
    pub sample_count: usize, pub total_weight: f64, pub brier_score: f64, pub market_brier_score: f64,
    pub cumulative_brier_advantage: f64, pub brier_advantage_sum: f64, pub brier_skill_score: f64,
    pub cumulative_curve_tail: Vec<BrierCurvePoint>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LogLossMetrics { pub sample_count: usize, pub eps: f64, pub log_loss: f64, pub market_log_loss: f64, pub log_loss_advantage: f64 }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EceBin {
    pub bin_index: usize, pub prob_lower: f64, pub prob_upper: f64, pub sample_count: usize,
    pub weight: f64, pub mean_prob: Option<f64>, pub empirical_rate: Option<f64>, pub abs_calibration_gap: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HorizonEceSummary {
    pub sample_count: usize, pub mean_horizon_days: Option<f64>, pub ece: f64, pub market_ece: f64, pub ece_advantage: f64,
    #[serde(skip_serializing_if = "Option::is_none")] pub brier_score: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")] pub market_brier_score: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")] pub cumulative_brier_advantage: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EceMetrics {
    pub sample_count: usize, pub num_bins: usize, pub ece: f64, pub market_ece: f64, pub ece_advantage: f64,
    pub bins: Vec<EceBin>, pub by_time_to_expiry: BTreeMap<String, HorizonEceSummary>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AnnualizedReturnMetrics {
    pub trade_count: usize, pub win_rate: f64, pub risk_free_rate: f64, pub compounding: CompoundingMode,
    pub mean_horizon_days: f64, pub capital_weighted_horizon_days: f64, pub total_capital_usd: f64,
    pub total_capital_years: f64, pub total_gross_pnl_usd: f64, pub total_fee_usd: f64, pub total_slippage_usd: f64,
    pub total_net_pnl_usd: f64, pub total_rf_opportunity_cost_usd: f64, pub total_gross_return_bps: f64,
    pub total_fee_bps: f64, pub total_slippage_bps: f64, pub total_net_return_bps: f64,
    pub annualized_gross_return_bps: f64, pub annualized_fee_drag_bps: f64, pub annualized_slippage_drag_bps: f64,
    pub annualized_net_return_bps: f64, pub effective_rf_hurdle_bps: f64, pub annualized_excess_return_bps: f64,
    pub beats_rf_hurdle: bool, pub annualized_sharpe: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NegRiskEventDrift {
    pub event_id: String, pub outcome_count: usize, pub model_prob_sum: f64, pub model_simplex_drift: f64,
    pub abs_model_simplex_drift: f64, pub market_prob_sum: Option<f64>, pub market_simplex_drift: Option<f64>,
    pub abs_market_simplex_drift: Option<f64>, pub coherent: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NegRiskSimplexMetrics {
    pub event_count: usize, pub tolerance: f64, pub mean_abs_model_drift: f64, pub max_abs_model_drift: f64,
    pub mean_signed_model_drift: f64, pub mean_abs_market_drift: Option<f64>, pub max_abs_market_drift: Option<f64>,
    pub incoherent_event_count: usize, pub coherence_pass_rate: f64, pub coherence_gate_passed: bool,
    pub events: Vec<NegRiskEventDrift>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueueHaircutScenario {
    pub fill_haircut: f64, pub expected_fill_count: f64, pub effective_fill_rate: f64,
    pub expected_net_pnl_usd: f64, pub expected_net_return_bps: f64, pub expected_annualized_excess_return_bps: f64,
    pub expected_sharpe: f64, pub pnl_retention_ratio: Option<f64>, pub sharpe_degradation_pct: Option<f64>,
    pub remains_profitable: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MakerQueueSensitivityMetrics {
    pub trade_count: usize, pub adverse_retention_factor: f64, pub baseline_net_pnl_usd: f64,
    pub baseline_sharpe: f64, pub breakeven_fill_haircut: Option<f64>, pub profitable_at_50pct_haircut: bool,
    pub scenarios: Vec<QueueHaircutScenario>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PredictionStrategyEvaluation {
    pub schema_version: String, pub evaluated_at: String, pub executable: bool,
    pub brier: BrierMetrics, pub log_loss: LogLossMetrics, pub calibration: EceMetrics,
    pub returns: Option<AnnualizedReturnMetrics>, pub neg_risk_simplex: Option<NegRiskSimplexMetrics>,
    pub maker_queue_sensitivity: Option<MakerQueueSensitivityMetrics>, pub evidence_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportMetadata {
    pub study_id: Option<String>, pub report_id: Option<String>, pub split_id: Option<String>,
    pub evaluator_role: String, pub protocol_version: String,
}

impl Default for ReportMetadata {
    fn default() -> Self {
        Self { study_id: None, report_id: None, split_id: None, evaluator_role: "independent-evaluator".into(), protocol_version: "monday-pm-eval-v3.12.0".into() }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EvaluationReportPayload {
    pub report_id: String, pub study_ref: Option<String>, pub split_ref: Option<String>,
    pub conclusion: EvaluationConclusion, pub evaluator_role: String, pub protocol_version: String,
    pub metrics: PerformanceMetrics, pub cost_breakdown: ExecutionCostBreakdown,
    pub prediction_metrics: PredictionMetricsSpec, pub prediction_metrics_json: String,
    pub evidence_digest: String, pub known_at: String, pub data_classification: DataClassification,
    pub markings: Vec<String>, pub executable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionObservationMeta {
    pub decision_id: String, pub study_id: Option<String>, pub evaluation_report_id: Option<String>,
    pub split_id: Option<String>, pub observation_domain: ObservationDomain, pub source_system: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionObservationPayload {
    pub id: String, pub decision_id: String, pub study_ref: Option<String>, pub evaluation_report_ref: Option<String>,
    pub split_ref: Option<String>, pub observation_domain: ObservationDomain, pub observed_at: String,
    pub evidence: String, pub metrics: Value, pub source_system: String, pub evidence_digest: String, pub executable: bool,
}

fn inv(code: &'static str, msg: impl Into<String>) -> CoreError {
    CoreError::InvalidInput { code, message: msg.into() }
}
fn req_f(name: &str, v: f64) -> Result<f64, CoreError> {
    if v.is_finite() { Ok(v) } else { Err(inv("non_finite_value", format!("Non-finite {name}: {v}"))) }
}
fn req_p(name: &str, v: f64) -> Result<f64, CoreError> {
    let p = req_f(name, v)?;
    if (0.0..=1.0).contains(&p) { Ok(p) } else { Err(inv("invalid_probability", format!("{name} must be in [0,1], got {p}"))) }
}
fn req_y(v: f64) -> Result<f64, CoreError> {
    let y = req_f("outcome", v)?;
    if y == 0.0 || y == 1.0 { Ok(y) } else { Err(inv("invalid_outcome", format!("Binary outcome must be 0/1, got {y}"))) }
}
fn req_w(w: Option<f64>) -> Result<f64, CoreError> {
    let v = req_f("weight", w.unwrap_or(1.0))?;
    if v > 0.0 { Ok(v) } else { Err(inv("invalid_weight", format!("Weight must be > 0, got {v}"))) }
}

/// Polymarket V2 parabolic fee per binary share: `f * p * (1 - p)`.
pub fn polymarket_v2_fee_per_share(price: f64, fee_coeff: f64) -> Result<f64, CoreError> {
    let (p, f) = (req_p("price", price)?, req_f("fee_coeff", fee_coeff)?);
    if f < 0.0 { return Err(inv("negative_fee_coeff", format!("fee_coeff must be >= 0, got {f}"))); }
    Ok(f * p * (1.0 - p))
}

/// Computes model Brier score, market Brier score, and Cumulative Brier Advantage (`market - model`).
pub fn compute_brier_metrics(predictions: &[PredictionRecord]) -> Result<BrierMetrics, CoreError> {
    if predictions.is_empty() { return Err(inv("empty_predictions", "predictions must be non-empty")); }
    let (mut tw, mut ms, mut ks, mut adv) = (0.0, 0.0, 0.0, 0.0);
    let tail_start = predictions.len().saturating_sub(20);
    let mut curve = Vec::with_capacity(predictions.len().min(20));
    for (idx, row) in predictions.iter().enumerate() {
        let (p, q, y, w) = (req_p("model_prob", row.model_prob)?, req_p("market_prob", row.market_prob)?, req_y(row.outcome)?, req_w(row.weight)?);
        let (mq, kq) = ((p - y).powi(2), (q - y).powi(2));
        tw += w; ms += w * mq; ks += w * kq; adv += w * (kq - mq);
        if idx >= tail_start {
            curve.push(BrierCurvePoint { step: idx + 1, cumulative_brier_advantage: (ks - ms) / tw, cumulative_brier_advantage_sum: adv });
        }
    }
    let (bs, mbs) = (ms / tw, ks / tw);
    Ok(BrierMetrics {
        sample_count: predictions.len(), total_weight: tw, brier_score: bs, market_brier_score: mbs,
        cumulative_brier_advantage: mbs - bs, brier_advantage_sum: adv,
        brier_skill_score: if mbs > 0.0 { 1.0 - bs / mbs } else { 0.0 }, cumulative_curve_tail: curve,
    })
}

/// Computes binary cross-entropy log-loss and log-loss advantage (`market - model`).
pub fn compute_log_loss_metrics(predictions: &[PredictionRecord], eps: f64) -> Result<LogLossMetrics, CoreError> {
    if predictions.is_empty() { return Err(inv("empty_predictions", "predictions must be non-empty")); }
    let ef = req_f("eps", eps)?;
    if ef <= 0.0 || ef >= 0.5 { return Err(inv("invalid_eps", format!("eps must be in (0, 0.5), got {ef}"))); }
    let (mut tw, mut mll, mut kll) = (0.0, 0.0, 0.0);
    for row in predictions {
        let p = req_p("model_prob", row.model_prob)?.clamp(ef, 1.0 - ef);
        let q = req_p("market_prob", row.market_prob)?.clamp(ef, 1.0 - ef);
        let (y, w) = (req_y(row.outcome)?, req_w(row.weight)?);
        tw += w;
        mll += w * -(y * p.ln() + (1.0 - y) * (1.0 - p).ln());
        kll += w * -(y * q.ln() + (1.0 - y) * (1.0 - q).ln());
    }
    let (ll, m_ll) = (mll / tw, kll / tw);
    Ok(LogLossMetrics { sample_count: predictions.len(), eps: ef, log_loss: ll, market_log_loss: m_ll, log_loss_advantage: m_ll - ll })
}

fn compute_binned_ece(pairs: &[(f64, f64, f64)], num_bins: usize) -> Result<(f64, Vec<EceBin>), CoreError> {
    if num_bins == 0 { return Err(inv("invalid_num_bins", "num_bins must be >= 1")); }
    if pairs.is_empty() { return Ok((0.0, Vec::new())); }
    let (mut bw, mut bp, mut by, mut bn, mut tw) = (vec![0.0; num_bins], vec![0.0; num_bins], vec![0.0; num_bins], vec![0_usize; num_bins], 0.0);
    for &(p, y, w) in pairs {
        let idx = ((p * (num_bins as f64)) as usize).min(num_bins - 1);
        bw[idx] += w; bp[idx] += w * p; by[idx] += w * y; bn[idx] += 1; tw += w;
    }
    let (mut ece, width, mut bins) = (0.0, 1.0 / (num_bins as f64), Vec::with_capacity(num_bins));
    for idx in 0..num_bins {
        let (lo, hi) = (round_to((idx as f64) * width, 6), round_to(((idx + 1) as f64) * width, 6));
        if bn[idx] == 0 {
            bins.push(EceBin { bin_index: idx, prob_lower: lo, prob_upper: hi, sample_count: 0, weight: 0.0, mean_prob: None, empirical_rate: None, abs_calibration_gap: None });
        } else {
            let (mp, ey) = (bp[idx] / bw[idx], by[idx] / bw[idx]);
            let gap = (mp - ey).abs();
            ece += (bw[idx] / tw) * gap;
            bins.push(EceBin { bin_index: idx, prob_lower: lo, prob_upper: hi, sample_count: bn[idx], weight: bw[idx], mean_prob: Some(mp), empirical_rate: Some(ey), abs_calibration_gap: Some(gap) });
        }
    }
    Ok((ece, bins))
}

fn assign_horizon_bucket(days: f64) -> &'static str {
    for &(label, lo, hi) in &HORIZON_BUCKETS {
        match hi {
            None if days > lo => return label,
            Some(u) if lo == 0.0 && days <= u => return label,
            Some(u) if days > lo && days <= u => return label,
            _ => {}
        }
    }
    ">365d"
}

/// Computes overall ECE and ECE bucketed by time-to-expiry `T` days.
pub fn compute_ece(predictions: &[PredictionRecord], num_bins: usize) -> Result<EceMetrics, CoreError> {
    if predictions.is_empty() { return Err(inv("empty_predictions", "predictions must be non-empty")); }
    let (mut mp, mut kp) = (Vec::with_capacity(predictions.len()), Vec::with_capacity(predictions.len()));
    let mut b_rows: BTreeMap<&'static str, Vec<BucketRow>> = BTreeMap::new();
    for row in predictions {
        let (p, q, y, w) = (req_p("model_prob", row.model_prob)?, req_p("market_prob", row.market_prob)?, req_y(row.outcome)?, req_w(row.weight)?);
        mp.push((p, y, w)); kp.push((q, y, w));
        let tte = match (row.horizon_days, row.time_to_expiry_sec) {
            (Some(d), _) => Some(req_f("horizon_days", d)?),
            (None, Some(s)) => Some(req_f("time_to_expiry_sec", s)? / 86_400.0),
            (None, None) => None,
        };
        if let Some(d) = tte {
            if d < 0.0 { return Err(inv("negative_horizon_days", format!("horizon_days >= 0 required, got {d}"))); }
            b_rows.entry(assign_horizon_bucket(d)).or_default().push((p, q, y, w, Some(d)));
        } else {
            b_rows.entry("unknown_horizon").or_default().push((p, q, y, w, None));
        }
    }
    let ((ece, bins), (mkt_ece, _)) = (compute_binned_ece(&mp, num_bins)?, compute_binned_ece(&kp, num_bins)?);
    let mut by_tte = BTreeMap::new();
    for (lbl, rows) in b_rows {
        let (m_sub, k_sub): (Vec<_>, Vec<_>) = rows.iter().map(|&(p, q, y, w, _)| ((p, y, w), (q, y, w))).unzip();
        let ((b_e, _), (b_k, _)) = (compute_binned_ece(&m_sub, num_bins)?, compute_binned_ece(&k_sub, num_bins)?);
        let hs: Vec<f64> = rows.iter().filter_map(|r| r.4).collect();
        let (b_bs, b_mbs, b_adv) = if hs.is_empty() { (None, None, None) } else {
            let tw: f64 = rows.iter().map(|r| r.3).sum();
            let ms = rows.iter().map(|r| r.3 * (r.0 - r.2).powi(2)).sum::<f64>() / tw;
            let ks = rows.iter().map(|r| r.3 * (r.1 - r.2).powi(2)).sum::<f64>() / tw;
            (Some(ms), Some(ks), Some(ks - ms))
        };
        let mean_h = (!hs.is_empty()).then_some(hs.iter().sum::<f64>() / (hs.len().max(1) as f64));
        by_tte.insert(lbl.to_string(), HorizonEceSummary { sample_count: rows.len(), mean_horizon_days: mean_h, ece: b_e, market_ece: b_k, ece_advantage: b_k - b_e, brier_score: b_bs, market_brier_score: b_mbs, cumulative_brier_advantage: b_adv });
    }
    Ok(EceMetrics { sample_count: predictions.len(), num_bins, ece, market_ece: mkt_ece, ece_advantage: mkt_ece - ece, bins, by_time_to_expiry: by_tte })
}

struct EvalTrade { cap: f64, gross: f64, fee: f64, slip: f64, net: f64, h_days: f64, cap_yrs: f64, roc: f64, fill_p: f64, adverse: bool }

fn eval_trade(t: &PredictionTrade, def_fc: f64) -> Result<EvalTrade, CoreError> {
    let (ep, sh, hd) = (req_p("entry_price", t.entry_price)?, req_f("shares", t.shares)?, req_f("horizon_days", t.horizon_days)?);
    if sh <= 0.0 || hd <= 0.0 { return Err(inv("invalid_trade_bounds", "shares and horizon_days must be > 0")); }
    let (xp, settled) = match (t.exit_price, t.outcome) {
        (Some(x), _) => (req_p("exit_price", x)?, false),
        (None, Some(o)) => (req_p("outcome", o)?, true),
        (None, None) => return Err(inv("missing_exit_or_outcome", "Trade requires exit_price or outcome")),
    };
    let (cap_s, gross_s) = match (t.price_basis, t.side) {
        (PriceBasis::TradedToken, _) | (PriceBasis::YesToken, TradeSide::BuyYes) => (ep, xp - ep),
        (PriceBasis::YesToken, TradeSide::SellYes) => (1.0 - ep, ep - xp),
    };
    if cap_s <= 0.0 { return Err(inv("non_positive_capital", "capital_per_share must be > 0")); }
    let fc = match t.fee_coeff { Some(c) => req_f("fee_coeff", c)?, None if t.is_maker => 0.0, None => req_f("default_fee_coeff", def_fc)? };
    let e_fee = polymarket_v2_fee_per_share(ep, fc)?;
    let x_fee = if settled { 0.0 }
        else if let Some(c) = t.exit_fee_coeff { polymarket_v2_fee_per_share(xp, req_f("exit_fee_coeff", c)?)? }
        else if t.exit_is_maker.unwrap_or(t.is_maker) { 0.0 }
        else { polymarket_v2_fee_per_share(xp, fc)? };
    let mut sl_s = req_f("slippage_per_share", t.slippage_per_share)?;
    if sl_s < 0.0 { return Err(inv("negative_slippage", "slippage_per_share must be >= 0")); }
    if sl_s == 0.0 {
        if let Some(sb) = t.slippage_bps {
            let sbf = req_f("slippage_bps", sb)?;
            if sbf < 0.0 { return Err(inv("negative_slippage", "slippage_bps must be >= 0")); }
            sl_s = cap_s * (sbf / 10_000.0);
        }
    }
    let (cap, gross, fee, slip) = (sh * cap_s, sh * gross_s, sh * (e_fee + x_fee), sh * sl_s);
    let net = gross - fee - slip;
    if (gross - fee - slip - net).abs() > ACCOUNTING_TOL_USD { return Err(inv("accounting_identity_violation", "Pre-all-costs identity violated")); }
    let fill_p = req_p("base_fill_prob", t.base_fill_prob)?;
    let m_neg = match t.markout_bps { Some(m) => req_f("markout_bps", m)? < 0.0, None => false };
    Ok(EvalTrade { cap, gross, fee, slip, net, h_days: hd, cap_yrs: cap * (hd / DAYS_PER_YEAR), roc: net / cap, fill_p, adverse: net < 0.0 || m_neg })
}

fn rf_factor(rf: f64, days: f64, mode: CompoundingMode) -> f64 {
    let ty = days / DAYS_PER_YEAR;
    match mode { CompoundingMode::Compound => (1.0 + rf).powf(ty) - 1.0, CompoundingMode::Simple => rf * ty }
}

/// Computes annualized excess return (bps) net of Polymarket V2 fee and risk-free hurdle `r_f`.
pub fn compute_annualized_excess_return(
    trades: &[PredictionTrade],
    risk_free_rate: f64,
    default_fee_coeff: f64,
    compounding: CompoundingMode,
) -> Result<AnnualizedReturnMetrics, CoreError> {
    if trades.is_empty() { return Err(inv("empty_trades", "trades must be non-empty")); }
    let rf = req_f("risk_free_rate", risk_free_rate)?;
    if !(-0.5..=1.0).contains(&rf) { return Err(inv("invalid_risk_free_rate", "risk_free_rate out of [-0.5, 1.0]")); }
    let (mut tc, mut tcy, mut tg, mut tf, mut ts, mut tn, mut trf, mut hs, mut wins) = (0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0_usize);
    let mut rets = Vec::with_capacity(trades.len());
    for t in trades {
        let ev = eval_trade(t, default_fee_coeff)?;
        tc += ev.cap; tcy += ev.cap_yrs; tg += ev.gross; tf += ev.fee; ts += ev.slip; tn += ev.net;
        trf += ev.cap * rf_factor(rf, ev.h_days, compounding);
        if ev.net > 0.0 { wins += 1; }
        hs += ev.h_days; rets.push(ev.roc);
    }
    let n = trades.len() as f64;
    let (ann_net, eff_rf, cw_h) = ((tn / tcy) * 10_000.0, (trf / tcy) * 10_000.0, (tcy / tc) * DAYS_PER_YEAR);
    let ann_excess = ann_net - eff_rf;
    let sharpe = if rets.len() >= 2 {
        let mr = rets.iter().sum::<f64>() / n;
        let sd = (rets.iter().map(|r| (r - mr).powi(2)).sum::<f64>() / (n - 1.0)).max(0.0).sqrt();
        if sd > 0.0 {
            let mh = cw_h.max(1e-6);
            ((mr - rf_factor(rf, mh, compounding)) / sd) * (DAYS_PER_YEAR / mh).sqrt()
        } else { 0.0 }
    } else { 0.0 };
    Ok(AnnualizedReturnMetrics {
        trade_count: trades.len(), win_rate: (wins as f64) / n, risk_free_rate: rf, compounding,
        mean_horizon_days: hs / n, capital_weighted_horizon_days: cw_h, total_capital_usd: tc,
        total_capital_years: tcy, total_gross_pnl_usd: tg, total_fee_usd: tf, total_slippage_usd: ts,
        total_net_pnl_usd: tn, total_rf_opportunity_cost_usd: trf,
        total_gross_return_bps: (tg / tc) * 10_000.0, total_fee_bps: (tf / tc) * 10_000.0,
        total_slippage_bps: (ts / tc) * 10_000.0, total_net_return_bps: (tn / tc) * 10_000.0,
        annualized_gross_return_bps: (tg / tcy) * 10_000.0, annualized_fee_drag_bps: (tf / tcy) * 10_000.0,
        annualized_slippage_drag_bps: (ts / tcy) * 10_000.0, annualized_net_return_bps: ann_net,
        effective_rf_hurdle_bps: eff_rf, annualized_excess_return_bps: ann_excess,
        beats_rf_hurdle: ann_excess > 0.0, annualized_sharpe: sharpe,
    })
}

/// Euclidean projection onto the probability simplex `{p >= 0, sum(p) = 1}` (Duchi et al.).
pub fn project_to_probability_simplex(probs: &[f64]) -> Result<Vec<f64>, CoreError> {
    if probs.is_empty() { return Err(inv("empty_probs", "probs must be non-empty")); }
    let mut vals = Vec::with_capacity(probs.len());
    for &x in probs { vals.push(req_f("prob", x)?); }
    let mut u = vals.clone();
    u.sort_by(|a, b| b.total_cmp(a));
    let (mut cssv, mut found, mut theta) = (0.0, false, 0.0);
    for (idx, &val) in u.iter().enumerate() {
        cssv += val;
        let t = (cssv - 1.0) / ((idx + 1) as f64);
        if val - t > 0.0 { found = true; theta = t; }
    }
    if !found { return Ok(vec![1.0 / (vals.len() as f64); vals.len()]); }
    Ok(vals.into_iter().map(|v| (v - theta).max(0.0)).collect())
}

/// Verifies `sum(p_YES) == 1.0` simplex coherence across NegRisk multi-outcome events.
pub fn compute_neg_risk_simplex_drift(events: &[NegRiskEventInput], tolerance: f64) -> Result<NegRiskSimplexMetrics, CoreError> {
    let tol = req_f("tolerance", tolerance)?;
    if tol < 0.0 || events.is_empty() { return Err(inv("invalid_simplex_input", "tolerance >= 0 and non-empty events required")); }
    let (mut res, mut am_sum, mut sm_sum, mut max_m, mut ak_sum, mut max_k, mut kc, mut incoh) =
        (Vec::with_capacity(events.len()), 0.0, 0.0, 0.0_f64, 0.0, 0.0_f64, 0_usize, 0_usize);
    for ev in events {
        if ev.model_probs.len() < 2 { return Err(inv("insufficient_outcomes", format!("Event '{}' needs >= 2 outcomes", ev.event_id))); }
        let mut ms = 0.0;
        for &p in &ev.model_probs { ms += req_p("model_prob", p)?; }
        let (md, am) = (ms - 1.0, (ms - 1.0).abs());
        let coherent = am <= tol;
        if !coherent { incoh += 1; }
        am_sum += am; sm_sum += md; max_m = max_m.max(am);
        let (ks, kd, ak) = if let Some(ref kp) = ev.market_probs {
            if kp.len() != ev.model_probs.len() { return Err(inv("market_probs_length_mismatch", "market_probs length mismatch")); }
            let mut s = 0.0;
            for &q in kp { s += req_p("market_prob", q)?; }
            let (d, a) = (s - 1.0, (s - 1.0).abs());
            ak_sum += a; max_k = max_k.max(a); kc += 1;
            (Some(s), Some(d), Some(a))
        } else { (None, None, None) };
        res.push(NegRiskEventDrift { event_id: ev.event_id.to_string(), outcome_count: ev.model_probs.len(), model_prob_sum: ms, model_simplex_drift: md, abs_model_simplex_drift: am, market_prob_sum: ks, market_simplex_drift: kd, abs_market_simplex_drift: ak, coherent });
    }
    let n = res.len() as f64;
    Ok(NegRiskSimplexMetrics {
        event_count: res.len(), tolerance: tol, mean_abs_model_drift: am_sum / n, max_abs_model_drift: max_m,
        mean_signed_model_drift: sm_sum / n, mean_abs_market_drift: (kc > 0).then_some(ak_sum / (kc.max(1) as f64)),
        max_abs_market_drift: (kc > 0).then_some(max_k), incoherent_event_count: incoh,
        coherence_pass_rate: ((res.len() - incoh) as f64) / n, coherence_gate_passed: incoh == 0, events: res,
    })
}

/// Measures Maker PnL & Sharpe degradation across fill-probability hair-cuts.
pub fn compute_maker_queue_sensitivity(
    trades: &[PredictionTrade],
    haircuts: &[f64],
    adverse_retention_factor: f64,
    risk_free_rate: f64,
    default_fee_coeff: f64,
    compounding: CompoundingMode,
) -> Result<MakerQueueSensitivityMetrics, CoreError> {
    if trades.is_empty() || haircuts.is_empty() { return Err(inv("empty_sensitivity_input", "trades and haircuts must be non-empty")); }
    let (alpha, rf) = (req_p("adverse_retention_factor", adverse_retention_factor)?, req_f("risk_free_rate", risk_free_rate)?);
    let mut sh = Vec::with_capacity(haircuts.len());
    for &h in haircuts {
        let hf = req_f("haircut", h)?;
        if hf <= 0.0 || hf > 1.0 { return Err(inv("invalid_haircut", format!("haircut must be in (0,1], got {hf}"))); }
        if !sh.iter().any(|&x: &f64| (x - hf).abs() < 1e-12) { sh.push(hf); }
    }
    sh.sort_by(|a, b| b.total_cmp(a));
    let mut evs = Vec::with_capacity(trades.len());
    for t in trades { evs.push(eval_trade(t, default_fee_coeff)?); }
    let (mut scenarios, mut base, n_eval) = (Vec::with_capacity(sh.len()), None::<(f64, f64)>, evs.len() as f64);
    for &h in &sh {
        let (mut ws, mut ec, mut ecy, mut en, mut erf) = (0.0, 0.0, 0.0, 0.0, 0.0);
        let mut wr = Vec::with_capacity(evs.len());
        for ev in &evs {
            let pf = ev.fill_p * if ev.adverse { h + alpha * (1.0 - h) } else { h };
            let rff = rf_factor(rf, ev.h_days, compounding);
            ws += pf; ec += pf * ev.cap; ecy += pf * ev.cap_yrs; en += pf * ev.net; erf += pf * ev.cap * rff;
            wr.push((pf, ev.roc - rff));
        }
        let sharpe = if ws > 0.0 && wr.len() >= 2 && ec > 0.0 {
            let mx = wr.iter().map(|&(w, r)| w * r).sum::<f64>() / ws;
            let sd = (wr.iter().map(|&(w, r)| w * (r - mx).powi(2)).sum::<f64>() / ws).max(0.0).sqrt();
            if sd > 0.0 { (mx / sd) * (DAYS_PER_YEAR / ((ecy / ec) * DAYS_PER_YEAR).max(1e-6)).sqrt() * (ws / n_eval).sqrt() } else { 0.0 }
        } else { 0.0 };
        let (bp, bs) = *base.get_or_insert((en, sharpe));
        scenarios.push(QueueHaircutScenario {
            fill_haircut: h, expected_fill_count: ws, effective_fill_rate: ws / n_eval, expected_net_pnl_usd: en,
            expected_net_return_bps: if ec > 0.0 { (en / ec) * 10_000.0 } else { 0.0 },
            expected_annualized_excess_return_bps: if ecy > 0.0 { ((en - erf) / ecy) * 10_000.0 } else { 0.0 },
            expected_sharpe: sharpe,
            pnl_retention_ratio: (bp.abs() > 1e-12).then_some(en / bp),
            sharpe_degradation_pct: (bs.abs() > 1e-12).then_some(((bs - sharpe) / bs.abs()) * 100.0),
            remains_profitable: en > 0.0,
        });
    }
    let fav: f64 = evs.iter().filter(|e| !e.adverse).map(|e| e.fill_p * e.net).sum();
    let adv: f64 = evs.iter().filter(|e| e.adverse).map(|e| e.fill_p * e.net).sum();
    let (slope, intercept) = (fav + (1.0 - alpha) * adv, alpha * adv);
    let breakeven = if slope > 1e-12 {
        let hs = -intercept / slope;
        if hs <= 0.0 { Some(0.0) } else if hs <= 1.0 { Some(hs) } else { None }
    } else if (slope + intercept) > 0.0 { Some(0.0) } else { None };
    let (bp, bs) = base.unwrap_or((0.0, 0.0));
    Ok(MakerQueueSensitivityMetrics {
        trade_count: evs.len(), adverse_retention_factor: alpha, baseline_net_pnl_usd: bp, baseline_sharpe: bs,
        breakeven_fill_haircut: breakeven,
        profitable_at_50pct_haircut: scenarios.iter().any(|s| (s.fill_haircut - 0.50).abs() < 1e-9 && s.remains_profitable),
        scenarios,
    })
}

/// Runs the complete clean-room prediction-market evaluation suite.
pub fn evaluate_prediction_strategy(
    predictions: &[PredictionRecord],
    trades: Option<&[PredictionTrade]>,
    neg_risk_events: Option<&[NegRiskEventInput]>,
    config: &EvalConfig,
) -> Result<PredictionStrategyEvaluation, CoreError> {
    let brier = compute_brier_metrics(predictions)?;
    let log_loss = compute_log_loss_metrics(predictions, DEFAULT_LOG_LOSS_EPS)?;
    let calibration = compute_ece(predictions, config.ece_bins)?;
    let returns = match trades { Some(t) if !t.is_empty() => Some(compute_annualized_excess_return(t, config.risk_free_rate, config.default_fee_coeff, config.compounding)?), _ => None };
    let neg_risk_simplex = match neg_risk_events { Some(e) if !e.is_empty() => Some(compute_neg_risk_simplex_drift(e, config.simplex_tolerance)?), _ => None };
    let maker_queue_sensitivity = match trades { Some(t) if !t.is_empty() => Some(compute_maker_queue_sensitivity(t, &config.queue_haircuts, config.adverse_retention_factor, config.risk_free_rate, config.default_fee_coeff, config.compounding)?), _ => None };
    let evaluated_at = config.evaluated_at.as_deref().map_or_else(utc_now_iso, str::to_string);
    let evidence_digest = sha256_canonical_value(&json!({
        "schemaVersion": PREDICTION_METRICS_SCHEMA_VERSION, "evaluatedAt": &evaluated_at, "executable": false,
        "brier": &brier, "logLoss": &log_loss, "calibration": &calibration, "returns": &returns,
        "negRiskSimplex": &neg_risk_simplex, "makerQueueSensitivity": &maker_queue_sensitivity,
    }));
    Ok(PredictionStrategyEvaluation {
        schema_version: PREDICTION_METRICS_SCHEMA_VERSION.to_string(), evaluated_at, executable: false,
        brier, log_loss, calibration, returns, neg_risk_simplex, maker_queue_sensitivity, evidence_digest,
    })
}

/// Builds strict MondayV3 `EvaluationReport` (`PredictionMetricsSpec` + `ExecutionCostBreakdown` with `financingBps: 0.0`).
pub fn build_evaluation_report_prediction_metrics(
    eval: &PredictionStrategyEvaluation,
    meta: &ReportMetadata,
    airgap: ExecutionAirgap,
) -> Result<EvaluationReportPayload, CoreError> {
    airgap.assert_non_executable()?;
    let q_bps = eval.maker_queue_sensitivity.as_ref().and_then(|q| {
        let base = q.scenarios.first()?;
        let tgt = q.scenarios.iter().min_by(|a, b| (a.fill_haircut - 0.50).abs().total_cmp(&(b.fill_haircut - 0.50).abs()))?;
        Some(tgt.expected_net_return_bps - base.expected_net_return_bps)
    });
    let pm_spec = PredictionMetricsSpec {
        brier_score: eval.brier.brier_score, market_brier_score: Some(eval.brier.market_brier_score),
        cumulative_brier_advantage: Some(eval.brier.cumulative_brier_advantage),
        log_loss: Some(eval.log_loss.log_loss), log_loss_advantage: Some(eval.log_loss.log_loss_advantage),
        ece: Some(eval.calibration.ece),
        annualized_excess_return_bps: eval.returns.as_ref().map(|r| r.annualized_excess_return_bps),
        risk_free_rate_pct: eval.returns.as_ref().map(|r| r.risk_free_rate * 100.0),
        neg_risk_simplex_drift: eval.neg_risk_simplex.as_ref().map(|s| s.max_abs_model_drift),
        maker_queue_sensitivity_bps: q_bps, sample_count: eval.brier.sample_count as u64,
    };
    let detail = json!({
        "schemaVersion": PREDICTION_METRICS_SCHEMA_VERSION, "predictionMetrics": &pm_spec,
        "brierSkillScore": eval.brier.brier_skill_score, "marketLogLoss": eval.log_loss.market_log_loss,
        "marketEce": eval.calibration.market_ece, "eceAdvantage": eval.calibration.ece_advantage,
        "eceByTimeToExpiry": &eval.calibration.by_time_to_expiry,
        "annualizedNetReturnBps": eval.returns.as_ref().map(|r| r.annualized_net_return_bps),
        "effectiveRfHurdleBps": eval.returns.as_ref().map(|r| r.effective_rf_hurdle_bps),
        "beatsRfHurdle": eval.returns.as_ref().map(|r| r.beats_rf_hurdle),
        "negRiskSimplexMeanAbsDrift": eval.neg_risk_simplex.as_ref().map(|s| s.mean_abs_model_drift),
        "negRiskSimplexCoherent": eval.neg_risk_simplex.as_ref().map(|s| s.coherence_gate_passed),
        "makerQueueBreakevenHaircut": eval.maker_queue_sensitivity.as_ref().and_then(|q| q.breakeven_fill_haircut),
        "makerQueueProfitableAt50Pct": eval.maker_queue_sensitivity.as_ref().map(|q| q.profitable_at_50pct_haircut),
        "makerQueueScenarios": eval.maker_queue_sensitivity.as_ref().map(|q| &q.scenarios),
    });
    let pm_json = to_canonical_json(&detail)?;
    let (perf, cb) = if let Some(ref ret) = eval.returns {
        (PerformanceMetrics {
            net_return_bps: Some(ret.total_net_return_bps), gross_return_bps: Some(ret.total_gross_return_bps),
            gross_accounting_basis: "pre_all_costs".to_string(), realized_slippage_bps: Some(ret.total_slippage_bps),
            sharpe: Some(ret.annualized_sharpe), win_rate: Some(ret.win_rate), trade_count: ret.trade_count as u64,
            mean_net_bps: None,
            net_pnl: Some(format_signed_decimal(ret.total_net_pnl_usd, 6)?), quote_asset: Some("USDC".to_string()),
        }, ExecutionCostBreakdown::complete_trade_costs(ret.total_fee_bps, ret.total_slippage_bps))
    } else {
        (PerformanceMetrics {
            net_return_bps: None, gross_return_bps: None, gross_accounting_basis: "pre_all_costs".to_string(),
            realized_slippage_bps: None, sharpe: None, win_rate: None, trade_count: 0,
            mean_net_bps: None, net_pnl: None, quote_asset: None,
        }, ExecutionCostBreakdown {
            venue_fee_bps: None, network_fee_bps: None, slippage_bps: None, financing_bps: Some(0.0),
            rebalance_amortized_bps: None, total_cost_bps: 0.0, coverage: CostCoverage::Partial,
            unverified_notes: Some("No trade ledger supplied; forecast scoring metrics only.".to_string()),
        })
    };
    let gates = eval.brier.cumulative_brier_advantage > 0.0
        && eval.log_loss.log_loss_advantage > 0.0
        && eval.returns.as_ref().is_none_or(|r| r.beats_rf_hurdle)
        && eval.neg_risk_simplex.as_ref().is_none_or(|s| s.coherence_gate_passed);
    let conclusion = match (gates, eval.returns.is_some()) {
        (true, true) => EvaluationConclusion::MeetsObjectives,
        (true, false) => EvaluationConclusion::Inconclusive,
        (false, _) => EvaluationConclusion::DoesNotMeet,
    };
    let digest = sha256_canonical_value(&json!({
        "reportId": &meta.report_id, "studyRef": &meta.study_id, "splitRef": &meta.split_id,
        "conclusion": &conclusion, "metrics": &perf, "costBreakdown": &cb,
        "predictionMetrics": &pm_spec, "predictionMetricsDetail": &detail, "knownAt": &eval.evaluated_at,
    }));
    Ok(EvaluationReportPayload {
        report_id: meta.report_id.as_deref().map_or_else(|| format!("gov:eval:pm-{}", &digest[..12]), str::to_string),
        study_ref: meta.study_id.as_deref().map(str::to_string), split_ref: meta.split_id.as_deref().map(str::to_string),
        conclusion, evaluator_role: meta.evaluator_role.to_string(), protocol_version: meta.protocol_version.to_string(),
        metrics: perf, cost_breakdown: cb, prediction_metrics: pm_spec, prediction_metrics_json: pm_json,
        evidence_digest: digest, known_at: eval.evaluated_at.to_string(),
        data_classification: DataClassification::internal(), markings: Vec::new(), executable: false,
    })
}

/// Builds a MondayV3 `DecisionObservation` payload from prediction evaluation output.
pub fn build_decision_observation_payload(
    eval: &PredictionStrategyEvaluation,
    meta: &DecisionObservationMeta,
) -> Result<DecisionObservationPayload, CoreError> {
    if meta.decision_id.trim().is_empty() { return Err(inv("missing_decision_id", "decision_id must be non-empty")); }
    let mut m = serde_json::Map::new();
    m.insert("brierScore".into(), json!(round_to(eval.brier.brier_score, 8)));
    m.insert("marketBrierScore".into(), json!(round_to(eval.brier.market_brier_score, 8)));
    m.insert("cumulativeBrierAdvantage".into(), json!(round_to(eval.brier.cumulative_brier_advantage, 8)));
    m.insert("logLoss".into(), json!(round_to(eval.log_loss.log_loss, 8)));
    m.insert("logLossAdvantage".into(), json!(round_to(eval.log_loss.log_loss_advantage, 8)));
    m.insert("ece".into(), json!(round_to(eval.calibration.ece, 8)));
    m.insert("sampleCount".into(), json!(eval.brier.sample_count));
    if let Some(ref ret) = eval.returns {
        m.insert("annualizedExcessReturnBps".into(), json!(round_to(ret.annualized_excess_return_bps, 4)));
        m.insert("annualizedNetReturnBps".into(), json!(round_to(ret.annualized_net_return_bps, 4)));
        m.insert("effectiveRfHurdleBps".into(), json!(round_to(ret.effective_rf_hurdle_bps, 4)));
        m.insert("tradeCount".into(), json!(ret.trade_count));
        m.insert("winRate".into(), json!(round_to(ret.win_rate, 6)));
    }
    if let Some(ref s) = eval.neg_risk_simplex {
        m.insert("negRiskSimplexMaxAbsDrift".into(), json!(round_to(s.max_abs_model_drift, 8)));
        m.insert("negRiskSimplexCoherent".into(), json!(s.coherence_gate_passed));
    }
    if let Some(h) = eval.maker_queue_sensitivity.as_ref().and_then(|q| q.breakeven_fill_haircut) {
        m.insert("makerQueueBreakevenHaircut".into(), json!(round_to(h, 6)));
    }
    let metrics_val = Value::Object(m);
    let digest = if eval.evidence_digest.len() == 64 { eval.evidence_digest.to_string() } else { sha256_canonical(&metrics_val)? };
    Ok(DecisionObservationPayload {
        id: format!("gov:obs:pm-eval-{}", &digest[..12]),
        decision_id: meta.decision_id.to_string(),
        study_ref: meta.study_id.as_deref().map(str::to_string),
        evaluation_report_ref: meta.evaluation_report_id.as_deref().map(str::to_string),
        split_ref: meta.split_id.as_deref().map(str::to_string),
        observation_domain: meta.observation_domain, observed_at: eval.evaluated_at.to_string(),
        evidence: format!("Prediction evaluation ({} samples): brier_adv={:+.6}, ll_adv={:+.6}, ece={:.6}, digest={}.",
            eval.brier.sample_count, eval.brier.cumulative_brier_advantage, eval.log_loss.log_loss_advantage, eval.calibration.ece, &digest[..16]),
        metrics: metrics_val, source_system: meta.source_system.to_string(), evidence_digest: digest, executable: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pred(model_prob: f64, market_prob: f64, outcome: f64, horizon_days: Option<f64>) -> PredictionRecord {
        PredictionRecord { model_prob, market_prob, outcome, weight: None, horizon_days, time_to_expiry_sec: None, market_id: None }
    }
    fn trade(side: TradeSide, entry: f64, out: Option<f64>, exit: Option<f64>, shares: f64, days: f64, fc: Option<f64>) -> PredictionTrade {
        PredictionTrade {
            side, price_basis: PriceBasis::YesToken, entry_price: entry, exit_price: exit, outcome: out, shares,
            horizon_days: days, is_maker: fc.is_none(), fee_coeff: fc, exit_is_maker: None, exit_fee_coeff: None,
            slippage_per_share: 0.0, slippage_bps: None, base_fill_prob: 1.0, markout_bps: None,
        }
    }

    #[test]
    fn v2_fee_formula_symmetry_and_validation() {
        assert!((polymarket_v2_fee_per_share(0.5, 0.0625).expect("f") - 0.015625).abs() < 1e-12);
        assert!((polymarket_v2_fee_per_share(0.2, 0.1).expect("f") - polymarket_v2_fee_per_share(0.8, 0.1).expect("f")).abs() < 1e-12);
        assert!(polymarket_v2_fee_per_share(0.0, 0.25).expect("f").abs() < 1e-12 && polymarket_v2_fee_per_share(1.0, 0.25).expect("f").abs() < 1e-12);
        assert!(polymarket_v2_fee_per_share(-0.01, 0.1).is_err() && polymarket_v2_fee_per_share(0.5, -0.1).is_err());
    }

    #[test]
    fn brier_log_loss_and_tte_bucketed_ece_exact_math() {
        let preds = vec![pred(0.9, 0.7, 1.0, None), pred(0.1, 0.3, 0.0, None), pred(0.8, 0.6, 1.0, None), pred(0.2, 0.4, 0.0, None)];
        let b = compute_brier_metrics(&preds).expect("b");
        assert!((b.brier_score - 0.025).abs() < 1e-12 && (b.market_brier_score - 0.125).abs() < 1e-12 && (b.cumulative_brier_advantage - 0.100).abs() < 1e-12);
        assert!(compute_log_loss_metrics(&preds, DEFAULT_LOG_LOSS_EPS).expect("ll").log_loss_advantage > 0.0);
        assert!((compute_brier_metrics(&[pred(0.5, 0.9, 1.0, None)]).expect("w").cumulative_brier_advantage - (-0.24)).abs() < 1e-12);
        assert!(compute_brier_metrics(&[]).is_err() && compute_log_loss_metrics(&preds, 0.6).is_err());

        let ece_preds = vec![
            pred(0.8, 0.65, 1.0, Some(0.5)), pred(0.8, 0.65, 1.0, Some(0.5)), pred(0.8, 0.65, 1.0, Some(0.5)),
            pred(0.8, 0.65, 1.0, Some(0.5)), pred(0.8, 0.65, 0.0, Some(0.5)),
            pred(0.9, 0.55, 1.0, Some(683.0)), pred(0.9, 0.55, 0.0, Some(683.0)),
        ];
        let ece = compute_ece(&ece_preds, 10).expect("ece");
        assert!((ece.by_time_to_expiry["<=1d"].ece).abs() < 1e-12 && (ece.by_time_to_expiry[">365d"].ece - 0.40).abs() < 1e-12);
        assert!((ece.ece - 0.8 / 7.0).abs() < 1e-12);
    }

    #[test]
    fn annualized_excess_683d_hurdle_v2_fee_and_traded_token_basis() {
        let r_long = compute_annualized_excess_return(&[trade(TradeSide::BuyYes, 0.94, Some(1.0), None, 100.0, 683.0, None)], 0.045, 0.0, CompoundingMode::Compound).expect("long");
        assert!(!r_long.beats_rf_hurdle && r_long.annualized_excess_return_bps < 0.0);
        let r_taker = compute_annualized_excess_return(&[trade(TradeSide::BuyYes, 0.50, Some(1.0), None, 100.0, 365.0, Some(0.10))], 0.05, 0.0, CompoundingMode::Compound).expect("taker");
        assert!((r_taker.total_fee_usd - 2.5).abs() < 1e-12 && (r_taker.annualized_excess_return_bps - 9000.0).abs() < 1e-8);
        let mut tt = trade(TradeSide::SellYes, 0.40, None, Some(0.45), 100.0, 2.0, None);
        tt.price_basis = PriceBasis::TradedToken;
        assert!((compute_annualized_excess_return(&[tt], 0.0, 0.0, CompoundingMode::Simple).expect("tt").total_net_pnl_usd - 5.0).abs() < 1e-12);
    }

    #[test]
    fn neg_risk_simplex_queue_sensitivity_and_monday_v3_report_airgap() {
        let evs = vec![
            NegRiskEventInput { event_id: "e1".into(), model_probs: vec![0.5, 0.3, 0.2], market_probs: Some(vec![0.52, 0.31, 0.21]) },
            NegRiskEventInput { event_id: "e2".into(), model_probs: vec![0.06; 10], market_probs: Some(vec![0.105; 10]) },
        ];
        let sx = compute_neg_risk_simplex_drift(&evs, 0.02).expect("sx");
        assert!(!sx.coherence_gate_passed && (sx.max_abs_model_drift - 0.40).abs() < 1e-10);
        assert!((project_to_probability_simplex(&[0.06; 10]).expect("p").iter().sum::<f64>() - 1.0).abs() < 1e-12);

        let mut ts = Vec::new();
        for _ in 0..6 { ts.push(trade(TradeSide::BuyYes, 0.5, None, Some(0.6), 100.0, 1.0, None)); }
        for _ in 0..4 { ts.push(trade(TradeSide::BuyYes, 0.5, None, Some(0.4), 100.0, 1.0, None)); }
        let sens = compute_maker_queue_sensitivity(&ts, &DEFAULT_QUEUE_HAIRCUTS, 0.5, 0.0, 0.0, CompoundingMode::Compound).expect("sens");
        assert!((sens.baseline_net_pnl_usd - 20.0).abs() < 1e-10 && (sens.breakeven_fill_haircut.expect("h*") - 0.50).abs() < 1e-10);
        let sym = compute_maker_queue_sensitivity(&ts, &[1.0, 0.5, 0.25], 0.0, 0.0, 0.0, CompoundingMode::Compound).expect("sym");
        assert!((sym.scenarios[1].expected_net_pnl_usd - 10.0).abs() < 1e-10);

        let cfg = EvalConfig { evaluated_at: Some("2026-12-28T02:00:00Z".into()), ..EvalConfig::default() };
        let good = vec![NegRiskEventInput { event_id: "ok".into(), model_probs: vec![0.6, 0.4], market_probs: Some(vec![0.61, 0.41]) }];
        let eval = evaluate_prediction_strategy(&[pred(0.85, 0.70, 1.0, Some(10.0)), pred(0.15, 0.30, 0.0, Some(10.0))], Some(&ts), Some(&good), &cfg).expect("ev");
        let rep = build_evaluation_report_prediction_metrics(&eval, &ReportMetadata::default(), ExecutionAirgap::NonExecutable).expect("rep");
        assert_eq!((rep.conclusion, rep.cost_breakdown.financing_bps, rep.executable, rep.metrics.mean_net_bps), (EvaluationConclusion::MeetsObjectives, Some(0.0), false, None));
        assert!((rep.metrics.net_return_bps.expect("net") - 400.0).abs() < 1e-8);
        assert!(build_evaluation_report_prediction_metrics(&eval, &ReportMetadata::default(), ExecutionAirgap::ExecutableForbidden).is_err());

        let bad_ev = evaluate_prediction_strategy(&[pred(0.85, 0.70, 1.0, Some(10.0)), pred(0.15, 0.30, 0.0, Some(10.0))], Some(&ts), Some(&evs), &cfg).expect("bad");
        assert_eq!(build_evaluation_report_prediction_metrics(&bad_ev, &ReportMetadata::default(), ExecutionAirgap::NonExecutable).expect("r").conclusion, EvaluationConclusion::DoesNotMeet);
        let obs = build_decision_observation_payload(&eval, &DecisionObservationMeta {
            decision_id: "gov:decision:pm-01".into(), study_id: None, evaluation_report_id: Some(rep.report_id),
            split_id: None, observation_domain: ObservationDomain::ResearchEvaluation, source_system: "monday-pm-eval".into(),
        }).expect("obs");
        assert!(!obs.executable && obs.evidence_digest.len() == 64);
    }
}
