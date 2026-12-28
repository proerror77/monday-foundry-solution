//! Pure zero-panic Rust Page & Clemen (2013) FLB calibration engine and NegRisk simplex
//! coherence auditor for MondayV3 (`SII-WANGZJ/Polymarket_data`).
//! Enforces ADR-0005 / §7.3 (`executable: false`, zero raw rows), mandatory pre-read
//! `ProtectedWindowBoundary` & pre-join timestamp checks, native `SII v2026-12-24.1`
//! `markets.parquet` parsing (`SII-SCHEMA-04`), and `PredictionMetricsSpec` parity.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;
use crate::canonical::{
    epoch_secs_to_iso_utc, parse_utc_timestamp, round_to, sha256_canonical, to_canonical_json,
    utc_now_iso,
};
use crate::types::{
    assert_timestamp_outside_protected_windows, verify_boundary_file_before_read,
    BoundaryCheckResult, CoreError, DataClassification, EvaluationConclusion, ExecutionAirgap,
    ExecutionCostBreakdown, OutcomeSide, PerformanceMetrics, PredictionMetricsSpec,
    SiiMarketRecord, SiiQuantTrade, VerifiedBoundary, DEFAULT_RISK_FREE_RATE, DEFAULT_V2_FEE_RATE,
    SII_DATASET_FAMILY, SII_SOURCE_ID,
};

pub const ARTIFACT_SCHEMA_VERSION: &str = "monday.polymarket_flb_calibration_study.v1";
pub const DEFAULT_DELTA: f64 = 0.94;
pub const DEFAULT_GAMMA: f64 = 0.80;
pub const DEFAULT_MIN_EXPIRY_DAYS: f64 = 1.0 / 24.0;
pub const DEFAULT_COHERENCE_TOL: f64 = 0.02;
pub const DEFAULT_MIN_TRADES_FOR_CONCLUSION: usize = 30;
pub const PROB_EPS: f64 = 1e-6;
const MAX_PREDICTION_METRICS_JSON_BYTES: usize = 32_768;
const MAX_NEGRISK_EVENT_SUMMARIES: usize = 64;
const GAMMA_BULK_BACKFILL_LO_S: f64 = 1_776_297_600.0; // 2026-04-16T00:00:00Z
const GAMMA_BULK_BACKFILL_HI_S: f64 = 1_776_304_800.0; // 2026-04-16T02:00:00Z

#[derive(Debug, Error)]
pub enum CalibrationError {
    #[error("{code}: {message}")] InvalidParameter { code: &'static str, message: String },
    #[error("boundary violation ({code}): {message}")] BoundaryViolation { code: &'static str, message: String },
    #[error("no eligible resolved trades: {message}")] NoEligibleTrades { message: String },
    #[error("airgap violation: {message}")] AirgapViolation { message: String },
    #[error("core error: {0}")] Core(#[from] CoreError),
}
impl CalibrationError {
    pub fn error_code(&self) -> &'static str {
        match self {
            Self::InvalidParameter { code, .. } | Self::BoundaryViolation { code, .. } => code,
            Self::NoEligibleTrades { .. } => "no_eligible_resolved_trades",
            Self::AirgapViolation { .. } => "airgap_violation",
            Self::Core(err) => err.error_code(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)] #[serde(rename_all = "lowercase")]
pub enum TradeSide { Yes, No }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutcomeResolutionMode { StrictCrispBinaryOnly, AllowNearSettlement09995 }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BulkBackfillFilter { Exclude20260416Artifact, IncludeAll }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum UpdatedAtFilter { IgnoreUpdatedAt, StrictBeforeAsOf }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WeightingMode { TradeWeighted, MarketEqualWeighted }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum TteBucket {
    #[serde(rename = "lt_7d")] Lt7d,
    #[serde(rename = "7d_to_30d")] D7To30,
    #[serde(rename = "30d_to_100d")] D30To100,
    #[serde(rename = "100d_to_365d")] D100To365,
    #[serde(rename = "gt_365d")] Gt365d,
}
impl TteBucket {
    pub const ALL: [Self; 5] = [Self::Lt7d, Self::D7To30, Self::D30To100, Self::D100To365, Self::Gt365d];
    pub fn from_days(days_to_expiry: f64) -> Self {
        let d = days_to_expiry.max(0.0);
        if d < 7.0 { Self::Lt7d } else if d < 30.0 { Self::D7To30 }
        else if d < 100.0 { Self::D30To100 } else if d < 365.0 { Self::D100To365 }
        else { Self::Gt365d }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Lt7d => "lt_7d", Self::D7To30 => "7d_to_30d", Self::D30To100 => "30d_to_100d",
            Self::D100To365 => "100d_to_365d", Self::Gt365d => "gt_365d",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExpectedReturnRequest {
    pub price: f64, pub model_prob: f64, pub days_to_expiry: f64, pub side: TradeSide,
    pub fee_rate: f64, pub risk_free_rate: f64, pub min_expiry_days: f64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
pub struct ExpectedReturnResult {
    pub fee_per_share: f64, pub capital_cost_per_share: f64, pub expected_holding_pnl: f64,
    pub expected_holding_return: f64, pub annualized_net_return: f64,
    pub annualized_excess_return: f64, pub annualized_excess_return_bps: f64,
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
pub struct MleFitResult {
    pub delta: Option<f64>, pub gamma: Option<f64>, pub alpha: Option<f64>, pub beta: Option<f64>,
    pub converged: bool, pub iterations: u32, pub sample_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")] pub reason: Option<String>,
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
pub struct SliceMetrics {
    pub trade_count: usize, pub unique_market_count: usize, pub mean_market_price: f64,
    pub empirical_win_rate: f64, pub strategy_actionable_trades: usize, pub strategy_win_rate: f64,
    pub brier_score_market: f64, pub brier_score_page_clemen: f64, pub brier_advantage_page_clemen: f64,
    pub brier_score_fitted: Option<f64>, pub brier_advantage_fitted: Option<f64>,
    pub log_loss_market: f64, pub log_loss_page_clemen: f64, pub log_loss_advantage_page_clemen: f64,
    pub ece_market: f64, pub ece_page_clemen: f64, pub mean_days_to_expiry: f64, pub mean_v2_fee_bps: f64,
    pub gross_return_bps: f64, pub net_return_bps: f64, pub annualized_net_return_bps: f64,
    pub annualized_excess_return_bps: f64, pub fitted: MleFitResult,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
pub struct BucketMetrics { pub bucket: TteBucket, #[serde(flatten)] pub metrics: SliceMetrics }
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
pub struct CategoryMetrics { pub category: String, #[serde(flatten)] pub metrics: SliceMetrics }
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
pub struct CategoryBucketMetrics { pub category: String, pub bucket: TteBucket, #[serde(flatten)] pub metrics: SliceMetrics }
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
pub struct NegRiskEventSummary {
    pub event_id: String, pub outcome_leg_count: usize, pub market_prob_sum: f64,
    pub market_abs_drift: f64, pub page_clemen_prob_sum: f64, pub page_clemen_abs_drift: f64,
    pub page_clemen_coherent: bool, pub renormalized_prob_sum: f64, pub renormalized_abs_error: f64,
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
pub struct NegRiskCoherenceSummary {
    pub checked_event_count: usize, pub coherence_tolerance: f64, pub violation_count: usize,
    pub violation_rate: f64, pub mean_market_sum: Option<f64>, pub mean_page_clemen_sum: Option<f64>,
    pub max_abs_market_drift: f64, pub max_abs_page_clemen_drift: f64,
    pub max_renormalized_simplex_error: f64, pub requires_simplex_renormalization: bool,
    pub event_summaries: Vec<NegRiskEventSummary>,
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
pub struct JoinStats {
    pub raw_market_count: usize, pub raw_trade_count: usize, pub eligible_trade_count: usize,
    pub skipped_unmatched_market_count: usize, pub skipped_unresolved_count: usize,
    pub skipped_bulk_backfill_artifact_count: usize, pub skipped_bad_price_count: usize,
    pub skipped_post_as_of_count: usize, pub skipped_unresolved_as_of_count: usize,
    pub skipped_post_end_date_count: usize,
}
#[derive(Debug, Clone, PartialEq)]
pub struct TradeObservation {
    pub market_id: String, pub event_id: String, pub category: String, pub neg_risk: bool,
    pub timestamp_s: f64, pub end_date_s: f64, pub days_to_expiry: f64,
    pub price: f64, pub outcome: u8, pub usd_amount: f64,
}
#[derive(Debug, Clone, PartialEq)]
pub struct CalibrationConfig {
    pub delta: f64, pub gamma: f64, pub fee_rate: f64, pub risk_free_rate: f64,
    pub min_expiry_days: f64, pub coherence_tol: f64, pub min_trades_for_conclusion: usize,
    pub as_of_utc: Option<String>, pub study_id: String, pub split_id: Option<String>,
    pub report_id: Option<String>, pub known_at_utc: Option<String>,
    pub outcome_mode: OutcomeResolutionMode, pub bulk_backfill_filter: BulkBackfillFilter,
    pub updated_at_filter: UpdatedAtFilter, pub weighting_mode: WeightingMode, pub airgap: ExecutionAirgap,
}
impl Default for CalibrationConfig {
    fn default() -> Self {
        Self {
            delta: DEFAULT_DELTA, gamma: DEFAULT_GAMMA, fee_rate: DEFAULT_V2_FEE_RATE,
            risk_free_rate: DEFAULT_RISK_FREE_RATE, min_expiry_days: DEFAULT_MIN_EXPIRY_DAYS,
            coherence_tol: DEFAULT_COHERENCE_TOL, min_trades_for_conclusion: DEFAULT_MIN_TRADES_FOR_CONCLUSION,
            as_of_utc: None, study_id: "gov:study:pm-flb-calibration-v1".to_string(),
            split_id: None, report_id: None, known_at_utc: None,
            outcome_mode: OutcomeResolutionMode::StrictCrispBinaryOnly,
            bulk_backfill_filter: BulkBackfillFilter::Exclude20260416Artifact,
            updated_at_filter: UpdatedAtFilter::IgnoreUpdatedAt,
            weighting_mode: WeightingMode::TradeWeighted, airgap: ExecutionAirgap::NonExecutable,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
pub struct StudyPayload {
    pub study_id: String, pub title: String, pub owner: String, pub paradigm: String,
    pub hypothesis_axis: String, pub research_allocation_mode: String, pub target_metric: String,
    pub target_threshold: f64, pub problem: String, pub period_from: String, pub period_to: String,
    pub dataset_family: String, pub known_at: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
pub struct EvaluationReportPayload {
    pub report_id: String, pub study_ref: String,
    #[serde(skip_serializing_if = "Option::is_none")] pub split_ref: Option<String>,
    pub conclusion: EvaluationConclusion, pub evaluator_role: String, pub protocol_version: String,
    pub metrics: PerformanceMetrics, pub cost_breakdown: ExecutionCostBreakdown,
    pub prediction_metrics: PredictionMetricsSpec, pub prediction_metrics_json: String,
    pub evidence_digest: String, pub known_at: String,
    pub data_classification: DataClassification, pub markings: Vec<String>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
pub struct CalibrationStudyArtifact {
    pub schema_version: String, pub source_id: String, pub dataset_family: String, pub executable: bool,
    pub study: StudyPayload, pub evaluation_report: EvaluationReportPayload, pub join_stats: JoinStats,
    pub boundary_verification: BoundaryCheckResult, pub overall: SliceMetrics,
    pub market_equal_weighted: SliceMetrics, pub by_time_to_expiry_bucket: Vec<BucketMetrics>,
    pub by_category: Vec<CategoryMetrics>, pub by_category_and_bucket: Vec<CategoryBucketMetrics>,
    pub neg_risk_simplex_coherence: NegRiskCoherenceSummary,
    pub synchronized_neg_risk_coherence: NegRiskCoherenceSummary, pub artifact_sha256: String,
}

pub fn clamp_prob(p: f64) -> Result<f64, CalibrationError> {
    if !p.is_finite() { return Err(CalibrationError::InvalidParameter { code: "non_finite_probability", message: format!("Probability must be finite, got {p}") }); }
    Ok(p.clamp(PROB_EPS, 1.0 - PROB_EPS))
}
/// Page & Clemen (2013): `pi(p; delta, gamma) = 1 / ((delta * (1 - p) / p)^(1 / gamma) + 1)`.
pub fn page_clemen_pi(p: f64, delta: f64, gamma: f64) -> Result<f64, CalibrationError> {
    if !delta.is_finite() || delta <= 0.0 || !gamma.is_finite() || gamma <= 0.0 {
        return Err(CalibrationError::InvalidParameter { code: "invalid_calibration_params", message: format!("delta ({delta}) and gamma ({gamma}) must be finite and > 0") });
    }
    let pc = clamp_prob(p)?;
    let lt = (1.0 / gamma) * (delta * (1.0 - pc) / pc).ln();
    Ok(if lt > 700.0 { 0.0 } else if lt < -700.0 { 1.0 } else { 1.0 / (lt.exp() + 1.0) })
}
/// Polymarket V2 taker fee per outcome share: `f * p * (1 - p)`.
pub fn polymarket_v2_fee(p: f64, fee_rate: f64) -> Result<f64, CalibrationError> {
    if !fee_rate.is_finite() || fee_rate < 0.0 || !p.is_finite() {
        return Err(CalibrationError::InvalidParameter { code: "invalid_fee_rate", message: format!("Invalid p ({p}) or fee_rate ({fee_rate})") });
    }
    let pc = p.clamp(0.0, 1.0);
    Ok(fee_rate * pc * (1.0 - pc))
}
/// Expected holding net return and annualized excess return over `r_f` after V2 fee.
pub fn expected_annualized_excess_return(req: &ExpectedReturnRequest) -> Result<ExpectedReturnResult, CalibrationError> {
    if !req.risk_free_rate.is_finite() || !req.days_to_expiry.is_finite() || !req.min_expiry_days.is_finite() || req.min_expiry_days <= 0.0 {
        return Err(CalibrationError::InvalidParameter { code: "invalid_return_request", message: "risk_free_rate, days_to_expiry, and min_expiry_days (>0) must be finite".to_string() });
    }
    let (pc, pic) = (clamp_prob(req.price)?, clamp_prob(req.model_prob)?);
    let (fee, t_years) = (polymarket_v2_fee(pc, req.fee_rate)?, req.days_to_expiry.max(req.min_expiry_days) / 365.0);
    let (cost, exp_pnl) = match req.side { TradeSide::Yes => (pc + fee, pic - (pc + fee)), TradeSide::No => ((1.0 - pc) + fee, (1.0 - pic) - ((1.0 - pc) + fee)) };
    let (holding_ret, ann_net) = (exp_pnl / cost, (exp_pnl / cost) / t_years);
    let ann_excess = ann_net - req.risk_free_rate;
    Ok(ExpectedReturnResult { fee_per_share: fee, capital_cost_per_share: cost, expected_holding_pnl: exp_pnl, expected_holding_return: holding_ret, annualized_net_return: ann_net, annualized_excess_return: ann_excess, annualized_excess_return_bps: ann_excess * 10_000.0 })
}
/// Deterministic damped Newton-Raphson MLE recovery of `(delta, gamma)` in logit space.
pub fn fit_page_clemen_mle(prices: &[f64], outcomes: &[u8]) -> MleFitResult {
    let n = prices.len();
    if n == 0 || n != outcomes.len() { return MleFitResult { sample_count: n, reason: Some("insufficient_samples".to_string()), ..MleFitResult::default() }; }
    let y_sum: usize = outcomes.iter().map(|&y| usize::from(y == 1)).sum();
    if y_sum == 0 || y_sum == n { return MleFitResult { sample_count: n, reason: Some("degenerate_single_class_outcomes".to_string()), ..MleFitResult::default() }; }
    let l2 = 1e-6_f64;
    let xs: Vec<f64> = prices.iter().map(|&p| { let c = p.clamp(PROB_EPS, 1.0 - PROB_EPS); (c / (1.0 - c)).ln() }).collect();
    let loss_fn = |a: f64, b: f64| -> f64 {
        xs.iter().zip(outcomes.iter()).fold(0.5 * l2 * (a * a + (b - 1.0).powi(2)), |acc, (&x, &yu)| {
            let (y, z) = (if yu == 1 { 1.0 } else { 0.0 }, a + b * x);
            acc + if z >= 0.0 { z + (-z).exp().ln_1p() - y * z } else { z.exp().ln_1p() - y * z }
        })
    };
    let (mut a, mut b, mut cur, mut conv, mut iters) = (0.0_f64, 1.0_f64, loss_fn(0.0, 1.0), false, 0_u32);
    for it in 1..=80_u32 {
        iters = it;
        let (mut g0, mut g1, mut h00, mut h01, mut h11) = (l2 * a, l2 * (b - 1.0), l2, 0.0_f64, l2);
        for (&x, &yu) in xs.iter().zip(outcomes.iter()) {
            let (y, z) = (if yu == 1 { 1.0 } else { 0.0 }, a + b * x);
            let q = if z >= 0.0 { 1.0 / (1.0 + (-z).exp()) } else { let e = z.exp(); e / (1.0 + e) };
            let (diff, w) = (q - y, (q * (1.0 - q)).max(1e-12));
            g0 += diff; g1 += diff * x; h00 += w; h01 += w * x; h11 += w * x * x;
        }
        let det = h00 * h11 - h01 * h01;
        if det <= 1e-18 { break; }
        let (sa, sb) = (-(h11 * g0 - h01 * g1) / det, -(-h01 * g0 + h00 * g1) / det);
        let (mut lam, mut ok) = (1.0_f64, false);
        while lam >= 1e-6 {
            let (ca, cb) = (a + lam * sa, b + lam * sb);
            if cb > 0.05 && loss_fn(ca, cb) <= cur + 1e-10 { a = ca; b = cb; cur = loss_fn(ca, cb); ok = true; break; }
            lam *= 0.5;
        }
        if !ok { break; }
        if (lam * sa).abs().max((lam * sb).abs()) < 1e-9 { conv = true; break; }
    }
    let gamma_hat = 1.0 / b;
    let delta_hat = (-a * gamma_hat).clamp(-50.0, 50.0).exp();
    MleFitResult { delta: Some(delta_hat), gamma: Some(gamma_hat), alpha: Some(a), beta: Some(b), converged: conv, iterations: iters, sample_count: n, reason: None }
}

/// Parses native SII `v2026-12-24.1` `markets.parquet` `outcome_prices` (e.g. `"['1', '0']"`).
pub fn parse_sii_outcome_prices(raw: &str, mode: OutcomeResolutionMode) -> Option<u8> {
    let inner = raw.trim().strip_prefix('[')?.strip_suffix(']')?;
    let mut parts = inner.split(',');
    let p0: f64 = parts.next()?.trim().trim_matches(|c| c == '\'' || c == '"').parse().ok()?;
    let p1: f64 = parts.next()?.trim().trim_matches(|c| c == '\'' || c == '"').parse().ok()?;
    if parts.next().is_some() || !p0.is_finite() || !p1.is_finite() { return None; }
    let tol = match mode { OutcomeResolutionMode::StrictCrispBinaryOnly => 1e-12, OutcomeResolutionMode::AllowNearSettlement09995 => 1e-3 };
    if (p0 - 1.0).abs() <= tol && p1.abs() <= tol { Some(1) }
    else if p0.abs() <= tol && (p1 - 1.0).abs() <= tol { Some(0) } else { None }
}

/// Resolves binary `token1` outcome from explicit `winning_outcome` or SII `closed + outcome_prices`.
pub fn resolve_market_outcome(market: &SiiMarketRecord, mode: OutcomeResolutionMode) -> Option<u8> {
    if let Some(raw_win) = market.winning_outcome_raw.as_deref() {
        let t = raw_win.trim();
        if !t.is_empty() {
            let lo = t.to_ascii_lowercase();
            if matches!(lo.as_str(), "none" | "null" | "unresolved" | "open" | "void" | "canceled" | "cancelled" | "n/a") { return None; }
            if !market.outcome1_label.is_empty() && lo == market.outcome1_label.trim().to_ascii_lowercase() { return Some(1); }
            return match OutcomeSide::from_raw_str(t) { OutcomeSide::UpYes => Some(1), OutcomeSide::DownNo => Some(0), OutcomeSide::Unknown => None };
        }
    }
    if market.closed == Some(false) { return None; }
    market.outcome_prices_raw.as_deref().and_then(|r| parse_sii_outcome_prices(r, mode))
}

/// Detects the SII Gamma 2026-04-16 00:00..02:00 UTC bulk-default `end_date == updated_at` artifact.
pub fn is_gamma_bulk_backfill_end_date_artifact(market: &SiiMarketRecord) -> bool {
    matches!((market.end_date_s, market.updated_at_s), (Some(e), Some(u)) if (e - u).abs() < 1e-3 && (GAMMA_BULK_BACKFILL_LO_S..GAMMA_BULK_BACKFILL_HI_S).contains(&e))
}

fn has_word(haystack: &str, kws: &str) -> bool {
    let b = haystack.as_bytes();
    kws.split('|').any(|kw| {
        let mut s = 0;
        while let Some(rel) = haystack[s..].find(kw) {
            let (i, e) = (s + rel, s + rel + kw.len());
            if (i == 0 || !b[i - 1].is_ascii_alphanumeric()) && (e == b.len() || !b[e].is_ascii_alphanumeric()) { return true; }
            s = i + 1;
        }
        false
    })
}

/// Deterministic category inference (`politics`, `crypto`, `sports`, `other`) when `category` is absent.
pub fn infer_market_category(explicit_category: Option<&str>, slug: &str, question: &str) -> String {
    if let Some(cat) = explicit_category { let c = cat.trim().to_ascii_lowercase(); if !c.is_empty() { return c; } }
    const CRYPTO: &str = "bitcoin|btc|ethereum|eth|solana|sol|xrp|ripple|doge|dogecoin|crypto|token|coinbase|binance|memecoin|defi|airdrop|hyperliquid|hype|sui|avax|bnb|cardano|pepe|usdt|usdc|stablecoin|fdv|altcoin|up or down|updown|halving|chainlink";
    const POLITICS: &str = "trump|biden|harris|election|president|presidential|senate|congress|governor|democrat|republican|gop|ballot|primary|nominee|cabinet|tariff|putin|ukraine|russia|israel|gaza|iran|china|taiwan|nato|starmer|macron|trudeau|carney|modi|fed|fomc|powell|rate cut|interest rate|inflation|cpi|gdp|recession|supreme court|impeach|pardon|parliament|minister|chancellor|ceasefire|white house|electoral|vance|desantis|rfk";
    const POL_OVR: &str = "election|president|senate|tariff|fed|fomc";
    const SPORTS: &str = "nba|nfl|mlb|nhl|ufc|mma|boxing|tennis|atp|wta|golf|pga|f1|formula 1|nascar|soccer|football|fifa|uefa|champions league|premier league|la liga|serie a|bundesliga|ligue 1|mls|world cup|super bowl|world series|stanley cup|playoffs|finals|mvp|ncaa|march madness|olympics|esports|dota|cs2|valorant|cricket|ipl|rugby|wnba|bo3|bo5|moneyline|lakers|celtics|warriors|chiefs|eagles|yankees|dodgers|real madrid|barcelona|arsenal|liverpool|djokovic|alcaraz|verstappen|wimbledon|us open";
    let blob = format!("{slug} {question}").to_ascii_lowercase();
    let is_crypto = has_word(&blob, CRYPTO);
    if is_crypto && !has_word(&blob, POL_OVR) { return "crypto".to_string(); }
    if has_word(&blob, POLITICS) { return "politics".to_string(); }
    if has_word(&blob, SPORTS) { return "sports".to_string(); }
    if is_crypto { "crypto".to_string() } else { "other".to_string() }
}

pub fn compute_slice_metrics(observations: &[&TradeObservation], config: &CalibrationConfig) -> Result<SliceMetrics, CalibrationError> {
    let n = observations.len();
    if n == 0 { return Ok(SliceMetrics { fitted: MleFitResult { reason: Some("insufficient_samples".to_string()), ..MleFitResult::default() }, ..SliceMetrics::default() }); }
    let nf = n as f64;
    let (mut prices, mut outcomes) = (Vec::with_capacity(n), Vec::with_capacity(n));
    let mut mkts: HashSet<&str> = HashSet::new();
    let (mut sum_p, mut sum_y, mut sum_tte, mut b_m, mut b_p, mut l_m, mut l_p) = (0.0_f64, 0.0_f64, 0.0_f64, 0.0_f64, 0.0_f64, 0.0_f64, 0.0_f64);
    let (mut bm_bins, mut bp_bins) = ([(0usize, 0.0_f64, 0.0_f64); 10], [(0usize, 0.0_f64, 0.0_f64); 10]);
    let (mut tot_g, mut tot_n, mut tot_c, mut tot_cy, mut tot_fb, mut u_fb) = (0.0_f64, 0.0_f64, 0.0_f64, 0.0_f64, 0.0_f64, 0.0_f64);
    let (mut act, mut wins) = (0usize, 0usize);
    for obs in observations {
        let (p, y) = (clamp_prob(obs.price)?, if obs.outcome == 1 { 1.0 } else { 0.0 });
        let pi = page_clemen_pi(p, config.delta, config.gamma)?;
        let (pic, fee) = (clamp_prob(pi)?, polymarket_v2_fee(p, config.fee_rate)?);
        prices.push(p); outcomes.push(obs.outcome); mkts.insert(obs.market_id.as_str());
        sum_p += p; sum_y += y; sum_tte += obs.days_to_expiry;
        b_m += (p - y).powi(2); b_p += (pi - y).powi(2);
        l_m += -(y * p.ln() + (1.0 - y) * (1.0 - p).ln());
        l_p += -(y * pic.ln() + (1.0 - y) * (1.0 - pic).ln());
        let (mi, pi_i) = (((p * 10.0) as usize).min(9), ((pic * 10.0) as usize).min(9));
        bm_bins[mi].0 += 1; bm_bins[mi].1 += p; bm_bins[mi].2 += y;
        bp_bins[pi_i].0 += 1; bp_bins[pi_i].1 += pi; bp_bins[pi_i].2 += y;
        u_fb += (fee / p.max(PROB_EPS)) * 10_000.0;
        let (t_yr, w) = (obs.days_to_expiry.max(config.min_expiry_days) / 365.0, obs.usd_amount.max(1.0));
        if pi > p + fee {
            let sh = w / (p + fee);
            tot_g += sh * (y - p); tot_n += sh * (y - p - fee); tot_c += w; tot_cy += w * t_yr;
            tot_fb += (fee / (p + fee)) * 10_000.0; act += 1; if obs.outcome == 1 { wins += 1; }
        } else if pi < p - fee {
            let d = (1.0 - p) + fee;
            let sh = w / d;
            tot_g += sh * ((1.0 - y) - (1.0 - p)); tot_n += sh * ((1.0 - y) - (1.0 - p) - fee);
            tot_c += w; tot_cy += w * t_yr; tot_fb += (fee / d) * 10_000.0; act += 1; if obs.outcome == 0 { wins += 1; }
        }
    }
    let ece_of = |bins: &[(usize, f64, f64); 10]| -> f64 { bins.iter().filter(|b| b.0 > 0).map(|b| (b.1 - b.2).abs() / nf).sum() };
    let (brier_m, brier_p, ll_m, ll_p) = (b_m / nf, b_p / nf, l_m / nf, l_p / nf);
    let (g_bps, n_bps, an_bps, ax_bps, mf_bps, swr) = if act > 0 && tot_c > 0.0 && tot_cy > 0.0 {
        let an = tot_n / tot_cy;
        ((tot_g / tot_c) * 10_000.0, (tot_n / tot_c) * 10_000.0, an * 10_000.0, (an - config.risk_free_rate) * 10_000.0, tot_fb / (act as f64), (wins as f64) / (act as f64))
    } else { (0.0, 0.0, 0.0, -config.risk_free_rate * 10_000.0, u_fb / nf, 0.0) };
    let fitted = fit_page_clemen_mle(&prices, &outcomes);
    let (bf, baf) = match (fitted.delta, fitted.gamma) {
        (Some(d), Some(g)) => {
            let mut acc = 0.0_f64;
            for (&p, &yu) in prices.iter().zip(outcomes.iter()) { acc += (page_clemen_pi(p, d, g)? - if yu == 1 { 1.0 } else { 0.0 }).powi(2); }
            (Some(acc / nf), Some(brier_m - acc / nf))
        }
        _ => (None, None),
    };
    Ok(SliceMetrics {
        trade_count: n, unique_market_count: mkts.len(), mean_market_price: sum_p / nf,
        empirical_win_rate: sum_y / nf, strategy_actionable_trades: act, strategy_win_rate: swr,
        brier_score_market: brier_m, brier_score_page_clemen: brier_p, brier_advantage_page_clemen: brier_m - brier_p,
        brier_score_fitted: bf, brier_advantage_fitted: baf, log_loss_market: ll_m, log_loss_page_clemen: ll_p,
        log_loss_advantage_page_clemen: ll_m - ll_p, ece_market: ece_of(&bm_bins), ece_page_clemen: ece_of(&bp_bins),
        mean_days_to_expiry: sum_tte / nf, mean_v2_fee_bps: mf_bps, gross_return_bps: g_bps, net_return_bps: n_bps,
        annualized_net_return_bps: an_bps, annualized_excess_return_bps: ax_bps, fitted,
    })
}

fn score_negrisk_legs(event_id: String, legs: &[&TradeObservation], delta: f64, gamma: f64, tol: f64) -> Result<NegRiskEventSummary, CalibrationError> {
    let (mut mkt_sum, mut pis) = (0.0_f64, Vec::with_capacity(legs.len()));
    for obs in legs { let p = clamp_prob(obs.price)?; mkt_sum += p; pis.push(page_clemen_pi(p, delta, gamma)?); }
    let pc_sum: f64 = pis.iter().sum();
    let renorm = if pc_sum > 0.0 { pis.iter().map(|&pi| pi / pc_sum).sum() } else { 0.0 };
    let pc_drift = (pc_sum - 1.0).abs();
    Ok(NegRiskEventSummary {
        event_id, outcome_leg_count: legs.len(), market_prob_sum: mkt_sum, market_abs_drift: (mkt_sum - 1.0).abs(),
        page_clemen_prob_sum: pc_sum, page_clemen_abs_drift: pc_drift, page_clemen_coherent: pc_drift <= tol,
        renormalized_prob_sum: renorm, renormalized_abs_error: (renorm - 1.0).abs(),
    })
}

fn summarize_negrisk(mut events: Vec<NegRiskEventSummary>, tol: f64) -> NegRiskCoherenceSummary {
    if events.is_empty() { return NegRiskCoherenceSummary { coherence_tolerance: tol, ..NegRiskCoherenceSummary::default() }; }
    let (n, nf) = (events.len(), events.len() as f64);
    let viol = events.iter().filter(|e| !e.page_clemen_coherent).count();
    let summary = NegRiskCoherenceSummary {
        checked_event_count: n, coherence_tolerance: tol, violation_count: viol, violation_rate: (viol as f64) / nf,
        mean_market_sum: Some(events.iter().map(|e| e.market_prob_sum).sum::<f64>() / nf),
        mean_page_clemen_sum: Some(events.iter().map(|e| e.page_clemen_prob_sum).sum::<f64>() / nf),
        max_abs_market_drift: events.iter().map(|e| e.market_abs_drift).fold(0.0_f64, f64::max),
        max_abs_page_clemen_drift: events.iter().map(|e| e.page_clemen_abs_drift).fold(0.0_f64, f64::max),
        max_renormalized_simplex_error: events.iter().map(|e| e.renormalized_abs_error).fold(0.0_f64, f64::max),
        requires_simplex_renormalization: viol > 0, event_summaries: Vec::new(),
    };
    events.sort_by(|a, b| b.page_clemen_abs_drift.total_cmp(&a.page_clemen_abs_drift).then_with(|| a.event_id.cmp(&b.event_id)));
    events.truncate(MAX_NEGRISK_EVENT_SUMMARIES);
    NegRiskCoherenceSummary { event_summaries: events, ..summary }
}

/// Checks multi-outcome NegRisk simplex probability coherence (`sum(pi_YES)` vs `1.0`).
pub fn evaluate_negrisk_simplex_coherence(observations: &[TradeObservation], delta: f64, gamma: f64, coherence_tol: f64) -> Result<NegRiskCoherenceSummary, CalibrationError> {
    let mut latest: BTreeMap<&str, HashMap<&str, &TradeObservation>> = BTreeMap::new();
    for obs in observations {
        if obs.event_id.is_empty() { continue; }
        let m = latest.entry(obs.event_id.as_str()).or_default();
        if m.get(obs.market_id.as_str()).is_none_or(|prev| obs.timestamp_s >= prev.timestamp_s) { m.insert(obs.market_id.as_str(), obs); }
    }
    let mut out = Vec::new();
    for (ev, m) in latest {
        if m.len() >= 2 && m.values().any(|o| o.neg_risk) {
            let legs: Vec<&TradeObservation> = m.into_values().collect();
            out.push(score_negrisk_legs(ev.to_string(), &legs, delta, gamma, coherence_tol)?);
        }
    }
    Ok(summarize_negrisk(out, coherence_tol))
}

/// Contemporaneous same-UTC-day complete-basket NegRisk check (`>=3` legs, `sum(p) in [0.90, 1.15]`).
pub fn evaluate_synchronized_negrisk_coherence(observations: &[TradeObservation], delta: f64, gamma: f64, coherence_tol: f64) -> Result<NegRiskCoherenceSummary, CalibrationError> {
    let mut day_ev: BTreeMap<(&str, i64), HashMap<&str, &TradeObservation>> = BTreeMap::new();
    for obs in observations {
        if !obs.neg_risk || obs.event_id.is_empty() { continue; }
        let m = day_ev.entry((obs.event_id.as_str(), (obs.timestamp_s / 86_400.0).floor() as i64)).or_default();
        if m.get(obs.market_id.as_str()).is_none_or(|prev| obs.timestamp_s >= prev.timestamp_s) { m.insert(obs.market_id.as_str(), obs); }
    }
    let mut out = Vec::new();
    for ((ev, day), m) in day_ev {
        if m.len() < 3 { continue; }
        let legs: Vec<&TradeObservation> = m.into_values().collect();
        let entry = score_negrisk_legs(format!("{ev}@day{day}"), &legs, delta, gamma, coherence_tol)?;
        if (0.90..=1.15).contains(&entry.market_prob_sum) { out.push(entry); }
    }
    Ok(summarize_negrisk(out, coherence_tol))
}
fn median_f64(v: &mut [f64]) -> f64 {
    if v.is_empty() { return 0.0; }
    v.sort_by(f64::total_cmp);
    let mid = v.len() / 2;
    if v.len() % 2 == 1 { v[mid] } else { 0.5 * (v[mid - 1] + v[mid]) }
}
fn build_mew_observations(observations: &[TradeObservation]) -> Vec<TradeObservation> {
    let mut by_m: BTreeMap<&str, Vec<&TradeObservation>> = BTreeMap::new();
    for obs in observations { by_m.entry(obs.market_id.as_str()).or_default().push(obs); }
    by_m.into_iter().filter_map(|(mid, grp)| {
        let first = *grp.first()?;
        let (mut pxs, mut ttes): (Vec<f64>, Vec<f64>) = grp.iter().map(|o| (o.price, o.days_to_expiry)).unzip();
        Some(TradeObservation { market_id: mid.to_string(), event_id: first.event_id.to_owned(), category: first.category.to_owned(), neg_risk: first.neg_risk, timestamp_s: first.timestamp_s, end_date_s: first.end_date_s, days_to_expiry: median_f64(&mut ttes), price: median_f64(&mut pxs), outcome: first.outcome, usd_amount: 100.0 })
    }).collect()
}
/// Verifies MondayV3 `ProtectedWindowBoundary` JSON file BEFORE joining or evaluating any rows.
pub fn run_calibration_study_with_boundary_file(boundary_path: &Path, markets: &[SiiMarketRecord], trades: &[SiiQuantTrade], config: &CalibrationConfig) -> Result<CalibrationStudyArtifact, CalibrationError> {
    let boundary = verify_boundary_file_before_read(boundary_path, SII_DATASET_FAMILY, None)?;
    run_calibration_study(&boundary, markets, trades, config)
}

/// Runs the deterministic offline Polymarket FLB calibration study against a pre-verified boundary.
pub fn run_calibration_study(
    boundary: &VerifiedBoundary, markets: &[SiiMarketRecord], trades: &[SiiQuantTrade], config: &CalibrationConfig,
) -> Result<CalibrationStudyArtifact, CalibrationError> {
    config.airgap.assert_non_executable()?;
    validate_config(config)?;
    let as_of_s = config.as_of_utc.as_deref().map(parse_utc_timestamp).transpose()?.map(|t| t.0);
    for trade in trades { assert_timestamp_outside_protected_windows(trade.timestamp_s, boundary)?; }
    let (mut obs, join_stats) = join_markets_and_trades(markets, trades, as_of_s, config)?;
    if obs.is_empty() { return Err(CalibrationError::NoEligibleTrades { message: "Fail-closed: zero eligible resolved trades".to_string() }); }
    for o in &obs { assert_timestamp_outside_protected_windows(o.timestamp_s, boundary)?; }
    obs.sort_by(|a, b| a.timestamp_s.total_cmp(&b.timestamp_s).then_with(|| a.market_id.cmp(&b.market_id)).then_with(|| a.price.total_cmp(&b.price)));
    let mew_obs = build_mew_observations(&obs);
    let (trade_refs, mew_refs): (Vec<&TradeObservation>, Vec<&TradeObservation>) = (obs.iter().collect(), mew_obs.iter().collect());
    let active_refs = match config.weighting_mode { WeightingMode::TradeWeighted => &trade_refs, WeightingMode::MarketEqualWeighted => &mew_refs };
    let (overall, market_equal_weighted) = (compute_slice_metrics(active_refs, config)?, compute_slice_metrics(&mew_refs, config)?);
    let (by_bucket, by_category, by_cat_bucket) = compute_stratified_breakdowns(active_refs, config)?;
    let neg_risk = evaluate_negrisk_simplex_coherence(&obs, config.delta, config.gamma, config.coherence_tol)?;
    let sync_nr = evaluate_synchronized_negrisk_coherence(&obs, config.delta, config.gamma, config.coherence_tol)?;
    let period_from = obs.first().map(|o| epoch_secs_to_iso_utc(o.timestamp_s)).transpose()?.unwrap_or_default();
    let period_to = obs.last().map(|o| epoch_secs_to_iso_utc(o.timestamp_s)).transpose()?.unwrap_or_default();
    let known_at = config.known_at_utc.as_deref().map_or_else(utc_now_iso, str::to_owned);
    let conclusion = if overall.trade_count < config.min_trades_for_conclusion { EvaluationConclusion::Inconclusive }
        else if overall.brier_advantage_page_clemen > 0.0 && overall.annualized_excess_return_bps > 0.0 && !neg_risk.requires_simplex_renormalization { EvaluationConclusion::MeetsObjectives }
        else { EvaluationConclusion::DoesNotMeet };
    let boundary_check = boundary.as_check_result();
    let evidence_digest = sha256_canonical(&json!({
        "schemaVersion": ARTIFACT_SCHEMA_VERSION, "sourceId": SII_SOURCE_ID, "datasetFamily": SII_DATASET_FAMILY,
        "executable": false, "joinStats": &join_stats, "boundaryVerification": &boundary_check, "overall": &overall,
        "marketEqualWeighted": &market_equal_weighted, "byTimeToExpiryBucket": &by_bucket, "byCategory": &by_category, "negRiskSimplexCoherence": &neg_risk,
    }))?;
    let report_id = config.report_id.as_deref().map_or_else(|| format!("gov:eval:pm-flb-calibration:{}", &evidence_digest[..12]), str::to_owned);
    let prediction_metrics = PredictionMetricsSpec {
        brier_score: round_to(overall.brier_score_page_clemen, 8), market_brier_score: Some(round_to(overall.brier_score_market, 8)),
        cumulative_brier_advantage: Some(round_to(overall.brier_advantage_page_clemen, 8)), log_loss: Some(round_to(overall.log_loss_page_clemen, 8)),
        log_loss_advantage: Some(round_to(overall.log_loss_advantage_page_clemen, 8)), ece: Some(round_to(overall.ece_page_clemen, 8)),
        annualized_excess_return_bps: Some(round_to(overall.annualized_excess_return_bps, 4)), risk_free_rate_pct: Some(round_to(config.risk_free_rate * 100.0, 6)),
        neg_risk_simplex_drift: Some(round_to(neg_risk.max_abs_page_clemen_drift, 8)), maker_queue_sensitivity_bps: None, sample_count: overall.trade_count as u64,
    };
    let prediction_metrics_json = build_prediction_metrics_json(config, &overall, &by_bucket, &neg_risk, &sync_nr)?;
    let study = StudyPayload {
        study_id: config.study_id.to_owned(), title: "Polymarket Page & Clemen (2013) Favorite-Longshot Calibration & NegRisk Coherence Study".to_string(),
        owner: "research-agent".to_string(), paradigm: "prediction_parity".to_string(), hypothesis_axis: "calibration".to_string(),
        research_allocation_mode: "manual".to_string(), target_metric: "annualized_excess_return_bps_and_brier_advantage".to_string(),
        target_threshold: 0.0, problem: "Test Page & Clemen FLB calibration on SII Polymarket fills after V2 f*p*(1-p) fee, r_f hurdle, and NegRisk coherence.".to_string(),
        period_from, period_to, dataset_family: SII_DATASET_FAMILY.to_string(), known_at: known_at.to_owned(),
    };
    let evaluation_report = EvaluationReportPayload {
        report_id, study_ref: config.study_id.to_owned(), split_ref: config.split_id.as_deref().map(str::to_owned),
        conclusion, evaluator_role: "offline-calibration-study".to_string(), protocol_version: "pm-flb-calibration-v1".to_string(),
        metrics: PerformanceMetrics {
            net_return_bps: Some(round_to(overall.net_return_bps, 6)), gross_return_bps: Some(round_to(overall.gross_return_bps, 6)),
            gross_accounting_basis: "pre_all_costs".to_string(), realized_slippage_bps: None, sharpe: None,
            win_rate: Some(round_to(overall.strategy_win_rate, 6)), trade_count: overall.strategy_actionable_trades as u64,
            mean_net_bps: Some(round_to(overall.net_return_bps, 6)), net_pnl: None, quote_asset: None,
        },
        cost_breakdown: ExecutionCostBreakdown::partial_onchain_v2_fee(round_to(overall.mean_v2_fee_bps, 6),
            "SII on-chain fills include V2 fee f*p*(1-p) (financingBps=0.0; r_f in predictionMetrics) and exclude L2 slippage (SII-NO-L2-QUOTES).".to_string()),
        prediction_metrics, prediction_metrics_json, evidence_digest, known_at,
        data_classification: DataClassification::internal(), markings: Vec::new(),
    };
    let mut artifact = CalibrationStudyArtifact {
        schema_version: ARTIFACT_SCHEMA_VERSION.to_string(), source_id: SII_SOURCE_ID.to_string(),
        dataset_family: SII_DATASET_FAMILY.to_string(), executable: false, study, evaluation_report,
        join_stats, boundary_verification: boundary_check, overall, market_equal_weighted,
        by_time_to_expiry_bucket: by_bucket, by_category, by_category_and_bucket: by_cat_bucket,
        neg_risk_simplex_coherence: neg_risk, synchronized_neg_risk_coherence: sync_nr, artifact_sha256: String::new(),
    };
    let mut val = serde_json::to_value(&artifact).map_err(CoreError::from)?;
    if let Some(obj) = val.as_object_mut() { obj.remove("artifactSha256"); }
    artifact.artifact_sha256 = sha256_canonical(&val)?;
    Ok(artifact)
}

fn validate_config(c: &CalibrationConfig) -> Result<(), CalibrationError> {
    if !c.delta.is_finite() || c.delta <= 0.0 || !c.gamma.is_finite() || c.gamma <= 0.0 || !c.fee_rate.is_finite() || c.fee_rate < 0.0 || !c.risk_free_rate.is_finite() || !c.min_expiry_days.is_finite() || c.min_expiry_days <= 0.0 || !c.coherence_tol.is_finite() || c.coherence_tol < 0.0 {
        return Err(CalibrationError::InvalidParameter { code: "invalid_calibration_config", message: "CalibrationConfig parameters must be finite and in valid domain".to_string() });
    }
    Ok(())
}
struct ResolvedMarket<'a> { event_id: &'a str, category: String, neg_risk: bool, end_date_s: f64, updated_at_s: Option<f64>, outcome: u8 }
fn join_markets_and_trades(markets: &[SiiMarketRecord], trades: &[SiiQuantTrade], as_of_s: Option<f64>, config: &CalibrationConfig) -> Result<(Vec<TradeObservation>, JoinStats), CalibrationError> {
    let mut stats = JoinStats { raw_market_count: markets.len(), raw_trade_count: trades.len(), ..JoinStats::default() };
    let mut idx: HashMap<&str, ResolvedMarket<'_>> = HashMap::with_capacity(markets.len());
    for m in markets {
        if config.bulk_backfill_filter == BulkBackfillFilter::Exclude20260416Artifact && is_gamma_bulk_backfill_end_date_artifact(m) { stats.skipped_bulk_backfill_artifact_count += 1; continue; }
        let end_s = match (m.end_date_s, m.end_date_utc.as_deref()) { (Some(s), _) if s.is_finite() => s, (_, Some(raw)) => parse_utc_timestamp(raw)?.0, _ => continue };
        let Some(outcome) = resolve_market_outcome(m, config.outcome_mode) else { continue };
        idx.insert(m.id.as_str(), ResolvedMarket { event_id: m.event_id.as_str(), category: infer_market_category(m.category.as_deref(), &m.slug, &m.question), neg_risk: m.neg_risk, end_date_s: end_s, updated_at_s: m.updated_at_s, outcome });
    }
    let known: HashSet<&str> = markets.iter().map(|m| m.id.as_str()).collect();
    let mut obs = Vec::with_capacity(trades.len());
    for t in trades {
        let Some(m) = idx.get(t.market_id.as_str()) else {
            if known.contains(t.market_id.as_str()) { stats.skipped_unresolved_count += 1; } else { stats.skipped_unmatched_market_count += 1; }
            continue;
        };
        if !t.price.is_finite() || !(0.0 < t.price && t.price < 1.0) { stats.skipped_bad_price_count += 1; continue; }
        if let Some(cut) = as_of_s {
            if t.timestamp_s > cut { stats.skipped_post_as_of_count += 1; continue; }
            if m.end_date_s > cut || (config.updated_at_filter == UpdatedAtFilter::StrictBeforeAsOf && m.updated_at_s.is_some_and(|u| u > cut)) { stats.skipped_unresolved_as_of_count += 1; continue; }
        }
        if t.timestamp_s > m.end_date_s { stats.skipped_post_end_date_count += 1; continue; }
        obs.push(TradeObservation { market_id: t.market_id.to_owned(), event_id: m.event_id.to_owned(), category: m.category.to_owned(), neg_risk: m.neg_risk, timestamp_s: t.timestamp_s, end_date_s: m.end_date_s, days_to_expiry: ((m.end_date_s - t.timestamp_s) / 86_400.0).max(0.0), price: t.price, outcome: m.outcome, usd_amount: if t.usd_amount.is_finite() && t.usd_amount > 0.0 { t.usd_amount } else { 1.0 } });
    }
    stats.eligible_trade_count = obs.len();
    Ok((obs, stats))
}
type Stratified = (Vec<BucketMetrics>, Vec<CategoryMetrics>, Vec<CategoryBucketMetrics>);
fn compute_stratified_breakdowns(refs: &[&TradeObservation], config: &CalibrationConfig) -> Result<Stratified, CalibrationError> {
    let mut by_b: BTreeMap<TteBucket, Vec<&TradeObservation>> = BTreeMap::new();
    let mut by_c: BTreeMap<&str, Vec<&TradeObservation>> = BTreeMap::new();
    let mut by_cb: BTreeMap<(&str, TteBucket), Vec<&TradeObservation>> = BTreeMap::new();
    for &o in refs { let b = TteBucket::from_days(o.days_to_expiry); by_b.entry(b).or_default().push(o); by_c.entry(o.category.as_str()).or_default().push(o); by_cb.entry((o.category.as_str(), b)).or_default().push(o); }
    let mut buckets = Vec::new();
    for b in TteBucket::ALL { if let Some(g) = by_b.get(&b) { buckets.push(BucketMetrics { bucket: b, metrics: compute_slice_metrics(g, config)? }); } }
    let mut cats = Vec::new();
    for (c, g) in by_c { cats.push(CategoryMetrics { category: c.to_string(), metrics: compute_slice_metrics(&g, config)? }); }
    let mut cat_b = Vec::new();
    for ((c, b), g) in by_cb { cat_b.push(CategoryBucketMetrics { category: c.to_string(), bucket: b, metrics: compute_slice_metrics(&g, config)? }); }
    Ok((buckets, cats, cat_b))
}
fn build_prediction_metrics_json(c: &CalibrationConfig, o: &SliceMetrics, by_b: &[BucketMetrics], nr: &NegRiskCoherenceSummary, snr: &NegRiskCoherenceSummary) -> Result<String, CalibrationError> {
    let buckets: Vec<Value> = by_b.iter().map(|b| json!({ "bucket": b.bucket.as_str(), "tradeCount": b.metrics.trade_count, "brierScore": round_to(b.metrics.brier_score_page_clemen, 8), "marketBrierScore": round_to(b.metrics.brier_score_market, 8), "brierAdvantage": round_to(b.metrics.brier_advantage_page_clemen, 8), "ece": round_to(b.metrics.ece_page_clemen, 8), "annualizedExcessReturnBps": round_to(b.metrics.annualized_excess_return_bps, 4) })).collect();
    let detail = json!({
        "baselineDelta": c.delta, "baselineGamma": c.gamma, "v2FeeRate": c.fee_rate, "riskFreeRateAnnual": c.risk_free_rate,
        "annualizedNetReturnBps": round_to(o.annualized_net_return_bps, 4), "brierScoreFitted": o.brier_score_fitted.map(|v| round_to(v, 8)),
        "brierAdvantageFitted": o.brier_advantage_fitted.map(|v| round_to(v, 8)), "logLossMarket": round_to(o.log_loss_market, 8),
        "eceMarket": round_to(o.ece_market, 8), "fittedOverall": &o.fitted, "byTimeToExpiryBucket": buckets,
        "negRiskSimplexCoherence": { "checkedEventCount": nr.checked_event_count, "violationCount": nr.violation_count, "violationRate": round_to(nr.violation_rate, 6), "maxAbsPageClemenDrift": round_to(nr.max_abs_page_clemen_drift, 8), "requiresSimplexRenormalization": nr.requires_simplex_renormalization },
        "synchronizedNegRiskSimplex": { "checkedEventCount": snr.checked_event_count, "violationCount": snr.violation_count, "violationRate": round_to(snr.violation_rate, 6), "maxAbsPageClemenDrift": round_to(snr.max_abs_page_clemen_drift, 8) },
    });
    let s = to_canonical_json(&detail)?;
    if s.len() <= MAX_PREDICTION_METRICS_JSON_BYTES { return Ok(s); }
    Ok(to_canonical_json(&json!({ "baselineDelta": c.delta, "baselineGamma": c.gamma, "v2FeeRate": c.fee_rate, "riskFreeRateAnnual": c.risk_free_rate, "truncated": true, "negRiskRequiresRenormalization": nr.requires_simplex_renormalization }))?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical::sha256_canonical_value;
    use crate::types::{parse_and_verify_boundary_json, BOUNDARY_PROJECTION_VERSION};

    enum MarketKind { Standard, NegRisk }

    fn make_test_boundary() -> VerifiedBoundary {
        let wins = json!([
            { "windowId": "gov:boundary:win:pm-val", "role": "validation", "rangeFrom": "2026-09-01T00:00:00.000Z", "rangeTo": "2026-11-01T00:00:00.000Z", "purgeGapSeconds": 86400 },
            { "windowId": "gov:boundary:win:pm-holdout", "role": "sealed_holdout", "rangeFrom": "2026-11-01T00:00:00.000Z", "rangeTo": "2026-12-31T23:59:59.000Z", "purgeGapSeconds": 86400 }
        ]);
        let (gen_at, exp_at) = ("2026-12-27T00:00:00.000Z", "2027-01-27T00:00:00.000Z");
        let digest = sha256_canonical_value(&json!({
            "boundaryProjectionVersion": BOUNDARY_PROJECTION_VERSION, "datasetFamily": SII_DATASET_FAMILY,
            "boundaryAuthorityProducer": "independent-evaluator", "boundaryCompleteness": "complete",
            "boundaryGeneratedAt": gen_at, "boundaryExpiresAt": exp_at, "protectedWindowCount": 2,
            "protectedWindows": wins, "restrictedRefDigests": [],
        }));
        let raw = json!({ "validationSplitProperties": {
            "boundaryProjectionVersion": BOUNDARY_PROJECTION_VERSION, "datasetFamily": SII_DATASET_FAMILY,
            "boundaryAuthorityProducer": "independent-evaluator", "boundaryCompleteness": "complete",
            "boundaryGeneratedAt": gen_at, "boundaryExpiresAt": exp_at, "protectedWindowCount": 2,
            "protectedWindowsJson": wins.to_string(), "restrictedRefDigestsJson": "[]", "boundaryIntegrityDigest": digest,
        }}).to_string();
        let (now_s, _) = parse_utc_timestamp("2026-12-28T00:00:00Z").expect("now");
        parse_and_verify_boundary_json(&raw, SII_DATASET_FAMILY, Some(now_s)).expect("boundary")
    }

    fn mk_market(id: &str, ev: &str, cat: Option<&str>, end_s: f64, outcome_prices: &str, kind: MarketKind) -> SiiMarketRecord {
        SiiMarketRecord {
            id: id.to_string(), event_id: ev.to_string(), question: format!("Q {id}"), slug: format!("s-{id}"),
            condition_id: None, category: cat.map(str::to_string), neg_risk: matches!(kind, MarketKind::NegRisk),
            closed: Some(true), token1: None, token2: None, outcome1_label: "YES".to_string(),
            outcome_prices_raw: Some(outcome_prices.to_string()), winning_outcome_raw: None,
            created_at_s: None, end_date_s: Some(end_s), end_date_utc: None, updated_at_s: Some(end_s), resolved_at_s: None,
        }
    }

    #[test]
    fn page_clemen_curve_v2_fee_and_683d_vs_7d_hurdle() {
        for p in [0.05, 0.25, 0.50, 0.75, 0.95] { assert!((page_clemen_pi(p, 1.0, 1.0).expect("id") - p).abs() < 1e-10); }
        let (pi10, pi90) = (page_clemen_pi(0.10, 0.94, 0.80).expect("pi10"), page_clemen_pi(0.90, 0.94, 0.80).expect("pi90"));
        assert!(pi10 < 0.10 && pi90 > 0.90 && page_clemen_pi(0.5, 0.0, 0.8).is_err() && page_clemen_pi(f64::NAN, 0.94, 0.8).is_err());
        assert!((polymarket_v2_fee(0.5, 0.02).expect("f5") - 0.005).abs() < 1e-12);
        assert!((polymarket_v2_fee(0.2, 0.02).expect("f2") - polymarket_v2_fee(0.8, 0.02).expect("f8")).abs() < 1e-12);
        let r683 = expected_annualized_excess_return(&ExpectedReturnRequest { price: 0.90, model_prob: pi90, days_to_expiry: 683.0, side: TradeSide::Yes, fee_rate: 0.02, risk_free_rate: 0.045, min_expiry_days: DEFAULT_MIN_EXPIRY_DAYS }).expect("683d");
        let r7 = expected_annualized_excess_return(&ExpectedReturnRequest { price: 0.90, model_prob: pi90, days_to_expiry: 7.0, side: TradeSide::Yes, fee_rate: 0.02, risk_free_rate: 0.045, min_expiry_days: DEFAULT_MIN_EXPIRY_DAYS }).expect("7d");
        let rno = expected_annualized_excess_return(&ExpectedReturnRequest { price: 0.10, model_prob: pi10, days_to_expiry: 7.0, side: TradeSide::No, fee_rate: 0.02, risk_free_rate: 0.045, min_expiry_days: DEFAULT_MIN_EXPIRY_DAYS }).expect("no");
        assert!(r683.expected_holding_return > 0.0 && r683.annualized_excess_return < 0.0 && r7.annualized_excess_return > 1.0 && rno.annualized_excess_return > 0.0);
    }

    #[test]
    fn mle_recovers_page_clemen_parameters() {
        let (mut prices, mut outcomes) = (Vec::new(), Vec::new());
        for p in [0.05, 0.10, 0.20, 0.35, 0.50, 0.65, 0.80, 0.90, 0.95] {
            let wins = (page_clemen_pi(p, 0.94, 0.80).expect("pi") * 200.0).round() as usize;
            prices.extend(std::iter::repeat_n(p, 200));
            outcomes.extend(std::iter::repeat_n(1u8, wins));
            outcomes.extend(std::iter::repeat_n(0u8, 200 - wins));
        }
        let fit = fit_page_clemen_mle(&prices, &outcomes);
        assert!(fit.converged && (fit.delta.expect("d") - 0.94).abs() < 0.03 && (fit.gamma.expect("g") - 0.80).abs() < 0.03);
        assert!(!fit_page_clemen_mle(&[0.5, 0.6], &[1, 1]).converged);
    }

    #[test]
    fn sii_native_outcome_prices_category_and_tte_buckets() {
        assert_eq!(parse_sii_outcome_prices("['1', '0']", OutcomeResolutionMode::StrictCrispBinaryOnly), Some(1));
        assert_eq!(parse_sii_outcome_prices("['0', '1']", OutcomeResolutionMode::StrictCrispBinaryOnly), Some(0));
        assert_eq!(parse_sii_outcome_prices("['0.5', '0.5']", OutcomeResolutionMode::AllowNearSettlement09995), None);
        assert_eq!(parse_sii_outcome_prices("['0.9995', '0.0005']", OutcomeResolutionMode::StrictCrispBinaryOnly), None);
        assert_eq!(parse_sii_outcome_prices("['0.9995', '0.0005']", OutcomeResolutionMode::AllowNearSettlement09995), Some(1));
        let mut custom = mk_market("c", "e", None, 100.0, "['0.5', '0.5']", MarketKind::Standard);
        custom.outcome1_label = "Trump".to_string(); custom.winning_outcome_raw = Some("Trump".to_string());
        assert_eq!(resolve_market_outcome(&custom, OutcomeResolutionMode::StrictCrispBinaryOnly), Some(1));
        assert_eq!(infer_market_category(None, "us-election-2024", "Will Trump win?"), "politics");
        assert_eq!(infer_market_category(None, "btc-updown-5m", "Bitcoin above 100k?"), "crypto");
        assert_eq!(infer_market_category(None, "nba-lakers-celtics", "Lakers vs Celtics"), "sports");
        assert_eq!(infer_market_category(None, "london-weather", "Temp in London?"), "other");
        assert_eq!([2.0, 15.0, 60.0, 200.0, 400.0].map(TteBucket::from_days), TteBucket::ALL);
    }

    #[test]
    fn end_to_end_determinism_spec_parity_mean_net_bps_and_negrisk_gate() {
        let boundary = make_test_boundary();
        let (base_s, _) = parse_utc_timestamp("2026-07-10T00:00:00Z").expect("base");
        let (mut markets, mut trades) = (Vec::new(), Vec::new());
        for i in 0..10 {
            let id = format!("f_{i}");
            markets.push(mk_market(&id, &format!("ef_{i}"), Some("politics"), base_s + 5.0 * 86_400.0, "['1', '0']", MarketKind::Standard));
            trades.push(SiiQuantTrade { market_id: id, timestamp_s: base_s, price: 0.90, usd_amount: 100.0 });
        }
        let cfg_inc = CalibrationConfig { known_at_utc: Some("2026-12-28T00:00:00.000Z".to_string()), ..CalibrationConfig::default() };
        assert_eq!(run_calibration_study(&boundary, &markets, &trades, &cfg_inc).expect("inc").evaluation_report.conclusion, EvaluationConclusion::Inconclusive);
        let a10 = run_calibration_study(&boundary, &markets, &trades, &CalibrationConfig { min_trades_for_conclusion: 5, ..cfg_inc }).expect("10 trades");
        let exp_bps = ((1.0 - (0.90 + 0.02 * 0.90 * 0.10)) / (0.90 + 0.02 * 0.90 * 0.10)) * 10_000.0;
        assert!((a10.evaluation_report.metrics.mean_net_bps.expect("mean") - exp_bps).abs() < 1e-4);
        assert_eq!(a10.evaluation_report.cost_breakdown.financing_bps, Some(0.0));
        assert!(!a10.executable && a10.evaluation_report.conclusion == EvaluationConclusion::MeetsObjectives);
        assert_eq!(serde_json::to_value(&a10.evaluation_report.prediction_metrics).expect("pm").as_object().expect("obj").len(), 10);
        let parsed_pm: Value = serde_json::from_str(&a10.evaluation_report.prediction_metrics_json).expect("valid pm json");
        assert!(parsed_pm.get("byTimeToExpiryBucket").is_some() && parsed_pm.get("negRiskSimplexCoherence").is_some());
        for i in 0..25 {
            let id = format!("l_{i}");
            markets.push(mk_market(&id, &format!("el_{i}"), Some("sports"), base_s + 20.0 * 86_400.0, "['0', '1']", MarketKind::Standard));
            trades.push(SiiQuantTrade { market_id: id, timestamp_s: base_s, price: 0.10, usd_amount: 100.0 });
        }
        for leg in 0..5 {
            let id = format!("nr_{leg}");
            markets.push(mk_market(&id, "ev_nr_5way", Some("politics"), base_s + 45.0 * 86_400.0, if leg == 0 { "['1', '0']" } else { "['0', '1']" }, MarketKind::NegRisk));
            trades.push(SiiQuantTrade { market_id: id, timestamp_s: base_s + 3600.0, price: 0.20, usd_amount: 50.0 });
        }
        let cfg = CalibrationConfig { known_at_utc: Some("2026-12-28T00:00:00.000Z".to_string()), ..CalibrationConfig::default() };
        let (a1, a2) = (run_calibration_study(&boundary, &markets, &trades, &cfg).expect("a1"), run_calibration_study(&boundary, &markets, &trades, &cfg).expect("a2"));
        assert_eq!(a1.artifact_sha256, a2.artifact_sha256);
        assert_eq!((a1.neg_risk_simplex_coherence.violation_count, a1.synchronized_neg_risk_coherence.violation_count), (1, 1));
        assert_eq!((a1.evaluation_report.conclusion, a1.market_equal_weighted.unique_market_count), (EvaluationConclusion::DoesNotMeet, 40));
        assert_eq!(run_calibration_study(&boundary, &markets, &trades, &CalibrationConfig { weighting_mode: WeightingMode::MarketEqualWeighted, ..cfg }).expect("mew").overall.trade_count, 40);
    }

    #[test]
    fn fail_closed_boundary_pit_as_of_airgap_and_bulk_artifact() {
        let boundary = make_test_boundary();
        let (sep_s, _) = parse_utc_timestamp("2026-09-10T00:00:00Z").expect("sep");
        let (aug31_s, _) = parse_utc_timestamp("2026-08-31T12:00:00Z").expect("aug31");
        let (july_s, _) = parse_utc_timestamp("2026-07-10T00:00:00Z").expect("july");
        assert_eq!(run_calibration_study(&boundary, &[], &[SiiQuantTrade { market_id: "m".into(), timestamp_s: sep_s, price: 0.5, usd_amount: 10.0 }], &CalibrationConfig::default()).unwrap_err().error_code(), "protected_window_temporal_overlap");
        assert_eq!(run_calibration_study(&boundary, &[], &[SiiQuantTrade { market_id: "m".into(), timestamp_s: aug31_s, price: 0.5, usd_amount: 10.0 }], &CalibrationConfig::default()).unwrap_err().error_code(), "protected_window_purge_gap_violation");
        assert_eq!(run_calibration_study(&boundary, &[], &[], &CalibrationConfig { airgap: ExecutionAirgap::ExecutableForbidden, ..CalibrationConfig::default() }).unwrap_err().error_code(), "airgap_violation");
        let bulk_m = mk_market("m_bulk", "e", None, GAMMA_BULK_BACKFILL_LO_S + 1208.0, "['1', '0']", MarketKind::Standard);
        assert!(is_gamma_bulk_backfill_end_date_artifact(&bulk_m));
        assert_eq!(run_calibration_study(&boundary, &[bulk_m], &[SiiQuantTrade { market_id: "m_bulk".into(), timestamp_s: july_s, price: 0.5, usd_amount: 10.0 }], &CalibrationConfig::default()).unwrap_err().error_code(), "no_eligible_resolved_trades");
        let m_early = mk_market("m_e", "ee", Some("politics"), july_s + 3.0 * 86_400.0, "['1', '0']", MarketKind::Standard);
        let mut m_late_upd = mk_market("m_u", "eu", Some("politics"), july_s + 3.0 * 86_400.0, "['1', '0']", MarketKind::Standard);
        m_late_upd.updated_at_s = Some(july_s + 20.0 * 86_400.0);
        let pit_cfg = CalibrationConfig { as_of_utc: Some("2026-07-20T00:00:00Z".to_string()), updated_at_filter: UpdatedAtFilter::StrictBeforeAsOf, ..CalibrationConfig::default() };
        let pit_res = run_calibration_study(&boundary, &[m_early, m_late_upd], &[
            SiiQuantTrade { market_id: "m_e".into(), timestamp_s: july_s, price: 0.85, usd_amount: 50.0 },
            SiiQuantTrade { market_id: "m_u".into(), timestamp_s: july_s, price: 0.85, usd_amount: 50.0 },
            SiiQuantTrade { market_id: "m_missing".into(), timestamp_s: july_s, price: 0.50, usd_amount: 10.0 },
            SiiQuantTrade { market_id: "m_e".into(), timestamp_s: july_s, price: 1.0, usd_amount: 10.0 },
            SiiQuantTrade { market_id: "m_e".into(), timestamp_s: july_s + 5.0 * 86_400.0, price: 0.85, usd_amount: 10.0 },
        ], &pit_cfg).expect("pit");
        assert_eq!((pit_res.overall.trade_count, pit_res.join_stats.skipped_unresolved_as_of_count, pit_res.join_stats.skipped_unmatched_market_count, pit_res.join_stats.skipped_bad_price_count, pit_res.join_stats.skipped_post_end_date_count), (1, 1, 1, 1, 1));
        assert_eq!(run_calibration_study_with_boundary_file(Path::new("/tmp/nonexistent-monday-boundary-99999.json"), &[], &[], &CalibrationConfig::default()).unwrap_err().error_code(), "missing_boundary_file");
    }
}
