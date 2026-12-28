use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;

use crate::canonical::{parse_utc_timestamp, sha256_canonical_value, utc_now_secs};

pub const SII_SOURCE_ID: &str = "gov:hist-src:sii-polymarket-data";
pub const SII_DATASET_FAMILY: &str = "monday.polymarket_onchain.v1";
pub const PMXT_SOURCE_ID: &str = "gov:hist-src:pmxt-telonex-l2";
pub const PMXT_DATASET_FAMILY: &str = "monday.polymarket_l2.v1";
pub const BOUNDARY_PROJECTION_VERSION: &str = "monday.protected_window_boundary.v1";
pub const MIN_PURGE_GAP_SECONDS: i64 = 86_400;
pub const DEFAULT_RISK_FREE_RATE: f64 = 0.045;
pub const DEFAULT_V2_FEE_RATE: f64 = 0.02;
pub const ALLOWED_BOUNDARY_PRODUCERS: [&str; 3] = [
    "proerror77/monday",
    "independent-evaluator",
    "operator",
];

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("{code}: {message}")]
    InvalidInput { code: &'static str, message: String },

    #[error("boundary violation ({code}): {message}")]
    BoundaryViolation { code: &'static str, message: String },

    #[error("airgap violation: {message}")]
    AirgapViolation { message: String },

    #[error("json serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

impl CoreError {
    pub fn error_code(&self) -> &'static str {
        match self {
            Self::InvalidInput { code, .. } | Self::BoundaryViolation { code, .. } => code,
            Self::AirgapViolation { .. } => "airgap_violation",
            Self::Serialization(_) => "serialization_error",
            Self::Io(_) => "io_error",
        }
    }
}

/// Typed airgap mode replacing raw `bool` parameters (enforces ADR-0005 / §7.3 `executable: false`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExecutionAirgap {
    NonExecutable,
    ExecutableForbidden,
}

impl ExecutionAirgap {
    pub fn assert_non_executable(self) -> Result<(), CoreError> {
        match self {
            Self::NonExecutable => Ok(()),
            Self::ExecutableForbidden => Err(CoreError::AirgapViolation {
                message: "Research analytics must always emit executable=false (ADR-0005 / §7.3)"
                    .to_string(),
            }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OutcomeSide {
    #[serde(rename = "UP_YES")]
    UpYes,
    #[serde(rename = "DN_NO")]
    DownNo,
    #[serde(rename = "UNKNOWN")]
    Unknown,
}

impl OutcomeSide {
    /// Parses outcome label strings, preserving `"0"`, `"0.0"`, `"false"`, `"no"`, `"down"`, `"dn"`, `"token2"` -> `DownNo`.
    pub fn from_raw_str(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "yes" | "up" | "token1" | "1" | "1.0" | "true" | "outcome1" | "long" | "over" => {
                Self::UpYes
            }
            "no" | "down" | "dn" | "token2" | "0" | "0.0" | "false" | "outcome2" | "short"
            | "under" => Self::DownNo,
            _ => Self::Unknown,
        }
    }

    /// Parses outcome from a JSON value, explicitly preserving numeric `0`/`0.0` and boolean `false` as `DownNo`.
    pub fn from_json_value(value: &Value) -> Self {
        match value {
            Value::Null => Self::Unknown,
            Value::Bool(true) => Self::UpYes,
            Value::Bool(false) => Self::DownNo,
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    return match i {
                        1 => Self::UpYes,
                        0 => Self::DownNo,
                        _ => Self::Unknown,
                    };
                }
                if let Some(f) = n.as_f64() {
                    if (f - 1.0).abs() < 1e-12 {
                        return Self::UpYes;
                    }
                    if f.abs() < 1e-12 {
                        return Self::DownNo;
                    }
                }
                Self::Unknown
            }
            Value::String(s) => Self::from_raw_str(s),
            Value::Array(_) | Value::Object(_) => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TradeDirection {
    #[serde(rename = "BUY")]
    Buy,
    #[serde(rename = "SELL")]
    Sell,
}

impl TradeDirection {
    pub fn from_raw_str(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "BUY" | "B" | "BID" | "LONG" => Some(Self::Buy),
            "SELL" | "S" | "ASK" | "SHORT" => Some(Self::Sell),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LiquidityRole {
    #[serde(rename = "maker")]
    Maker,
    #[serde(rename = "taker")]
    Taker,
    #[serde(rename = "unknown")]
    Unknown,
}

impl LiquidityRole {
    pub fn from_raw_str(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "maker" | "m" | "passive" | "limit" => Self::Maker,
            "taker" | "t" | "aggressive" | "market" => Self::Taker,
            _ => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EvaluationConclusion {
    #[serde(rename = "meets_objectives")]
    MeetsObjectives,
    #[serde(rename = "does_not_meet")]
    DoesNotMeet,
    #[serde(rename = "inconclusive")]
    Inconclusive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CostCoverage {
    #[serde(rename = "complete")]
    Complete,
    #[serde(rename = "partial")]
    Partial,
    #[serde(rename = "unknown")]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DataClassification {
    pub sensitivity: String,
    pub compartments: Vec<String>,
}

impl DataClassification {
    pub fn internal() -> Self {
        Self {
            sensitivity: "INTERNAL".to_string(),
            compartments: Vec::new(),
        }
    }
}

/// Exact MondayV3 `3.12.0` `PredictionMetricsSpec` StructType (`solution-v3/ontology/types.mjs`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PredictionMetricsSpec {
    pub brier_score: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_brier_score: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cumulative_brier_advantage: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_loss: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_loss_advantage: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ece: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub annualized_excess_return_bps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub risk_free_rate_pct: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub neg_risk_simplex_drift: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub maker_queue_sensitivity_bps: Option<f64>,
    pub sample_count: u64,
}

/// Exact MondayV3 `PerformanceMetrics` StructType (`solution-v3/ontology/types.mjs`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PerformanceMetrics {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub net_return_bps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gross_return_bps: Option<f64>,
    pub gross_accounting_basis: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub realized_slippage_bps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sharpe: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub win_rate: Option<f64>,
    pub trade_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mean_net_bps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub net_pnl: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_asset: Option<String>,
}

/// Exact MondayV3 `ExecutionCostBreakdown` StructType (`solution-v3/ontology/types.mjs`).
/// Enforces `verifyEvaluationCostIdentityGuard`: `financingBps` stays `0.0` (opportunity-cost
/// `riskFreeRatePct` belongs in `PredictionMetricsSpec`) so `sum(components) == totalCostBps`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionCostBreakdown {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub venue_fee_bps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network_fee_bps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slippage_bps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub financing_bps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rebalance_amortized_bps: Option<f64>,
    pub total_cost_bps: f64,
    pub coverage: CostCoverage,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unverified_notes: Option<String>,
}

impl ExecutionCostBreakdown {
    pub fn complete_trade_costs(venue_fee_bps: f64, slippage_bps: f64) -> Self {
        Self {
            venue_fee_bps: Some(venue_fee_bps),
            network_fee_bps: Some(0.0),
            slippage_bps: Some(slippage_bps),
            financing_bps: Some(0.0),
            rebalance_amortized_bps: Some(0.0),
            total_cost_bps: venue_fee_bps + slippage_bps,
            coverage: CostCoverage::Complete,
            unverified_notes: None,
        }
    }

    pub fn partial_onchain_v2_fee(venue_fee_bps: f64, unverified_notes: String) -> Self {
        Self {
            venue_fee_bps: Some(venue_fee_bps),
            network_fee_bps: Some(0.0),
            slippage_bps: Some(0.0),
            financing_bps: Some(0.0),
            rebalance_amortized_bps: None,
            total_cost_bps: venue_fee_bps,
            coverage: CostCoverage::Partial,
            unverified_notes: Some(unverified_notes),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProtectedWindow {
    pub window_id: String,
    #[serde(default)]
    pub role: String,
    pub range_from: String,
    pub range_to: String,
    #[serde(default = "default_purge_gap_seconds")]
    pub purge_gap_seconds: i64,
}

fn default_purge_gap_seconds() -> i64 {
    MIN_PURGE_GAP_SECONDS
}

#[derive(Debug, Clone, PartialEq)]
pub struct ParsedProtectedWindow {
    pub window_id: String,
    pub role: String,
    pub range_from: String,
    pub range_to: String,
    pub from_s: f64,
    pub to_s: f64,
    pub purge_s: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProtectedWindowBoundary {
    pub boundary_projection_version: String,
    pub dataset_family: String,
    pub boundary_authority_producer: String,
    pub boundary_completeness: String,
    pub boundary_generated_at: String,
    pub boundary_expires_at: String,
    pub protected_window_count: usize,
    pub protected_windows_json: String,
    #[serde(default = "default_empty_json_array")]
    pub restricted_ref_digests_json: String,
    pub boundary_integrity_digest: String,
}

fn default_empty_json_array() -> String {
    "[]".to_string()
}

#[derive(Debug, Clone, PartialEq)]
pub struct VerifiedBoundary {
    pub boundary_integrity_digest: String,
    pub dataset_family: String,
    pub checked_window_count: usize,
    pub windows: Vec<ParsedProtectedWindow>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoundaryCheckResult {
    pub verified: bool,
    pub checked_window_count: usize,
    pub boundary_integrity_digest: String,
}

impl VerifiedBoundary {
    pub fn as_check_result(&self) -> BoundaryCheckResult {
        BoundaryCheckResult {
            verified: true,
            checked_window_count: self.checked_window_count,
            boundary_integrity_digest: self.boundary_integrity_digest.to_string(),
        }
    }
}

/// Fail-closed pre-read parser and cryptographic verifier for MondayV3 `monday.protected_window_boundary.v1`.
pub fn parse_and_verify_boundary_json(
    raw_json: &str,
    expected_dataset_family: &str,
    now_epoch_s: Option<f64>,
) -> Result<VerifiedBoundary, CoreError> {
    let root: Value = serde_json::from_str(raw_json).map_err(|e| CoreError::BoundaryViolation {
        code: "malformed_boundary_json",
        message: format!("Cannot parse boundary JSON: {e}"),
    })?;
    let props = root
        .get("validationSplitProperties")
        .or_else(|| root.get("actionInput"))
        .or_else(|| root.get("properties"))
        .unwrap_or(&root);
    if !props.is_object() {
        return Err(CoreError::BoundaryViolation {
            code: "invalid_boundary_structure",
            message: "Boundary payload must be a JSON object".to_string(),
        });
    }
    let boundary: ProtectedWindowBoundary =
        serde_json::from_value(props.clone()).map_err(|e| CoreError::BoundaryViolation {
            code: "invalid_boundary_structure",
            message: format!("Missing or malformed boundary fields: {e}"),
        })?;

    if boundary.boundary_projection_version != BOUNDARY_PROJECTION_VERSION {
        return Err(CoreError::BoundaryViolation {
            code: "invalid_boundary_projection_version",
            message: format!(
                "Unexpected boundaryProjectionVersion: {}",
                boundary.boundary_projection_version
            ),
        });
    }
    if boundary.dataset_family != expected_dataset_family {
        return Err(CoreError::BoundaryViolation {
            code: "boundary_dataset_family_mismatch",
            message: format!(
                "Boundary family '{}' != '{expected_dataset_family}'",
                boundary.dataset_family
            ),
        });
    }
    if boundary.boundary_completeness != "complete" {
        return Err(CoreError::BoundaryViolation {
            code: "incomplete_boundary_projection",
            message: "Boundary completeness must be 'complete'".to_string(),
        });
    }
    if !ALLOWED_BOUNDARY_PRODUCERS.contains(&boundary.boundary_authority_producer.as_str()) {
        return Err(CoreError::BoundaryViolation {
            code: "unauthorized_boundary_producer",
            message: format!(
                "Unauthorized boundary producer: {}",
                boundary.boundary_authority_producer
            ),
        });
    }

    let (gen_s, _) = parse_utc_timestamp(&boundary.boundary_generated_at).map_err(|e| {
        CoreError::BoundaryViolation {
            code: "invalid_boundary_timestamps",
            message: e.to_string(),
        }
    })?;
    let (exp_s, _) = parse_utc_timestamp(&boundary.boundary_expires_at).map_err(|e| {
        CoreError::BoundaryViolation {
            code: "invalid_boundary_timestamps",
            message: e.to_string(),
        }
    })?;
    let ref_now_s = now_epoch_s.unwrap_or_else(utc_now_secs);
    if gen_s >= exp_s {
        return Err(CoreError::BoundaryViolation {
            code: "invalid_boundary_timestamps",
            message: "boundaryGeneratedAt >= boundaryExpiresAt".to_string(),
        });
    }
    if ref_now_s >= exp_s {
        return Err(CoreError::BoundaryViolation {
            code: "expired_boundary_projection",
            message: "ProtectedWindowBoundary has expired".to_string(),
        });
    }

    let raw_windows_val: Value =
        serde_json::from_str(&boundary.protected_windows_json).map_err(|e| {
            CoreError::BoundaryViolation {
                code: "malformed_protected_windows_json",
                message: format!("Invalid protectedWindowsJson: {e}"),
            }
        })?;
    let raw_digests_val: Value = serde_json::from_str(&boundary.restricted_ref_digests_json)
        .map_err(|e| CoreError::BoundaryViolation {
            code: "malformed_protected_windows_json",
            message: format!("Invalid restrictedRefDigestsJson: {e}"),
        })?;
    let windows_arr = raw_windows_val
        .as_array()
        .ok_or_else(|| CoreError::BoundaryViolation {
            code: "malformed_protected_windows_json",
            message: "protectedWindowsJson must decode to a JSON array".to_string(),
        })?;
    if windows_arr.len() != boundary.protected_window_count {
        return Err(CoreError::BoundaryViolation {
            code: "protected_window_count_mismatch",
            message: format!(
                "protectedWindowCount {} != actual {}",
                boundary.protected_window_count,
                windows_arr.len()
            ),
        });
    }

    let digest_input = json!({
        "boundaryProjectionVersion": boundary.boundary_projection_version,
        "datasetFamily": boundary.dataset_family,
        "boundaryAuthorityProducer": boundary.boundary_authority_producer,
        "boundaryCompleteness": boundary.boundary_completeness,
        "boundaryGeneratedAt": boundary.boundary_generated_at,
        "boundaryExpiresAt": boundary.boundary_expires_at,
        "protectedWindowCount": boundary.protected_window_count,
        "protectedWindows": raw_windows_val,
        "restrictedRefDigests": raw_digests_val,
    });
    let expected_digest = sha256_canonical_value(&digest_input);
    if boundary.boundary_integrity_digest != expected_digest {
        return Err(CoreError::BoundaryViolation {
            code: "boundary_integrity_digest_mismatch",
            message: "Boundary SHA-256 integrity digest mismatch".to_string(),
        });
    }

    let mut parsed_windows = Vec::with_capacity(windows_arr.len());
    for win_val in windows_arr {
        let win: ProtectedWindow =
            serde_json::from_value(win_val.clone()).map_err(|e| CoreError::BoundaryViolation {
                code: "malformed_protected_windows_json",
                message: format!("Invalid protected window entry: {e}"),
            })?;
        let (from_s, _) = parse_utc_timestamp(&win.range_from).map_err(|e| {
            CoreError::BoundaryViolation {
                code: "malformed_protected_windows_json",
                message: e.to_string(),
            }
        })?;
        let (to_s, _) = parse_utc_timestamp(&win.range_to).map_err(|e| {
            CoreError::BoundaryViolation {
                code: "malformed_protected_windows_json",
                message: e.to_string(),
            }
        })?;
        let purge_s = win.purge_gap_seconds.max(MIN_PURGE_GAP_SECONDS) as f64;
        parsed_windows.push(ParsedProtectedWindow {
            window_id: win.window_id,
            role: win.role,
            range_from: win.range_from,
            range_to: win.range_to,
            from_s,
            to_s,
            purge_s,
        });
    }

    Ok(VerifiedBoundary {
        boundary_integrity_digest: expected_digest,
        dataset_family: boundary.dataset_family,
        checked_window_count: parsed_windows.len(),
        windows: parsed_windows,
    })
}

/// Loads and verifies a MondayV3 `ProtectedWindowBoundary` JSON file BEFORE reading any study data.
pub fn verify_boundary_file_before_read(
    path: &Path,
    expected_dataset_family: &str,
    now_epoch_s: Option<f64>,
) -> Result<VerifiedBoundary, CoreError> {
    if !path.is_file() {
        return Err(CoreError::BoundaryViolation {
            code: "missing_boundary_file",
            message: format!("Boundary JSON file not found: {}", path.display()),
        });
    }
    let raw = fs::read_to_string(path).map_err(|e| CoreError::BoundaryViolation {
        code: "missing_boundary_file",
        message: format!("Cannot read boundary JSON file {}: {e}", path.display()),
    })?;
    parse_and_verify_boundary_json(&raw, expected_dataset_family, now_epoch_s)
}

/// Fails closed if `ts_s` overlaps any protected window or violates its purge gap (>= 24h).
pub fn assert_timestamp_outside_protected_windows(
    ts_s: f64,
    boundary: &VerifiedBoundary,
) -> Result<(), CoreError> {
    for win in &boundary.windows {
        if ts_s >= win.from_s && ts_s <= win.to_s {
            return Err(CoreError::BoundaryViolation {
                code: "protected_window_temporal_overlap",
                message: format!(
                    "Timestamp overlaps protected window '{}' [{} .. {}]",
                    win.window_id, win.range_from, win.range_to
                ),
            });
        }
        let gap_s = if ts_s > win.to_s {
            ts_s - win.to_s
        } else {
            win.from_s - ts_s
        };
        if gap_s < win.purge_s {
            return Err(CoreError::BoundaryViolation {
                code: "protected_window_purge_gap_violation",
                message: format!(
                    "Timestamp violates {}s purge gap around protected window '{}' (actual gap {}s)",
                    win.purge_s as i64, win.window_id, gap_s as i64
                ),
            });
        }
    }
    Ok(())
}

/// Verifies a slice of timestamps against all protected windows and returns an attestation summary.
pub fn verify_timestamps_outside_protected_windows(
    timestamps_s: &[f64],
    boundary: &VerifiedBoundary,
) -> Result<BoundaryCheckResult, CoreError> {
    for &ts_s in timestamps_s {
        assert_timestamp_outside_protected_windows(ts_s, boundary)?;
    }
    Ok(boundary.as_check_result())
}

/// Shared SII market metadata row (covers both legacy CSV/JSON fixtures and native SII `v2026-12-24.1` `markets.parquet`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SiiMarketRecord {
    pub id: String,
    pub event_id: String,
    pub question: String,
    pub slug: String,
    pub condition_id: Option<String>,
    pub category: Option<String>,
    pub neg_risk: bool,
    pub closed: Option<bool>,
    pub token1: Option<String>,
    pub token2: Option<String>,
    pub outcome1_label: String,
    pub outcome_prices_raw: Option<String>,
    pub winning_outcome_raw: Option<String>,
    pub created_at_s: Option<f64>,
    pub end_date_s: Option<f64>,
    pub end_date_utc: Option<String>,
    pub updated_at_s: Option<f64>,
    pub resolved_at_s: Option<f64>,
}

/// Shared SII `quant.parquet` trade row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SiiQuantTrade {
    pub market_id: String,
    pub timestamp_s: f64,
    pub price: f64,
    pub usd_amount: f64,
}

/// Shared SII `users.parquet` / `trades.parquet` wallet fill row (solves `SII-SCHEMA-01..05`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SiiUserFill {
    pub wallet: String,
    pub market_id: String,
    pub token_id: Option<String>,
    pub nonusdc_side: Option<String>,
    pub raw_outcome: Option<String>,
    pub direction: TradeDirection,
    pub role: LiquidityRole,
    pub price: f64,
    pub shares: f64,
    pub usd_amount: Option<f64>,
    pub timestamp_s: f64,
    pub block_number: Option<u64>,
    pub time_to_expiry_sec: Option<f64>,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    enum DigestMode {
        Valid,
        Tampered,
    }

    fn sample_boundary_json(mode: DigestMode, expires_at: &str) -> String {
        let windows = json!([
            {
                "windowId": "gov:boundary:win:pm-onchain-oos-val-2026-09-to-2026-10",
                "role": "validation",
                "rangeFrom": "2026-09-01T00:00:00.000Z",
                "rangeTo": "2026-11-01T00:00:00.000Z",
                "purgeGapSeconds": 86400
            }
        ]);
        let gen_at = "2026-12-27T00:00:00.000Z";
        let digest = match mode {
            DigestMode::Tampered => "0".repeat(64),
            DigestMode::Valid => sha256_canonical_value(&json!({
                "boundaryProjectionVersion": BOUNDARY_PROJECTION_VERSION,
                "datasetFamily": SII_DATASET_FAMILY,
                "boundaryAuthorityProducer": "independent-evaluator",
                "boundaryCompleteness": "complete",
                "boundaryGeneratedAt": gen_at,
                "boundaryExpiresAt": expires_at,
                "protectedWindowCount": 1,
                "protectedWindows": windows,
                "restrictedRefDigests": [],
            })),
        };
        json!({
            "validationSplitProperties": {
                "boundaryProjectionVersion": BOUNDARY_PROJECTION_VERSION,
                "datasetFamily": SII_DATASET_FAMILY,
                "boundaryAuthorityProducer": "independent-evaluator",
                "boundaryCompleteness": "complete",
                "boundaryGeneratedAt": gen_at,
                "boundaryExpiresAt": expires_at,
                "protectedWindowCount": 1,
                "protectedWindowsJson": windows.to_string(),
                "restrictedRefDigestsJson": "[]",
                "boundaryIntegrityDigest": digest,
            }
        })
        .to_string()
    }

    #[test]
    fn outcome_side_preserves_zero_and_false_as_down_no() {
        assert_eq!(OutcomeSide::from_json_value(&json!(0)), OutcomeSide::DownNo);
        assert_eq!(OutcomeSide::from_json_value(&json!(0.0)), OutcomeSide::DownNo);
        assert_eq!(OutcomeSide::from_json_value(&json!(false)), OutcomeSide::DownNo);
        assert_eq!(OutcomeSide::from_raw_str("token2"), OutcomeSide::DownNo);
        assert_eq!(OutcomeSide::from_json_value(&json!(1)), OutcomeSide::UpYes);
        assert_eq!(OutcomeSide::from_json_value(&json!(true)), OutcomeSide::UpYes);
        assert_eq!(OutcomeSide::from_raw_str("token1"), OutcomeSide::UpYes);
        assert_eq!(OutcomeSide::from_json_value(&Value::Null), OutcomeSide::Unknown);
    }

    #[test]
    fn boundary_verification_enforces_digest_expiry_overlap_and_purge_gap() {
        let valid_raw = sample_boundary_json(DigestMode::Valid, "2027-01-27T00:00:00.000Z");
        let (now_s, _) = parse_utc_timestamp("2026-12-28T00:00:00Z").expect("now");
        let verified =
            parse_and_verify_boundary_json(&valid_raw, SII_DATASET_FAMILY, Some(now_s))
                .expect("valid boundary");
        assert_eq!(verified.checked_window_count, 1);

        // Safe July timestamp passes
        let (july_s, _) = parse_utc_timestamp("2026-07-10T00:00:00Z").expect("july");
        assert!(assert_timestamp_outside_protected_windows(july_s, &verified).is_ok());

        // Overlap in September fails closed
        let (sep_s, _) = parse_utc_timestamp("2026-09-10T00:00:00Z").expect("sep");
        let err_ov = assert_timestamp_outside_protected_windows(sep_s, &verified).unwrap_err();
        assert_eq!(err_ov.error_code(), "protected_window_temporal_overlap");

        // Purge gap violation (< 24h before Sep 1) fails closed
        let (aug31_s, _) = parse_utc_timestamp("2026-08-31T12:00:00Z").expect("aug31");
        let err_pg = assert_timestamp_outside_protected_windows(aug31_s, &verified).unwrap_err();
        assert_eq!(err_pg.error_code(), "protected_window_purge_gap_violation");

        // Tampered digest fails closed
        let tampered_raw = sample_boundary_json(DigestMode::Tampered, "2027-01-27T00:00:00.000Z");
        let err_t = parse_and_verify_boundary_json(&tampered_raw, SII_DATASET_FAMILY, Some(now_s))
            .unwrap_err();
        assert_eq!(err_t.error_code(), "boundary_integrity_digest_mismatch");

        // Expired boundary fails closed
        let expired_raw = sample_boundary_json(DigestMode::Valid, "2026-12-27T12:00:00.000Z");
        let err_e = parse_and_verify_boundary_json(&expired_raw, SII_DATASET_FAMILY, Some(now_s))
            .unwrap_err();
        assert_eq!(err_e.error_code(), "expired_boundary_projection");
    }

    #[test]
    fn cost_breakdown_maintains_monday_v3_cost_identity() {
        let cb = ExecutionCostBreakdown::complete_trade_costs(12.5, 4.0);
        assert_eq!(cb.financing_bps, Some(0.0));
        let sum = cb.venue_fee_bps.unwrap_or(0.0)
            + cb.network_fee_bps.unwrap_or(0.0)
            + cb.slippage_bps.unwrap_or(0.0)
            + cb.financing_bps.unwrap_or(0.0)
            + cb.rebalance_amortized_bps.unwrap_or(0.0);
        assert!((sum - cb.total_cost_bps).abs() < 1e-12);
    }
}
