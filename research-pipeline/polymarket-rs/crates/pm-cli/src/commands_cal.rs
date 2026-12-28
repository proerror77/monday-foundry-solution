use std::path::PathBuf;

use serde_json::{json, Value};

use pm_core::calibration::{
    run_calibration_study, BulkBackfillFilter, CalibrationConfig, OutcomeResolutionMode,
    UpdatedAtFilter, WeightingMode,
};
use pm_core::canonical::parse_utc_timestamp;
use pm_core::types::{
    verify_boundary_file_before_read, CoreError, ExecutionAirgap, SII_DATASET_FAMILY,
};

use crate::table_io::{load_markets_table, load_quant_table};

#[derive(Debug)]
pub struct CalibrateArgs {
    pub markets: PathBuf,
    pub quant: PathBuf,
    pub boundary_json: PathBuf,
    pub as_of: Option<String>,
    pub delta: f64,
    pub gamma: f64,
    pub fee_rate: f64,
    pub risk_free_rate: f64,
    pub min_expiry_days: f64,
    pub coherence_tol: f64,
    pub study_id: String,
    pub split_id: Option<String>,
    pub report_id: Option<String>,
    pub known_at: Option<String>,
    pub weighting: String,
    pub outcome_mode: String,
    pub strict_updated_at: bool,
    pub include_backfill_artifacts: bool,
}

pub fn run_calibrate(args: CalibrateArgs) -> Result<Value, CoreError> {
    // 1. Mandatory pre-read ProtectedWindowBoundary verification BEFORE touching any data file.
    let boundary = verify_boundary_file_before_read(&args.boundary_json, SII_DATASET_FAMILY, None)?;
    let as_of_s = match args.as_of {
        Some(ref raw) => Some(parse_utc_timestamp(raw)?.0),
        None => None,
    };

    // 2. Load quant FIRST with pre-materialization protected-window enforcement.
    let quant_res = load_quant_table(&args.quant, &boundary, as_of_s)?;
    // 3. Load markets filtered strictly to matched quant market IDs (keeps 6.67M-row raw SII scan <2s).
    let markets_res = load_markets_table(&args.markets, Some(&quant_res.market_ids))?;

    let weighting_mode = match args.weighting.to_ascii_lowercase().as_str() {
        "trade" | "trade_weighted" | "trade-weighted" => WeightingMode::TradeWeighted,
        "market" | "market_equal" | "market_equal_weighted" | "market-equal-weighted" => {
            WeightingMode::MarketEqualWeighted
        }
        other => {
            return Err(CoreError::InvalidInput {
                code: "invalid_weighting_mode",
                message: format!("Unknown weighting mode: {other}"),
            });
        }
    };
    let outcome_mode = match args.outcome_mode.to_ascii_lowercase().as_str() {
        "strict" | "crisp" => OutcomeResolutionMode::StrictCrispBinaryOnly,
        "near" | "0.9995" | "near_settlement" => OutcomeResolutionMode::AllowNearSettlement09995,
        other => {
            return Err(CoreError::InvalidInput {
                code: "invalid_outcome_mode",
                message: format!("Unknown outcome resolution mode: {other}"),
            });
        }
    };
    let bulk_backfill_filter = if args.include_backfill_artifacts {
        BulkBackfillFilter::IncludeAll
    } else {
        BulkBackfillFilter::Exclude20260416Artifact
    };
    let updated_at_filter = if args.strict_updated_at {
        UpdatedAtFilter::StrictBeforeAsOf
    } else {
        UpdatedAtFilter::IgnoreUpdatedAt
    };

    let config = CalibrationConfig {
        delta: args.delta,
        gamma: args.gamma,
        fee_rate: args.fee_rate,
        risk_free_rate: args.risk_free_rate,
        min_expiry_days: args.min_expiry_days,
        coherence_tol: args.coherence_tol,
        as_of_utc: args.as_of,
        study_id: args.study_id,
        split_id: args.split_id,
        report_id: args.report_id,
        known_at_utc: args.known_at,
        outcome_mode,
        bulk_backfill_filter,
        updated_at_filter,
        weighting_mode,
        airgap: ExecutionAirgap::NonExecutable,
        ..CalibrationConfig::default()
    };

    let artifact = run_calibration_study(&boundary, &markets_res.markets, &quant_res.trades, &config)
        .map_err(|e| CoreError::InvalidInput {
            code: e.error_code(),
            message: e.to_string(),
        })?;

    let mut out = serde_json::to_value(artifact)?;
    if let Some(obj) = out.as_object_mut() {
        obj.insert(
            "inputProvenance".to_string(),
            json!({
                "engineUsed": markets_res.provenance.engine,
                "marketsPath": markets_res.provenance.path,
                "marketsSha256": markets_res.provenance.sha256,
                "marketsBytes": markets_res.provenance.bytes,
                "marketsScanned": markets_res.total_rows_scanned,
                "marketsMatched": markets_res.markets.len(),
                "quantPath": quant_res.provenance.path,
                "quantSha256": quant_res.provenance.sha256,
                "quantBytes": quant_res.provenance.bytes,
                "skippedZeroOrOutOfRangePriceCount": quant_res.skipped_bad_price,
                "skippedPostAsOfCount": quant_res.skipped_post_as_of,
            }),
        );
        obj.remove("artifactSha256");
    }
    let final_digest = pm_core::canonical::sha256_canonical_value(&out);
    if let Some(obj) = out.as_object_mut() {
        obj.insert("artifactSha256".to_string(), Value::String(final_digest));
    }
    Ok(out)
}
