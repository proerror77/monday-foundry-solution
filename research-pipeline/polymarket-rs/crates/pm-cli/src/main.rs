#![allow(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "CLI entrypoint intentionally emits JSON artifacts to stdout and structured errors to stderr"
)]

mod commands_cal;
mod commands_eval;
mod parquet_io;
mod table_io;

use std::fs::{self, File};
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use pm_core::calibration::{
    DEFAULT_COHERENCE_TOL, DEFAULT_DELTA, DEFAULT_GAMMA, DEFAULT_MIN_EXPIRY_DAYS,
};
use pm_core::types::{
    verify_boundary_file_before_read, CoreError, DEFAULT_RISK_FREE_RATE, DEFAULT_V2_FEE_RATE,
    SII_DATASET_FAMILY,
};

use crate::commands_cal::{run_calibrate, CalibrateArgs};
use crate::commands_eval::{
    run_eval_metrics, run_maker_calibrate, run_wallet_audit, EvalMetricsArgs, MakerCalibrateArgs,
    WalletAuditArgs,
};

#[derive(Debug, Parser)]
#[command(
    name = "pm-research",
    version,
    about = "Pure-Rust Polymarket research analytics CLI (MondayV3 3.12.0)"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Page & Clemen (2013) FLB calibration & NegRisk simplex coherence study (mandatory ProtectedWindowBoundary).
    Calibrate {
        #[arg(long)]
        markets: PathBuf,
        #[arg(long)]
        quant: PathBuf,
        #[arg(long)]
        boundary_json: PathBuf,
        #[arg(long)]
        as_of: Option<String>,
        #[arg(long, default_value_t = DEFAULT_DELTA)]
        delta: f64,
        #[arg(long, default_value_t = DEFAULT_GAMMA)]
        gamma: f64,
        #[arg(long, default_value_t = DEFAULT_V2_FEE_RATE)]
        fee_rate: f64,
        #[arg(long, default_value_t = DEFAULT_RISK_FREE_RATE)]
        risk_free_rate: f64,
        #[arg(long, default_value_t = DEFAULT_MIN_EXPIRY_DAYS)]
        min_expiry_days: f64,
        #[arg(long, default_value_t = DEFAULT_COHERENCE_TOL)]
        coherence_tol: f64,
        #[arg(long, default_value = "gov:study:pm-flb-calibration-v1")]
        study_id: String,
        #[arg(long)]
        split_id: Option<String>,
        #[arg(long)]
        report_id: Option<String>,
        #[arg(long)]
        known_at: Option<String>,
        #[arg(long, default_value = "trade_weighted")]
        weighting: String,
        #[arg(long, default_value = "strict")]
        outcome_mode: String,
        #[arg(long, default_value_t = false)]
        strict_updated_at: bool,
        #[arg(long, default_value_t = false)]
        include_backfill_artifacts: bool,
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// On-chain SII wallet reverse-engineering, complete-set prevalence, and behavioral profiling.
    WalletAudit {
        #[arg(long)]
        fills: PathBuf,
        #[arg(long)]
        markets: PathBuf,
        #[arg(long)]
        boundary_json: Option<PathBuf>,
        #[arg(long)]
        wallet: Option<String>,
        #[arg(long)]
        min_ts: Option<f64>,
        #[arg(long)]
        max_ts_exclusive: Option<f64>,
        #[arg(long)]
        pit_cutoff_utc: Option<String>,
        #[arg(long, default_value_t = 0.0)]
        fee_buffer: f64,
        #[arg(long, default_value_t = 0.0)]
        taker_fee_coeff: f64,
        #[arg(long, default_value_t = 900)]
        pair_window_sec: u64,
        #[arg(long, default_value_t = 10)]
        top_wallets: usize,
        #[arg(long)]
        known_at: Option<String>,
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Zero-fee Maker fill probability, latency, and adverse-selection markout calibrator.
    MakerCalibrate {
        #[arg(long)]
        quotes: PathBuf,
        #[arg(long)]
        mandate_id: String,
        #[arg(long)]
        decision_id: Option<String>,
        #[arg(long)]
        market_id: Option<String>,
        #[arg(long, default_value_t = 20)]
        min_filled_samples: usize,
        #[arg(long, default_value = "60s")]
        primary_horizon: String,
        #[arg(long, default_value = "paper")]
        environment: String,
        #[arg(long)]
        calibrated_at: Option<String>,
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Clean-room prediction-market evaluation metrics (Brier Advantage, LogLoss, ECE, r_f hurdle, NegRisk, Maker queue).
    EvalMetrics {
        #[arg(long)]
        predictions: PathBuf,
        #[arg(long)]
        trades: Option<PathBuf>,
        #[arg(long)]
        neg_risk_events: Option<PathBuf>,
        #[arg(long, default_value_t = DEFAULT_RISK_FREE_RATE)]
        risk_free_rate: f64,
        #[arg(long, default_value_t = 0.0)]
        default_fee_coeff: f64,
        #[arg(long)]
        study_id: Option<String>,
        #[arg(long)]
        split_id: Option<String>,
        #[arg(long)]
        decision_id: Option<String>,
        #[arg(long)]
        evaluated_at: Option<String>,
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Inspect Parquet file metadata (rows, row groups, schema).
    InspectParquet {
        #[arg(long)]
        path: PathBuf,
    },
    /// Verify a MondayV3 ProtectedWindowBoundary JSON file fail-closed.
    VerifyBoundary {
        #[arg(long)]
        boundary_json: PathBuf,
        #[arg(long, default_value = SII_DATASET_FAMILY)]
        dataset_family: String,
    },
}

fn write_or_return(val: &serde_json::Value, output: Option<&PathBuf>) -> Result<String, CoreError> {
    let rendered = serde_json::to_string_pretty(val)?;
    if let Some(out_path) = output {
        if let Some(parent) = out_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        fs::write(out_path, format!("{rendered}\n"))?;
        let receipt = serde_json::json!({
            "ok": true,
            "outputPath": out_path.display().to_string(),
            "bytes": rendered.len() + 1,
        });
        return Ok(serde_json::to_string_pretty(&receipt)?);
    }
    Ok(rendered)
}

fn run(cli: Cli) -> Result<String, CoreError> {
    match cli.command {
        Commands::Calibrate {
            markets,
            quant,
            boundary_json,
            as_of,
            delta,
            gamma,
            fee_rate,
            risk_free_rate,
            min_expiry_days,
            coherence_tol,
            study_id,
            split_id,
            report_id,
            known_at,
            weighting,
            outcome_mode,
            strict_updated_at,
            include_backfill_artifacts,
            output,
        } => {
            let val = run_calibrate(CalibrateArgs {
                markets,
                quant,
                boundary_json,
                as_of,
                delta,
                gamma,
                fee_rate,
                risk_free_rate,
                min_expiry_days,
                coherence_tol,
                study_id,
                split_id,
                report_id,
                known_at,
                weighting,
                outcome_mode,
                strict_updated_at,
                include_backfill_artifacts,
            })?;
            write_or_return(&val, output.as_ref())
        }
        Commands::WalletAudit {
            fills,
            markets,
            boundary_json,
            wallet,
            min_ts,
            max_ts_exclusive,
            pit_cutoff_utc,
            fee_buffer,
            taker_fee_coeff,
            pair_window_sec,
            top_wallets,
            known_at,
            output,
        } => {
            let val = run_wallet_audit(WalletAuditArgs {
                fills,
                markets,
                boundary_json,
                wallet,
                min_ts,
                max_ts_exclusive,
                pit_cutoff_utc,
                fee_buffer,
                taker_fee_coeff,
                pair_window_sec,
                top_wallets,
                known_at,
            })?;
            write_or_return(&val, output.as_ref())
        }
        Commands::MakerCalibrate {
            quotes,
            mandate_id,
            decision_id,
            market_id,
            min_filled_samples,
            primary_horizon,
            environment,
            calibrated_at,
            output,
        } => {
            let val = run_maker_calibrate(MakerCalibrateArgs {
                quotes,
                mandate_id,
                decision_id,
                market_id,
                min_filled_samples,
                primary_horizon,
                environment,
                calibrated_at,
            })?;
            write_or_return(&val, output.as_ref())
        }
        Commands::EvalMetrics {
            predictions,
            trades,
            neg_risk_events,
            risk_free_rate,
            default_fee_coeff,
            study_id,
            split_id,
            decision_id,
            evaluated_at,
            output,
        } => {
            let val = run_eval_metrics(EvalMetricsArgs {
                predictions,
                trades,
                neg_risk_events,
                risk_free_rate,
                default_fee_coeff,
                study_id,
                split_id,
                decision_id,
                evaluated_at,
            })?;
            write_or_return(&val, output.as_ref())
        }
        Commands::InspectParquet { path } => {
            let file = File::open(&path)?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| {
                CoreError::InvalidInput {
                    code: "parquet_read_error",
                    message: format!("Failed to read parquet {}: {e}", path.display()),
                }
            })?;
            let meta = builder.metadata().file_metadata();
            let out = serde_json::json!({
                "ok": true,
                "path": path.display().to_string(),
                "numRows": meta.num_rows(),
                "numRowGroups": builder.metadata().num_row_groups(),
                "numColumns": builder.schema().fields().len(),
            });
            Ok(serde_json::to_string_pretty(&out)?)
        }
        Commands::VerifyBoundary {
            boundary_json,
            dataset_family,
        } => {
            let verified = verify_boundary_file_before_read(&boundary_json, &dataset_family, None)?;
            Ok(serde_json::to_string_pretty(&verified.as_check_result())?)
        }
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(rendered) => {
            println!("{rendered}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            let payload = serde_json::json!({
                "ok": false,
                "errorCode": err.error_code(),
                "error": err.to_string(),
            });
            eprintln!("{payload}");
            ExitCode::from(2)
        }
    }
}
