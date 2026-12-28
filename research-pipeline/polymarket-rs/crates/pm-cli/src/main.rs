#![allow(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "CLI entrypoint intentionally emits JSON artifacts to stdout and structured errors to stderr"
)]

mod commands_cal;
mod commands_eval;
mod parquet_io;
mod record_parsers;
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use pm_core::canonical::sha256_canonical_value;
    use serde_json::{json, Value};

    fn temp_test_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "pm-cli-test-{tag}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    #[test]
    fn eval_metrics_parses_csv_inputs_and_omits_understated_mean_net_bps() {
        let dir = temp_test_dir("eval-csv");
        let preds_csv = dir.join("preds.csv");
        let trades_csv = dir.join("trades.csv");
        fs::write(
            &preds_csv,
            "model_prob,market_prob,outcome,horizon_days\n0.85,0.65,1,10\n0.15,0.35,0,10\n",
        )
        .expect("write preds csv");
        let mut trade_lines = String::from("side,entry_price,exit_price,shares,horizon_days,is_maker\n");
        for _ in 0..10 {
            trade_lines.push_str("BUY_YES,0.50,0.55,100,10,true\n");
        }
        fs::write(&trades_csv, trade_lines).expect("write trades csv");

        let out = run_eval_metrics(EvalMetricsArgs {
            predictions: preds_csv,
            trades: Some(trades_csv),
            neg_risk_events: None,
            risk_free_rate: 0.045,
            default_fee_coeff: 0.0,
            study_id: Some("gov:study:test-csv".to_string()),
            split_id: None,
            decision_id: None,
            evaluated_at: Some("2026-12-28T02:00:00Z".to_string()),
        })
        .expect("eval-metrics csv");

        let report_metrics = &out["evaluationReport"]["metrics"];
        assert!(report_metrics.get("meanNetBps").is_none());
        let net_bps = report_metrics["netReturnBps"].as_f64().expect("netReturnBps");
        assert!((net_bps - 1000.0).abs() < 1e-8);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn maker_calibrate_preserves_outcome_and_resolved_price_aliases() {
        let dir = temp_test_dir("maker-aliases");
        for alias in ["outcome", "resolved_price"] {
            let quotes_path = dir.join(format!("quotes_{alias}.json"));
            let mut rows = Vec::new();
            for i in 0..20 {
                rows.push(json!({
                    "price": 0.50,
                    "side": "BUY",
                    "queue_depth_usd": 100.0 + (i as f64),
                    "time_to_expiry_sec": 300.0,
                    "filled": true,
                    "fill_latency_ms": 500.0,
                    "mid_60s": 0.51,
                    alias: 0,
                }));
            }
            fs::write(&quotes_path, serde_json::to_string(&rows).expect("json"))
                .expect("write quotes");
            let out = run_maker_calibrate(MakerCalibrateArgs {
                quotes: quotes_path,
                mandate_id: "gov:mandate:pm-maker-test".to_string(),
                decision_id: None,
                market_id: None,
                min_filled_samples: 20,
                primary_horizon: "60s".to_string(),
                environment: "paper".to_string(),
                calibrated_at: Some("2026-12-28T02:00:00Z".to_string()),
            })
            .expect("maker-calibrate");
            assert_eq!(
                out["executionTelemetry"]["adverseSelectionGate"]["passed"],
                Value::Bool(false)
            );
            let settle_bps = out["executionTelemetry"]["polymarketMakerMarkouts"]["settlement"]
                ["mean_markout_bps"]
                .as_f64()
                .expect("settlement mean_markout_bps");
            assert!((settle_bps - (-5000.0)).abs() < 1e-6);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn wallet_audit_matches_maker_and_taker_in_json_and_parquet() {
        let dir = temp_test_dir("wallet-mt");
        let wallet = "0x1111222233334444555566667777888899990000";
        let other = "0xaaaa1111bbbb2222cccc3333dddd4444eeee5555";
        let markets_path = dir.join("markets.json");
        fs::write(
            &markets_path,
            serde_json::to_string(&json!([{
                "id": "mkt_1",
                "question": "ETH Up or Down 15m",
                "category": "crypto",
                "token1": "t_up",
                "token2": "t_dn",
                "end_date": 1_766_001_000,
                "resolved_at": 1_766_001_005,
                "winning_outcome": "Yes"
            }]))
            .expect("markets json"),
        )
        .expect("write markets");

        // 1. JSON bilateral maker/taker table
        let trades_json = dir.join("trades.json");
        fs::write(
            &trades_json,
            serde_json::to_string(&json!([
                {"maker": wallet, "taker": other, "market_id": "mkt_1", "token_id": "t_up", "side": "BUY", "price": 0.49, "shares": 100.0, "timestamp": 1_766_000_100},
                {"maker": other, "taker": wallet, "market_id": "mkt_1", "token_id": "t_dn", "side": "BUY", "price": 0.49, "shares": 100.0, "timestamp": 1_766_000_110},
                {"maker": wallet, "taker": other, "market_id": "mkt_1", "token_id": "t_up", "side": "SELL", "price": 0.55, "shares": 40.0, "timestamp": 1_766_000_250}
            ]))
            .expect("trades json"),
        )
        .expect("write trades json");

        // 2. Identical Parquet bilateral maker/taker table
        let trades_pq = dir.join("trades.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("maker", DataType::Utf8, false),
            Field::new("taker", DataType::Utf8, false),
            Field::new("market_id", DataType::Utf8, false),
            Field::new("token_id", DataType::Utf8, false),
            Field::new("side", DataType::Utf8, false),
            Field::new("price", DataType::Float64, false),
            Field::new("shares", DataType::Float64, false),
            Field::new("timestamp", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![wallet, other, wallet])),
                Arc::new(StringArray::from(vec![other, wallet, other])),
                Arc::new(StringArray::from(vec!["mkt_1", "mkt_1", "mkt_1"])),
                Arc::new(StringArray::from(vec!["t_up", "t_dn", "t_up"])),
                Arc::new(StringArray::from(vec!["BUY", "BUY", "SELL"])),
                Arc::new(Float64Array::from(vec![0.49, 0.49, 0.55])),
                Arc::new(Float64Array::from(vec![100.0, 100.0, 40.0])),
                Arc::new(Int64Array::from(vec![1_766_000_100, 1_766_000_110, 1_766_000_250])),
            ],
        )
        .expect("record batch");
        let pq_file = File::create(&trades_pq).expect("create pq");
        let mut writer = ArrowWriter::try_new(pq_file, schema, None).expect("arrow writer");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close writer");

        for fills_path in [trades_json, trades_pq] {
            let out_zero = run_wallet_audit(WalletAuditArgs {
                fills: fills_path.clone(),
                markets: markets_path.clone(),
                boundary_json: None,
                wallet: Some(wallet.to_string()),
                min_ts: None,
                max_ts_exclusive: None,
                pit_cutoff_utc: None,
                fee_buffer: 0.0,
                taker_fee_coeff: 0.0,
                pair_window_sec: 900,
                top_wallets: 5,
                known_at: Some("2026-12-28T02:00:00Z".to_string()),
            })
            .expect("wallet-audit zero fee");
            assert_eq!(out_zero["completeSetsSummary"]["detectedPairCount"], json!(1));
            assert_eq!(out_zero["profile"]["maker_taker_profile"]["maker_trade_count"], json!(2));
            assert_eq!(out_zero["profile"]["maker_taker_profile"]["taker_trade_count"], json!(1));

            let out_taker_fee = run_wallet_audit(WalletAuditArgs {
                fills: fills_path,
                markets: markets_path.clone(),
                boundary_json: None,
                wallet: Some(wallet.to_string()),
                min_ts: None,
                max_ts_exclusive: None,
                pit_cutoff_utc: None,
                fee_buffer: 0.0,
                taker_fee_coeff: 0.0625,
                pair_window_sec: 900,
                top_wallets: 5,
                known_at: Some("2026-12-28T02:00:00Z".to_string()),
            })
            .expect("wallet-audit taker fee");
            assert_eq!(out_taker_fee["completeSetsSummary"]["detectedPairCount"], json!(0));
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn calibrate_recomputes_artifact_sha256_including_input_provenance() {
        let dir = temp_test_dir("cal-digest");
        let boundary_path = dir.join("boundary.json");
        let markets_path = dir.join("markets.json");
        let quant_path = dir.join("quant.json");

        let windows = json!([{
            "windowId": "gov:split:sii-holdout",
            "role": "sealed_holdout",
            "rangeFrom": "2026-09-01T00:00:00.000Z",
            "rangeTo": "2026-12-24T23:59:59.000Z",
            "purgeGapSeconds": 86400
        }]);
        let gen_at = "2026-12-27T00:00:00.000Z";
        let expires_at = "2027-06-01T00:00:00.000Z";
        let digest = sha256_canonical_value(&json!({
            "boundaryProjectionVersion": pm_core::types::BOUNDARY_PROJECTION_VERSION,
            "datasetFamily": SII_DATASET_FAMILY,
            "boundaryAuthorityProducer": "independent-evaluator",
            "boundaryCompleteness": "complete",
            "boundaryGeneratedAt": gen_at,
            "boundaryExpiresAt": expires_at,
            "protectedWindowCount": 1,
            "protectedWindows": windows,
            "restrictedRefDigests": [],
        }));
        let boundary_obj = json!({
            "validationSplitProperties": {
                "boundaryProjectionVersion": pm_core::types::BOUNDARY_PROJECTION_VERSION,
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
        });
        fs::write(&boundary_path, serde_json::to_string(&boundary_obj).expect("bjson"))
            .expect("write boundary");

        fs::write(
            &markets_path,
            serde_json::to_string(&json!([
                {"id": "m1", "event_id": "e1", "question": "Q1", "neg_risk": false, "closed": true, "outcome_prices": "['1', '0']", "end_date": "2026-06-01T00:00:00Z"},
                {"id": "m2", "event_id": "e2", "question": "Q2", "neg_risk": false, "closed": true, "outcome_prices": "['0', '1']", "end_date": "2026-06-01T00:00:00Z"}
            ]))
            .expect("mjson"),
        )
        .expect("write markets");
        fs::write(
            &quant_path,
            serde_json::to_string(&json!([
                {"market_id": "m1", "timestamp": "2026-05-01T00:00:00Z", "price_token1": 0.80, "usd_amount": 100.0},
                {"market_id": "m2", "timestamp": "2026-05-01T00:00:00Z", "price_token1": 0.20, "usd_amount": 100.0}
            ]))
            .expect("qjson"),
        )
        .expect("write quant");

        let mut out = run_calibrate(CalibrateArgs {
            markets: markets_path,
            quant: quant_path,
            boundary_json: boundary_path,
            as_of: Some("2026-08-30T23:59:59Z".to_string()),
            delta: DEFAULT_DELTA,
            gamma: DEFAULT_GAMMA,
            fee_rate: DEFAULT_V2_FEE_RATE,
            risk_free_rate: DEFAULT_RISK_FREE_RATE,
            min_expiry_days: DEFAULT_MIN_EXPIRY_DAYS,
            coherence_tol: DEFAULT_COHERENCE_TOL,
            study_id: "gov:study:test-cal".to_string(),
            split_id: None,
            report_id: None,
            known_at: Some("2026-12-28T02:00:00Z".to_string()),
            weighting: "trade_weighted".to_string(),
            outcome_mode: "strict".to_string(),
            strict_updated_at: false,
            include_backfill_artifacts: false,
        })
        .expect("calibrate");

        assert!(out.get("inputProvenance").is_some());
        let reported = out["artifactSha256"].as_str().expect("artifactSha256").to_string();
        out.as_object_mut().expect("obj").remove("artifactSha256");
        let recomputed = sha256_canonical_value(&out);
        assert_eq!(reported, recomputed);
        let _ = fs::remove_dir_all(&dir);
    }
}
