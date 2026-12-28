use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

use serde_json::{json, Value};

use pm_core::canonical::{parse_utc_timestamp, round_to, sha256_canonical_value, utc_now_iso};
use pm_core::maker::{
    build_cold_backflow_artifact, calibrate_maker_fill_model, ColdBackflowMeta,
    MakerCalibrationConfig, MakerQuoteRecord, TelemetryEnvironment,
};
use pm_core::metrics::{
    build_decision_observation_payload, build_evaluation_report_prediction_metrics,
    evaluate_prediction_strategy, CompoundingMode, DecisionObservationMeta, EvalConfig,
    NegRiskEventInput, ObservationDomain, PredictionRecord, PredictionTrade, ReportMetadata,
};
use pm_core::types::{
    verify_boundary_file_before_read, CoreError, ExecutionAirgap, TradeDirection,
    SII_DATASET_FAMILY,
};
use pm_core::wallet::{
    build_monday_v3_evidence_bundle, detect_complete_sets, is_up_down_market,
    profile_trader_behavior, CompleteSetConfig, CompleteSetReport,
};

use crate::parquet_io::FillReadFilter;
use crate::table_io::{
    load_json_records_fail_closed, load_markets_table, load_user_fills_table,
};

#[derive(Debug)]
pub struct WalletAuditArgs {
    pub fills: PathBuf,
    pub markets: PathBuf,
    pub boundary_json: Option<PathBuf>,
    pub wallet: Option<String>,
    pub min_ts: Option<f64>,
    pub max_ts_exclusive: Option<f64>,
    pub pit_cutoff_utc: Option<String>,
    pub fee_buffer: f64,
    pub taker_fee_coeff: f64,
    pub pair_window_sec: u64,
    pub top_wallets: usize,
    pub known_at: Option<String>,
}

#[derive(Debug)]
pub struct MakerCalibrateArgs {
    pub quotes: PathBuf,
    pub mandate_id: String,
    pub decision_id: Option<String>,
    pub market_id: Option<String>,
    pub min_filled_samples: usize,
    pub primary_horizon: String,
    pub environment: String,
    pub calibrated_at: Option<String>,
}

#[derive(Debug)]
pub struct EvalMetricsArgs {
    pub predictions: PathBuf,
    pub trades: Option<PathBuf>,
    pub neg_risk_events: Option<PathBuf>,
    pub risk_free_rate: f64,
    pub default_fee_coeff: f64,
    pub study_id: Option<String>,
    pub split_id: Option<String>,
    pub decision_id: Option<String>,
    pub evaluated_at: Option<String>,
}

fn median_sorted(vals: &mut [f64]) -> Option<f64> {
    if vals.is_empty() {
        return None;
    }
    vals.sort_by(f64::total_cmp);
    let mid = vals.len() / 2;
    if vals.len() % 2 == 1 {
        Some(vals[mid])
    } else {
        Some(0.5 * (vals[mid - 1] + vals[mid]))
    }
}

fn summarize_cohort_arm(
    by_wallet: &BTreeMap<String, Vec<pm_core::types::SiiUserFill>>,
    markets: &[pm_core::types::SiiMarketRecord],
    up_down_map: &HashMap<&str, bool>,
    cfg: &CompleteSetConfig,
) -> Result<Value, CoreError> {
    let mut candidate_wallets_same_market: usize = 0;
    let mut candidate_wallets: usize = 0;
    let mut wallets_with_pairs: usize = 0;
    let mut two_sided_windows: usize = 0;
    let mut detected_pairs: usize = 0;
    let mut short_pairs: usize = 0;
    let mut up_down_pairs: usize = 0;
    let mut non_up_down_pairs: usize = 0;
    let mut matched_shares = 0.0_f64;
    let mut matched_notional = 0.0_f64;
    let mut locked_gross = 0.0_f64;
    let mut locked_net = 0.0_f64;
    let mut costs = Vec::new();
    let mut edges_bps = Vec::new();
    let mut delays = Vec::new();
    let mut hedges = Vec::new();

    for (wallet, w_fills) in by_wallet {
        if w_fills.len() < 2 {
            continue;
        }
        let mut buy_legs_by_mkt: HashMap<&str, u8> = HashMap::new();
        for f in w_fills {
            if f.direction == TradeDirection::Buy {
                let bit = match f.nonusdc_side.as_deref() {
                    Some("token1") => 1_u8,
                    Some("token2") => 2_u8,
                    _ => 0_u8,
                };
                if bit != 0 {
                    *buy_legs_by_mkt.entry(f.market_id.as_str()).or_insert(0) |= bit;
                }
            }
        }
        if buy_legs_by_mkt.values().any(|&mask| mask == 3) {
            candidate_wallets_same_market += 1;
        }
        let rep: CompleteSetReport =
            detect_complete_sets(w_fills, markets, Some(wallet.as_str()), cfg)?;
        if rep.two_sided_buy_windows > 0 {
            candidate_wallets += 1;
            two_sided_windows += rep.two_sided_buy_windows;
        }
        if rep.detected_pair_count > 0 {
            wallets_with_pairs += 1;
        }
        detected_pairs += rep.detected_pair_count;
        short_pairs += rep.short_complete_set_count;
        matched_shares += rep.total_matched_shares;
        matched_notional += rep.total_matched_notional_usd;
        locked_gross += rep.total_locked_gross_profit_usd;
        locked_net += rep.total_locked_net_profit_usd;
        for pair in &rep.pairs {
            if up_down_map.get(pair.market_id.as_str()).copied().unwrap_or(false) {
                up_down_pairs += 1;
            } else {
                non_up_down_pairs += 1;
            }
            costs.push(pair.combined_cost);
            edges_bps.push(pair.net_edge_bps);
            delays.push(pair.pair_delay_sec);
            hedges.push(pair.hedge_ratio);
        }
    }

    let hit_rate = if two_sided_windows > 0 {
        (detected_pairs as f64) / (two_sided_windows as f64)
    } else {
        0.0
    };
    let mean_cost = (!costs.is_empty()).then_some(costs.iter().sum::<f64>() / (costs.len() as f64));
    let mean_edge =
        (!edges_bps.is_empty()).then_some(edges_bps.iter().sum::<f64>() / (edges_bps.len() as f64));
    let mean_hedge =
        (!hedges.is_empty()).then_some(hedges.iter().sum::<f64>() / (hedges.len() as f64));
    let med_cost = median_sorted(&mut costs);
    let med_edge = median_sorted(&mut edges_bps);
    let med_delay = median_sorted(&mut delays);

    Ok(json!({
        "pairWindowSec": cfg.pair_window_sec,
        "feeBuffer": cfg.fee_buffer,
        "takerFeeCoeff": cfg.taker_fee_coeff,
        "twoSidedCandidateWalletsSameMarket": candidate_wallets_same_market,
        "twoSidedCandidateWalletsInWindow": candidate_wallets,
        "twoSidedBuyWindowsEvaluated": two_sided_windows,
        "walletsWithDetectedCompleteSets": wallets_with_pairs,
        "detectedCompleteSetPairs": detected_pairs,
        "shortCompleteSetPairs": short_pairs,
        "upDownMarketPairs": up_down_pairs,
        "nonUpDownMarketPairs": non_up_down_pairs,
        "pairHitRateGivenTwoSided": hit_rate,
        "totalMatchedShares": round_to(matched_shares, 4),
        "totalMatchedNotionalUsd": round_to(matched_notional, 4),
        "totalLockedGrossProfitUsd": round_to(locked_gross, 4),
        "totalLockedNetProfitUsd": round_to(locked_net, 4),
        "meanCombinedCost": mean_cost.map(|v| round_to(v, 6)),
        "medianCombinedCost": med_cost.map(|v| round_to(v, 6)),
        "meanNetEdgeBps": mean_edge.map(|v| round_to(v, 4)),
        "medianNetEdgeBps": med_edge.map(|v| round_to(v, 4)),
        "medianPairDelaySec": med_delay.map(|v| round_to(v, 2)),
        "meanHedgeRatio": mean_hedge.map(|v| round_to(v, 6)),
    }))
}

pub fn run_wallet_audit(args: WalletAuditArgs) -> Result<Value, CoreError> {
    let verified_boundary = match args.boundary_json {
        Some(ref bp) => Some(verify_boundary_file_before_read(bp, SII_DATASET_FAMILY, None)?),
        None => None,
    };
    let pit_cutoff_s = match args.pit_cutoff_utc {
        Some(ref raw) => Some(parse_utc_timestamp(raw)?.0),
        None => None,
    };
    let filter = FillReadFilter {
        wallet: args.wallet.as_deref().map(str::to_string),
        min_ts_s: args.min_ts,
        max_ts_exclusive_s: args.max_ts_exclusive,
    };
    let fills_res = load_user_fills_table(&args.fills, verified_boundary.as_ref(), &filter)?;
    if fills_res.fills.is_empty() {
        return Err(CoreError::InvalidInput {
            code: "no_eligible_fills",
            message: "Fail-closed: zero valid fills found after applying wallet/window filters"
                .to_string(),
        });
    }
    let markets_res = load_markets_table(&args.markets, Some(&fills_res.market_ids))?;
    let cfg = CompleteSetConfig {
        fee_buffer: args.fee_buffer,
        taker_fee_coeff: args.taker_fee_coeff,
        pair_window_sec: args.pair_window_sec,
        pit_cutoff_s,
    };

    if let Some(ref single_wallet) = args.wallet {
        let cs = detect_complete_sets(
            &fills_res.fills,
            &markets_res.markets,
            Some(single_wallet.as_str()),
            &cfg,
        )?;
        let prof = profile_trader_behavior(
            &fills_res.fills,
            &markets_res.markets,
            Some(single_wallet.as_str()),
            &cfg,
        )?;
        let bundle = build_monday_v3_evidence_bundle(
            &prof,
            &cs,
            None,
            "ResearchAgent",
            SII_DATASET_FAMILY,
            args.known_at.as_deref(),
            ExecutionAirgap::NonExecutable,
        )?;
        return Ok(json!({
            "schemaVersion": "monday.polymarket_wallet_audit.v1",
            "mode": "single_wallet",
            "executable": false,
            "copyTradingProhibited": true,
            "zeroRawFillRows": true,
            "provenance": {
                "fillsPath": fills_res.provenance.path,
                "fillsSha256": fills_res.provenance.sha256,
                "marketsPath": markets_res.provenance.path,
                "marketsSha256": markets_res.provenance.sha256,
                "rawRowsInWindow": fills_res.raw_rows_in_window,
                "validFills": fills_res.fills.len(),
                "droppedZeroShareRows": fills_res.dropped_zero_share_rows,
                "matchedMarkets": markets_res.markets.len(),
                "boundaryVerification": verified_boundary.as_ref().map(|b| b.as_check_result()),
            },
            "profile": prof,
            "completeSetsSummary": {
                "detectedPairCount": cs.detected_pair_count,
                "twoSidedBuyWindows": cs.two_sided_buy_windows,
                "totalMatchedShares": round_to(cs.total_matched_shares, 4),
                "totalMatchedNotionalUsd": round_to(cs.total_matched_notional_usd, 4),
                "totalLockedGrossProfitUsd": round_to(cs.total_locked_gross_profit_usd, 4),
                "totalLockedNetProfitUsd": round_to(cs.total_locked_net_profit_usd, 4),
                "meanCombinedCost": cs.mean_combined_cost,
                "medianCombinedCost": cs.median_combined_cost,
                "meanNetEdgeBps": cs.mean_net_edge_bps,
                "meanHedgeRatio": cs.mean_hedge_ratio,
                "medianPairDelaySec": cs.median_pair_delay_sec,
            },
            "evidenceBundle": bundle,
        }));
    }

    // Cohort mode: partition fills by wallet and evaluate both configured arm and standard 3 arms.
    let mut by_wallet: BTreeMap<String, Vec<pm_core::types::SiiUserFill>> = BTreeMap::new();
    let mut vol_by_wallet: HashMap<String, f64> = HashMap::new();
    for fill in fills_res.fills {
        let usd = fill.usd_amount.unwrap_or(fill.shares * fill.price);
        *vol_by_wallet.entry(fill.wallet.to_string()).or_insert(0.0) += usd;
        by_wallet
            .entry(fill.wallet.to_string())
            .or_default()
            .push(fill);
    }

    let up_down_map: HashMap<&str, bool> = markets_res
        .markets
        .iter()
        .map(|m| (m.id.as_str(), is_up_down_market(&m.question, &m.slug)))
        .collect();

    let arm_zero = summarize_cohort_arm(
        &by_wallet,
        &markets_res.markets,
        &up_down_map,
        &CompleteSetConfig {
            fee_buffer: 0.0,
            taker_fee_coeff: 0.0,
            pair_window_sec: args.pair_window_sec,
            pit_cutoff_s,
        },
    )?;
    let arm_buf50 = summarize_cohort_arm(
        &by_wallet,
        &markets_res.markets,
        &up_down_map,
        &CompleteSetConfig {
            fee_buffer: 0.005,
            taker_fee_coeff: 0.0,
            pair_window_sec: args.pair_window_sec,
            pit_cutoff_s,
        },
    )?;
    let arm_taker = summarize_cohort_arm(
        &by_wallet,
        &markets_res.markets,
        &up_down_map,
        &CompleteSetConfig {
            fee_buffer: 0.0,
            taker_fee_coeff: 0.0625,
            pair_window_sec: args.pair_window_sec,
            pit_cutoff_s,
        },
    )?;

    let mut ranked: Vec<(String, f64)> = vol_by_wallet.into_iter().collect();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

    let mut top_profiles = Vec::new();
    for (w, _) in ranked.into_iter().take(args.top_wallets) {
        if let Some(w_fills) = by_wallet.get(&w) {
            let prof = profile_trader_behavior(
                w_fills,
                &markets_res.markets,
                Some(w.as_str()),
                &cfg,
            )?;
            top_profiles.push(prof);
        }
    }

    let known_at = args.known_at.unwrap_or_else(utc_now_iso);
    let body = json!({
        "schemaVersion": "monday.polymarket_wallet_audit.v1",
        "mode": "cohort",
        "generatedAtUtc": known_at,
        "executable": false,
        "copyTradingProhibited": true,
        "zeroRawFillRows": true,
        "provenance": {
            "fillsPath": fills_res.provenance.path,
            "fillsSha256": fills_res.provenance.sha256,
            "marketsPath": markets_res.provenance.path,
            "marketsSha256": markets_res.provenance.sha256,
            "rawRowsInWindow": fills_res.raw_rows_in_window,
            "validFills": by_wallet.values().map(Vec::len).sum::<usize>(),
            "uniqueWallets": by_wallet.len(),
            "droppedZeroShareRows": fills_res.dropped_zero_share_rows,
            "matchedMarkets": markets_res.markets.len(),
            "boundaryVerification": verified_boundary.as_ref().map(|b| b.as_check_result()),
        },
        "completeSetPrevalence": {
            "maker_zero_fee_0bps": arm_zero,
            "maker_buffered_50bps": arm_buf50,
            "taker_v2_fee_0.0625": arm_taker,
        },
        "topWalletProfiles": top_profiles,
    });
    let digest = sha256_canonical_value(&body);
    let mut out = body;
    if let Some(obj) = out.as_object_mut() {
        obj.insert("bundleEvidenceDigest".to_string(), Value::String(digest));
    }
    Ok(out)
}

fn parse_maker_quote_row(row: &Value) -> Result<MakerQuoteRecord, CoreError> {
    let Some(obj) = row.as_object() else {
        return Err(CoreError::InvalidInput {
            code: "invalid_quote_row",
            message: "Each maker quote record must be a JSON object".to_string(),
        });
    };
    let get_f = |k: &str| -> Option<f64> {
        obj.get(k).and_then(|v| {
            v.as_f64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
        })
    };
    let price = get_f("price").ok_or_else(|| CoreError::InvalidInput {
        code: "missing_quote_price",
        message: "Maker quote missing numeric price".to_string(),
    })?;
    let side_raw = obj.get("side").and_then(Value::as_str).unwrap_or("BUY");
    let side = TradeDirection::from_raw_str(side_raw).ok_or_else(|| CoreError::InvalidInput {
        code: "invalid_quote_side",
        message: format!("Invalid quote side: {side_raw}"),
    })?;
    let filled = obj
        .get("filled")
        .and_then(|v| {
            v.as_bool()
                .or_else(|| v.as_str().and_then(crate::parquet_io::parse_bool_str))
        })
        .unwrap_or(false);

    let mut post_mids = BTreeMap::new();
    for (k, v) in obj {
        if let Some(suffix) = k.strip_prefix("mid_") {
            if let Some(m) = v
                .as_f64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
            {
                post_mids.insert(suffix.to_string(), m);
            }
        }
    }
    if let Some(nested) = obj.get("post_mids").and_then(Value::as_object) {
        for (k, v) in nested {
            if let Some(m) = v.as_f64() {
                post_mids.insert(k.to_string(), m);
            }
        }
    }

    Ok(MakerQuoteRecord {
        price,
        side,
        queue_depth_usd: get_f("queue_depth_usd").unwrap_or(0.0),
        time_to_expiry_sec: get_f("time_to_expiry_sec").unwrap_or(3600.0),
        filled,
        fill_latency_ms: get_f("fill_latency_ms"),
        active_duration_ms: get_f("active_duration_ms"),
        ticks_from_touch: get_f("ticks_from_touch").unwrap_or(0.0),
        half_spread_bps: get_f("half_spread_bps"),
        mid_at_quote: get_f("mid_at_quote"),
        size_usd: get_f("size_usd").unwrap_or(100.0),
        post_mids,
        settlement_price: get_f("settlement_price"),
        cancel_race_fill: obj
            .get("cancel_race_fill")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        timestamp: obj
            .get("timestamp")
            .and_then(Value::as_str)
            .map(ToString::to_string),
    })
}

pub fn run_maker_calibrate(args: MakerCalibrateArgs) -> Result<Value, CoreError> {
    let raw_rows = load_json_records_fail_closed(&args.quotes)?;
    let mut quotes = Vec::with_capacity(raw_rows.len());
    for row in &raw_rows {
        quotes.push(parse_maker_quote_row(row)?);
    }
    let cfg = MakerCalibrationConfig {
        min_filled_samples: args.min_filled_samples,
        primary_horizon: args.primary_horizon,
        calibrated_at: args.calibrated_at,
        ..MakerCalibrationConfig::default()
    };
    let cal = calibrate_maker_fill_model(&quotes, &cfg)?;
    let env = match args.environment.to_ascii_lowercase().as_str() {
        "shadow" => TelemetryEnvironment::Shadow,
        "paper" => TelemetryEnvironment::Paper,
        "live_small" => TelemetryEnvironment::LiveSmall,
        "live" => TelemetryEnvironment::Live,
        other => {
            return Err(CoreError::InvalidInput {
                code: "invalid_environment",
                message: format!("Unknown telemetry environment: {other}"),
            });
        }
    };
    let meta = ColdBackflowMeta {
        mandate_id: args.mandate_id,
        decision_id: args.decision_id,
        market_id: args.market_id,
        portfolio_id: None,
        environment: env,
        source_system: "pm-research-rust".to_string(),
    };
    let artifact = build_cold_backflow_artifact(&cal, &meta, ExecutionAirgap::NonExecutable)?;
    Ok(serde_json::to_value(artifact)?)
}

pub fn run_eval_metrics(args: EvalMetricsArgs) -> Result<Value, CoreError> {
    let raw_preds = load_json_records_fail_closed(&args.predictions)?;
    let mut preds = Vec::with_capacity(raw_preds.len());
    for row in raw_preds {
        preds.push(serde_json::from_value::<PredictionRecord>(row)?);
    }
    let trades: Option<Vec<PredictionTrade>> = match args.trades {
        Some(ref p) => {
            let raw = load_json_records_fail_closed(p)?;
            let mut out = Vec::with_capacity(raw.len());
            for row in raw {
                out.push(serde_json::from_value::<PredictionTrade>(row)?);
            }
            Some(out)
        }
        None => None,
    };
    let neg_risk: Option<Vec<NegRiskEventInput>> = match args.neg_risk_events {
        Some(ref p) => {
            let raw = load_json_records_fail_closed(p)?;
            let mut out = Vec::with_capacity(raw.len());
            for row in raw {
                out.push(serde_json::from_value::<NegRiskEventInput>(row)?);
            }
            Some(out)
        }
        None => None,
    };
    let cfg = EvalConfig {
        risk_free_rate: args.risk_free_rate,
        default_fee_coeff: args.default_fee_coeff,
        compounding: CompoundingMode::Compound,
        evaluated_at: args.evaluated_at,
        ..EvalConfig::default()
    };
    let eval = evaluate_prediction_strategy(&preds, trades.as_deref(), neg_risk.as_deref(), &cfg)?;
    let report = build_evaluation_report_prediction_metrics(
        &eval,
        &ReportMetadata {
            study_id: args.study_id.as_deref().map(str::to_string),
            split_id: args.split_id.as_deref().map(str::to_string),
            ..ReportMetadata::default()
        },
        ExecutionAirgap::NonExecutable,
    )?;
    let obs = match args.decision_id {
        Some(dec_id) => Some(build_decision_observation_payload(
            &eval,
            &DecisionObservationMeta {
                decision_id: dec_id,
                study_id: args.study_id,
                evaluation_report_id: Some(report.report_id.to_string()),
                split_id: args.split_id,
                observation_domain: ObservationDomain::ResearchEvaluation,
                source_system: "pm-research-rust".to_string(),
            },
        )?),
        None => None,
    };
    Ok(json!({
        "evaluation": eval,
        "evaluationReport": report,
        "decisionObservation": obs,
    }))
}
