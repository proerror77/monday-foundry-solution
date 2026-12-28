use std::collections::BTreeMap;

use serde_json::Value;

use pm_core::maker::MakerQuoteRecord;
use pm_core::metrics::{NegRiskEventInput, PredictionRecord, PredictionTrade, PriceBasis, TradeSide};
use pm_core::types::{CoreError, TradeDirection};

fn obj_first_non_empty<'a>(
    obj: &'a serde_json::Map<String, Value>,
    keys: &[&'a str],
) -> Option<(&'a str, &'a Value)> {
    for &k in keys {
        if let Some(v) = obj.get(k) {
            match v {
                Value::Null => continue,
                Value::String(s) if s.trim().is_empty() => continue,
                _ => return Some((k, v)),
            }
        }
    }
    None
}

fn parse_opt_f64(
    obj: &serde_json::Map<String, Value>,
    keys: &[&str],
) -> Result<Option<f64>, CoreError> {
    let Some((k, v)) = obj_first_non_empty(obj, keys) else {
        return Ok(None);
    };
    let parsed = match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    };
    match parsed {
        Some(f) if f.is_finite() => Ok(Some(f)),
        _ => Err(CoreError::InvalidInput {
            code: "invalid_numeric_field",
            message: format!("Field '{k}' must be a finite number, got {v}"),
        }),
    }
}

fn parse_opt_outcome_f64(
    obj: &serde_json::Map<String, Value>,
    keys: &[&str],
) -> Result<Option<f64>, CoreError> {
    let Some((k, v)) = obj_first_non_empty(obj, keys) else {
        return Ok(None);
    };
    let parsed = match v {
        Value::Number(n) => n.as_f64(),
        Value::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        Value::String(s) => {
            let t = s.trim();
            t.parse::<f64>().ok().or_else(|| {
                crate::parquet_io::parse_bool_str(t).map(|b| if b { 1.0 } else { 0.0 })
            })
        }
        _ => None,
    };
    match parsed {
        Some(f) if f.is_finite() => Ok(Some(f)),
        _ => Err(CoreError::InvalidInput {
            code: "invalid_outcome_field",
            message: format!("Field '{k}' must be numeric or boolean outcome, got {v}"),
        }),
    }
}

fn parse_opt_bool(
    obj: &serde_json::Map<String, Value>,
    keys: &[&str],
) -> Result<Option<bool>, CoreError> {
    let Some((k, v)) = obj_first_non_empty(obj, keys) else {
        return Ok(None);
    };
    let parsed = match v {
        Value::Bool(b) => Some(*b),
        Value::Number(n) => n.as_i64().map(|i| i != 0),
        Value::String(s) => crate::parquet_io::parse_bool_str(s),
        _ => None,
    };
    match parsed {
        Some(b) => Ok(Some(b)),
        None => Err(CoreError::InvalidInput {
            code: "invalid_boolean_field",
            message: format!("Field '{k}' must be boolean, got {v}"),
        }),
    }
}

fn parse_opt_str(obj: &serde_json::Map<String, Value>, keys: &[&str]) -> Option<String> {
    let (_, v) = obj_first_non_empty(obj, keys)?;
    match v {
        Value::String(s) => Some(s.trim().to_string()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(if *b { "true" } else { "false" }.to_string()),
        _ => None,
    }
}

fn parse_f64_vec(val: &Value, field: &str) -> Result<Vec<f64>, CoreError> {
    match val {
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let f = item
                    .as_f64()
                    .or_else(|| item.as_str().and_then(|s| s.trim().parse::<f64>().ok()));
                match f {
                    Some(v) if v.is_finite() => out.push(v),
                    _ => {
                        return Err(CoreError::InvalidInput {
                            code: "invalid_numeric_array",
                            message: format!("Array '{field}' contains non-numeric value {item}"),
                        });
                    }
                }
            }
            Ok(out)
        }
        Value::String(s) => {
            let t = s.trim();
            if t.starts_with('[') {
                let parsed: Value = serde_json::from_str(t)?;
                return parse_f64_vec(&parsed, field);
            }
            let mut out = Vec::new();
            for tok in t.split([';', ',']) {
                let piece = tok.trim();
                if piece.is_empty() {
                    continue;
                }
                let v = piece.parse::<f64>().map_err(|_| CoreError::InvalidInput {
                    code: "invalid_numeric_array",
                    message: format!("Field '{field}' contains non-numeric token '{piece}'"),
                })?;
                out.push(v);
            }
            Ok(out)
        }
        _ => Err(CoreError::InvalidInput {
            code: "invalid_numeric_array",
            message: format!("Field '{field}' must be a JSON array or delimited numeric list"),
        }),
    }
}

pub fn parse_prediction_record_row(row: &Value) -> Result<PredictionRecord, CoreError> {
    let Some(obj) = row.as_object() else {
        return Err(CoreError::InvalidInput {
            code: "invalid_prediction_row",
            message: "Each prediction record must be an object".to_string(),
        });
    };
    let model_prob = parse_opt_f64(obj, &["model_prob", "p_model", "predicted_prob"])?
        .ok_or_else(|| CoreError::InvalidInput {
            code: "missing_model_prob",
            message: "Prediction record missing model_prob".to_string(),
        })?;
    let market_prob =
        parse_opt_f64(obj, &["market_prob", "p_market", "implied_prob", "price"])?.ok_or_else(
            || CoreError::InvalidInput {
                code: "missing_market_prob",
                message: "Prediction record missing market_prob".to_string(),
            },
        )?;
    let outcome = parse_opt_outcome_f64(obj, &["outcome", "y", "resolved_outcome"])?.ok_or_else(
        || CoreError::InvalidInput {
            code: "missing_outcome",
            message: "Prediction record missing outcome".to_string(),
        },
    )?;
    Ok(PredictionRecord {
        model_prob,
        market_prob,
        outcome,
        weight: parse_opt_f64(obj, &["weight"])?,
        horizon_days: parse_opt_f64(obj, &["horizon_days", "holding_days", "time_to_expiry_days"])?,
        time_to_expiry_sec: parse_opt_f64(obj, &["time_to_expiry_sec", "tte_sec"])?,
        market_id: parse_opt_str(obj, &["market_id"]),
    })
}

pub fn parse_prediction_trade_row(row: &Value) -> Result<PredictionTrade, CoreError> {
    let Some(obj) = row.as_object() else {
        return Err(CoreError::InvalidInput {
            code: "invalid_trade_row",
            message: "Each trade record must be an object".to_string(),
        });
    };
    let side_raw = parse_opt_str(obj, &["side", "direction", "position_side"])
        .unwrap_or_else(|| "BUY_YES".to_string());
    let side = match side_raw.to_ascii_uppercase().as_str() {
        "BUY_YES" | "BUY" | "LONG" | "LONG_YES" | "YES" => TradeSide::BuyYes,
        "SELL_YES" | "SELL" | "SHORT" | "SHORT_YES" | "NO" | "BUY_NO" => TradeSide::SellYes,
        other => {
            return Err(CoreError::InvalidInput {
                code: "invalid_trade_side",
                message: format!("Unsupported trade side: {other}"),
            });
        }
    };
    let basis_raw =
        parse_opt_str(obj, &["price_basis"]).unwrap_or_else(|| "yes_token".to_string());
    let price_basis = match basis_raw.to_ascii_lowercase().as_str() {
        "yes_token" => PriceBasis::YesToken,
        "traded_token" => PriceBasis::TradedToken,
        other => {
            return Err(CoreError::InvalidInput {
                code: "invalid_price_basis",
                message: format!("Unsupported price_basis: {other}"),
            });
        }
    };
    let entry_price = parse_opt_f64(obj, &["entry_price", "price", "fill_price"])?.ok_or_else(
        || CoreError::InvalidInput {
            code: "missing_entry_price",
            message: "Trade record missing entry_price".to_string(),
        },
    )?;
    let horizon_days =
        parse_opt_f64(obj, &["horizon_days", "holding_days", "time_to_expiry_days"])?.ok_or_else(
            || CoreError::InvalidInput {
                code: "missing_horizon_days",
                message: "Trade record missing horizon_days".to_string(),
            },
        )?;
    Ok(PredictionTrade {
        side,
        price_basis,
        entry_price,
        exit_price: parse_opt_f64(obj, &["exit_price"])?,
        outcome: parse_opt_outcome_f64(obj, &["outcome", "settlement_price", "realized_outcome"])?,
        shares: parse_opt_f64(obj, &["shares", "size", "quantity"])?.unwrap_or(1.0),
        horizon_days,
        is_maker: parse_opt_bool(obj, &["is_maker"])?.unwrap_or(false),
        fee_coeff: parse_opt_f64(obj, &["fee_coeff", "fee_rate_coeff"])?,
        exit_is_maker: parse_opt_bool(obj, &["exit_is_maker"])?,
        exit_fee_coeff: parse_opt_f64(obj, &["exit_fee_coeff"])?,
        slippage_per_share: parse_opt_f64(obj, &["slippage_per_share"])?.unwrap_or(0.0),
        slippage_bps: parse_opt_f64(obj, &["slippage_bps"])?,
        base_fill_prob: parse_opt_f64(obj, &["base_fill_prob", "fill_prob"])?.unwrap_or(1.0),
        markout_bps: parse_opt_f64(obj, &["markout_bps", "adverse_selection_markout_bps"])?,
    })
}

pub fn parse_neg_risk_event_row(row: &Value) -> Result<NegRiskEventInput, CoreError> {
    let Some(obj) = row.as_object() else {
        return Err(CoreError::InvalidInput {
            code: "invalid_neg_risk_row",
            message: "Each NegRisk event record must be an object".to_string(),
        });
    };
    let event_id = parse_opt_str(obj, &["event_id"]).ok_or_else(|| CoreError::InvalidInput {
        code: "missing_event_id",
        message: "NegRisk event record missing event_id".to_string(),
    })?;
    let (_, mp_val) = obj_first_non_empty(obj, &["model_probs"]).ok_or_else(|| {
        CoreError::InvalidInput {
            code: "missing_model_probs",
            message: "NegRisk event record missing model_probs".to_string(),
        }
    })?;
    let model_probs = parse_f64_vec(mp_val, "model_probs")?;
    let market_probs = match obj_first_non_empty(obj, &["market_probs"]) {
        Some((_, v)) => Some(parse_f64_vec(v, "market_probs")?),
        None => None,
    };
    Ok(NegRiskEventInput {
        event_id,
        model_probs,
        market_probs,
    })
}

pub fn parse_maker_quote_row(row: &Value) -> Result<MakerQuoteRecord, CoreError> {
    let Some(obj) = row.as_object() else {
        return Err(CoreError::InvalidInput {
            code: "invalid_quote_row",
            message: "Each maker quote record must be a JSON object".to_string(),
        });
    };
    let price = parse_opt_f64(obj, &["price"])?.ok_or_else(|| CoreError::InvalidInput {
        code: "missing_quote_price",
        message: "Maker quote missing numeric price".to_string(),
    })?;
    let side_raw = parse_opt_str(obj, &["side"]).unwrap_or_else(|| "BUY".to_string());
    let side = TradeDirection::from_raw_str(&side_raw).ok_or_else(|| CoreError::InvalidInput {
        code: "invalid_quote_side",
        message: format!("Invalid quote side: {side_raw}"),
    })?;
    let filled = parse_opt_bool(obj, &["filled"])?.unwrap_or(false);

    let mut post_mids = BTreeMap::new();
    for (k, v) in obj {
        let suffix = k
            .strip_prefix("mid_")
            .or_else(|| k.strip_prefix("post_fill_mid_"))
            .or_else(|| k.strip_prefix("ref_mid_"));
        if let Some(suf) = suffix {
            if let Some(m) = v
                .as_f64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
            {
                post_mids.insert(suf.to_string(), m);
            }
        }
    }
    if let Some(nested) = obj.get("post_mids").and_then(Value::as_object) {
        for (k, v) in nested {
            if let Some(m) = v
                .as_f64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
            {
                post_mids.insert(k.to_string(), m);
            }
        }
    }

    Ok(MakerQuoteRecord {
        price,
        side,
        queue_depth_usd: parse_opt_f64(obj, &["queue_depth_usd"])?.unwrap_or(0.0),
        time_to_expiry_sec: parse_opt_f64(obj, &["time_to_expiry_sec"])?.unwrap_or(3600.0),
        filled,
        fill_latency_ms: parse_opt_f64(obj, &["fill_latency_ms"])?,
        active_duration_ms: parse_opt_f64(obj, &["active_duration_ms"])?,
        ticks_from_touch: parse_opt_f64(obj, &["ticks_from_touch"])?.unwrap_or(0.0),
        half_spread_bps: parse_opt_f64(obj, &["half_spread_bps"])?,
        mid_at_quote: parse_opt_f64(obj, &["mid_at_quote"])?,
        size_usd: parse_opt_f64(obj, &["size_usd"])?.unwrap_or(100.0),
        post_mids,
        settlement_price: parse_opt_outcome_f64(
            obj,
            &["settlement_price", "outcome", "resolved_price"],
        )?,
        cancel_race_fill: parse_opt_bool(obj, &["cancel_race_fill", "is_cancel_race"])?
            .unwrap_or(false),
        timestamp: parse_opt_str(obj, &["timestamp", "quote_ts", "event_at"]),
    })
}
