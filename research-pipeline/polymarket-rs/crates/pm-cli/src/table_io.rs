use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use serde_json::{Map, Value};

use pm_core::canonical::{epoch_secs_to_iso_utc, parse_utc_timestamp};
use pm_core::types::{
    assert_timestamp_outside_protected_windows, CoreError, LiquidityRole, SiiMarketRecord,
    SiiQuantTrade, SiiUserFill, TradeDirection, VerifiedBoundary,
};

use crate::parquet_io::{
    load_markets_parquet, load_parquet_as_json_rows, load_quant_parquet, load_user_fills_parquet,
    parse_bool_str, sha256_file_streaming, FileProvenance, FillReadFilter, MarketsLoadResult,
    QuantLoadResult, UserFillsLoadResult,
};

fn file_ext_lower(path: &Path) -> String {
    path.extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default()
}

fn read_text_rows(path: &Path) -> Result<(Vec<Value>, String), CoreError> {
    if !path.is_file() {
        return Err(CoreError::InvalidInput {
            code: "missing_input_file",
            message: format!("Fail-closed: required input file does not exist: {}", path.display()),
        });
    }
    match file_ext_lower(path).as_str() {
        "parquet" => Ok((load_parquet_as_json_rows(path)?, "rust-parquet-arrow".to_string())),
        "csv" => {
            let mut rdr = csv::Reader::from_path(path).map_err(|e| CoreError::InvalidInput {
                code: "csv_read_error",
                message: format!("Failed to open CSV {}: {e}", path.display()),
            })?;
            let headers: Vec<String> = rdr
                .headers()
                .map_err(|e| CoreError::InvalidInput {
                    code: "csv_read_error",
                    message: format!("Failed to read CSV headers: {e}"),
                })?
                .iter()
                .map(ToString::to_string)
                .collect();
            let mut rows = Vec::new();
            for rec_res in rdr.records() {
                let rec = rec_res.map_err(|e| CoreError::InvalidInput {
                    code: "csv_read_error",
                    message: format!("Malformed CSV row: {e}"),
                })?;
                let mut obj = Map::with_capacity(headers.len());
                for (i, h) in headers.iter().enumerate() {
                    let cell = rec.get(i).unwrap_or("");
                    obj.insert(h.to_string(), Value::String(cell.to_string()));
                }
                rows.push(Value::Object(obj));
            }
            Ok((rows, "rust-csv".to_string()))
        }
        "jsonl" | "ndjson" => {
            let file = File::open(path)?;
            let reader = BufReader::new(file);
            let mut rows = Vec::new();
            for line_res in reader.lines() {
                let line = line_res?;
                let trimmed = line.trim();
                if !trimmed.is_empty() {
                    rows.push(serde_json::from_str::<Value>(trimmed)?);
                }
            }
            Ok((rows, "rust-jsonl".to_string()))
        }
        "json" => {
            let raw = std::fs::read_to_string(path)?;
            let parsed: Value = serde_json::from_str(&raw)?;
            let Some(arr) = parsed.as_array() else {
                return Err(CoreError::InvalidInput {
                    code: "invalid_json_table",
                    message: format!("Expected JSON array in {}", path.display()),
                });
            };
            Ok((arr.to_vec(), "rust-json".to_string()))
        }
        other => Err(CoreError::InvalidInput {
            code: "unsupported_input_format",
            message: format!("Unsupported input format '.{other}' for {}", path.display()),
        }),
    }
}

fn lower_key_map(val: &Value) -> HashMap<String, &Value> {
    match val.as_object() {
        Some(obj) => obj
            .iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), v))
            .collect(),
        None => HashMap::new(),
    }
}

fn val_str(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::String(s) => {
            if s.is_empty() {
                None
            } else {
                Some(s.to_string())
            }
        }
        Value::Bool(b) => Some(if *b { "true" } else { "false" }.to_string()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn val_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

fn val_bool(v: &Value) -> Option<bool> {
    match v {
        Value::Bool(b) => Some(*b),
        Value::Number(n) => n.as_i64().map(|i| i != 0),
        Value::String(s) => parse_bool_str(s),
        _ => None,
    }
}

fn val_ts_secs(v: &Value) -> Result<Option<f64>, CoreError> {
    match v {
        Value::Null => Ok(None),
        Value::Number(n) => {
            if let Some(f) = n.as_f64() {
                if f.is_finite() {
                    return Ok(Some(if f.abs() > 1e12 { f / 1_000.0 } else { f }));
                }
            }
            Ok(None)
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            let (secs, _) = parse_utc_timestamp(trimmed)?;
            Ok(Some(secs))
        }
        _ => Ok(None),
    }
}

fn get_any<'a>(map: &HashMap<String, &'a Value>, keys: &[&str]) -> Option<&'a Value> {
    for k in keys {
        if let Some(&v) = map.get(*k) {
            if !v.is_null() {
                return Some(v);
            }
        }
    }
    None
}

/// Loads JSON/NDJSON/CSV/Parquet records cleanly with fail-closed empty-table check.
pub fn load_json_records_fail_closed(path: &Path) -> Result<Vec<Value>, CoreError> {
    let (rows, _) = read_text_rows(path)?;
    if rows.is_empty() {
        return Err(CoreError::InvalidInput {
            code: "empty_input_table",
            message: format!("Fail-closed: input table is empty: {}", path.display()),
        });
    }
    Ok(rows)
}

/// Loads SII `quant` table (Parquet, CSV, JSONL, or JSON) with mandatory pre-materialization boundary check.
pub fn load_quant_table(
    path: &Path,
    boundary: &VerifiedBoundary,
    as_of_s: Option<f64>,
) -> Result<QuantLoadResult, CoreError> {
    if file_ext_lower(path) == "parquet" {
        return load_quant_parquet(path, boundary, as_of_s);
    }
    let (sha256, bytes) = sha256_file_streaming(path)?;
    let (rows, engine) = read_text_rows(path)?;
    if rows.is_empty() {
        return Err(CoreError::InvalidInput {
            code: "empty_quant_table",
            message: format!("Fail-closed: quant table is empty: {}", path.display()),
        });
    }
    let mut trades = Vec::with_capacity(rows.len());
    let mut market_ids = HashSet::new();
    let mut skipped_bad_price: u64 = 0;
    let mut skipped_post_as_of: u64 = 0;

    for row in &rows {
        let map = lower_key_map(row);
        let ts_v = get_any(&map, &["timestamp", "timestamp_utc", "ts"]).ok_or_else(|| {
            CoreError::InvalidInput {
                code: "missing_required_columns",
                message: "Fail-closed: quant rows require market_id, timestamp, price columns"
                    .to_string(),
            }
        })?;
        let Some(ts_s) = val_ts_secs(ts_v)? else {
            continue;
        };
        assert_timestamp_outside_protected_windows(ts_s, boundary)?;
        if let Some(cutoff) = as_of_s {
            if ts_s > cutoff {
                skipped_post_as_of += 1;
                continue;
            }
        }
        let mid_v = get_any(&map, &["market_id", "id"]).ok_or_else(|| CoreError::InvalidInput {
            code: "missing_required_columns",
            message: "Fail-closed: quant rows require market_id".to_string(),
        })?;
        let px_v =
            get_any(&map, &["price_token1", "price"]).ok_or_else(|| CoreError::InvalidInput {
                code: "missing_required_columns",
                message: "Fail-closed: quant rows require price/price_token1".to_string(),
            })?;
        let Some(px) = val_f64(px_v) else {
            skipped_bad_price += 1;
            continue;
        };
        if !px.is_finite() || !(px > 0.0 && px < 1.0) {
            skipped_bad_price += 1;
            continue;
        }
        let Some(mid) = val_str(mid_v) else {
            continue;
        };
        let usd = get_any(&map, &["usd_amount"])
            .and_then(val_f64)
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(1.0);
        if !market_ids.contains(&mid) {
            market_ids.insert(mid.to_string());
        }
        trades.push(SiiQuantTrade {
            market_id: mid,
            timestamp_s: ts_s,
            price: px,
            usd_amount: usd,
        });
    }

    Ok(QuantLoadResult {
        trades,
        market_ids,
        skipped_bad_price,
        skipped_post_as_of,
        provenance: FileProvenance {
            path: path.display().to_string(),
            sha256,
            bytes,
            engine,
        },
    })
}

/// Loads SII `markets` table (Parquet, CSV, JSONL, or JSON) with optional ID filtering.
pub fn load_markets_table(
    path: &Path,
    needed_ids: Option<&HashSet<String>>,
) -> Result<MarketsLoadResult, CoreError> {
    if file_ext_lower(path) == "parquet" {
        return load_markets_parquet(path, needed_ids);
    }
    let (sha256, bytes) = sha256_file_streaming(path)?;
    let (rows, engine) = read_text_rows(path)?;
    if rows.is_empty() {
        return Err(CoreError::InvalidInput {
            code: "empty_markets_table",
            message: format!("Fail-closed: markets table is empty: {}", path.display()),
        });
    }
    let total_rows_scanned = rows.len() as u64;
    let mut markets = Vec::new();
    for row in &rows {
        let map = lower_key_map(row);
        let id_v = get_any(&map, &["id", "market_id"]).ok_or_else(|| CoreError::InvalidInput {
            code: "missing_required_columns",
            message: "Fail-closed: markets rows require id/market_id".to_string(),
        })?;
        let Some(mid) = val_str(id_v) else {
            continue;
        };
        if let Some(filter_set) = needed_ids {
            if !filter_set.contains(&mid) {
                continue;
            }
        }
        let end_s = match get_any(&map, &["end_date", "end_date_utc", "closes_at"]) {
            Some(v) => val_ts_secs(v)?,
            None => None,
        };
        let end_utc = match end_s {
            Some(s) => Some(epoch_secs_to_iso_utc(s)?),
            None => None,
        };
        let created_s = match get_any(&map, &["created_at"]) {
            Some(v) => val_ts_secs(v)?,
            None => None,
        };
        let updated_s = match get_any(&map, &["updated_at"]) {
            Some(v) => val_ts_secs(v)?,
            None => None,
        };
        let resolved_s = match get_any(&map, &["resolved_at"]) {
            Some(v) => val_ts_secs(v)?,
            None => None,
        };
        markets.push(SiiMarketRecord {
            id: mid,
            event_id: get_any(&map, &["event_id"])
                .and_then(val_str)
                .unwrap_or_default(),
            question: get_any(&map, &["question", "title"])
                .and_then(val_str)
                .unwrap_or_default(),
            slug: get_any(&map, &["slug", "event_slug"])
                .and_then(val_str)
                .unwrap_or_default(),
            condition_id: get_any(&map, &["condition_id"]).and_then(val_str),
            category: get_any(&map, &["category", "market_category"]).and_then(val_str),
            neg_risk: get_any(&map, &["neg_risk"])
                .and_then(val_bool)
                .unwrap_or(false),
            closed: get_any(&map, &["closed"]).and_then(val_bool),
            token1: get_any(&map, &["token1", "yes_token_id"]).and_then(val_str),
            token2: get_any(&map, &["token2", "no_token_id"]).and_then(val_str),
            outcome1_label: get_any(&map, &["outcome1", "answer1"])
                .and_then(val_str)
                .unwrap_or_else(|| "YES".to_string()),
            outcome_prices_raw: get_any(&map, &["outcome_prices"]).and_then(val_str),
            winning_outcome_raw: get_any(&map, &["winning_outcome", "resolved_outcome", "outcome"])
                .and_then(val_str),
            created_at_s: created_s,
            end_date_s: end_s,
            end_date_utc: end_utc,
            updated_at_s: updated_s,
            resolved_at_s: resolved_s,
        });
    }

    Ok(MarketsLoadResult {
        markets,
        total_rows_scanned,
        provenance: FileProvenance {
            path: path.display().to_string(),
            sha256,
            bytes,
            engine,
        },
    })
}

/// Participant fields extracted from an SII `users.parquet` or bilateral `trades.parquet` row.
pub struct FillParticipantRow<'a> {
    pub user: Option<&'a str>,
    pub maker: Option<&'a str>,
    pub taker: Option<&'a str>,
    pub explicit_role: Option<LiquidityRole>,
    pub is_maker_role: Option<LiquidityRole>,
}

fn normalize_wallet_opt(raw: Option<&str>) -> Option<String> {
    raw.map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
}

fn infer_participant_role(
    wallet: &str,
    maker: Option<&str>,
    taker: Option<&str>,
    explicit_role: Option<LiquidityRole>,
    is_maker_role: Option<LiquidityRole>,
) -> LiquidityRole {
    if let Some(r) = explicit_role {
        return r;
    }
    if let Some(r) = is_maker_role {
        return r;
    }
    if maker == Some(wallet) {
        return LiquidityRole::Maker;
    }
    if taker == Some(wallet) {
        return LiquidityRole::Taker;
    }
    LiquidityRole::Unknown
}

/// Resolves matching `(wallet, role)` participant(s) across both single-user (`address`/`user`)
/// and bilateral (`maker`/`taker`) trade schemas, matching either participant when filtered.
pub fn resolve_fill_participants(
    row: &FillParticipantRow<'_>,
    wallet_filter_lower: Option<&str>,
) -> Vec<(String, LiquidityRole)> {
    let u = normalize_wallet_opt(row.user);
    let m = normalize_wallet_opt(row.maker);
    let t = normalize_wallet_opt(row.taker);

    if let Some(wf) = wallet_filter_lower {
        let matched = u.as_deref() == Some(wf)
            || m.as_deref() == Some(wf)
            || t.as_deref() == Some(wf);
        if !matched {
            return Vec::new();
        }
        let role = infer_participant_role(
            wf,
            m.as_deref(),
            t.as_deref(),
            row.explicit_role,
            row.is_maker_role,
        );
        return vec![(wf.to_string(), role)];
    }

    if let Some(uw) = u {
        let role = infer_participant_role(
            &uw,
            m.as_deref(),
            t.as_deref(),
            row.explicit_role,
            row.is_maker_role,
        );
        return vec![(uw, role)];
    }

    let mut out = Vec::with_capacity(2);
    if let Some(mw) = m {
        let self_trade = t.as_deref() == Some(mw.as_str());
        let mr = infer_participant_role(
            &mw,
            Some(mw.as_str()),
            t.as_deref(),
            row.explicit_role,
            row.is_maker_role,
        );
        out.push((mw, mr));
        if !self_trade {
            if let Some(tw) = t {
                let tr = infer_participant_role(
                    &tw,
                    None,
                    Some(tw.as_str()),
                    row.explicit_role,
                    row.is_maker_role,
                );
                out.push((tw, tr));
            }
        }
    } else if let Some(tw) = t {
        let tr = infer_participant_role(
            &tw,
            None,
            Some(tw.as_str()),
            row.explicit_role,
            row.is_maker_role,
        );
        out.push((tw, tr));
    }
    out
}

/// Loads SII `users`/`fills` table (Parquet, CSV, JSONL, or JSON) solving `SII-SCHEMA-01..05`.
pub fn load_user_fills_table(
    path: &Path,
    boundary: Option<&VerifiedBoundary>,
    filter: &FillReadFilter,
) -> Result<UserFillsLoadResult, CoreError> {
    if file_ext_lower(path) == "parquet" {
        return load_user_fills_parquet(path, boundary, filter);
    }
    let (sha256, bytes) = sha256_file_streaming(path)?;
    let (rows, engine) = read_text_rows(path)?;
    if rows.is_empty() {
        return Err(CoreError::InvalidInput {
            code: "empty_fills_table",
            message: format!("Fail-closed: fills table is empty: {}", path.display()),
        });
    }
    let wallet_filter_lower = filter.wallet.as_deref().map(str::to_ascii_lowercase);
    let mut fills = Vec::new();
    let mut market_ids = HashSet::new();
    let mut raw_rows_in_window: u64 = 0;
    let mut dropped_zero_share_rows: u64 = 0;

    for row in &rows {
        let map = lower_key_map(row);
        let Some(ts_v) = get_any(
            &map,
            &["timestamp", "timestamp_utc", "ts", "block_timestamp", "event_at", "filled_at"],
        ) else {
            continue;
        };
        let Some(ts_s) = val_ts_secs(ts_v)? else {
            continue;
        };
        if let Some(min_ts) = filter.min_ts_s {
            if ts_s < min_ts {
                continue;
            }
        }
        if let Some(max_ts) = filter.max_ts_exclusive_s {
            if ts_s >= max_ts {
                continue;
            }
        }
        if let Some(b) = boundary {
            assert_timestamp_outside_protected_windows(ts_s, b)?;
        }
        let user_s = get_any(&map, &["address", "user", "wallet", "wallet_address", "trader"])
            .and_then(val_str);
        let maker_s = get_any(&map, &["maker", "maker_address"]).and_then(val_str);
        let taker_s = get_any(&map, &["taker", "taker_address"]).and_then(val_str);
        let explicit_role = get_any(&map, &["role", "liquidity_role"])
            .and_then(val_str)
            .map(|s| LiquidityRole::from_raw_str(&s));
        let is_maker_role = get_any(&map, &["is_maker"])
            .and_then(val_bool)
            .map(|mk| if mk { LiquidityRole::Maker } else { LiquidityRole::Taker });
        let participants = resolve_fill_participants(
            &FillParticipantRow {
                user: user_s.as_deref(),
                maker: maker_s.as_deref(),
                taker: taker_s.as_deref(),
                explicit_role,
                is_maker_role,
            },
            wallet_filter_lower.as_deref(),
        );
        if participants.is_empty() {
            continue;
        }
        raw_rows_in_window += 1;

        let shares = get_any(&map, &["token_amount", "shares", "size", "quantity"])
            .and_then(val_f64)
            .unwrap_or(0.0);
        if !shares.is_finite() || shares <= 0.0 {
            dropped_zero_share_rows += 1;
            continue;
        }
        let Some(price) = get_any(&map, &["price", "price_token1", "fill_price", "execution_price"])
            .and_then(val_f64)
        else {
            continue;
        };
        if !price.is_finite() || !(0.0..=1.0).contains(&price) {
            continue;
        }
        let Some(mid) = get_any(&map, &["market_id", "id", "condition_id"]).and_then(val_str) else {
            continue;
        };
        let direction = get_any(&map, &["direction", "side", "trade_side"])
            .and_then(val_str)
            .and_then(|s| TradeDirection::from_raw_str(&s))
            .unwrap_or(TradeDirection::Buy);
        let token_id = get_any(&map, &["token_id", "asset_id", "token"]).and_then(val_str);
        let nonusdc_side = get_any(&map, &["nonusdc_side"]).and_then(val_str);
        let raw_outcome = get_any(&map, &["outcome", "outcome_leg", "leg"]).and_then(val_str);
        let usd_amount = get_any(&map, &["usd_amount", "notional_usd", "amount_usd"]).and_then(val_f64);
        let block_number = get_any(&map, &["block_number"])
            .and_then(val_f64)
            .map(|v| v as u64);
        let time_to_expiry_sec = get_any(&map, &["time_to_expiry_sec", "tte_sec"]).and_then(val_f64);
        if !market_ids.contains(&mid) {
            market_ids.insert(mid.to_string());
        }
        for (wallet, role) in participants {
            fills.push(SiiUserFill {
                wallet,
                market_id: mid.to_string(),
                token_id: token_id.as_deref().map(str::to_string),
                nonusdc_side: nonusdc_side.as_deref().map(str::to_string),
                raw_outcome: raw_outcome.as_deref().map(str::to_string),
                direction,
                role,
                price,
                shares,
                usd_amount,
                timestamp_s: ts_s,
                block_number,
                time_to_expiry_sec,
            });
        }
    }

    Ok(UserFillsLoadResult {
        fills,
        market_ids,
        raw_rows_in_window,
        dropped_zero_share_rows,
        provenance: FileProvenance {
            path: path.display().to_string(),
            sha256,
            bytes,
            engine,
        },
    })
}
