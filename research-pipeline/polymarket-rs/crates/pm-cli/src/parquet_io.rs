use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float32Type, Float64Type, Int32Type, Int64Type, Int8Type, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt32Type, UInt64Type,
    UInt8Type,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use serde_json::{Map, Number, Value};
use sha2::{Digest, Sha256};

use pm_core::canonical::{epoch_secs_to_iso_utc, parse_utc_timestamp};
use pm_core::types::{
    assert_timestamp_outside_protected_windows, CoreError, LiquidityRole, SiiMarketRecord,
    SiiQuantTrade, SiiUserFill, TradeDirection, VerifiedBoundary,
};

const PARQUET_BATCH_SIZE: usize = 65_536;
const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

#[derive(Debug, Clone)]
pub struct FileProvenance {
    pub path: String,
    pub sha256: String,
    pub bytes: u64,
    pub engine: String,
}

#[derive(Debug)]
pub struct QuantLoadResult {
    pub trades: Vec<SiiQuantTrade>,
    pub market_ids: HashSet<String>,
    pub skipped_bad_price: u64,
    pub skipped_post_as_of: u64,
    pub provenance: FileProvenance,
}

#[derive(Debug)]
pub struct MarketsLoadResult {
    pub markets: Vec<SiiMarketRecord>,
    pub total_rows_scanned: u64,
    pub provenance: FileProvenance,
}

#[derive(Debug, Clone, Default)]
pub struct FillReadFilter {
    pub wallet: Option<String>,
    pub min_ts_s: Option<f64>,
    pub max_ts_exclusive_s: Option<f64>,
}

#[derive(Debug)]
pub struct UserFillsLoadResult {
    pub fills: Vec<SiiUserFill>,
    pub market_ids: HashSet<String>,
    pub raw_rows_in_window: u64,
    pub dropped_zero_share_rows: u64,
    pub provenance: FileProvenance,
}

/// Computes lowercase SHA-256 hex digest and byte length of a file using streaming 64 KiB reads.
pub fn sha256_file_streaming(path: &Path) -> Result<(String, u64), CoreError> {
    let file = File::open(path)?;
    let bytes = file.metadata()?.len();
    let mut reader = BufReader::with_capacity(65_536, file);
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 65_536];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        if let Some(chunk) = buf.get(..n) {
            hasher.update(chunk);
        }
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for byte in digest {
        hex.push(HEX_LOWER[usize::from(byte >> 4)] as char);
        hex.push(HEX_LOWER[usize::from(byte & 0x0f)] as char);
    }
    Ok((hex, bytes))
}

fn find_col(col_map: &HashMap<String, usize>, candidates: &[&str]) -> Option<usize> {
    for name in candidates {
        if let Some(&idx) = col_map.get(*name) {
            return Some(idx);
        }
    }
    None
}

fn schema_col_map(batch: &RecordBatch) -> HashMap<String, usize> {
    batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| (f.name().to_ascii_lowercase(), i))
        .collect()
}

pub fn col_str(batch: &RecordBatch, col_idx: usize, row: usize) -> Option<String> {
    let arr = batch.column(col_idx);
    if arr.is_null(row) {
        return None;
    }
    match arr.data_type() {
        DataType::Utf8 => Some(arr.as_string::<i32>().value(row).to_string()),
        DataType::LargeUtf8 => Some(arr.as_string::<i64>().value(row).to_string()),
        DataType::Int64 => Some(arr.as_primitive::<Int64Type>().value(row).to_string()),
        DataType::UInt64 => Some(arr.as_primitive::<UInt64Type>().value(row).to_string()),
        DataType::Int32 => Some(arr.as_primitive::<Int32Type>().value(row).to_string()),
        DataType::UInt32 => Some(arr.as_primitive::<UInt32Type>().value(row).to_string()),
        DataType::UInt8 => Some(arr.as_primitive::<UInt8Type>().value(row).to_string()),
        DataType::Float64 => Some(arr.as_primitive::<Float64Type>().value(row).to_string()),
        DataType::Boolean => Some(if arr.as_boolean().value(row) {
            "true".to_string()
        } else {
            "false".to_string()
        }),
        _ => None,
    }
}

pub fn col_f64(batch: &RecordBatch, col_idx: usize, row: usize) -> Option<f64> {
    let arr = batch.column(col_idx);
    if arr.is_null(row) {
        return None;
    }
    match arr.data_type() {
        DataType::Float64 => Some(arr.as_primitive::<Float64Type>().value(row)),
        DataType::Float32 => Some(f64::from(arr.as_primitive::<Float32Type>().value(row))),
        DataType::Int64 => Some(arr.as_primitive::<Int64Type>().value(row) as f64),
        DataType::UInt64 => Some(arr.as_primitive::<UInt64Type>().value(row) as f64),
        DataType::Int32 => Some(f64::from(arr.as_primitive::<Int32Type>().value(row))),
        DataType::UInt32 => Some(f64::from(arr.as_primitive::<UInt32Type>().value(row))),
        DataType::Utf8 => arr.as_string::<i32>().value(row).trim().parse::<f64>().ok(),
        DataType::LargeUtf8 => arr.as_string::<i64>().value(row).trim().parse::<f64>().ok(),
        _ => None,
    }
}

pub fn col_u64(batch: &RecordBatch, col_idx: usize, row: usize) -> Option<u64> {
    let arr = batch.column(col_idx);
    if arr.is_null(row) {
        return None;
    }
    match arr.data_type() {
        DataType::UInt64 => Some(arr.as_primitive::<UInt64Type>().value(row)),
        DataType::Int64 => u64::try_from(arr.as_primitive::<Int64Type>().value(row)).ok(),
        DataType::UInt32 => Some(u64::from(arr.as_primitive::<UInt32Type>().value(row))),
        DataType::Int32 => u64::try_from(arr.as_primitive::<Int32Type>().value(row)).ok(),
        DataType::Utf8 => arr.as_string::<i32>().value(row).trim().parse::<u64>().ok(),
        _ => None,
    }
}

pub fn col_bool(batch: &RecordBatch, col_idx: usize, row: usize) -> Option<bool> {
    let arr = batch.column(col_idx);
    if arr.is_null(row) {
        return None;
    }
    match arr.data_type() {
        DataType::Boolean => Some(arr.as_boolean().value(row)),
        DataType::UInt8 => Some(arr.as_primitive::<UInt8Type>().value(row) != 0),
        DataType::Int8 => Some(arr.as_primitive::<Int8Type>().value(row) != 0),
        DataType::Int64 => Some(arr.as_primitive::<Int64Type>().value(row) != 0),
        DataType::UInt64 => Some(arr.as_primitive::<UInt64Type>().value(row) != 0),
        DataType::Utf8 => parse_bool_str(arr.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => parse_bool_str(arr.as_string::<i64>().value(row)),
        _ => None,
    }
}

pub fn parse_bool_str(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "t" => Some(true),
        "false" | "0" | "no" | "f" => Some(false),
        _ => None,
    }
}

pub fn col_timestamp_secs(
    batch: &RecordBatch,
    col_idx: usize,
    row: usize,
) -> Result<Option<f64>, CoreError> {
    let arr = batch.column(col_idx);
    if arr.is_null(row) {
        return Ok(None);
    }
    match arr.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => {
            Ok(Some(arr.as_primitive::<TimestampSecondType>().value(row) as f64))
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => Ok(Some(
            (arr.as_primitive::<TimestampMillisecondType>().value(row) as f64) / 1_000.0,
        )),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(Some(
            (arr.as_primitive::<TimestampMicrosecondType>().value(row) as f64) / 1_000_000.0,
        )),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(Some(
            (arr.as_primitive::<TimestampNanosecondType>().value(row) as f64) / 1_000_000_000.0,
        )),
        DataType::UInt64 => {
            let v = arr.as_primitive::<UInt64Type>().value(row) as f64;
            Ok(Some(if v > 1e12 { v / 1_000.0 } else { v }))
        }
        DataType::Int64 => {
            let v = arr.as_primitive::<Int64Type>().value(row) as f64;
            Ok(Some(if v.abs() > 1e12 { v / 1_000.0 } else { v }))
        }
        DataType::Float64 => {
            let v = arr.as_primitive::<Float64Type>().value(row);
            if !v.is_finite() {
                return Ok(None);
            }
            Ok(Some(if v.abs() > 1e12 { v / 1_000.0 } else { v }))
        }
        DataType::Utf8 => {
            let s = arr.as_string::<i32>().value(row).trim();
            if s.is_empty() {
                return Ok(None);
            }
            let (secs, _) = parse_utc_timestamp(s)?;
            Ok(Some(secs))
        }
        DataType::LargeUtf8 => {
            let s = arr.as_string::<i64>().value(row).trim();
            if s.is_empty() {
                return Ok(None);
            }
            let (secs, _) = parse_utc_timestamp(s)?;
            Ok(Some(secs))
        }
        _ => Ok(None),
    }
}

fn col_to_json_value(batch: &RecordBatch, col_idx: usize, row: usize) -> Value {
    let arr = batch.column(col_idx);
    if arr.is_null(row) {
        return Value::Null;
    }
    match arr.data_type() {
        DataType::Utf8 => Value::String(arr.as_string::<i32>().value(row).to_string()),
        DataType::LargeUtf8 => Value::String(arr.as_string::<i64>().value(row).to_string()),
        DataType::Boolean => Value::Bool(arr.as_boolean().value(row)),
        DataType::Int64 => Value::Number(Number::from(arr.as_primitive::<Int64Type>().value(row))),
        DataType::UInt64 => Value::Number(Number::from(arr.as_primitive::<UInt64Type>().value(row))),
        DataType::Int32 => Value::Number(Number::from(arr.as_primitive::<Int32Type>().value(row))),
        DataType::UInt32 => Value::Number(Number::from(arr.as_primitive::<UInt32Type>().value(row))),
        DataType::UInt8 => Value::Number(Number::from(arr.as_primitive::<UInt8Type>().value(row))),
        DataType::Int8 => Value::Number(Number::from(arr.as_primitive::<Int8Type>().value(row))),
        DataType::Float64 => Number::from_f64(arr.as_primitive::<Float64Type>().value(row))
            .map(Value::Number)
            .unwrap_or(Value::Null),
        DataType::Float32 => Number::from_f64(f64::from(arr.as_primitive::<Float32Type>().value(row)))
            .map(Value::Number)
            .unwrap_or(Value::Null),
        DataType::Timestamp(_, _) => match col_timestamp_secs(batch, col_idx, row) {
            Ok(Some(s)) => epoch_secs_to_iso_utc(s)
                .map(Value::String)
                .unwrap_or(Value::Null),
            _ => Value::Null,
        },
        _ => Value::Null,
    }
}

fn open_parquet_builder(path: &Path) -> Result<ParquetRecordBatchReaderBuilder<File>, CoreError> {
    if !path.is_file() {
        return Err(CoreError::InvalidInput {
            code: "missing_input_file",
            message: format!("Fail-closed: required Parquet file does not exist: {}", path.display()),
        });
    }
    let file = File::open(path)?;
    ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| CoreError::InvalidInput {
        code: "parquet_read_error",
        message: format!("Failed to open Parquet {}: {e}", path.display()),
    })
}

/// Reads SII `quant.parquet`, enforcing `ProtectedWindowBoundary` against EVERY trade timestamp BEFORE
/// returning or joining any `markets.parquet` table.
pub fn load_quant_parquet(
    path: &Path,
    boundary: &VerifiedBoundary,
    as_of_s: Option<f64>,
) -> Result<QuantLoadResult, CoreError> {
    let (sha256, bytes) = sha256_file_streaming(path)?;
    let builder = open_parquet_builder(path)?;
    let schema = builder.schema();
    let lower_to_idx: HashMap<String, usize> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| (f.name().to_ascii_lowercase(), i))
        .collect();

    let mid_root = find_col(&lower_to_idx, &["market_id", "id"]).ok_or_else(|| {
        CoreError::InvalidInput {
            code: "missing_required_columns",
            message: "Fail-closed: quant.parquet missing market_id/id column".to_string(),
        }
    })?;
    let ts_root = find_col(&lower_to_idx, &["timestamp", "timestamp_utc", "ts"]).ok_or_else(|| {
        CoreError::InvalidInput {
            code: "missing_required_columns",
            message: "Fail-closed: quant.parquet missing timestamp column".to_string(),
        }
    })?;
    let px_root = find_col(&lower_to_idx, &["price_token1", "price"]).ok_or_else(|| {
        CoreError::InvalidInput {
            code: "missing_required_columns",
            message: "Fail-closed: quant.parquet missing price/price_token1 column".to_string(),
        }
    })?;
    let usd_root = find_col(&lower_to_idx, &["usd_amount"]);

    let mut roots = vec![mid_root, ts_root, px_root];
    if let Some(u) = usd_root {
        roots.push(u);
    }
    let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(PARQUET_BATCH_SIZE)
        .build()
        .map_err(|e| CoreError::InvalidInput {
            code: "parquet_read_error",
            message: format!("Failed to build quant Parquet reader: {e}"),
        })?;

    let mut trades = Vec::new();
    let mut market_ids = HashSet::new();
    let mut skipped_bad_price: u64 = 0;
    let mut skipped_post_as_of: u64 = 0;

    for batch_res in reader {
        let batch = batch_res.map_err(|e| CoreError::InvalidInput {
            code: "parquet_read_error",
            message: format!("Error reading quant Parquet batch: {e}"),
        })?;
        let cmap = schema_col_map(&batch);
        let mid_c = find_col(&cmap, &["market_id", "id"]).ok_or_else(|| CoreError::InvalidInput {
            code: "missing_required_columns",
            message: "Missing projected market_id column".to_string(),
        })?;
        let ts_c =
            find_col(&cmap, &["timestamp", "timestamp_utc", "ts"]).ok_or_else(|| {
                CoreError::InvalidInput {
                    code: "missing_required_columns",
                    message: "Missing projected timestamp column".to_string(),
                }
            })?;
        let px_c = find_col(&cmap, &["price_token1", "price"]).ok_or_else(|| {
            CoreError::InvalidInput {
                code: "missing_required_columns",
                message: "Missing projected price column".to_string(),
            }
        })?;
        let usd_c = find_col(&cmap, &["usd_amount"]);

        for row in 0..batch.num_rows() {
            let Some(ts_s) = col_timestamp_secs(&batch, ts_c, row)? else {
                continue;
            };
            // Pre-materialization fail-closed boundary enforcement on raw quant timestamps.
            assert_timestamp_outside_protected_windows(ts_s, boundary)?;
            if let Some(cutoff) = as_of_s {
                if ts_s > cutoff {
                    skipped_post_as_of += 1;
                    continue;
                }
            }
            let Some(px) = col_f64(&batch, px_c, row) else {
                skipped_bad_price += 1;
                continue;
            };
            if !px.is_finite() || !(px > 0.0 && px < 1.0) {
                skipped_bad_price += 1;
                continue;
            }
            let Some(mid) = col_str(&batch, mid_c, row) else {
                continue;
            };
            let usd = usd_c
                .and_then(|c| col_f64(&batch, c, row))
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
            engine: "rust-parquet-arrow".to_string(),
        },
    })
}

/// Reads SII `markets.parquet` (raw `6.67M`-row ZSTD or adapted subset) using Arrow projection
/// and optional `needed_ids` push-filtering to keep memory bounded.
pub fn load_markets_parquet(
    path: &Path,
    needed_ids: Option<&HashSet<String>>,
) -> Result<MarketsLoadResult, CoreError> {
    let (sha256, bytes) = sha256_file_streaming(path)?;
    let builder = open_parquet_builder(path)?;
    let schema = builder.schema();
    let lower_to_idx: HashMap<String, usize> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| (f.name().to_ascii_lowercase(), i))
        .collect();

    let id_root = find_col(&lower_to_idx, &["id", "market_id"]).ok_or_else(|| {
        CoreError::InvalidInput {
            code: "missing_required_columns",
            message: "Fail-closed: markets.parquet missing id/market_id column".to_string(),
        }
    })?;
    let wanted_names = [
        "id",
        "market_id",
        "event_id",
        "question",
        "title",
        "slug",
        "event_slug",
        "condition_id",
        "category",
        "market_category",
        "neg_risk",
        "closed",
        "token1",
        "yes_token_id",
        "token2",
        "no_token_id",
        "outcome1",
        "answer1",
        "outcome_prices",
        "winning_outcome",
        "resolved_outcome",
        "outcome",
        "created_at",
        "end_date",
        "end_date_utc",
        "closes_at",
        "updated_at",
        "resolved_at",
    ];
    let mut roots: Vec<usize> = vec![id_root];
    for name in wanted_names {
        if let Some(&idx) = lower_to_idx.get(name) {
            if !roots.contains(&idx) {
                roots.push(idx);
            }
        }
    }
    let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(PARQUET_BATCH_SIZE)
        .build()
        .map_err(|e| CoreError::InvalidInput {
            code: "parquet_read_error",
            message: format!("Failed to build markets Parquet reader: {e}"),
        })?;

    let mut markets = Vec::new();
    let mut total_rows_scanned: u64 = 0;

    for batch_res in reader {
        let batch = batch_res.map_err(|e| CoreError::InvalidInput {
            code: "parquet_read_error",
            message: format!("Error reading markets Parquet batch: {e}"),
        })?;
        let cmap = schema_col_map(&batch);
        let id_c = find_col(&cmap, &["id", "market_id"]).ok_or_else(|| CoreError::InvalidInput {
            code: "missing_required_columns",
            message: "Missing projected id column in markets".to_string(),
        })?;
        let ev_c = find_col(&cmap, &["event_id"]);
        let q_c = find_col(&cmap, &["question", "title"]);
        let slug_c = find_col(&cmap, &["slug", "event_slug"]);
        let cond_c = find_col(&cmap, &["condition_id"]);
        let cat_c = find_col(&cmap, &["category", "market_category"]);
        let neg_c = find_col(&cmap, &["neg_risk"]);
        let closed_c = find_col(&cmap, &["closed"]);
        let t1_c = find_col(&cmap, &["token1", "yes_token_id"]);
        let t2_c = find_col(&cmap, &["token2", "no_token_id"]);
        let out1_c = find_col(&cmap, &["outcome1", "answer1"]);
        let op_c = find_col(&cmap, &["outcome_prices"]);
        let win_c = find_col(&cmap, &["winning_outcome", "resolved_outcome", "outcome"]);
        let cr_c = find_col(&cmap, &["created_at"]);
        let end_c = find_col(&cmap, &["end_date", "end_date_utc", "closes_at"]);
        let upd_c = find_col(&cmap, &["updated_at"]);
        let res_c = find_col(&cmap, &["resolved_at"]);

        total_rows_scanned += batch.num_rows() as u64;
        for row in 0..batch.num_rows() {
            let Some(mid) = col_str(&batch, id_c, row) else {
                continue;
            };
            if let Some(filter_set) = needed_ids {
                if !filter_set.contains(&mid) {
                    continue;
                }
            }
            let end_s = match end_c {
                Some(c) => col_timestamp_secs(&batch, c, row)?,
                None => None,
            };
            let end_utc = match end_s {
                Some(s) => Some(epoch_secs_to_iso_utc(s)?),
                None => None,
            };
            let created_s = match cr_c {
                Some(c) => col_timestamp_secs(&batch, c, row)?,
                None => None,
            };
            let updated_s = match upd_c {
                Some(c) => col_timestamp_secs(&batch, c, row)?,
                None => None,
            };
            let resolved_s = match res_c {
                Some(c) => col_timestamp_secs(&batch, c, row)?,
                None => None,
            };

            markets.push(SiiMarketRecord {
                id: mid,
                event_id: ev_c.and_then(|c| col_str(&batch, c, row)).unwrap_or_default(),
                question: q_c.and_then(|c| col_str(&batch, c, row)).unwrap_or_default(),
                slug: slug_c.and_then(|c| col_str(&batch, c, row)).unwrap_or_default(),
                condition_id: cond_c.and_then(|c| col_str(&batch, c, row)),
                category: cat_c.and_then(|c| col_str(&batch, c, row)),
                neg_risk: neg_c.and_then(|c| col_bool(&batch, c, row)).unwrap_or(false),
                closed: closed_c.and_then(|c| col_bool(&batch, c, row)),
                token1: t1_c.and_then(|c| col_str(&batch, c, row)),
                token2: t2_c.and_then(|c| col_str(&batch, c, row)),
                outcome1_label: out1_c
                    .and_then(|c| col_str(&batch, c, row))
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "YES".to_string()),
                outcome_prices_raw: op_c.and_then(|c| col_str(&batch, c, row)),
                winning_outcome_raw: win_c.and_then(|c| col_str(&batch, c, row)),
                created_at_s: created_s,
                end_date_s: end_s,
                end_date_utc: end_utc,
                updated_at_s: updated_s,
                resolved_at_s: resolved_s,
            });
        }
    }

    Ok(MarketsLoadResult {
        markets,
        total_rows_scanned,
        provenance: FileProvenance {
            path: path.display().to_string(),
            sha256,
            bytes,
            engine: "rust-parquet-arrow".to_string(),
        },
    })
}

/// Reads SII `users.parquet` (natively solving `SII-SCHEMA-01..05`: `address`, `nonusdc_side`,
/// `direction`, `token_amount <= 0` dust drop counter, `uint64` timestamp, pre-read boundary check).
pub fn load_user_fills_parquet(
    path: &Path,
    boundary: Option<&VerifiedBoundary>,
    filter: &FillReadFilter,
) -> Result<UserFillsLoadResult, CoreError> {
    let (sha256, bytes) = sha256_file_streaming(path)?;
    let builder = open_parquet_builder(path)?;
    let reader = builder
        .with_batch_size(PARQUET_BATCH_SIZE)
        .build()
        .map_err(|e| CoreError::InvalidInput {
            code: "parquet_read_error",
            message: format!("Failed to build users Parquet reader: {e}"),
        })?;

    let wallet_filter_lower = filter.wallet.as_deref().map(str::to_ascii_lowercase);
    let mut fills = Vec::new();
    let mut market_ids = HashSet::new();
    let mut raw_rows_in_window: u64 = 0;
    let mut dropped_zero_share_rows: u64 = 0;

    for batch_res in reader {
        let batch = batch_res.map_err(|e| CoreError::InvalidInput {
            code: "parquet_read_error",
            message: format!("Error reading users Parquet batch: {e}"),
        })?;
        let cmap = schema_col_map(&batch);
        let user_c = find_col(&cmap, &["address", "user", "wallet", "wallet_address", "trader"]);
        let maker_c = find_col(&cmap, &["maker", "maker_address"]);
        let taker_c = find_col(&cmap, &["taker", "taker_address"]);
        let mid_c = find_col(&cmap, &["market_id", "id", "condition_id"]).ok_or_else(|| {
            CoreError::InvalidInput {
                code: "missing_required_columns",
                message: "Fail-closed: users.parquet missing market_id column".to_string(),
            }
        })?;
        let ts_c = find_col(&cmap, &["timestamp", "timestamp_utc", "ts", "block_timestamp", "event_at", "filled_at"])
            .ok_or_else(|| CoreError::InvalidInput {
                code: "missing_required_columns",
                message: "Fail-closed: users.parquet missing timestamp column".to_string(),
            })?;
        let dir_c = find_col(&cmap, &["direction", "side", "trade_side"]);
        let role_c = find_col(&cmap, &["role", "liquidity_role"]);
        let is_maker_c = find_col(&cmap, &["is_maker"]);
        let px_c = find_col(&cmap, &["price", "price_token1", "fill_price", "execution_price"])
            .ok_or_else(|| CoreError::InvalidInput {
                code: "missing_required_columns",
                message: "Fail-closed: users.parquet missing price column".to_string(),
            })?;
        let shares_c = find_col(&cmap, &["token_amount", "shares", "size", "quantity"])
            .ok_or_else(|| CoreError::InvalidInput {
                code: "missing_required_columns",
                message: "Fail-closed: users.parquet missing token_amount/shares column".to_string(),
            })?;
        let usd_c = find_col(&cmap, &["usd_amount", "notional_usd", "amount_usd"]);
        let side_c = find_col(&cmap, &["nonusdc_side"]);
        let tok_c = find_col(&cmap, &["token_id", "asset_id", "token"]);
        let out_c = find_col(&cmap, &["outcome", "outcome_leg", "leg"]);
        let blk_c = find_col(&cmap, &["block_number"]);
        let tte_c = find_col(&cmap, &["time_to_expiry_sec", "tte_sec"]);

        for row in 0..batch.num_rows() {
            let Some(ts_s) = col_timestamp_secs(&batch, ts_c, row)? else { continue; };
            if filter.min_ts_s.is_some_and(|min_ts| ts_s < min_ts) { continue; }
            if filter.max_ts_exclusive_s.is_some_and(|max_ts| ts_s >= max_ts) { continue; }
            if let Some(b) = boundary { assert_timestamp_outside_protected_windows(ts_s, b)?; }

            let user_s = user_c.and_then(|c| col_str(&batch, c, row));
            let maker_s = maker_c.and_then(|c| col_str(&batch, c, row));
            let taker_s = taker_c.and_then(|c| col_str(&batch, c, row));
            let explicit_role = role_c.and_then(|c| col_str(&batch, c, row)).map(|s| LiquidityRole::from_raw_str(&s));
            let is_maker_role = is_maker_c.and_then(|c| col_bool(&batch, c, row))
                .map(|mk| if mk { LiquidityRole::Maker } else { LiquidityRole::Taker });
            let participants = crate::table_io::resolve_fill_participants(
                &crate::table_io::FillParticipantRow {
                    user: user_s.as_deref(), maker: maker_s.as_deref(), taker: taker_s.as_deref(),
                    explicit_role, is_maker_role,
                },
                wallet_filter_lower.as_deref(),
            );
            if participants.is_empty() { continue; }
            raw_rows_in_window += 1;

            let shares = col_f64(&batch, shares_c, row).unwrap_or(0.0);
            if !shares.is_finite() || shares <= 0.0 {
                dropped_zero_share_rows += 1;
                continue;
            }
            let Some(price) = col_f64(&batch, px_c, row) else { continue; };
            if !price.is_finite() || !(0.0..=1.0).contains(&price) { continue; }
            let Some(mid) = col_str(&batch, mid_c, row) else { continue; };
            let direction = dir_c.and_then(|c| col_str(&batch, c, row))
                .and_then(|s| TradeDirection::from_raw_str(&s))
                .unwrap_or(TradeDirection::Buy);
            let tok = tok_c.and_then(|c| col_str(&batch, c, row));
            let nside = side_c.and_then(|c| col_str(&batch, c, row));
            let out_raw = out_c.and_then(|c| col_str(&batch, c, row));
            let usd = usd_c.and_then(|c| col_f64(&batch, c, row));
            let blk = blk_c.and_then(|c| col_u64(&batch, c, row));
            let tte = tte_c.and_then(|c| col_f64(&batch, c, row));

            if !market_ids.contains(&mid) { market_ids.insert(mid.to_string()); }
            for (wallet, role) in participants {
                fills.push(SiiUserFill {
                    wallet, market_id: mid.to_string(),
                    token_id: tok.as_deref().map(str::to_string),
                    nonusdc_side: nside.as_deref().map(str::to_string),
                    raw_outcome: out_raw.as_deref().map(str::to_string),
                    direction, role, price, shares, usd_amount: usd,
                    timestamp_s: ts_s, block_number: blk, time_to_expiry_sec: tte,
                });
            }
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
            engine: "rust-parquet-arrow".to_string(),
        },
    })
}

/// Converts any Parquet table into JSON objects (used by `maker-calibrate` and `eval-metrics`).
pub fn load_parquet_as_json_rows(path: &Path) -> Result<Vec<Value>, CoreError> {
    let builder = open_parquet_builder(path)?;
    let reader = builder
        .with_batch_size(PARQUET_BATCH_SIZE)
        .build()
        .map_err(|e| CoreError::InvalidInput {
            code: "parquet_read_error",
            message: format!("Failed to build Parquet reader for {}: {e}", path.display()),
        })?;
    let mut rows = Vec::new();
    for batch_res in reader {
        let batch = batch_res.map_err(|e| CoreError::InvalidInput {
            code: "parquet_read_error",
            message: format!("Failed reading Parquet batch: {e}"),
        })?;
        let field_names: Vec<String> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().to_string())
            .collect();
        for row_idx in 0..batch.num_rows() {
            let mut obj = Map::with_capacity(field_names.len());
            for (col_idx, name) in field_names.iter().enumerate() {
                obj.insert(name.to_string(), col_to_json_value(&batch, col_idx, row_idx));
            }
            rows.push(Value::Object(obj));
        }
    }
    Ok(rows)
}
