use std::collections::BTreeMap;

use chrono::{DateTime, TimeZone, Utc};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::types::CoreError;

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

/// Serializes any JSON value deterministically with lexicographically sorted object keys
/// and compact separators (`","` and `":"`), matching Python's
/// `json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)`.
pub fn canonical_json(value: &Value) -> String {
    let mut out = String::with_capacity(256);
    write_canonical_value(value, &mut out);
    out
}

fn write_canonical_value(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
        Value::Number(num) => {
            if let Some(f) = num.as_f64() {
                if f == 0.0 && num.is_f64() {
                    out.push_str("0.0");
                } else {
                    out.push_str(&num.to_string());
                }
            } else {
                out.push_str(&num.to_string());
            }
        }
        Value::String(s) => {
            if let Ok(escaped) = serde_json::to_string(s) {
                out.push_str(&escaped);
            }
        }
        Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_canonical_value(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let sorted: BTreeMap<&str, &Value> = map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            out.push('{');
            for (idx, (k, v)) in sorted.into_iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                if let Ok(escaped_key) = serde_json::to_string(k) {
                    out.push_str(&escaped_key);
                }
                out.push(':');
                write_canonical_value(v, out);
            }
            out.push('}');
        }
    }
}

/// Serializes any `Serialize` type into canonical compact JSON with sorted object keys.
pub fn to_canonical_json<T: Serialize>(value: &T) -> Result<String, CoreError> {
    let json_val = serde_json::to_value(value)?;
    Ok(canonical_json(&json_val))
}

/// Computes lowercase hex SHA-256 digest of raw bytes.
pub fn sha256_bytes(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(64);
    for byte in digest {
        hex.push(HEX_LOWER[usize::from(byte >> 4)] as char);
        hex.push(HEX_LOWER[usize::from(byte & 0x0f)] as char);
    }
    hex
}

/// Computes lowercase hex SHA-256 digest of UTF-8 text.
pub fn sha256_str(text: &str) -> String {
    sha256_bytes(text.as_bytes())
}

/// Computes lowercase hex SHA-256 digest of canonical JSON representation of a JSON value.
pub fn sha256_canonical_value(value: &Value) -> String {
    sha256_str(&canonical_json(value))
}

/// Computes lowercase hex SHA-256 digest of canonical JSON representation of a serializable value.
pub fn sha256_canonical<T: Serialize>(value: &T) -> Result<String, CoreError> {
    let canon = to_canonical_json(value)?;
    Ok(sha256_str(&canon))
}

/// Rounds a finite float to `places` decimal places and normalizes `-0.0` to `0.0`.
pub fn round_to(value: f64, places: u32) -> f64 {
    if !value.is_finite() {
        return value;
    }
    let factor = 10_f64.powi(places as i32);
    let rounded = (value * factor).round() / factor;
    if rounded == 0.0 {
        0.0
    } else {
        rounded
    }
}

/// Formats a finite `f64` as a MondayV3 signed decimal string (`^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$`).
pub fn format_signed_decimal(value: f64, places: usize) -> Result<String, CoreError> {
    if !value.is_finite() {
        return Err(CoreError::InvalidInput {
            code: "non_finite_decimal",
            message: format!("Cannot format non-finite float as signed decimal: {value}"),
        });
    }
    let normalized = if value.abs() < 0.5 * 10_f64.powi(-(places as i32)) {
        0.0
    } else {
        value
    };
    Ok(format!("{normalized:.places$}"))
}

/// Formats a Unix epoch timestamp (seconds) as strict ISO-8601 UTC with millisecond precision.
pub fn epoch_secs_to_iso_utc(epoch_s: f64) -> Result<String, CoreError> {
    if !epoch_s.is_finite() {
        return Err(CoreError::InvalidInput {
            code: "invalid_timestamp",
            message: format!("Non-finite timestamp seconds: {epoch_s}"),
        });
    }
    let millis = (epoch_s * 1000.0).round() as i64;
    let dt = Utc
        .timestamp_millis_opt(millis)
        .single()
        .ok_or_else(|| CoreError::InvalidInput {
            code: "invalid_timestamp",
            message: format!("Out-of-range Unix timestamp seconds: {epoch_s}"),
        })?;
    Ok(dt.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string())
}

/// Parses an ISO-8601 UTC timestamp string (RFC 3339) or numeric epoch seconds string into `(epoch_s, iso_utc)`.
pub fn parse_utc_timestamp(raw: &str) -> Result<(f64, String), CoreError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(CoreError::InvalidInput {
            code: "invalid_timestamp",
            message: "Empty UTC timestamp string".to_string(),
        });
    }
    if let Ok(parsed) = DateTime::parse_from_rfc3339(trimmed) {
        let utc = parsed.with_timezone(&Utc);
        let secs = (utc.timestamp_millis() as f64) / 1000.0;
        return Ok((secs, utc.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()));
    }
    if let Ok(epoch_val) = trimmed.parse::<f64>() {
        if epoch_val.is_finite() {
            let secs = if epoch_val.abs() > 1e12 {
                epoch_val / 1000.0
            } else {
                epoch_val
            };
            let iso = epoch_secs_to_iso_utc(secs)?;
            return Ok((secs, iso));
        }
    }
    Err(CoreError::InvalidInput {
        code: "invalid_timestamp",
        message: format!("Malformed UTC timestamp (expected RFC 3339 or Unix epoch): {trimmed}"),
    })
}

/// Returns current wall-clock UTC timestamp in millisecond ISO-8601 format.
pub fn utc_now_iso() -> String {
    Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

/// Returns current wall-clock UTC timestamp as floating-point Unix epoch seconds.
pub fn utc_now_secs() -> f64 {
    (Utc::now().timestamp_millis() as f64) / 1000.0
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn canonical_json_sorts_nested_keys_and_matches_python_sha256() {
        let a = json!({"z": 1, "a": {"d": true, "b": [3, 2, 1]}, "m": "hello"});
        let b = json!({"m": "hello", "a": {"b": [3, 2, 1], "d": true}, "z": 1});
        let ca = canonical_json(&a);
        let cb = canonical_json(&b);
        assert_eq!(ca, r#"{"a":{"b":[3,2,1],"d":true},"m":"hello","z":1}"#);
        assert_eq!(ca, cb);
        assert_eq!(sha256_str(&ca), sha256_canonical_value(&b));
        assert_eq!(sha256_str(&ca).len(), 64);
    }

    #[test]
    fn timestamp_roundtrip_and_signed_decimal() {
        let (secs, iso) = parse_utc_timestamp("2026-08-31T00:00:00Z").expect("valid rfc3339");
        assert_eq!(iso, "2026-08-31T00:00:00.000Z");
        assert_eq!(epoch_secs_to_iso_utc(secs).expect("iso"), iso);
        assert!(parse_utc_timestamp("not-a-timestamp").is_err());

        assert_eq!(format_signed_decimal(-0.0000001, 6).expect("fmt"), "0.000000");
        assert_eq!(format_signed_decimal(-12.5, 4).expect("fmt"), "-12.5000");
        assert!(format_signed_decimal(f64::NAN, 6).is_err());
    }
}
