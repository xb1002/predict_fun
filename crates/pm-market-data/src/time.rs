use crate::{Error, Result};
use chrono::{DateTime, Utc};
use serde_json::Value;

pub fn now_ns() -> i64 {
    Utc::now()
        .timestamp_nanos_opt()
        .expect("system clock outside i64 nanoseconds")
}

pub fn normalize_epoch_ms(value: &Value) -> Option<i64> {
    let number = value.as_f64().or_else(|| value.as_str()?.parse().ok())?;
    if !number.is_finite() {
        return None;
    }
    let ms = if number < 100_000_000_000.0 {
        number * 1000.0
    } else if number > 100_000_000_000_000.0 {
        number / 1000.0
    } else {
        number
    };
    let rounded = ms.round_ties_even();
    (rounded >= i64::MIN as f64 && rounded < i64::MAX as f64).then_some(rounded as i64)
}

pub fn source_timestamp(value: &Value, received: i64, source: &str) -> Result<(i64, String)> {
    match normalize_epoch_ms(value) {
        Some(ms) => Ok((
            ms.checked_mul(1_000_000)
                .ok_or_else(|| Error::Invalid("source timestamp overflow".into()))?,
            source.into(),
        )),
        None => Ok((received, "receive_time_fallback".into())),
    }
}

pub fn iso_ns(value: &Value) -> Option<i64> {
    let text = value.as_str()?;
    DateTime::parse_from_rfc3339(text)
        .ok()
        .and_then(|v| v.timestamp_nanos_opt())
}

pub fn partition(ns: i64) -> (String, String, String) {
    let dt = DateTime::<Utc>::from_timestamp_nanos(ns);
    (
        dt.format("%Y-%m-%d").to_string(),
        dt.format("%H").to_string(),
        dt.format("%M").to_string(),
    )
}
