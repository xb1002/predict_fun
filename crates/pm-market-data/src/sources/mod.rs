pub mod binance;
pub mod binance_factors;
pub mod order_book;
pub mod predict;

use crate::{Error, Result};
use pm_contracts::{EventEnvelope, EventKind};
use serde_json::Value;

pub(crate) fn number(value: &Value, field: &str) -> Result<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse().ok())
        .filter(|v| v.is_finite())
        .ok_or_else(|| Error::Invalid(format!("{field} must be a finite number")))
}
pub(crate) fn text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        _ => value.to_string(),
    }
}

pub(crate) fn envelope(
    route: (&str, &str, &str),
    id: String,
    kind: EventKind,
    times: (i64, i64),
    time_source: &str,
    track: &str,
) -> EventEnvelope {
    EventEnvelope {
        source: route.0.into(),
        stream: route.1.into(),
        key: route.2.into(),
        event_id: id,
        kind,
        ts_event_ns: times.0,
        ts_init_ns: times.1,
        server_time_source: time_source.into(),
        ingest_track: Some(track.into()),
        source_sequence: None,
        schema_version: 1,
    }
}
