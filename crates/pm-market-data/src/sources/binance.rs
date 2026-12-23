use super::{envelope, number, text};
use crate::{NormalizedEvent, Result, ensure, records::fingerprint};
use pm_contracts::{BarEvent, CanonicalEvent, EventKind, QuoteEvent, Validate};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn optional_number(value: &Value, name: &str) -> Result<Option<f64>> {
    if value.is_null() {
        Ok(None)
    } else {
        number(value, name).map(Some)
    }
}

fn optional_trades(value: &Value) -> Result<Option<u64>> {
    if value.is_null() {
        return Ok(None);
    }
    value
        .as_u64()
        .or_else(|| value.as_str()?.parse().ok())
        .map(Some)
        .ok_or_else(|| crate::Error::Invalid("invalid nonnegative integer trades".into()))
}

pub fn subscription_url(base: &str, symbols: &[String]) -> String {
    let streams: Vec<_> = symbols
        .iter()
        .flat_map(|s| {
            [
                format!("{}@bookTicker", s.to_lowercase()),
                format!("{}@kline_1s", s.to_lowercase()),
            ]
        })
        .collect();
    format!(
        "{}?streams={}",
        base.trim_end_matches('?'),
        streams.join("/")
    )
}
fn book_imbalance(data: &Value) -> Option<(f32, f64)> {
    // 与五日回测归档一致，盘口量先按 f32 存储，除法用 f64。
    let bid = number(&data["B"], "bid_size").ok()? as f32 as f64;
    let ask = number(&data["A"], "ask_size").ok()? as f32 as f64;
    let total = bid + ask;
    (bid >= 0. && ask >= 0. && total.is_finite() && total > 0.)
        .then(|| (((bid - ask) / total) as f32, total))
}

pub fn parse(text_value: &str, track: &str, received: i64) -> Result<Vec<NormalizedEvent>> {
    let message: Value = serde_json::from_str(text_value)?;
    let Some(stream_name) = message["stream"].as_str() else {
        return Ok(vec![]);
    };
    let stream = if stream_name.ends_with("@bookTicker") {
        "bbo"
    } else if stream_name.ends_with("@kline_1s") {
        "kline_1s"
    } else {
        return Ok(vec![]);
    };
    let data = &message["data"];
    ensure(data.is_object(), "Binance data must be an object")?;
    let symbol = stream_name.split('@').next().unwrap().to_lowercase();
    let id = format!("{stream_name}:{}", fingerprint(data));
    let instrument_id = format!("{}.BINANCE", symbol.to_uppercase());
    let event = if stream == "bbo" {
        let mut e = envelope(
            ("binance", stream, &symbol),
            id,
            EventKind::Quote,
            (received, received),
            "binance_receive_time",
            track,
        );
        if !data["u"].is_null() {
            e.source_sequence = Some(text(&data["u"]));
        }
        let imbalance = book_imbalance(data);
        CanonicalEvent::Quote(QuoteEvent {
            envelope: e,
            instrument_id,
            bid: number(&data["b"], "bid")?,
            ask: number(&data["a"], "ask")?,
            obi: imbalance.map(|v| v.0),
            total_qty: imbalance.map(|v| v.1),
        })
    } else {
        let k = &data["k"];
        let closed = k["x"].as_bool() == Some(true);
        if !closed {
            return Ok(vec![]);
        }
        let open_ms = k["t"]
            .as_i64()
            .ok_or_else(|| crate::Error::Invalid("invalid kline time".into()))?;
        let open_ns = open_ms
            .checked_mul(1_000_000)
            .ok_or_else(|| crate::Error::Invalid("kline time overflow".into()))?;
        let mut e = envelope(
            ("binance", stream, &symbol),
            id,
            EventKind::Bar,
            (open_ns, received),
            "binance_kline_open_time",
            track,
        );
        e.source_sequence = Some(open_ms.to_string());
        CanonicalEvent::Bar(BarEvent {
            envelope: e,
            instrument_id,
            open_price: number(&k["o"], "open")?,
            close_price: Some(number(&k["c"], "close")?),
            high_price: Some(number(&k["h"], "high")?),
            low_price: Some(number(&k["l"], "low")?),
            volume: number(&k["v"], "volume")?,
            range_sq: Some(
                (number(&k["h"], "high")? / number(&k["l"], "low")?)
                    .ln()
                    .powi(2),
            ),
            trades: optional_trades(&k["n"])?,
            taker_buy_volume: optional_number(&k["V"], "taker_buy_volume")?,
        })
    };
    event.validate()?;
    Ok(vec![NormalizedEvent {
        event,
        raw_payload: data.clone(),
    }])
}

pub fn backfill_event(symbol: &str, row: &Value, received: i64) -> Result<NormalizedEvent> {
    let row = row
        .as_array()
        .ok_or_else(|| crate::Error::Invalid("kline row must be array".into()))?;
    ensure(row.len() >= 7, "kline row too short")?;
    let open_ms = row[0]
        .as_i64()
        .ok_or_else(|| crate::Error::Invalid("invalid kline time".into()))?;
    let open_ns = open_ms
        .checked_mul(1_000_000)
        .ok_or_else(|| crate::Error::Invalid("kline time overflow".into()))?;
    let mut e = envelope(
        ("binance_rest", "kline_1s_backfill", symbol),
        format!("kline_1s_backfill:{symbol}:{open_ms}"),
        EventKind::Bar,
        (open_ns, received),
        "binance_kline_open_time",
        "rest_backfill",
    );
    e.source_sequence = Some(open_ms.to_string());
    let event = CanonicalEvent::Bar(BarEvent {
        envelope: e,
        instrument_id: format!("{}.BINANCE", symbol.to_uppercase()),
        open_price: number(&row[1], "open")?,
        high_price: Some(number(&row[2], "high")?),
        low_price: Some(number(&row[3], "low")?),
        close_price: Some(number(&row[4], "close")?),
        volume: number(&row[5], "volume")?,
        range_sq: Some(
            (number(&row[2], "high")? / number(&row[3], "low")?)
                .ln()
                .powi(2),
        ),
        trades: optional_trades(row.get(8).unwrap_or(&Value::Null))?,
        taker_buy_volume: optional_number(row.get(9).unwrap_or(&Value::Null), "taker_buy_volume")?,
    });
    event.validate()?;
    Ok(NormalizedEvent {
        event,
        raw_payload: json!(row),
    })
}

pub async fn backfill(
    client: &reqwest::Client,
    rest: &str,
    symbol: &str,
    start: i64,
    end: i64,
) -> Result<Vec<NormalizedEvent>> {
    if start > end {
        return Ok(vec![]);
    }
    let mut cursor = start;
    let mut rows = BTreeMap::new();
    while cursor <= end {
        let response: Value = client
            .get(format!("{}/api/v3/klines", rest.trim_end_matches('/')))
            .query(&[
                ("symbol", symbol.to_uppercase()),
                ("interval", "1s".into()),
                ("startTime", cursor.to_string()),
                ("endTime", end.to_string()),
                ("limit", "1000".into()),
            ])
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let values = response
            .as_array()
            .ok_or_else(|| crate::Error::Invalid("invalid kline response".into()))?;
        // 最后一根秒线刚闭合时 REST 可能还未发布，交给下面的单根补查。
        if values.is_empty() && cursor == end {
            break;
        }
        ensure(!values.is_empty(), "empty kline backfill")?;
        let prior = cursor;
        for row in values {
            let t = row[0]
                .as_i64()
                .ok_or_else(|| crate::Error::Invalid("invalid kline timestamp".into()))?;
            if t >= start && t <= end {
                rows.insert(t, row.clone());
            }
            if t >= start && t <= end {
                cursor =
                    cursor
                        .max(t.checked_add(1000).ok_or_else(|| {
                            crate::Error::Invalid("kline cursor overflow".into())
                        })?);
            }
        }
        ensure(cursor > prior, "kline backfill made no progress")?;
    }
    let expected = (end - start) / 1000 + 1;
    let missing: Vec<_> = (0..expected)
        .map(|i| start + i * 1000)
        .filter(|t| !rows.contains_key(t))
        .collect();
    for timestamp in missing {
        for attempt in 0..3 {
            if timestamp == end {
                tokio::time::sleep(std::time::Duration::from_millis(100 << attempt)).await;
            }
            let response: Value = client
                .get(format!("{}/api/v3/klines", rest.trim_end_matches('/')))
                .query(&[
                    ("symbol", symbol.to_uppercase()),
                    ("interval", "1s".into()),
                    ("startTime", timestamp.to_string()),
                    ("endTime", timestamp.to_string()),
                    ("limit", "2".into()),
                ])
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let values = response
                .as_array()
                .ok_or_else(|| crate::Error::Invalid("invalid exact kline response".into()))?;
            if let Some(row) = values.iter().find(|r| {
                r.as_array().is_some_and(|a| a.len() >= 7) && r[0].as_i64() == Some(timestamp)
            }) {
                rows.insert(timestamp, row.clone());
                break;
            }
        }
    }
    ensure(
        rows.len() as i64 == expected
            && rows
                .keys()
                .copied()
                .eq((0..expected).map(|i| start + i * 1000)),
        "kline backfill has gaps",
    )?;
    let received = crate::time::now_ns();
    rows.values()
        .map(|row| backfill_event(symbol, row, received))
        .collect()
}
