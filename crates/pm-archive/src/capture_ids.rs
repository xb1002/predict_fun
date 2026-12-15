//! 可逆编码采集行的事件身份，读回仍是原始 JSON 字节。
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha1::{Digest, Sha1};

pub(crate) const TAG: u8 = 5;
pub(crate) const PACKED: &[u8] = b"\0";

/// 采集落盘不保存运行时事件身份，其他业务字段保持不变。
pub fn strip(row: &mut serde_json::Value) -> bool {
    let path = match row["kind"].as_str() {
        Some("capture_event") => "/event/envelope/event_id",
        Some("capture_metadata") => "/metadata/event_id",
        _ => return false,
    };
    if let Some(id) = row.pointer_mut(path)
        && id.is_string()
    {
        *id = serde_json::Value::Null;
        true
    } else {
        false
    }
}

#[cfg(test)]
mod strip_tests {
    use super::strip;
    use serde_json::{Value, json};

    #[test]
    fn nulls_only_capture_identity_and_is_idempotent() {
        for (kind, pointer) in [
            ("capture_event", "/event/envelope/event_id"),
            ("capture_metadata", "/metadata/event_id"),
        ] {
            let mut row = json!({"kind":kind,"event":{"envelope":{"event_id":"runtime"},"trade_id":"business"},"metadata":{"event_id":"metadata","payload":{"event_id":"business"}}});
            let original = row.clone();
            assert!(strip(&mut row));
            let mut expected = original;
            *expected.pointer_mut(pointer).unwrap() = Value::Null;
            assert_eq!(row, expected);
            assert!(!strip(&mut row));
        }
        let mut row = json!({"kind":"other","event_id":"retained"});
        assert!(!strip(&mut row));
        assert_eq!(row["event_id"], "retained");
    }
}

#[derive(Deserialize)]
struct CaptureRow<'a> {
    kind: &'a str,
    #[serde(borrow)]
    event: Event<'a>,
    #[serde(borrow)]
    source_fields: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Event<'a> {
    #[serde(borrow)]
    envelope: Envelope<'a>,
    instrument_id: Option<&'a str>,
}

#[derive(Deserialize)]
struct Envelope<'a> {
    source: &'a str,
    stream: &'a str,
    key: &'a str,
    kind: &'a str,
    event_id: &'a RawValue,
    source_sequence: Option<&'a str>,
}

#[derive(Deserialize)]
struct Prices<'a> {
    bid_price: &'a str,
    bid_quantity: &'a str,
    ask_price: &'a str,
    ask_quantity: &'a str,
}

// 旧指纹保留 Binance bookTicker 的源键顺序。
#[derive(Serialize)]
struct BookTicker<'a> {
    u: u64,
    s: &'a str,
    b: &'a str,
    #[serde(rename = "B")]
    bid_quantity: &'a str,
    a: &'a str,
    #[serde(rename = "A")]
    ask_quantity: &'a str,
}

impl CaptureRow<'_> {
    fn binance_id(&self) -> Option<String> {
        let e = &self.event.envelope;
        if (self.kind, e.source, e.stream, e.kind) != ("capture_event", "binance", "bbo", "quote") {
            return None;
        }
        let symbol = self.event.instrument_id?.strip_suffix(".BINANCE")?;
        if symbol.is_empty()
            || !symbol.bytes().all(|b| b.is_ascii_alphanumeric())
            || !symbol.eq_ignore_ascii_case(e.key)
        {
            return None;
        }
        let prices: Prices<'_> = serde_json::from_str(self.source_fields?.get()).ok()?;
        let text = serde_json::to_vec(&BookTicker {
            u: e.source_sequence?.parse().ok()?,
            s: symbol,
            b: prices.bid_price,
            bid_quantity: prices.bid_quantity,
            a: prices.ask_price,
            ask_quantity: prices.ask_quantity,
        })
        .ok()?;
        Some(format!("\"{}@bookTicker:{:x}\"", e.key, Sha1::digest(text)))
    }
}

pub(crate) fn pack(line: &[u8], leaves: &[(usize, usize)]) -> Option<(usize, Vec<u8>)> {
    if !leaves.iter().any(|&(a, b)| {
        let value = &line[a..b];
        value
            .strip_suffix(b"\"")
            .and_then(|v| v.get(..v.len().checked_sub(40)?))
            .is_some_and(|v| v.ends_with(b"@bookTicker:"))
    }) {
        return None;
    }
    let row: CaptureRow<'_> = serde_json::from_slice(line).ok()?;
    let e = &row.event.envelope;
    let raw = e.event_id.get();
    let packed = match (row.kind, e.source, e.stream, e.kind) {
        ("capture_event", "binance", "bbo", "quote")
            if row.binance_id().as_deref() == Some(raw) =>
        {
            PACKED.to_vec()
        }
        _ => return None,
    };
    // RawValue 借用输入词法，按位置只替换 event.envelope.event_id。
    let column = leaves
        .iter()
        .position(|&(a, b)| raw.len() == b - a && std::ptr::eq(raw.as_ptr(), line[a..].as_ptr()))?;
    Some((column, packed))
}

pub(crate) fn unpack(packed: &[u8]) -> Result<Vec<u8>> {
    ensure!(packed.is_empty(), "invalid packed event id");
    Ok(PACKED.to_vec())
}

pub(crate) fn append_value(
    out: &mut Vec<u8>,
    value: &[u8],
    omitted: &mut Option<usize>,
) -> Result<()> {
    if value == PACKED {
        ensure!(omitted.is_none(), "重复的报价事件身份标记");
        *omitted = Some(out.len());
        out.extend_from_slice(b"null");
    } else {
        out.extend_from_slice(value);
    }
    Ok(())
}

pub(crate) fn restore_binance(
    out: &mut Vec<u8>,
    start: usize,
    omitted: Option<usize>,
) -> Result<()> {
    if let Some(offset) = omitted {
        let row: CaptureRow<'_> = serde_json::from_slice(&out[start..])?;
        let raw = row.event.envelope.event_id.get();
        ensure!(
            raw == "null" && std::ptr::eq(raw.as_ptr(), out[offset..].as_ptr()),
            "报价事件身份标记位置非法"
        );
        let id = row.binance_id().context("无法还原 Binance BBO 事件身份")?;
        out.splice(offset..offset + 4, id.bytes());
    }
    Ok(())
}
