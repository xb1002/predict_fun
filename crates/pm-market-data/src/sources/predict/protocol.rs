use super::{PredictMarket, SOURCE};
use crate::sources::{envelope, number};
use crate::{NormalizedEvent, Result, ensure};
use pm_contracts::{
    BookLevel, CanonicalEvent, EventKind, OraclePriceEvent, OrderBookSnapshotEvent, Validate,
};
use serde_json::{Value, json};

pub enum Message {
    Ack,
    Heartbeat,
    Oracle(NormalizedEvent),
    Books(Vec<NormalizedEvent>),
    UnavailableBook {
        instruments: [String; 2],
        source_ns: i64,
        payload: Value,
    },
    Ignored,
}
pub fn subscriptions(markets: &[PredictMarket]) -> Vec<String> {
    let mut topics = vec!["chainlinkAssetPriceUpdate/1".to_string()];
    topics.extend(
        markets
            .iter()
            .map(|m| format!("predictOrderbook/{}", m.market_id)),
    );
    topics
        .into_iter()
        .enumerate()
        .map(|(i, t)| json!({"requestId":i+1,"method":"subscribe","params":[t]}).to_string())
        .collect()
}
pub fn heartbeat_reply(text: &str) -> Option<String> {
    // 转义的 topic 仍交给 JSON 解析器判断，普通盘口无需先构建整棵 JSON 树。
    if !text.contains("heartbeat") && !text.contains('\\') {
        return None;
    }
    let v: Value = serde_json::from_str(text).ok()?;
    (v["topic"] == "heartbeat").then(|| json!({"method":"heartbeat","data":v["data"]}).to_string())
}
// system 是服务端换连接通知，不能按行情帧处理，也不依赖具体 reason 和 graceMs。
pub fn reconnect_notice(text: &str) -> bool {
    text.contains("\"system\"")
        && serde_json::from_str::<Value>(text)
            .is_ok_and(|v| v["type"] == "M" && v["topic"] == "system")
}
pub fn subscription_changes(previous: &[String], next: &[String]) -> Vec<String> {
    let topics = |messages: &[String]| {
        messages
            .iter()
            .filter_map(|s| serde_json::from_str::<Value>(s).ok())
            .filter_map(|v| v["params"][0].as_str().map(str::to_owned))
            .collect::<std::collections::BTreeSet<_>>()
    };
    let (old, new) = (topics(previous), topics(next));
    [
        (
            "unsubscribe",
            old.difference(&new).cloned().collect::<Vec<_>>(),
        ),
        ("subscribe", new.difference(&old).cloned().collect()),
    ]
    .into_iter()
    .flat_map(|(method, topics)| {
        topics
            .into_iter()
            .enumerate()
            .map(move |(i, t)| json!({"requestId":i+1,"method":method,"params":[t]}).to_string())
    })
    .collect()
}
#[cfg(test)]
mod subscription_tests {
    use super::*;
    #[test]
    fn heartbeat_checks_the_decoded_topic_only() {
        for msg in [
            r#"{"topic":"heartbeat","data":42}"#,
            r#"{"topic":"heart\u0062eat","data":42}"#,
        ] {
            let reply = heartbeat_reply(msg).unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&reply).unwrap(),
                json!({"method":"heartbeat","data":42})
            );
        }
        assert!(heartbeat_reply(r#"{"topic":"predictOrderbook/1","data":"heartbeat"}"#).is_none());
        assert!(heartbeat_reply(r#"{"topic":"heartbeat""#).is_none());
        assert!(heartbeat_reply(r#"{"topic":"predictOrderbook/1"}"#).is_none());
    }

    #[test]
    fn only_system_pushes_request_a_new_connection() {
        assert!(reconnect_notice(
            r#"{"type":"M","topic":"system","data":{"event":"reconnect","reason":"server_shutdown","graceMs":7431}}"#
        ));
        assert!(reconnect_notice(
            r#"{"type":"M","topic":"system","data":{"event":"future"}}"#
        ));
        assert!(!reconnect_notice(
            r#"{"type":"R","topic":"system","success":false}"#
        ));
        assert!(!reconnect_notice(
            r#"{"type":"M","topic":"heartbeat","data":"system"}"#
        ));
        assert!(parse_message(r#"{"type":"M","topic":"other"}"#, &[], "test", 1).is_err());
    }
    #[test]
    fn rotation_keeps_chainlink_subscribed_without_reconnecting() {
        let messages = |book| {
            vec![
                json!({"params":["chainlinkAssetPriceUpdate/1"]}).to_string(),
                json!({"params":[format!("predictOrderbook/{book}")]}).to_string(),
            ]
        };
        let delta = subscription_changes(&messages(1), &messages(2));
        let parsed: Vec<Value> = delta
            .iter()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0]["method"], "unsubscribe");
        assert_eq!(parsed[1]["method"], "subscribe");
        assert!(delta.iter().all(|s| !s.contains("chainlink")));
        assert!(subscription_changes(&messages(2), &messages(2)).is_empty());
    }
}
fn levels(v: &Value, precision: u32) -> Result<Vec<BookLevel>> {
    let mut out = Vec::new();
    for l in v
        .as_array()
        .ok_or_else(|| crate::Error::Invalid("Predict book side absent".into()))?
    {
        ensure(
            l.as_array().is_some_and(|a| a.len() == 2),
            "invalid Predict level",
        )?;
        let price = number(&l[0], "price")?;
        let quantity = number(&l[1], "quantity")?;
        let scale = 10_f64.powi(precision as i32);
        ensure(
            price > 0.0
                && price < 1.0
                && quantity > 0.0
                && (price * scale - (price * scale).round()).abs() < 1e-7,
            "invalid Predict price/quantity/precision",
        )?;
        out.push(BookLevel { price, quantity });
    }
    Ok(out)
}
pub fn parse_message(
    text: &str,
    markets: &[PredictMarket],
    track: &str,
    received: i64,
) -> Result<Message> {
    parse_message_with_payload(text, markets, track, received, true)
}

pub(crate) fn parse_message_with_payload(
    text: &str,
    markets: &[PredictMarket],
    track: &str,
    received: i64,
    keep_payload: bool,
) -> Result<Message> {
    let v: Value = serde_json::from_str(text)?;
    if v["type"] == "R" {
        ensure(v["success"] == true, "Predict subscription rejected")?;
        return Ok(Message::Ack);
    }
    if v["topic"] == "heartbeat" {
        return Ok(Message::Heartbeat);
    }
    ensure(v["type"] == "M", "unknown Predict message envelope")?;
    let topic = v["topic"]
        .as_str()
        .ok_or_else(|| crate::Error::Invalid("Predict topic missing".into()))?;
    let d = &v["data"];
    if topic == "chainlinkAssetPriceUpdate/1" {
        ensure(d["priceFeedId"] == 1, "Predict feed mismatch")?;
        let sec = d["publishTime"]
            .as_i64()
            .filter(|t| *t > 0)
            .ok_or_else(|| crate::Error::Invalid("Predict publishTime missing".into()))?;
        let ts = sec
            .checked_mul(1_000_000_000)
            .ok_or_else(|| crate::Error::Invalid("Predict time overflow".into()))?;
        let price = number(&d["price"], "price")?;
        let event = CanonicalEvent::OraclePrice(OraclePriceEvent {
            envelope: envelope(
                (SOURCE, "chainlink", "btcusdt"),
                format!("chainlink:1:{sec}:{price}"),
                EventKind::OraclePrice,
                (ts, received),
                "chainlink_publish_time",
                track,
            ),
            symbol: "btcusdt".into(),
            price,
        });
        event.validate()?;
        return Ok(Message::Oracle(NormalizedEvent {
            event,
            raw_payload: v,
        }));
    }
    if let Some(id) = topic.strip_prefix("predictOrderbook/") {
        let Some(m) = markets.iter().find(|m| m.market_id == id) else {
            return Ok(Message::Ignored);
        };
        ensure(d["version"] == 1, "unknown Predict book schema version")?;
        return parse_book(v, m, track, received, keep_payload);
    }
    Err(crate::Error::Invalid(format!(
        "unsubscribed Predict topic: {topic}"
    )))
}

pub(crate) fn parse_book(
    v: Value,
    m: &PredictMarket,
    track: &str,
    received: i64,
    keep_payload: bool,
) -> Result<Message> {
    let d = &v["data"];
    let id = &m.market_id;
    ensure(
        d["marketId"].as_u64().map(|i| i.to_string()).as_deref() == Some(id.as_str()),
        "Predict book market mismatch",
    )?;
    let ts = d["updateTimestampMs"]
        .as_i64()
        .and_then(|t| t.checked_mul(1_000_000))
        .filter(|t| *t > 0)
        .ok_or_else(|| crate::Error::Invalid("Predict book timestamp missing".into()))?;
    let mut bids = levels(&d["bids"], m.decimal_precision)?;
    let mut asks = levels(&d["asks"], m.decimal_precision)?;
    bids.sort_by(|a, b| b.price.total_cmp(&a.price));
    asks.sort_by(|a, b| a.price.total_cmp(&b.price));
    ensure(
        !bids.windows(2).any(|w| w[0].price == w[1].price)
            && !asks.windows(2).any(|w| w[0].price == w[1].price),
        "duplicate Predict levels",
    )?;
    if bids
        .first()
        .zip(asks.first())
        .is_some_and(|(b, a)| b.price >= a.price)
    {
        return Ok(Message::UnavailableBook {
            instruments: [m.yes_id.clone(), m.no_id.clone()],
            source_ns: ts,
            payload: v,
        });
    }
    let scale = 10_f64.powi(m.decimal_precision as i32);
    let complement = |levels: &[BookLevel]| {
        levels
            .iter()
            .map(|l| BookLevel {
                price: (scale - (l.price * scale).round()) / scale,
                quantity: l.quantity,
            })
            .collect::<Vec<_>>()
    };
    let no_bids = complement(&asks);
    let no_asks = complement(&bids);
    let payload = if keep_payload { v } else { Value::Null };
    let mut out = Vec::with_capacity(2);
    for (instrument, bids, asks, raw_payload) in [
        (&m.yes_id, bids, asks, payload.clone()),
        (&m.no_id, no_bids, no_asks, payload),
    ] {
        let event = CanonicalEvent::OrderBookSnapshot(OrderBookSnapshotEvent {
            envelope: envelope(
                (SOURCE, "orderbook", id),
                format!("book:{id}:{ts}:{instrument}"),
                EventKind::OrderBookSnapshot,
                (ts, received),
                "predict_update_timestamp_ms",
                track,
            ),
            instrument_id: instrument.clone(),
            bids,
            asks,
            sequence: None,
        });
        event.validate()?;
        out.push(NormalizedEvent { event, raw_payload });
    }
    Ok(Message::Books(out))
}
