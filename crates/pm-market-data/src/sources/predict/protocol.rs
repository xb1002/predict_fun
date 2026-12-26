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
    fn numeric_book_requires_named_fields_and_allows_extensions() {
        let data = json!({"version":1,"marketId":1,"updateTimestampMs":10,
            "bids":[[0.4,2]],"asks":[[0.6,3]],"extra":false});
        let msg = json!({"type":"M","topic":"predictOrderbook/1","data":data}).to_string();
        let wire = serde_json::from_str::<BookPush<'_>>(&msg).unwrap();
        assert_eq!(wire.data.bids, [[0.4, 2.]]);
        assert!(serde_json::from_str::<NumericBook>("[1,1,10,[],[]]").is_err());
    }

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
#[derive(serde::Deserialize)]
struct BookPush<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    topic: &'a str,
    data: NumericBook,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct NumericBook {
    version: u64,
    market_id: u64,
    update_timestamp_ms: i64,
    bids: Vec<[f64; 2]>,
    asks: Vec<[f64; 2]>,
    // flatten 限定 data 必须是对象，禁止把位置数组当成结构体。
    #[serde(flatten)]
    _extra: serde::de::IgnoredAny,
}

fn levels(v: &Value) -> Result<Vec<BookLevel>> {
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
    // 数字盘口直接读入连续数组。字符串数值、转义字段和其他消息仍走通用解析。
    if !keep_payload
        && text.trim_start().starts_with('{')
        && text.contains("predictOrderbook/")
        && let Ok(push) = serde_json::from_str::<BookPush<'_>>(text)
        && push.kind == "M"
        && let Some(id) = push.topic.strip_prefix("predictOrderbook/")
    {
        let Some(m) = markets.iter().find(|m| m.market_id == id) else {
            return Ok(Message::Ignored);
        };
        let data = push.data;
        ensure(data.version == 1, "unknown Predict book schema version")?;
        let ts = book_time(m, Some(data.market_id), Some(data.update_timestamp_ms))?;
        let side = |rows: Vec<[f64; 2]>| {
            rows.into_iter()
                .map(|[price, quantity]| BookLevel { price, quantity })
                .collect()
        };
        return finish_book(
            m,
            track,
            received,
            ts,
            side(data.bids),
            side(data.asks),
            |crossed| {
                // 交叉盘口以原始两侧内容做冲突判定，即使关闭采集也要保留。
                Ok(if crossed {
                    serde_json::from_str(text)?
                } else {
                    Value::Null
                })
            },
        );
    }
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
    let ts = book_time(m, d["marketId"].as_u64(), d["updateTimestampMs"].as_i64())?;
    finish_book(
        m,
        track,
        received,
        ts,
        levels(&d["bids"])?,
        levels(&d["asks"])?,
        |crossed| {
            Ok(if crossed || keep_payload {
                v
            } else {
                Value::Null
            })
        },
    )
}

fn book_time(m: &PredictMarket, market_id: Option<u64>, ms: Option<i64>) -> Result<i64> {
    ensure(
        market_id.is_some_and(|i| i.to_string() == m.market_id),
        "Predict book market mismatch",
    )?;
    ms.and_then(|t| t.checked_mul(1_000_000))
        .filter(|t| *t > 0)
        .ok_or_else(|| crate::Error::Invalid("Predict book timestamp missing".into()))
}

fn finish_book(
    m: &PredictMarket,
    track: &str,
    received: i64,
    ts: i64,
    mut bids: Vec<BookLevel>,
    mut asks: Vec<BookLevel>,
    payload: impl FnOnce(bool) -> Result<Value>,
) -> Result<Message> {
    let id = &m.market_id;
    let scale = 10_f64.powi(m.decimal_precision as i32);
    for level in bids.iter().chain(&asks) {
        let price = level.price;
        ensure(
            price > 0.0
                && price < 1.0
                && level.quantity > 0.0
                && level.quantity.is_finite()
                && (price * scale - (price * scale).round()).abs() < 1e-7,
            "invalid Predict price/quantity/precision",
        )?;
    }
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
            payload: payload(true)?,
        });
    }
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
    let payload = payload(false)?;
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
