use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::validation::{non_empty, non_negative, positive, probability, schema_version};
use crate::{ContractError, OrderSide, Outcome, Result, Validate};

pub const CONTRACT_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    Quote,
    Bar,
    OraclePrice,
    OrderBookSnapshot,
    OrderBookDelta,
    Trade,
    MarketResolved,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EventEnvelope {
    pub source: String,
    pub stream: String,
    pub key: String,
    pub event_id: String,
    pub kind: EventKind,
    pub ts_event_ns: i64,
    pub ts_init_ns: i64,
    pub server_time_source: String,
    #[serde(default)]
    pub ingest_track: Option<String>,
    #[serde(default)]
    pub source_sequence: Option<String>,
    #[serde(default = "current_schema_version")]
    pub schema_version: u32,
}

impl Validate for EventEnvelope {
    fn validate(&self) -> Result<()> {
        non_empty(&self.source, "source")?;
        non_empty(&self.stream, "stream")?;
        non_empty(&self.key, "key")?;
        non_empty(&self.event_id, "event_id")?;
        non_empty(&self.server_time_source, "server_time_source")?;
        if let Some(value) = &self.ingest_track {
            non_empty(value, "ingest_track")?;
        }
        if let Some(value) = &self.source_sequence {
            non_empty(value, "source_sequence")?;
        }
        schema_version(self.schema_version, "schema_version")
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BookLevel {
    pub price: f64,
    pub quantity: f64,
}

impl Validate for BookLevel {
    fn validate(&self) -> Result<()> {
        probability(self.price, "price")?;
        non_negative(self.quantity, "quantity")
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct QuoteEvent {
    pub envelope: EventEnvelope,
    pub instrument_id: String,
    pub bid: f64,
    pub ask: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub obi: Option<f32>,
    /// 现货买一和卖一的数量之和，供按深度平滑 OBI。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_qty: Option<f64>,
}

impl Validate for QuoteEvent {
    fn validate(&self) -> Result<()> {
        require_kind(&self.envelope, EventKind::Quote)?;
        non_empty(&self.instrument_id, "instrument_id")?;
        non_negative(self.bid, "bid")?;
        if let Some(qty) = self.total_qty {
            positive(qty, "total_qty")?;
        }
        non_negative(self.ask, "ask")
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BarEvent {
    pub envelope: EventEnvelope,
    pub instrument_id: String,
    pub open_price: f64,
    #[serde(default)]
    pub volume: f64,
    #[serde(default)]
    pub close_price: Option<f64>,
    #[serde(default)]
    pub high_price: Option<f64>,
    #[serde(default)]
    pub low_price: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range_sq: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trades: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub taker_buy_volume: Option<f64>,
}

impl Validate for BarEvent {
    fn validate(&self) -> Result<()> {
        require_kind(&self.envelope, EventKind::Bar)?;
        non_empty(&self.instrument_id, "instrument_id")?;
        positive(self.open_price, "open_price")?;
        non_negative(self.volume, "volume")?;
        for (value, field) in [
            (self.close_price, "close_price"),
            (self.high_price, "high_price"),
            (self.low_price, "low_price"),
        ] {
            if let Some(value) = value {
                positive(value, field)?;
            }
        }
        if let Some(value) = self.range_sq {
            non_negative(value, "range_sq")?;
        }
        if let Some(value) = self.taker_buy_volume {
            non_negative(value, "taker_buy_volume")?;
            if value > self.volume {
                return Err(ContractError::invalid("taker_buy_volume", "exceeds volume"));
            }
        }
        if let (Some(high), Some(low)) = (self.high_price, self.low_price) {
            if high < low {
                return Err(ContractError::invalid("high_price", "is below low_price"));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OraclePriceEvent {
    pub envelope: EventEnvelope,
    pub symbol: String,
    pub price: f64,
}

impl Validate for OraclePriceEvent {
    fn validate(&self) -> Result<()> {
        require_kind(&self.envelope, EventKind::OraclePrice)?;
        non_empty(&self.symbol, "symbol")?;
        positive(self.price, "price")
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OrderBookSnapshotEvent {
    pub envelope: EventEnvelope,
    pub instrument_id: String,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    #[serde(default)]
    pub sequence: Option<i64>,
}

impl Validate for OrderBookSnapshotEvent {
    fn validate(&self) -> Result<()> {
        require_kind(&self.envelope, EventKind::OrderBookSnapshot)?;
        non_empty(&self.instrument_id, "instrument_id")?;
        self.bids.validate()?;
        self.asks.validate()
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OrderBookDeltaEvent {
    pub envelope: EventEnvelope,
    pub instrument_id: String,
    pub side: OrderSide,
    pub price: f64,
    pub quantity: f64,
    #[serde(default)]
    pub sequence: Option<i64>,
}

impl Validate for OrderBookDeltaEvent {
    fn validate(&self) -> Result<()> {
        require_kind(&self.envelope, EventKind::OrderBookDelta)?;
        non_empty(&self.instrument_id, "instrument_id")?;
        probability(self.price, "price")?;
        non_negative(self.quantity, "quantity")
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TradeEvent {
    pub envelope: EventEnvelope,
    pub instrument_id: String,
    pub outcome: Outcome,
    pub aggressor_side: OrderSide,
    pub price: f64,
    pub quantity: f64,
}

impl Validate for TradeEvent {
    fn validate(&self) -> Result<()> {
        require_kind(&self.envelope, EventKind::Trade)?;
        non_empty(&self.instrument_id, "instrument_id")?;
        probability(self.price, "price")?;
        non_negative(self.quantity, "quantity")
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MarketResolvedEvent {
    pub envelope: EventEnvelope,
    pub market_id: String,
    pub winning_outcome: Outcome,
}

impl Validate for MarketResolvedEvent {
    fn validate(&self) -> Result<()> {
        require_kind(&self.envelope, EventKind::MarketResolved)?;
        non_empty(&self.market_id, "market_id")
    }
}

/// 按 envelope.kind 分发，JSON 保持旧契约的无额外标签结构。
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub enum CanonicalEvent {
    Quote(QuoteEvent),
    Bar(BarEvent),
    OraclePrice(OraclePriceEvent),
    OrderBookSnapshot(OrderBookSnapshotEvent),
    OrderBookDelta(OrderBookDeltaEvent),
    Trade(TradeEvent),
    MarketResolved(MarketResolvedEvent),
}

impl CanonicalEvent {
    pub fn envelope(&self) -> &EventEnvelope {
        match self {
            Self::Quote(event) => &event.envelope,
            Self::Bar(event) => &event.envelope,
            Self::OraclePrice(event) => &event.envelope,
            Self::OrderBookSnapshot(event) => &event.envelope,
            Self::OrderBookDelta(event) => &event.envelope,
            Self::Trade(event) => &event.envelope,
            Self::MarketResolved(event) => &event.envelope,
        }
    }
}

impl<'de> Deserialize<'de> for CanonicalEvent {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        use serde::de::Error;

        let payload = Value::deserialize(deserializer)?;
        let kind = payload
            .get("envelope")
            .and_then(|value| value.get("kind"))
            .ok_or_else(|| D::Error::custom("事件缺少 envelope.kind"))?;
        let kind: EventKind = serde_json::from_value(kind.clone()).map_err(D::Error::custom)?;
        let event = match kind {
            EventKind::Quote => {
                Self::Quote(serde_json::from_value(payload).map_err(D::Error::custom)?)
            }
            EventKind::Bar => Self::Bar(serde_json::from_value(payload).map_err(D::Error::custom)?),
            EventKind::OraclePrice => {
                Self::OraclePrice(serde_json::from_value(payload).map_err(D::Error::custom)?)
            }
            EventKind::OrderBookSnapshot => {
                Self::OrderBookSnapshot(serde_json::from_value(payload).map_err(D::Error::custom)?)
            }
            EventKind::OrderBookDelta => {
                Self::OrderBookDelta(serde_json::from_value(payload).map_err(D::Error::custom)?)
            }
            EventKind::Trade => {
                Self::Trade(serde_json::from_value(payload).map_err(D::Error::custom)?)
            }
            EventKind::MarketResolved => {
                Self::MarketResolved(serde_json::from_value(payload).map_err(D::Error::custom)?)
            }
        };
        Ok(event)
    }
}

impl Validate for CanonicalEvent {
    fn validate(&self) -> Result<()> {
        match self {
            Self::Quote(event) => event.validate(),
            Self::Bar(event) => event.validate(),
            Self::OraclePrice(event) => event.validate(),
            Self::OrderBookSnapshot(event) => event.validate(),
            Self::OrderBookDelta(event) => event.validate(),
            Self::Trade(event) => event.validate(),
            Self::MarketResolved(event) => event.validate(),
        }
    }
}

pub fn event_from_json(payload: &str) -> Result<CanonicalEvent> {
    crate::from_json(payload)
}

pub fn event_from_primitive(payload: Value) -> Result<CanonicalEvent> {
    crate::from_primitive(payload)
}

fn require_kind(envelope: &EventEnvelope, expected: EventKind) -> Result<()> {
    envelope.validate()?;
    if envelope.kind != expected {
        return Err(ContractError::invalid(
            "envelope.kind",
            "事件类型与具体事件不一致",
        ));
    }
    Ok(())
}

pub(crate) fn current_schema_version() -> u32 {
    CONTRACT_SCHEMA_VERSION
}
